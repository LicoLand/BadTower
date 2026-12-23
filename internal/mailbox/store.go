// Package mailbox implements the protocol-neutral per-mailbox store of the
// BadTower native contract: one opaque, permanent mailbox per 16-byte station
// mailbox id. A mailbox exists after its first successful Reserve records one
// fixed-size opaque subject identifier supplied by the caller; the store does
// not know what the identifier is and never compares it against a protocol. A
// different identifier later is refused.
//
// Packet rows are durable and leave only through Settle or Revoke: delivery is
// at-least-once, Claim replays unsettled packets in sequence order, and Revoke
// destroys the mailbox and refuses it forever. Received data carries no TTL and
// never expires on its own; custody ends at settlement.
//
// The store owns only storage semantics — connections, listeners and frame
// grammars belong to whoever composes it.
package mailbox

import (
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/LicoLand/BadTower/internal/filelock"
)

const (
	// MailboxIDBytes is the fixed station mailbox id size.
	MailboxIDBytes = 16
	// SubjectBytes is the fixed opaque subject identifier size.
	SubjectBytes = 32
	// HandleBytes is the fixed packet handle size (mailbox id ‖ tag).
	HandleBytes = 32
	// MaxPacketBytes is the implementation ceiling for one packet body.
	MaxPacketBytes = 524288
	// InFlightWindow is the largest claim limit the contract admits.
	InFlightWindow = 16
)

// ReserveResult classifies one Reserve attempt.
type ReserveResult int

const (
	ReserveBound ReserveResult = iota
	ReserveSubjectMismatch
	ReserveRevoked
	ReserveBindWindowClosed
)

// SubmitOutcome classifies one Submit attempt.
type SubmitOutcome int

const (
	SubmitAccepted SubmitOutcome = iota
	SubmitRejected
	SubmitTransient
)

// SubmitReason classifies a non-accepted Submit outcome.
type SubmitReason int

const (
	SubmitReasonNone SubmitReason = iota
	SubmitReasonTargetUnavailable
	SubmitReasonMailboxFull
	SubmitReasonInternalUnavailable
)

// SubmitResult is the stable outcome of one Submit.
type SubmitResult struct {
	Outcome SubmitOutcome
	Reason  SubmitReason
}

// Packet is one stored packet row.
type Packet struct {
	Sequence uint64
	Handle   [HandleBytes]byte
	Body     []byte
}

// meta is the cached per-mailbox record. A mailbox with no durable rows is
// unbound and unrevoked; a revoke tombstone keeps revoked set with no subject.
type meta struct {
	subject  []byte
	revoked  bool
	nextSeq  uint64
	storedKB uint64 // logical stored packet bytes: Σ(8 + 32 + len(packet))
	bound    bool
}

const (
	flagRevoked  = 1
	metaRowBytes = 1 + SubjectBytes + 8 + 8
	// The measured storage figure a bound mailbox reports counts its meta
	// record too, so a freshly bound mailbox already reports positive bytes.
	metaOverheadBytes = metaRowBytes + 16
)

// Store persists every mailbox of one station in a single Pebble database.
type Store struct {
	db            *pebble.DB
	capacityBytes uint64
	now           func() int64
	fatal         *fatalState
	mu            sync.Mutex
	metas         map[string]*meta
}

// Options configures one Store.
type Options struct {
	// CapacityBytes is the per-mailbox storage ceiling. Nonpositive values
	// select the default capacity of one decimal gigabyte.
	CapacityBytes int64
	// Now returns the current unix time in seconds; nil uses time.Now.
	Now func() int64
	// FS supplies the filesystem Pebble keeps its files in; nil selects the
	// host filesystem. The store identity marker and init lock always live
	// on the host filesystem.
	FS vfs.FS
}

const (
	// StoreIdentity is the application-level store format marker; only a
	// root carrying this exact identity opens.
	StoreIdentity = "badtower.station-mailbox.store.v1"
	// storeIdentityFile records StoreIdentity inside the store root.
	storeIdentityFile = "IDENTITY"
	// storeInitLockFile serializes first-time initialization. Init
	// artifacts live inside the root itself so a mounted data root needs
	// no writable parent and an interrupted initialization leaves only
	// reclaimable files on the target filesystem.
	storeInitLockFile = ".init-lock"
	// storeInitTmpPrefix names the unrenamed marker temp file.
	storeInitTmpPrefix = "." + storeIdentityFile + ".tmp-"
)

// OpenStore opens or creates the durable mailbox store rooted at path. The
// application-level identity is validated before Pebble touches the
// directory: a fresh or still-empty root gains the marker, a marked root
// opens, and any other non-empty directory — a retired Station root or an
// unrecognized layout — is refused unmodified.
func OpenStore(path string, opts Options) (*Store, error) {
	if err := ensureStoreRoot(path); err != nil {
		return nil, err
	}
	fatal := &fatalState{done: make(chan struct{})}
	db, err := openPebble(path, opts, fatal)
	if err != nil {
		return nil, fmt.Errorf("open mailbox store: %w", err)
	}
	capacity := opts.CapacityBytes
	if capacity <= 0 {
		capacity = 1_000_000_000
	}
	now := opts.Now
	if now == nil {
		now = func() int64 { return time.Now().Unix() }
	}
	return &Store{
		db:            db,
		capacityBytes: uint64(capacity),
		now:           now,
		fatal:         fatal,
		metas:         make(map[string]*meta),
	}, nil
}

// errStoreFatal unwinds a Pebble Fatalf call back to the Store boundary.
var errStoreFatal = errors.New("mailbox store: fatal storage fault")

// fatalState latches the first fatal fault Pebble reports. Pebble declares
// commit-pipeline and manifest failures fatal because the database may be
// left unrecoverable; the station latches the fault and answers the
// faulting call and every later one with a retryable storage error until a
// supervised restart reopens the store, instead of letting Pebble's
// default logger take the process down mid-request.
type fatalState struct {
	done chan struct{} // closed when the first fault is latched
	mu   sync.Mutex
	err  error
	// wedged marks a fault that arrived as a panic inside Pebble's commit
	// pipeline: the panic unwinds while the pipeline mutex is held, so
	// DB.Close would deadlock on it and Close must skip the engine.
	wedged bool
}

func (f *fatalState) set(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err == nil {
		f.err = err
		close(f.done)
	}
}

// setPanic latches a fault that arrived as a direct panic rather than the
// Fatalf sentinel — WAL rotation and record-write failures panic inside
// the commit pipeline without ever reaching the logger.
func (f *fatalState) setPanic(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err == nil {
		f.err = err
		f.wedged = true
		close(f.done)
	}
}

func (f *fatalState) get() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

// wedgedCommit reports whether the latched fault stranded Pebble's commit
// pipeline lock, making DB.Close unsafe to call.
func (f *fatalState) wedgedCommit() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.wedged
}

// storeLogger forwards Pebble's routine diagnostics to the standard log,
// like the default logger, but reroutes Fatalf: the fault is latched on
// the store and the calling goroutine is unwound to the Store boundary,
// which converts it into a retryable storage error. A Fatalf raised on one
// of Pebble's own background goroutines still ends the process through the
// panic, keeping the supervised-restart contract upstream intends for
// faults that are unrecoverable by definition.
type storeLogger struct {
	fatal *fatalState
}

func (storeLogger) Infof(format string, args ...interface{}) {
	_ = log.Output(2, fmt.Sprintf(format, args...))
}

func (storeLogger) Errorf(format string, args ...interface{}) {
	_ = log.Output(2, fmt.Sprintf(format, args...))
}

func (l storeLogger) Fatalf(format string, args ...interface{}) {
	l.fatal.set(fmt.Errorf(format, args...))
	panic(errStoreFatal)
}

// storeFS wraps the store filesystem so WAL rotation faults reach the
// latched fault instead of Pebble v2.1.5's direct panic paths: a failure
// closing the rotated-out WAL or creating its replacement panics inside
// rotateWAL while DB.mu is dropped, unwinding the commit pipeline's
// deferred unlock into an unrecoverable runtime throw. A replacement WAL
// that cannot be created is answered with a dead handle, so the fault
// arrives at the commit pipeline as an ordinary WAL write error that the
// sentinel already converts into the latch. A rotated-out WAL that fails
// to close is latched and reported clean: every committed record on it
// was already synced at commit time, so the close verdict is advisory.
// Write and sync faults are latched before they can reach those rotation
// panic paths. They are suppressed only inside the file pipeline; the owning
// commit checks the latch before it can acknowledge durability.
type storeFS struct {
	vfs.FS
	fatal        *fatalState
	openComplete atomic.Bool
}

// isStoreWAL reports whether name is a write-ahead log. WALs are the only
// files Pebble names *.log; the info log is named LOG and manifests and
// tables carry different names.
func isStoreWAL(name string) bool {
	return strings.HasSuffix(name, ".log")
}

func (fs *storeFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	f, err := fs.FS.Create(name, category)
	if err != nil {
		if isStoreWAL(name) {
			if !fs.openComplete.Load() {
				return nil, err
			}
			return &walDeadFile{err: err}, nil
		}
		return nil, err
	}
	return fs.wrap(name, f), nil
}

func (fs *storeFS) ReuseForWrite(oldname, newname string, category vfs.DiskWriteCategory) (vfs.File, error) {
	f, err := fs.FS.ReuseForWrite(oldname, newname, category)
	if err != nil {
		if isStoreWAL(newname) {
			if !fs.openComplete.Load() {
				return nil, err
			}
			return &walDeadFile{err: err}, nil
		}
		return nil, err
	}
	return fs.wrap(newname, f), nil
}

func (fs *storeFS) wrap(name string, f vfs.File) vfs.File {
	if isStoreWAL(name) {
		return &walFile{File: f, fatal: fs.fatal}
	}
	return f
}

// OpenDir wraps the WAL directory handle whose sync publishes a replacement
// log. During open the error must reach pebble.Open so startup never listens
// without its first WAL. Once the store is open, returning that error from
// rotation panics inside Pebble with the database mutex dropped; latch it and
// let the owning commit report the latched durability failure instead.
func (fs *storeFS) OpenDir(name string) (vfs.File, error) {
	f, err := fs.FS.OpenDir(name)
	if err != nil {
		return nil, err
	}
	return &walDirFile{File: f, fs: fs}, nil
}

type walDirFile struct {
	vfs.File
	fs *storeFS
}

func (f *walDirFile) Sync() error {
	err := f.File.Sync()
	if err != nil {
		f.fs.fatal.set(fmt.Errorf("pebble wal dir sync: %w", err))
		if f.fs.openComplete.Load() {
			return nil
		}
	}
	return err
}

// walFile latches a failed Close on a rotated-out WAL and reports it clean:
// Pebble panics on that error inside rotateWAL where no recover can reach
// it, and the file's committed records were already synced at commit time.
type walFile struct {
	vfs.File
	fatal *fatalState
}

// faultNil latches a WAL durability or write fault and suppresses it inside
// the file pipeline. Suppression is only safe because the latch turns the
// owning commit and every later store operation into a transient failure: no
// durability acknowledgement is ever delivered after one of these faults.
// Returning the original error from the final trailer flush/sync would instead
// reach Pebble's rotation panic while the database mutex is unlocked.
func (f *walFile) faultNil(op string, err error) error {
	if err != nil {
		f.fatal.set(fmt.Errorf("pebble wal %s: %w", op, err))
		return nil
	}
	return nil
}

func (f *walFile) Write(p []byte) (int, error) {
	n, err := f.File.Write(p)
	if err == nil && n == len(p) {
		return n, nil
	}
	if err == nil {
		err = io.ErrShortWrite
	}
	f.fatal.set(fmt.Errorf("pebble wal write: %w", err))
	return len(p), nil
}

func (f *walFile) WriteAt(p []byte, off int64) (int, error) {
	n, err := f.File.WriteAt(p, off)
	if err == nil && n == len(p) {
		return n, nil
	}
	if err == nil {
		err = io.ErrShortWrite
	}
	f.fatal.set(fmt.Errorf("pebble wal write: %w", err))
	return len(p), nil
}

func (f *walFile) Preallocate(offset, length int64) error {
	return f.faultNil("preallocate", f.File.Preallocate(offset, length))
}

func (f *walFile) Sync() error {
	return f.faultNil("sync", f.File.Sync())
}

func (f *walFile) SyncData() error {
	return f.faultNil("sync", f.File.SyncData())
}

func (f *walFile) SyncTo(offset int64) (bool, error) {
	fullSync, err := f.File.SyncTo(offset)
	if err != nil {
		f.fatal.set(fmt.Errorf("pebble wal sync: %w", err))
		return fullSync, nil
	}
	return fullSync, nil
}

func (f *walFile) Close() error {
	if err := f.File.Close(); err != nil {
		f.fatal.set(fmt.Errorf("pebble wal close: %w", err))
	}
	return nil
}

// walDeadFile stands in for a WAL that could not be created or recycled:
// every operation fails with the creation error so the fault reaches the
// commit pipeline as an ordinary WAL write error. Stat reports an empty
// file so Pebble's recycled-size probe does not turn the stand-in back
// into a rotation panic.
type walDeadFile struct {
	err error
}

func (f *walDeadFile) Close() error                       { return nil }
func (f *walDeadFile) Read([]byte) (int, error)           { return 0, f.err }
func (f *walDeadFile) ReadAt([]byte, int64) (int, error)  { return 0, f.err }
func (f *walDeadFile) Write([]byte) (int, error)          { return 0, f.err }
func (f *walDeadFile) WriteAt([]byte, int64) (int, error) { return 0, f.err }
func (f *walDeadFile) Preallocate(int64, int64) error     { return f.err }
func (f *walDeadFile) Sync() error                        { return f.err }
func (f *walDeadFile) SyncData() error                    { return f.err }
func (f *walDeadFile) SyncTo(int64) (bool, error)         { return false, f.err }
func (f *walDeadFile) Prefetch(int64, int64) error        { return f.err }
func (f *walDeadFile) Fd() uintptr                        { return vfs.InvalidFd }

func (f *walDeadFile) Stat() (vfs.FileInfo, error) {
	return walDeadFileInfo{}, nil
}

// walDeadFileInfo is the zero-size Stat answer for a WAL stand-in.
type walDeadFileInfo struct{}

func (walDeadFileInfo) Name() string           { return "" }
func (walDeadFileInfo) Size() int64            { return 0 }
func (walDeadFileInfo) Mode() os.FileMode      { return 0 }
func (walDeadFileInfo) ModTime() time.Time     { return time.Time{} }
func (walDeadFileInfo) IsDir() bool            { return false }
func (walDeadFileInfo) Sys() interface{}       { return nil }
func (walDeadFileInfo) DeviceID() vfs.DeviceID { return vfs.DeviceID{} }

// openPebble opens the database and converts a fatal fault raised during
// open — a manifest replay or rotation failure — into an ordinary error.
func openPebble(path string, opts Options, fatal *fatalState) (db *pebble.DB, err error) {
	defer func() {
		if r := recover(); r != nil {
			if r != errStoreFatal {
				panic(r)
			}
			db, err = nil, fatal.get()
		}
	}()
	fs := opts.FS
	if fs == nil {
		fs = vfs.Default
	}
	walFS := &storeFS{FS: fs, fatal: fatal}
	db, err = pebble.Open(path, &pebble.Options{
		FS:     walFS,
		Logger: storeLogger{fatal: fatal},
	})
	if err == nil {
		walFS.openComplete.Store(true)
	}
	return db, err
}

// fatalErr reports the latched fatal fault: once Pebble declares the
// database unrecoverable, every operation fails transiently until a
// supervised restart reopens the store.
func (s *Store) fatalErr() error {
	if err := s.fatal.get(); err != nil {
		return fmt.Errorf("mailbox store unavailable: %w", err)
	}
	return nil
}

// commitSync commits the batch with sync durability. A commit-pipeline
// fault is fatal to Pebble; the fault is latched and converted into an
// ordinary error so the caller reports a retryable failure instead of the
// process exiting before the answer is sent. The latch also covers the
// failures Pebble panics on directly — closing the old WAL or creating
// its replacement during rotation, and record writes — which never reach
// the Fatalf sentinel but are fatal to the database all the same.
func (s *Store) commitSync(batch *pebble.Batch) (err error) {
	defer func() {
		if r := recover(); r != nil {
			_ = batch.Close()
			if r != errStoreFatal {
				s.fatal.setPanic(fmt.Errorf("pebble commit: %v", r))
			}
			err = s.fatalErr()
		}
	}()
	err = batch.Commit(pebble.Sync)
	if err != nil {
		return err
	}
	// A WAL write/sync fault suppressed to keep rotation recoverable still
	// invalidates durability. The latch must own the response even when the
	// pipeline itself completed without observing the original file error.
	if fatalErr := s.fatalErr(); fatalErr != nil {
		return fatalErr
	}
	return nil
}

// ensureStoreRoot enforces the store identity contract before pebble.Open:
// a matching marker admits the root, an absent or empty root is initialized
// with the marker, and a non-empty root without a matching marker is a
// retired or unrecognized layout that is rejected without modification.
// Initialization is serialized on a lock file inside the root and the
// marker is published atomically, so a racing or interrupted startup can
// never leave a partial marker that strands the root.
func ensureStoreRoot(path string) error {
	// The read-only pre-check only refuses provably foreign roots before
	// any write touches them; it never admits on its own.
	if _, err := inspectStoreRoot(path); err != nil {
		return err
	}
	if err := os.MkdirAll(path, 0o755); err != nil {
		return fmt.Errorf("open mailbox store: %w", err)
	}
	release, err := filelock.Lock(filepath.Join(path, storeInitLockFile))
	if err != nil {
		return fmt.Errorf("open mailbox store: %w", err)
	}
	defer release()
	// The authoritative inspection runs under the lock, which coordinates
	// the marker and directory checks with initialization itself: an
	// initializer mid-publish holds the lock until the marker and its
	// directory sync have landed, and Pebble files only ever appear after
	// the marker. A markerless root holding foreign files under the lock
	// is therefore genuinely foreign — never a snapshot of a concurrent
	// startup mid-Pebble-open — and an admitted marker is always past its
	// directory sync.
	ready, err := inspectStoreRoot(path)
	if err != nil {
		return err
	}
	if ready {
		return nil
	}
	return publishStoreIdentity(path)
}

// inspectStoreRoot reports whether the root carries the store identity. A
// mismarked marker or a root holding anything besides initialization
// artifacts is refused unmodified — a retired Station root or an
// unrecognized layout is never written to. A root that is missing, empty,
// or holds only init artifacts (a lock or an unrenamed temp marker left by
// a racing or interrupted initializer) is reported uninitialized.
func inspectStoreRoot(path string) (ready bool, err error) {
	marked, err := storeRootMarked(path)
	if err != nil {
		return false, err
	}
	if marked {
		return true, nil
	}
	entries, err := os.ReadDir(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("open mailbox store: %w", err)
	}
	for _, entry := range entries {
		if !initArtifact(entry.Name()) {
			// An initializer publishes the marker before its Pebble files
			// appear, so a foreign-looking listing may already be stale:
			// the marker is authoritative and is read once more before
			// the root is refused.
			marked, err := storeRootMarked(path)
			if err != nil {
				return false, err
			}
			if marked {
				return true, nil
			}
			return false, fmt.Errorf("open mailbox store: %q is not a %s root", path, StoreIdentity)
		}
	}
	return false, nil
}

// storeRootMarked reports whether the root's marker carries the exact
// store identity. A marker with different content is a foreign verdict;
// an absent marker is not.
func storeRootMarked(path string) (bool, error) {
	content, err := os.ReadFile(filepath.Join(path, storeIdentityFile))
	if err == nil {
		if string(content) == StoreIdentity+"\n" {
			return true, nil
		}
		return false, fmt.Errorf("open mailbox store: %q is not a %s root", path, StoreIdentity)
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, fmt.Errorf("open mailbox store: %w", err)
}

// initArtifact reports whether a root entry is a file initialization may
// legitimately leave behind: the marker itself, the init lock, or an
// unrenamed temp marker.
func initArtifact(name string) bool {
	return name == storeIdentityFile || name == storeInitLockFile ||
		strings.HasPrefix(name, storeInitTmpPrefix)
}

// publishStoreIdentity writes the complete marker inside the root, fsyncs
// it, and renames it into place — a rename is atomic, so a crash either
// leaves no marker or the full marker, never a truncated one. The root
// directory is then synced so the marker entry survives the crash too;
// any durability failure is propagated, and the next startup either finds
// the published marker or re-runs initialization cleanly.
func publishStoreIdentity(path string) error {
	// A crashed initializer can only leave temp markers behind; reclaim
	// them so interrupted attempts never wedge the root.
	if leftovers, err := filepath.Glob(filepath.Join(path, storeInitTmpPrefix+"*")); err == nil {
		for _, leftover := range leftovers {
			_ = os.Remove(leftover)
		}
	}
	tmp, err := os.CreateTemp(path, storeInitTmpPrefix)
	if err != nil {
		return fmt.Errorf("open mailbox store: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.WriteString(StoreIdentity + "\n"); err != nil {
		tmp.Close()
		return fmt.Errorf("open mailbox store: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("open mailbox store: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("open mailbox store: %w", err)
	}
	if err := os.Rename(tmpName, filepath.Join(path, storeIdentityFile)); err != nil {
		return fmt.Errorf("open mailbox store: %w", err)
	}
	dir, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open mailbox store: %w", err)
	}
	if err := dir.Sync(); err != nil {
		dir.Close()
		return fmt.Errorf("open mailbox store: %w", err)
	}
	if err := dir.Close(); err != nil {
		return fmt.Errorf("open mailbox store: %w", err)
	}
	return nil
}

// Fault reports fatal storage-fault latching: the channel closes once
// Pebble declares the database unrecoverable. A composing process can
// select on it to stop serving and let a supervisor restart onto a
// reopened store instead of idling on a dead engine.
func (s *Store) Fault() <-chan struct{} {
	return s.fatal.done
}

// Close flushes and closes the store. A fault that panicked inside
// Pebble's commit pipeline left its commit mutex held, so DB.Close would
// deadlock on it; the fault is reported and reclamation is left to the
// supervised restart.
func (s *Store) Close() error {
	if s.fatal.wedgedCommit() {
		return s.fatalErr()
	}
	err := s.db.Close()
	if ferr := s.fatalErr(); ferr != nil {
		return ferr
	}
	return err
}

// CapacityBytes reports the configured per-mailbox storage ceiling.
func (s *Store) CapacityBytes() uint64 {
	return s.capacityBytes
}

func metaKey(id [MailboxIDBytes]byte) []byte {
	key := make([]byte, 0, 18)
	key = append(key, 'm')
	key = append(key, id[:]...)
	key = append(key, 'm')
	return key
}

func packetPrefix(id [MailboxIDBytes]byte) []byte {
	prefix := make([]byte, 0, 18)
	prefix = append(prefix, 'm')
	prefix = append(prefix, id[:]...)
	prefix = append(prefix, 'p')
	return prefix
}

func packetKey(id [MailboxIDBytes]byte, seq uint64) []byte {
	key := packetPrefix(id)
	var suffix [8]byte
	binary.BigEndian.PutUint64(suffix[:], seq)
	return append(key, suffix[:]...)
}

func encodeMeta(m *meta) []byte {
	value := make([]byte, metaRowBytes)
	if m.revoked {
		value[0] = flagRevoked
	}
	if m.subject != nil {
		copy(value[1:1+SubjectBytes], m.subject)
	}
	binary.BigEndian.PutUint64(value[1+SubjectBytes:1+SubjectBytes+8], m.nextSeq)
	binary.BigEndian.PutUint64(value[1+SubjectBytes+8:], m.storedKB)
	return value
}

func decodeMeta(value []byte) (*meta, error) {
	if len(value) != metaRowBytes {
		return nil, fmt.Errorf("mailbox meta row is %d bytes", len(value))
	}
	m := &meta{
		revoked:  value[0]&flagRevoked != 0,
		nextSeq:  binary.BigEndian.Uint64(value[1+SubjectBytes : 1+SubjectBytes+8]),
		storedKB: binary.BigEndian.Uint64(value[1+SubjectBytes+8:]),
	}
	subject := value[1 : 1+SubjectBytes]
	if !m.revoked {
		m.subject = append([]byte(nil), subject...)
		m.bound = true
	}
	if m.nextSeq == 0 {
		m.nextSeq = 1
	}
	return m, nil
}

func (s *Store) loadMeta(id [MailboxIDBytes]byte) (*meta, error) {
	m, err := s.findMeta(id)
	if m == nil && err == nil {
		m = &meta{nextSeq: 1}
		s.metas[string(id[:])] = m
	}
	return m, err
}

func (s *Store) findMeta(id [MailboxIDBytes]byte) (*meta, error) {
	cacheKey := string(id[:])
	if m, ok := s.metas[cacheKey]; ok {
		return m, nil
	}
	value, closer, err := s.db.Get(metaKey(id))
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	defer closer.Close()
	m, err := decodeMeta(value)
	if err != nil {
		return nil, err
	}
	s.metas[cacheKey] = m
	return m, nil
}

func (s *Store) writeMeta(batch *pebble.Batch, id [MailboxIDBytes]byte, m *meta) error {
	return batch.Set(metaKey(id), encodeMeta(m), nil)
}

// Bound reports whether the mailbox holds a bound subject.
func (s *Store) Bound(id [MailboxIDBytes]byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fatalErr() != nil {
		return false
	}
	m, err := s.loadMeta(id)
	return err == nil && m.bound && !m.revoked
}

// Reserve binds the mailbox to one opaque subject. The first successful call
// stores the identifier; a different identifier thereafter is refused.
// notAfter bounds only the first binding; a bound mailbox ignores it.
func (s *Store) Reserve(id [MailboxIDBytes]byte, subject [SubjectBytes]byte, notAfter int64) (ReserveResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fatalErr(); err != nil {
		return ReserveBound, err
	}
	m, err := s.loadMeta(id)
	if err != nil {
		return ReserveBound, err
	}
	if m.revoked {
		return ReserveRevoked, nil
	}
	if m.subject == nil {
		if s.now() >= notAfter {
			return ReserveBindWindowClosed, nil
		}
		batch := s.db.NewBatch()
		m.subject = append([]byte(nil), subject[:]...)
		m.bound = true
		m.nextSeq = 1
		if err := s.writeMeta(batch, id, m); err != nil {
			batch.Close()
			return ReserveBound, err
		}
		if err := s.commitSync(batch); err != nil {
			return ReserveBound, err
		}
		return ReserveBound, nil
	}
	if subtle.ConstantTimeCompare(m.subject, subject[:]) != 1 {
		return ReserveSubjectMismatch, nil
	}
	return ReserveBound, nil
}

// Submit stores one packet in the target mailbox. The handle rides opaquely.
// A projected capacity overflow refuses the insert transiently; already stored
// packets are never touched. An unbound or revoked mailbox rejects the packet.
func (s *Store) Submit(id [MailboxIDBytes]byte, handle [HandleBytes]byte, packet []byte) (SubmitResult, error) {
	return s.submit(nil, id, handle, packet)
}

// SubmitFrom additionally rejects a revoked authenticated sender mailbox. An absent
// sender record remains the contract-allowed unbound sender case.
func (s *Store) SubmitFrom(sender [MailboxIDBytes]byte, id [MailboxIDBytes]byte, handle [HandleBytes]byte, packet []byte) (SubmitResult, error) {
	return s.submit(&sender, id, handle, packet)
}

func (s *Store) submit(sender *[MailboxIDBytes]byte, id [MailboxIDBytes]byte, handle [HandleBytes]byte, packet []byte) (SubmitResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fatalErr(); err != nil {
		return SubmitResult{Outcome: SubmitTransient, Reason: SubmitReasonInternalUnavailable}, err
	}
	m, err := s.findMeta(id)
	if err != nil {
		return SubmitResult{Outcome: SubmitTransient, Reason: SubmitReasonInternalUnavailable}, err
	}
	if m == nil || !m.bound || m.revoked {
		return SubmitResult{Outcome: SubmitRejected, Reason: SubmitReasonTargetUnavailable}, nil
	}
	if sender != nil {
		senderMeta, err := s.findMeta(*sender)
		if err != nil {
			return SubmitResult{Outcome: SubmitTransient, Reason: SubmitReasonInternalUnavailable}, err
		}
		if senderMeta != nil && senderMeta.revoked {
			return SubmitResult{Outcome: SubmitRejected, Reason: SubmitReasonTargetUnavailable}, nil
		}
	}
	rowBytes := uint64(8 + HandleBytes + len(packet))
	if m.storedKB+rowBytes > s.capacityBytes {
		return SubmitResult{Outcome: SubmitTransient, Reason: SubmitReasonMailboxFull}, nil
	}
	value := make([]byte, HandleBytes+len(packet))
	copy(value, handle[:])
	copy(value[HandleBytes:], packet)
	batch := s.db.NewBatch()
	if err := batch.Set(packetKey(id, m.nextSeq), value, nil); err != nil {
		batch.Close()
		return SubmitResult{Outcome: SubmitTransient, Reason: SubmitReasonInternalUnavailable}, err
	}
	m.nextSeq++
	m.storedKB += rowBytes
	if err := s.writeMeta(batch, id, m); err != nil {
		batch.Close()
		return SubmitResult{Outcome: SubmitTransient, Reason: SubmitReasonInternalUnavailable}, err
	}
	if err := s.commitSync(batch); err != nil {
		return SubmitResult{Outcome: SubmitTransient, Reason: SubmitReasonInternalUnavailable}, err
	}
	return SubmitResult{Outcome: SubmitAccepted}, nil
}

// Claim returns the oldest-first unsettled packets not in exclude, up to
// limit. bound is false while the mailbox is unbound or revoked.
func (s *Store) Claim(id [MailboxIDBytes]byte, exclude []uint64, limit int) (packets []Packet, bound bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fatalErr(); err != nil {
		return nil, false, err
	}
	m, err := s.loadMeta(id)
	if err != nil {
		return nil, false, err
	}
	if !m.bound || m.revoked {
		return nil, false, nil
	}
	if limit <= 0 {
		return nil, true, nil
	}
	excluded := make(map[uint64]struct{}, len(exclude))
	for _, seq := range exclude {
		excluded[seq] = struct{}{}
	}
	prefix := packetPrefix(id)
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: prefixUpperBound(prefix),
	})
	if err != nil {
		return nil, true, err
	}
	defer iter.Close()
	for ok := iter.First(); ok && len(packets) < limit; ok = iter.Next() {
		key := iter.Key()
		if len(key) != len(prefix)+8 {
			continue
		}
		seq := binary.BigEndian.Uint64(key[len(prefix):])
		if _, skip := excluded[seq]; skip {
			continue
		}
		value := iter.Value()
		if len(value) < HandleBytes {
			continue
		}
		var handle [HandleBytes]byte
		copy(handle[:], value[:HandleBytes])
		packets = append(packets, Packet{
			Sequence: seq,
			Handle:   handle,
			Body:     append([]byte(nil), value[HandleBytes:]...),
		})
	}
	return packets, true, iter.Error()
}

// Settle deletes stored packets by sequence; unknown sequences settle
// vacuously. It returns false while the mailbox is unbound or revoked.
func (s *Store) Settle(id [MailboxIDBytes]byte, sequences []uint64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fatalErr(); err != nil {
		return false, err
	}
	m, err := s.loadMeta(id)
	if err != nil {
		return false, err
	}
	if !m.bound || m.revoked {
		return false, nil
	}
	batch := s.db.NewBatch()
	seen := make(map[uint64]struct{}, len(sequences))
	storedKB := m.storedKB
	for _, seq := range sequences {
		if _, duplicate := seen[seq]; duplicate {
			continue
		}
		seen[seq] = struct{}{}
		key := packetKey(id, seq)
		value, closer, err := s.db.Get(key)
		if err != nil {
			if errors.Is(err, pebble.ErrNotFound) {
				continue
			}
			batch.Close()
			return false, err
		}
		rowBytes := uint64(8 + len(value))
		closer.Close()
		if err := batch.Delete(key, nil); err != nil {
			batch.Close()
			return false, err
		}
		if storedKB >= rowBytes {
			storedKB -= rowBytes
		} else {
			storedKB = 0
		}
	}
	pending := *m
	pending.storedKB = storedKB
	if err := s.writeMeta(batch, id, &pending); err != nil {
		batch.Close()
		return false, err
	}
	if err := s.commitSync(batch); err != nil {
		batch.Close()
		return false, err
	}
	m.storedKB = storedKB
	return true, nil
}

// Revoke destroys the mailbox and refuses it forever. It is idempotent: a
// never-bound mailbox gains the tombstone too.
func (s *Store) Revoke(id [MailboxIDBytes]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fatalErr(); err != nil {
		return err
	}
	prefix := packetPrefix(id)
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: prefixUpperBound(prefix),
	})
	if err != nil {
		return err
	}
	batch := s.db.NewBatch()
	for ok := iter.First(); ok; ok = iter.Next() {
		if err := batch.Delete(iter.Key(), nil); err != nil {
			iter.Close()
			batch.Close()
			return err
		}
	}
	if err := iter.Close(); err != nil {
		batch.Close()
		return err
	}
	m, err := s.loadMeta(id)
	if err != nil {
		batch.Close()
		return err
	}
	m.subject = nil
	m.bound = false
	m.revoked = true
	m.nextSeq = 1
	m.storedKB = 0
	if err := s.writeMeta(batch, id, m); err != nil {
		batch.Close()
		return err
	}
	return s.commitSync(batch)
}

// CapacityInfo reports the configured capacity and the measured stored bytes
// of one mailbox. bound is false while the mailbox is unbound or revoked.
func (s *Store) CapacityInfo(id [MailboxIDBytes]byte) (capacityBytes, databaseBytes uint64, bound bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fatalErr(); err != nil {
		return 0, 0, false, err
	}
	m, err := s.loadMeta(id)
	if err != nil {
		return 0, 0, false, err
	}
	if !m.bound || m.revoked {
		return s.capacityBytes, 0, false, nil
	}
	return s.capacityBytes, metaOverheadBytes + m.storedKB, true, nil
}

// prefixUpperBound returns the smallest key strictly above every key with the
// given prefix.
func prefixUpperBound(prefix []byte) []byte {
	upper := append([]byte(nil), prefix...)
	for i := len(upper) - 1; i >= 0; i-- {
		if upper[i] != 0xff {
			upper[i]++
			return upper[:i+1]
		}
	}
	return append(upper, 0x00)
}
