package mailbox

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"
)

func testID(fill byte) [MailboxIDBytes]byte {
	var id [MailboxIDBytes]byte
	for i := range id {
		id[i] = fill
	}
	return id
}

func testHandle(id [MailboxIDBytes]byte, tag byte) [HandleBytes]byte {
	var handle [HandleBytes]byte
	copy(handle[:MailboxIDBytes], id[:])
	for i := MailboxIDBytes; i < HandleBytes; i++ {
		handle[i] = tag
	}
	return handle
}

// Initial WAL creation is a startup prerequisite, not a rotation fault: the
// error must leave pebble.Open instead of being replaced by a dead stand-in,
// so a composing station never opens its listener without the first WAL.
func TestInitialWALCreationFailureRejectsOpen(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mailboxes")
	fs := errorfs.Wrap(vfs.NewMem(), errorfs.InjectorFunc(func(op errorfs.Op) error {
		if op.Kind == errorfs.OpCreate && strings.HasSuffix(op.Path, ".log") {
			return errorfs.ErrInjected
		}
		return nil
	}))
	store, err := OpenStore(root, Options{FS: fs})
	if err == nil {
		if store != nil {
			_ = store.Close()
		}
		t.Fatal("open succeeded despite initial WAL creation failure")
	}
	if !errors.Is(err, errorfs.ErrInjected) {
		t.Fatalf("open error %v does not carry the injected WAL failure", err)
	}
}

// A replacement WAL is not published until its directory sync lands. During
// rotation that error must latch storage and make the owning mutation
// transient rather than panic while Pebble has dropped its database mutex.
func TestStoreWALRotationDirSyncFaultLatchesTransient(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mailboxes")
	var faults atomic.Bool
	fs := errorfs.Wrap(vfs.NewMem(), errorfs.InjectorFunc(func(op errorfs.Op) error {
		if faults.Load() && (op.Kind == errorfs.OpFileSync || op.Kind == errorfs.OpFileSyncData) &&
			!strings.HasSuffix(op.Path, ".log") {
			return errorfs.ErrInjected
		}
		return nil
	}))
	store, err := OpenStore(root, Options{FS: fs})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	id := testID(0x5b)
	var subject [SubjectBytes]byte
	if result, err := store.Reserve(id, subject, 1<<62); err != nil || result != ReserveBound {
		t.Fatalf("reserve: %v %v", result, err)
	}
	payload := make([]byte, MaxPacketBytes)
	faults.Store(true)
	var result SubmitResult
	for i := 0; i < 24 && result.Outcome != SubmitTransient; i++ {
		result, err = store.Submit(id, testHandle(id, byte(i+1)), payload)
		if err != nil && result.Outcome != SubmitTransient {
			t.Fatalf("submit errored before transient outcome: %+v %v", result, err)
		}
	}
	if result.Outcome != SubmitTransient {
		t.Fatalf("rotation directory sync fault never surfaced: %+v", result)
	}
	select {
	case <-store.Fault():
	default:
		t.Fatal("rotation directory sync fault was not latched")
	}
}

// WAL write and sync failures are durability faults, but returning them from
// the final rotation flush panics inside Pebble before a response can be
// written. The file wrapper therefore suppresses the pipeline error only after
// latching it; commitSync checks the latch before acknowledging the mutation.
func TestWALFileWriteAndSyncFaultsLatchWithoutPipelineError(t *testing.T) {
	fs := errorfs.Wrap(vfs.NewMem(), errorfs.InjectorFunc(func(op errorfs.Op) error {
		if strings.HasSuffix(op.Path, ".log") &&
			(op.Kind == errorfs.OpFileWrite || op.Kind == errorfs.OpFileSyncData) {
			return errorfs.ErrInjected
		}
		return nil
	}))
	fatal := &fatalState{done: make(chan struct{})}
	storeFS := &storeFS{FS: fs, fatal: fatal}
	storeFS.openComplete.Store(true)
	file, err := storeFS.Create("000002.log", "pebble-wal")
	if err != nil {
		t.Fatal(err)
	}
	if n, err := file.Write([]byte{1, 2, 3}); err != nil || n != 3 {
		t.Fatalf("write surfaced pipeline error: n=%d err=%v", n, err)
	}
	select {
	case <-fatal.done:
	default:
		t.Fatal("write fault was not latched")
	}
	if err := file.Sync(); err != nil {
		t.Fatalf("sync surfaced pipeline error: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close surfaced pipeline error: %v", err)
	}
}

// Received data is held until settlement: packets survive a store reopen,
// replay on every claim, and carry no expiry of their own.
func TestStoreRetainsPacketsAcrossReopenUntilSettle(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mailboxes")
	receiver := testID(0xaa)
	var subject [SubjectBytes]byte
	for i := range subject {
		subject[i] = 0x11
	}

	open := func(t *testing.T, now int64) *Store {
		t.Helper()
		store, err := OpenStore(root, Options{
			CapacityBytes: 1 << 20,
			Now:           func() int64 { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		return store
	}

	store := open(t, 1_000)
	if result, err := store.Reserve(receiver, subject, 2_000); err != nil || result != ReserveBound {
		t.Fatalf("reserve: %v %v", result, err)
	}
	handle := testHandle(receiver, 0x07)
	if result, err := store.Submit(receiver, handle, []byte{0xde, 0xad}); err != nil || result.Outcome != SubmitAccepted {
		t.Fatalf("submit: %+v %v", result, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Far past every old TTL horizon: nothing may have expired.
	store = open(t, 1_000_000_000)
	defer store.Close()
	packets, bound, err := store.Claim(receiver, nil, InFlightWindow)
	if err != nil || !bound {
		t.Fatalf("claim after reopen: bound=%v err=%v", bound, err)
	}
	if len(packets) != 1 || packets[0].Handle != handle || !bytes.Equal(packets[0].Body, []byte{0xde, 0xad}) {
		t.Fatalf("claim after reopen: %+v", packets)
	}

	settled, err := store.Settle(receiver, []uint64{packets[0].Sequence})
	if err != nil || !settled {
		t.Fatalf("settle: %v %v", settled, err)
	}
	packets, bound, err = store.Claim(receiver, nil, InFlightWindow)
	if err != nil || !bound {
		t.Fatalf("claim after settle: bound=%v err=%v", bound, err)
	}
	if len(packets) != 0 {
		t.Fatalf("settled packet still claimed: %+v", packets)
	}
}

// A revoked mailbox keeps refusing across a reopen.
func TestStoreRevocationTombstoneIsDurable(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mailboxes")
	target := testID(0xbb)
	var subject [SubjectBytes]byte

	store, err := OpenStore(root, Options{CapacityBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if result, err := store.Reserve(target, subject, 1<<62); err != nil || result != ReserveBound {
		t.Fatalf("reserve: %v %v", result, err)
	}
	if _, err := store.Submit(target, testHandle(target, 0x01), []byte{0xaa}); err != nil {
		t.Fatal(err)
	}
	if err := store.Revoke(target); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = OpenStore(root, Options{CapacityBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if result, err := store.Reserve(target, subject, 1<<62); err != nil || result != ReserveRevoked {
		t.Fatalf("reserve after reopen: %v %v", result, err)
	}
	if _, bound, err := store.Claim(target, nil, InFlightWindow); err != nil || bound {
		t.Fatalf("claim after reopen: bound=%v err=%v", bound, err)
	}
	if result, err := store.Submit(target, testHandle(target, 0x02), []byte{0xbb}); err != nil ||
		result.Outcome != SubmitRejected || result.Reason != SubmitReasonTargetUnavailable {
		t.Fatalf("submit after reopen: %+v %v", result, err)
	}
}

// A non-empty root without the store identity marker — a retired Station
// root or an unrecognized layout — is refused without modification; only a
// fresh or empty root gains the marker.
func TestOpenStoreRejectsRetiredRoot(t *testing.T) {
	root := t.TempDir()
	retired := filepath.Join(root, "badtower.db")
	if err := os.WriteFile(retired, []byte("retired-state"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStore(root, Options{}); err == nil {
		t.Fatal("retired root accepted")
	}
	if content, err := os.ReadFile(retired); err != nil || string(content) != "retired-state" {
		t.Fatal("rejected root was modified")
	}
	if _, err := os.Stat(filepath.Join(root, storeIdentityFile)); !os.IsNotExist(err) {
		t.Fatal("marker written into a rejected root")
	}
	if _, err := os.Stat(root + ".init-lock"); !os.IsNotExist(err) {
		t.Fatal("init lock file left beside a rejected root")
	}
	if _, err := os.Stat(filepath.Join(root, storeInitLockFile)); !os.IsNotExist(err) {
		t.Fatal("init lock file left inside a rejected root")
	}

	// A retired root whose database lives in a subdirectory fails the same
	// way: it is rejected rather than gaining an empty store alongside.
	subdir := filepath.Join(t.TempDir(), "retired-root")
	if err := os.MkdirAll(filepath.Join(subdir, "leases"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStore(subdir, Options{}); err == nil {
		t.Fatal("retired subdirectory root accepted")
	}
	if entries, err := os.ReadDir(subdir); err != nil || len(entries) != 1 {
		t.Fatalf("rejected subdirectory root modified: %v", entries)
	}

	// A marker with a different identity is refused as well.
	mismarked := t.TempDir()
	if err := os.WriteFile(filepath.Join(mismarked, storeIdentityFile),
		[]byte("badtower.station-store.v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStore(mismarked, Options{}); err == nil {
		t.Fatal("retired store identity accepted")
	}
}

// Concurrent initialization is serialized on a sibling lock file: every
// racer observes either an uninitialized or a fully published root, and the
// marker lands complete.
func TestEnsureStoreRootConcurrentInit(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mailboxes")
	const racers = 8
	var wg sync.WaitGroup
	errs := make(chan error, racers)
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- ensureStoreRoot(root)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent init: %v", err)
		}
	}
	content, err := os.ReadFile(filepath.Join(root, storeIdentityFile))
	if err != nil || string(content) != StoreIdentity+"\n" {
		t.Fatalf("marker after concurrent init: %q %v", content, err)
	}
}

// While an initializer's Pebble open creates database files behind the
// published marker, concurrent startups keep admitting the root: the
// marker — not the directory listing — is the identity verdict, and the
// authoritative check runs under the init lock so it can never observe a
// markerless root mid-Pebble-open and reject it as foreign.
func TestEnsureStoreRootOverlappingPebbleOpen(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mailboxes")
	pebbleFiles := []string{"OPTIONS", "CURRENT", "MANIFEST-000001", "000002.log", "LOCK"}
	const racers = 8
	var wg sync.WaitGroup
	errs := make(chan error, racers+1)
	// One racer plays the winner's Pebble open: after its own root check
	// publishes the marker, database files keep appearing while the other
	// startups inspect.
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := ensureStoreRoot(root); err != nil {
			errs <- err
			return
		}
		for _, name := range pebbleFiles {
			if err := os.WriteFile(filepath.Join(root, name), nil, 0o600); err != nil {
				errs <- err
				return
			}
		}
		errs <- nil
	}()
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- ensureStoreRoot(root)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("root rejected while Pebble opened: %v", err)
		}
	}

	// A markerless root holding only Pebble-looking files is still
	// foreign — the overlap only ever appears behind the marker — and is
	// refused without a single write.
	foreign := t.TempDir()
	for _, name := range pebbleFiles {
		if err := os.WriteFile(filepath.Join(foreign, name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := ensureStoreRoot(foreign); err == nil {
		t.Fatal("markerless root of database files accepted")
	}
	if _, err := os.Stat(filepath.Join(foreign, storeIdentityFile)); !os.IsNotExist(err) {
		t.Fatal("marker written into a rejected root")
	}
	if _, err := os.Stat(filepath.Join(foreign, storeInitLockFile)); !os.IsNotExist(err) {
		t.Fatal("init lock file left inside a rejected root")
	}
}

// An interrupted initializer leaves only artifacts inside the root — the
// init lock and an unrenamed temp marker — and the next startup reclaims
// them and publishes the identity instead of rejecting the root as
// foreign.
func TestEnsureStoreRootRecoversInterruptedInit(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, storeInitLockFile), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(root, storeInitTmpPrefix+"stale")
	if err := os.WriteFile(stale, []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := ensureStoreRoot(root); err != nil {
		t.Fatalf("interrupted init not recovered: %v", err)
	}
	content, err := os.ReadFile(filepath.Join(root, storeIdentityFile))
	if err != nil || string(content) != StoreIdentity+"\n" {
		t.Fatalf("marker after recovery: %q %v", content, err)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatal("stale temp marker not reclaimed")
	}
}

// Settle counts each deleted row once even when a sequence repeats, so the
// measured capacity keeps covering exactly the surviving packets.
func TestStoreSettleCountsEachRowOnce(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mailboxes")
	id := testID(0xcc)
	var subject [SubjectBytes]byte
	store, err := OpenStore(root, Options{CapacityBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if result, err := store.Reserve(id, subject, 1<<62); err != nil || result != ReserveBound {
		t.Fatalf("reserve: %v %v", result, err)
	}
	if result, err := store.Submit(id, testHandle(id, 0x01), []byte{0xaa, 0xaa}); err != nil ||
		result.Outcome != SubmitAccepted {
		t.Fatalf("submit: %+v %v", result, err)
	}
	if result, err := store.Submit(id, testHandle(id, 0x02), []byte{0xbb, 0xbb, 0xbb}); err != nil ||
		result.Outcome != SubmitAccepted {
		t.Fatalf("submit: %+v %v", result, err)
	}
	_, before, bound, err := store.CapacityInfo(id)
	if err != nil || !bound {
		t.Fatal("mailbox not bound")
	}

	settled, err := store.Settle(id, []uint64{1, 1, 1})
	if err != nil || !settled {
		t.Fatalf("settle: %v %v", settled, err)
	}
	packets, bound, err := store.Claim(id, nil, InFlightWindow)
	if err != nil || !bound || len(packets) != 1 || packets[0].Sequence != 2 {
		t.Fatalf("claim after settle: %+v bound=%v err=%v", packets, bound, err)
	}
	// Row 2 survives: measured bytes drop by exactly one stored row.
	_, after, bound, err := store.CapacityInfo(id)
	rowBytes := uint64(8 + HandleBytes + 2)
	if err != nil || !bound || after != before-rowBytes {
		t.Fatalf("capacity accounting: before=%d after=%d row=%d", before, after, rowBytes)
	}
}

func TestSubmitFromRejectsRevokedSenderAndAllowsUnboundSender(t *testing.T) {
	store, err := OpenStore(t.TempDir(), Options{CapacityBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var sender, target [MailboxIDBytes]byte
	target[0] = 2
	var subject [SubjectBytes]byte
	if _, err := store.Reserve(sender, subject, time.Now().Unix()+100); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Reserve(target, subject, time.Now().Unix()+100); err != nil {
		t.Fatal(err)
	}
	if err := store.Revoke(sender); err != nil {
		t.Fatal(err)
	}
	result, err := store.SubmitFrom(sender, target, testHandle(target, 1), []byte{1})
	if err != nil || result.Outcome != SubmitRejected {
		t.Fatalf("revoked sender result=%+v err=%v", result, err)
	}
	var unbound [MailboxIDBytes]byte
	unbound[0] = 9
	result, err = store.SubmitFrom(unbound, target, testHandle(target, 2), []byte{2})
	if err != nil || result.Outcome != SubmitAccepted {
		t.Fatalf("unbound sender result=%+v err=%v", result, err)
	}
	if _, ok := store.metas[string(unbound[:])]; ok {
		t.Fatal("unbound sender was retained in the metadata cache")
	}
}
