package mailbox

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"

	extension "github.com/LicoLand/BadTower/pkg/extension/v1"
)

func mintTestCredential(t *testing.T, key []byte, id [MailboxIDBytes]byte) string {
	t.Helper()
	var notAfter [8]byte
	binary.BigEndian.PutUint64(notAfter[:], uint64(time.Now().Unix()+3600))
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("btm1"))
	mac.Write(id[:])
	mac.Write(notAfter[:])
	raw := append(append(append([]byte(nil), id[:]...), notAfter[:]...), mac.Sum(nil)...)
	return "btm1." + base64.RawURLEncoding.EncodeToString(raw)
}

// A storage-path failure below the handler is a retryable 503 — never the
// stable 403 refusal a caller could cache as revocation — and after the
// store recovers an unsettled packet is redelivered. The fault is injected
// as a corrupt meta row so every store operation errors through the real
// HTTP surface and the real extension client.
func TestStorageFailureIsRetryableNotRefusal(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mailboxes")
	key := bytes.Repeat([]byte{9}, 32)
	store, err := OpenStore(root, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	handler, err := NewHandler(store, HandlerOptions{StationKey: key, AllowPlaintext: true})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()

	id := testID(0x5a)
	client := extension.NewClient(server.URL, mintTestCredential(t, key, id), nil)
	ctx := context.Background()
	var subject [extension.SubjectBytes]byte
	if err := client.Reserve(ctx, subject); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	var handle [extension.HandleBytes]byte
	copy(handle[:MailboxIDBytes], id[:])
	if result, err := client.Submit(ctx, handle, []byte{0xca, 0xfe}); err != nil ||
		result.Outcome != extension.SubmitAccepted {
		t.Fatalf("submit: %+v %v", result, err)
	}
	packets, err := client.Claim(ctx, nil, 4)
	if err != nil || len(packets) != 1 {
		t.Fatalf("claim: %+v %v", packets, err)
	}
	seq := packets[0].Sequence

	// Break the storage path: corrupt the meta row and drop the cached
	// copy so the next read hits the row again.
	store.mu.Lock()
	good, closer, err := store.db.Get(metaKey(id))
	if err != nil {
		store.mu.Unlock()
		t.Fatal(err)
	}
	goodRow := append([]byte(nil), good...)
	closer.Close()
	if err := store.db.Set(metaKey(id), []byte{0xde}, pebble.Sync); err != nil {
		store.mu.Unlock()
		t.Fatal(err)
	}
	delete(store.metas, string(id[:]))
	store.mu.Unlock()

	for name, call := range map[string]func() error{
		"reserve":  func() error { return client.Reserve(ctx, subject) },
		"claim":    func() error { _, err := client.Claim(ctx, nil, 4); return err },
		"settle":   func() error { return client.Settle(ctx, []uint64{seq}) },
		"capacity": func() error { _, _, err := client.Capacity(ctx); return err },
	} {
		err := call()
		if errors.Is(err, extension.ErrRefused) {
			t.Fatalf("%s: transient storage fault surfaced as refusal", name)
		}
		if !errors.Is(err, extension.ErrUnavailable) {
			t.Fatalf("%s: transient storage fault surfaced as %v, want retryable", name, err)
		}
	}

	// Repair the row and drop the corrupt cache entry: storage recovers.
	store.mu.Lock()
	if err := store.db.Set(metaKey(id), goodRow, pebble.Sync); err != nil {
		store.mu.Unlock()
		t.Fatal(err)
	}
	delete(store.metas, string(id[:]))
	store.mu.Unlock()

	packets, err = client.Claim(ctx, nil, 4)
	if err != nil || len(packets) != 1 || packets[0].Sequence != seq ||
		!bytes.Equal(packets[0].Body, []byte{0xca, 0xfe}) {
		t.Fatalf("redelivery after recovery: %+v %v", packets, err)
	}
	if err := client.Settle(ctx, []uint64{seq}); err != nil {
		t.Fatalf("settle after recovery: %v", err)
	}
}

// A write-side fault inside Pebble's commit pipeline is fatal upstream —
// the default logger exits the process before the handler can answer. The
// store latches the fault instead, so the faulting request and every later
// one surface as a retryable 503 until a supervised restart reopens the
// store; the client's retry then lands and unsettled packets are
// redelivered. The fault is injected on WAL writes through an errorfs so
// the failure runs through the real commit path.
func TestStorageWriteFaultIsRetryableAcrossRestart(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mailboxes")
	key := bytes.Repeat([]byte{9}, 32)
	id := testID(0x5a)

	var faults atomic.Bool
	fs := errorfs.Wrap(vfs.NewMem(), errorfs.InjectorFunc(func(op errorfs.Op) error {
		if faults.Load() && op.Kind.ReadOrWrite() == errorfs.OpIsWrite &&
			strings.HasSuffix(op.Path, ".log") {
			return errorfs.ErrInjected
		}
		return nil
	}))

	open := func(t *testing.T) (*Store, *httptest.Server, *extension.Client) {
		t.Helper()
		store, err := OpenStore(root, Options{FS: fs})
		if err != nil {
			t.Fatal(err)
		}
		handler, err := NewHandler(store, HandlerOptions{StationKey: key, AllowPlaintext: true})
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(handler)
		return store, server, extension.NewClient(server.URL, mintTestCredential(t, key, id), nil)
	}

	store, server, client := open(t)

	ctx := context.Background()
	var subject [extension.SubjectBytes]byte
	if err := client.Reserve(ctx, subject); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	handle := testHandle(id, 0x07)
	if result, err := client.Submit(ctx, handle, []byte{0xca, 0xfe}); err != nil ||
		result.Outcome != extension.SubmitAccepted {
		t.Fatalf("submit: %+v %v", result, err)
	}

	// Inject a WAL write fault: the commit pipeline declares the failure
	// fatal. The process stays up and answers the retryable transient
	// outcome, and the latch keeps reporting storage unavailability as 503
	// on every later route until restart.
	faults.Store(true)
	if result, err := client.Submit(ctx, handle, []byte{0x0b, 0xad}); err != nil ||
		result.Outcome != extension.SubmitTransient {
		t.Fatalf("write fault surfaced as %+v %v, want transient", result, err)
	}
	if _, err := client.Claim(ctx, nil, 4); !errors.Is(err, extension.ErrUnavailable) {
		t.Fatalf("latched fault surfaced as %v, want retryable", err)
	}

	// A supervised restart reopens the store; the client's retry lands and
	// the unsettled pre-fault packet is redelivered.
	faults.Store(false)
	_ = store.Close()
	server.Close()

	store, server, client = open(t)
	defer server.Close()
	defer store.Close()
	if result, err := client.Submit(ctx, handle, []byte{0x0b, 0xad}); err != nil ||
		result.Outcome != extension.SubmitAccepted {
		t.Fatalf("retry after restart: %+v %v", result, err)
	}
	packets, err := client.Claim(ctx, nil, 4)
	if err != nil || len(packets) != 2 {
		t.Fatalf("claim after restart: %+v %v", packets, err)
	}
}

// A WAL rotation failure inside the commit pipeline is equally fatal
// upstream but reaches the store as a direct panic — closing the old log
// or creating its replacement never touches the Fatalf sentinel — and it
// unwinds while Pebble's commit mutex is still held. The store latches it
// identically: the rotation commit and every later call answer the
// retryable transient outcome through the real HTTP surface, Close does
// not deadlock on the stranded lock, and a supervised restart onto the
// durable image redelivers the pre-fault packets. The fault is injected
// on WAL file creation so it can only fire mid-rotation.
func TestStorageWALRotationFaultIsRetryableAcrossRestart(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mailboxes")
	key := bytes.Repeat([]byte{9}, 32)
	id := testID(0x5a)

	var faults atomic.Bool
	mem := vfs.NewCrashableMem()
	fs := errorfs.Wrap(mem, errorfs.InjectorFunc(func(op errorfs.Op) error {
		if faults.Load() && op.Kind == errorfs.OpCreate &&
			strings.HasSuffix(op.Path, ".log") {
			return errorfs.ErrInjected
		}
		return nil
	}))

	store, err := OpenStore(root, Options{FS: fs})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := NewHandler(store, HandlerOptions{StationKey: key, AllowPlaintext: true})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	client := extension.NewClient(server.URL, mintTestCredential(t, key, id), nil)

	ctx := context.Background()
	var subject [extension.SubjectBytes]byte
	if err := client.Reserve(ctx, subject); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	handle := testHandle(id, 0x07)

	// Fill the memtable arena so a later commit forces the memtable — and
	// therefore WAL — rotation inside the pipeline, then arm the fault.
	payload := make([]byte, MaxPacketBytes)
	accepted := 0
	var result extension.SubmitResult
	faults.Store(true)
	for i := 0; i < 24 && result.Outcome != extension.SubmitTransient; i++ {
		if result, err = client.Submit(ctx, handle, payload); err != nil {
			t.Fatalf("submit: %v", err)
		}
		if result.Outcome == extension.SubmitAccepted {
			accepted++
		}
	}
	if result.Outcome != extension.SubmitTransient {
		t.Fatalf("rotation fault never surfaced: %+v", result)
	}
	if _, err := client.Claim(ctx, nil, 4); !errors.Is(err, extension.ErrUnavailable) {
		t.Fatalf("latched fault surfaced as %v, want retryable", err)
	}
	faults.Store(false)
	server.Close()
	// The panicked commit stranded the pipeline mutex: Close reports the
	// latched fault without touching the engine, so it returns instead of
	// deadlocking.
	if err := store.Close(); err == nil {
		t.Fatal("close did not report the latched fault")
	}

	// A supervised restart reopens the durable post-crash image; the
	// packets committed before the fault are redelivered.
	store, err = OpenStore(root, Options{FS: mem.CrashClone(vfs.CrashCloneCfg{})})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	handler, err = NewHandler(store, HandlerOptions{StationKey: key, AllowPlaintext: true})
	if err != nil {
		t.Fatal(err)
	}
	server = httptest.NewServer(handler)
	defer server.Close()
	client = extension.NewClient(server.URL, mintTestCredential(t, key, id), nil)
	var packets []extension.Packet
	for len(packets) < accepted {
		got, err := client.Claim(ctx, nil, extension.InFlightWindow)
		if err != nil {
			t.Fatalf("claim after restart: %v", err)
		}
		if len(got) == 0 {
			break
		}
		packets = append(packets, got...)
	}
	if len(packets) != accepted {
		t.Fatalf("claimed %d packets after restart, want %d", len(packets), accepted)
	}
}
