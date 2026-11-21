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
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"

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
