package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"

	"github.com/LicoLand/BadTower/internal/mailbox"
	"github.com/LicoLand/BadTower/internal/stationconfig"
	extension "github.com/LicoLand/BadTower/pkg/extension/v1"
)

func fixture(t *testing.T, mutate func(string) string) string {
	t.Helper()
	dir := t.TempDir()
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 1)
	}
	keyPath := filepath.Join(dir, "station.key")
	if err := os.WriteFile(keyPath, []byte(hex.EncodeToString(key)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	content := `{
  "schema":"badtower.station.config.v1",
  "dataRoot":"` + filepath.Join(dir, "mailboxes") + `",
  "stationKeyFile":"` + keyPath + `",
  "transport":{"mode":"unix","socketPath":"` + filepath.Join(dir, "badtower.sock") + `"}
}`
	if mutate != nil {
		content = mutate(content)
	}
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// waitUnixListener blocks until the unix socket accepts a connection or
// serve returns. The socket file appears at bind before the listener
// accepts, so a refused dial — not the file's existence — is the
// readiness probe.
func waitUnixListener(t *testing.T, done <-chan error, socketPath string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case err := <-done:
			t.Fatalf("serve returned early: %v", err)
		default:
		}
		conn, err := net.DialTimeout("unix", socketPath, 250*time.Millisecond)
		if err == nil {
			conn.Close()
			return
		}
		notReady := errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, os.ErrNotExist)
		if !notReady || time.Now().After(deadline) {
			t.Fatalf("listener never opened: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestMainRequiresConfigFlag(t *testing.T) {
	t.Parallel()
	if err := run(nil); err == nil {
		t.Fatal("expected missing --config error")
	}
}

func TestMainCheckConfigAcceptsFixture(t *testing.T) {
	t.Parallel()
	if err := CheckConfig(fixture(t, nil)); err != nil {
		t.Fatalf("CheckConfig: %v", err)
	}
}

func TestMainCheckConfigRejectsStrictViolations(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		mutate func(string) string
	}{
		{"wrong schema", func(c string) string {
			return strings.Replace(c, `"badtower.station.config.v1"`, `"badtower.station.config.v2"`, 1)
		}},
		{"unknown key", func(c string) string {
			return strings.Replace(c, `"schema"`, `"unknown":true,"schema"`, 1)
		}},
		{"duplicate key", func(c string) string {
			return strings.Replace(c,
				`"schema":"badtower.station.config.v1"`,
				`"schema":"badtower.station.config.v1","schema":"badtower.station.config.v1"`, 1)
		}},
		{"missing key file", func(c string) string {
			return strings.Replace(c, `"stationKeyFile"`, `"stationKeyFile2"`, 1)
		}},
		{"unix with listen", func(c string) string {
			return strings.Replace(c, `"socketPath"`, `"listen":"127.0.0.1:9","socketPath"`, 1)
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if err := CheckConfig(fixture(t, testCase.mutate)); err == nil {
				t.Fatal("expected rejection")
			}
		})
	}
}

// TestMainServesMailboxContract runs the node on a unix socket and drives the
// native surface through the extension client.
func TestMainServesMailboxContract(t *testing.T) {
	dir := t.TempDir()
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 1)
	}
	keyPath := filepath.Join(dir, "station.key")
	if err := os.WriteFile(keyPath, []byte(hex.EncodeToString(key)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	socketPath := filepath.Join(os.TempDir(), "bt-"+hex.EncodeToString(key[:8])+".sock")
	content := `{
  "schema":"badtower.station.config.v1",
  "dataRoot":"` + filepath.Join(dir, "mailboxes") + `",
  "stationKeyFile":"` + keyPath + `",
  "transport":{"mode":"unix","socketPath":"` + socketPath + `"}
}`
	configPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(configPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	signalCtx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- serve(configPath, signalCtx) }()
	waitUnixListener(t, done, socketPath)

	httpClient := &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
		},
	}}
	mailboxID := make([]byte, 16)
	for i := range mailboxID {
		mailboxID[i] = byte(0x10 + i)
	}
	notAfter := time.Now().Unix() + 3600
	var deadlineRaw [8]byte
	binaryWriteUint64(deadlineRaw[:], uint64(notAfter))
	token := mintCredential(t, key, mailboxID, deadlineRaw[:])
	client := extension.NewClient("http://unix", token, httpClient)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	version, err := client.Version(ctx)
	if err != nil || version.Major != 1 {
		t.Fatalf("version=%+v err=%v", version, err)
	}
	var subject [extension.SubjectBytes]byte
	for i := range subject {
		subject[i] = 0x42
	}
	if err := client.Reserve(ctx, subject); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	var handle [extension.HandleBytes]byte
	copy(handle[:16], mailboxID)
	result, err := client.Submit(ctx, handle, []byte("opaque-packet"))
	if err != nil || result.Outcome != extension.SubmitAccepted {
		t.Fatalf("submit=%+v err=%v", result, err)
	}
	packets, err := client.Claim(ctx, nil, 4)
	if err != nil || len(packets) != 1 || string(packets[0].Body) != "opaque-packet" {
		t.Fatalf("claim=%+v err=%v", packets, err)
	}
	if err := client.Settle(ctx, []uint64{packets[0].Sequence}); err != nil {
		t.Fatalf("settle: %v", err)
	}
	if _, _, err := client.Capacity(ctx); err != nil {
		t.Fatalf("capacity: %v", err)
	}

	stop()
	if err := <-done; err != nil {
		t.Fatalf("serve: %v", err)
	}
}

// If the first WAL cannot be created, startup must fail before the listener
// exists; otherwise health probes would answer on a station whose first
// mutation cannot be durable.
func TestMainInitialWALCreationFailureStopsBeforeListener(t *testing.T) {
	configPath := fixture(t, nil)
	fs := errorfs.Wrap(vfs.Default, errorfs.InjectorFunc(func(op errorfs.Op) error {
		if op.Kind == errorfs.OpCreate && strings.HasSuffix(op.Path, ".log") {
			return errorfs.ErrInjected
		}
		return nil
	}))
	prev := openMailboxStore
	openMailboxStore = func(path string, opts mailbox.Options) (*mailbox.Store, error) {
		opts.FS = fs
		return mailbox.OpenStore(path, opts)
	}
	defer func() { openMailboxStore = prev }()

	if err := serve(configPath, context.Background()); err == nil {
		t.Fatal("serve succeeded despite initial WAL creation failure")
	}
	socketPath := filepath.Join(filepath.Dir(configPath), "badtower.sock")
	if _, err := os.Stat(socketPath); !os.IsNotExist(err) {
		t.Fatalf("listener socket exists after failed startup: %v", err)
	}
}

// A latched fatal storage fault stops the station: the in-flight request
// finishes with its retryable answer, the process exits non-zero, and an
// exit-based supervisor restarts onto a reopened store — the documented
// restart trigger — instead of healthz staying green on a dead engine.
func TestMainExitsOnLatchedStorageFault(t *testing.T) {
	dir := t.TempDir()
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 1)
	}
	keyPath := filepath.Join(dir, "station.key")
	if err := os.WriteFile(keyPath, []byte(hex.EncodeToString(key)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	socketPath := shortSockPath(t)
	content := `{
  "schema":"badtower.station.config.v1",
  "dataRoot":"` + filepath.Join(dir, "mailboxes") + `",
  "stationKeyFile":"` + keyPath + `",
  "transport":{"mode":"unix","socketPath":"` + socketPath + `"}
}`
	configPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(configPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	var faults atomic.Bool
	fs := errorfs.Wrap(vfs.Default, errorfs.InjectorFunc(func(op errorfs.Op) error {
		if faults.Load() && op.Kind.ReadOrWrite() == errorfs.OpIsWrite &&
			strings.HasSuffix(op.Path, ".log") {
			return errorfs.ErrInjected
		}
		return nil
	}))
	prev := openMailboxStore
	openMailboxStore = func(path string, opts mailbox.Options) (*mailbox.Store, error) {
		opts.FS = fs
		return mailbox.OpenStore(path, opts)
	}

	signalCtx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan error, 1)
	serveDone := make(chan struct{})
	go func() { done <- serve(configPath, signalCtx); close(serveDone) }()
	defer func() {
		stop()
		<-serveDone
		openMailboxStore = prev
	}()

	waitUnixListener(t, done, socketPath)

	httpClient := &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
		},
	}}
	mailboxID := make([]byte, 16)
	for i := range mailboxID {
		mailboxID[i] = byte(0x10 + i)
	}
	var deadlineRaw [8]byte
	binaryWriteUint64(deadlineRaw[:], uint64(time.Now().Unix()+3600))
	client := extension.NewClient("http://unix", mintCredential(t, key, mailboxID, deadlineRaw[:]), httpClient)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var subject [extension.SubjectBytes]byte
	if err := client.Reserve(ctx, subject); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	var handle [extension.HandleBytes]byte
	copy(handle[:16], mailboxID)
	faults.Store(true)
	result, err := client.Submit(ctx, handle, []byte("opaque-packet"))
	faults.Store(false)
	if err != nil || result.Outcome != extension.SubmitTransient {
		t.Fatalf("storage fault surfaced as %+v %v, want transient", result, err)
	}

	// The latched fault stops the process for a supervised restart instead
	// of leaving the station running on a dead store.
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("serve exited cleanly on a latched storage fault")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("station kept serving on a latched storage fault")
	}
}

func unixTransport(socketPath string) stationconfig.TransportConfig {
	return stationconfig.TransportConfig{Mode: "unix", SocketPath: socketPath}
}

// shortSockPath keeps test socket paths under the platform unix-address
// length limit, which per-test tempdir paths exceed on some hosts.
func shortSockPath(t *testing.T) string {
	t.Helper()
	var suffix [6]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(os.TempDir(), "bt-"+hex.EncodeToString(suffix[:])+".sock")
	t.Cleanup(func() { os.Remove(path) })
	return path
}

// A configured socket path that is a regular file is refused, never
// unlinked.
func TestUnixListenerRefusesRegularFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "not-a-socket")
	if err := os.WriteFile(path, []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := openListener(unixTransport(path)); err == nil {
		t.Fatal("non-socket path accepted")
	}
	if content, err := os.ReadFile(path); err != nil || string(content) != "data" {
		t.Fatal("regular file destroyed")
	}
}

// A socket that still accepts connections belongs to a live listener and is
// refused rather than unlinked from under it.
func TestUnixListenerRefusesLiveSocket(t *testing.T) {
	path := shortSockPath(t)
	live, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	if _, err := openListener(unixTransport(path)); err == nil {
		t.Fatal("live socket accepted")
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal("live socket was unlinked")
	}
	conn.Close()
}

// A socket that refuses connections is verified stale and replaced.
func TestUnixListenerRemovesStaleSocket(t *testing.T) {
	path := shortSockPath(t)
	stale, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	stale.(*net.UnixListener).SetUnlinkOnClose(false)
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}
	listener, err := openListener(unixTransport(path))
	if err != nil {
		t.Fatalf("stale socket not cleared: %v", err)
	}
	listener.Close()
}

// Two startups racing one stale socket path: cleanup and bind are
// serialized per path, so the loser observes the winner's live listener
// and refuses instead of unlinking it from under a bound socket.
func TestUnixListenerConcurrentStartupKeepsWinner(t *testing.T) {
	path := shortSockPath(t)
	stale, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	stale.(*net.UnixListener).SetUnlinkOnClose(false)
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}
	listeners := make(chan net.Listener, 2)
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			listener, err := openListener(unixTransport(path))
			if err != nil {
				errs <- err
				return
			}
			listeners <- listener
		}()
	}
	var winner net.Listener
	var loser error
	for i := 0; i < 2; i++ {
		select {
		case l := <-listeners:
			winner = l
		case err := <-errs:
			loser = err
		}
	}
	if winner == nil {
		t.Fatalf("no startup bound the socket: %v", loser)
	}
	defer winner.Close()
	if loser == nil || !strings.Contains(loser.Error(), "live socket") {
		t.Fatalf("loser did not observe the live listener: %v", loser)
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal("winning listener unreachable")
	}
	conn.Close()
}

func binaryWriteUint64(dst []byte, value uint64) {
	for i := 7; i >= 0; i-- {
		dst[i] = byte(value)
		value >>= 8
	}
}

func mintCredential(t *testing.T, key, mailboxID, notAfterRaw []byte) string {
	t.Helper()
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("btm1"))
	mac.Write(mailboxID)
	mac.Write(notAfterRaw)
	raw := append(append(append([]byte(nil), mailboxID...), notAfterRaw...), mac.Sum(nil)...)
	return "btm1." + base64.RawURLEncoding.EncodeToString(raw)
}
