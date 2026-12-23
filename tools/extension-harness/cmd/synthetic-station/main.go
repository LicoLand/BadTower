package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/LicoLand/BadTower/internal/mailbox"
)

// synthetic-station is an in-process mailbox-contract harness: it opens a
// temporary store under a random station key and serves the native surface
// in cleartext on an explicit loopback listener. The key and address print
// to stdout so a harness driver can mint credentials and connect.
func main() {
	listen := flag.String("listen", "127.0.0.1:0", "loopback test listener")
	flag.Parse()
	host, _, err := net.SplitHostPort(*listen)
	if err != nil || net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback() {
		_, _ = fmt.Fprintln(os.Stderr, "SYNTHETIC_STATION_CONFIG_INVALID")
		os.Exit(1)
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "SYNTHETIC_STATION_KEY_FAILED")
		os.Exit(1)
	}
	dataRoot, err := os.MkdirTemp("", "badtower-synthetic-*")
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "SYNTHETIC_STATION_STORE_FAILED")
		os.Exit(1)
	}
	defer os.RemoveAll(dataRoot)
	store, err := mailbox.OpenStore(dataRoot, mailbox.Options{})
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "SYNTHETIC_STATION_STORE_FAILED")
		os.Exit(1)
	}
	handler, err := mailbox.NewHandler(store, mailbox.HandlerOptions{StationKey: key, AllowPlaintext: true})
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "SYNTHETIC_STATION_STORE_FAILED")
		os.Exit(1)
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "SYNTHETIC_STATION_LISTEN_FAILED")
		os.Exit(1)
	}
	server := &http.Server{Handler: handler}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() { <-ctx.Done(); _ = server.Close() }()
	_, _ = fmt.Fprintf(os.Stdout, "SYNTHETIC_STATION_KEY=%s\n", hex.EncodeToString(key))
	_, _ = fmt.Fprintf(os.Stdout, "SYNTHETIC_STATION_LISTEN=%s\n", listener.Addr().String())
	if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
		_, _ = fmt.Fprintln(os.Stderr, "SYNTHETIC_STATION_SERVE_FAILED")
		os.Exit(1)
	}
}
