//go:build linux || darwin

package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDialTrustedUnixChecksActualPeer(t *testing.T) {
	dir, err := os.MkdirTemp("", "bt-peer-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "s")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	conn, err := dialTrustedUnix(context.Background(), path, os.Geteuid())
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	conn, err = dialTrustedUnix(context.Background(), path, os.Geteuid()^1)
	if conn != nil {
		conn.Close()
		t.Fatal("untrusted peer connection returned to the caller")
	}
	if err == nil || !strings.Contains(err.Error(), "not owned by the client account") {
		t.Fatalf("unexpected peer verification error: %v", err)
	}
}
