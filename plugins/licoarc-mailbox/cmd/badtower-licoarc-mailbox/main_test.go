package main

import (
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

// Unsupported station endpoints are rejected before the plugin listener
// opens: only absolute http(s) URLs, plus an optional unix socket path for
// a unix-mode station listener.
func TestStationHTTPClientValidation(t *testing.T) {
	for _, endpoint := range []string{
		"unix:///tmp/badtower.sock", // scheme is not http(s)
		"localhost:7443",            // no scheme or host
		"ftp://station",             // unsupported scheme
		"https://",                  // no host
	} {
		if _, err := stationHTTPClient(endpoint, ""); err == nil {
			t.Fatalf("endpoint %q accepted", endpoint)
		}
	}
	for _, endpoint := range []string{"http://127.0.0.1:7443", "https://station.example"} {
		if _, err := stationHTTPClient(endpoint, ""); err != nil {
			t.Fatalf("endpoint %q rejected: %v", endpoint, err)
		}
	}

	// --station-socket requires a real socket path.
	missing := filepath.Join(t.TempDir(), "missing.sock")
	if _, err := stationHTTPClient("http://localhost", missing); err == nil {
		t.Fatal("missing socket path accepted")
	}
	regular := filepath.Join(t.TempDir(), "regular-file")
	if err := os.WriteFile(regular, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := stationHTTPClient("http://localhost", regular); err == nil {
		t.Fatal("regular file accepted as socket")
	}
	socketPath := filepath.Join(os.TempDir(), "bt-plugin-test.sock")
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	defer os.Remove(socketPath)
	client, err := stationHTTPClient("http://localhost", socketPath)
	if err != nil {
		t.Fatalf("unix socket endpoint rejected: %v", err)
	}
	if client.Transport.(*http.Transport).DialContext == nil {
		t.Fatal("unix socket did not wire a unix dialer")
	}
}
