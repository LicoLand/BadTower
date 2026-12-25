// badtower-cordinary-mailbox is the cordinary.mailbox.v1 external plugin: a
// WebSocket listener bridging the closed deterministic-CBOR frame grammar to
// the BadTower mailbox native contract.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	cordinarymailbox "github.com/LicoLand/BadTower/plugins/cordinary-mailbox"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	endpoint := flag.String("station-endpoint", "", "BadTower native contract http(s) base URL (required; must match the station's configured listener)")
	keyFile := flag.String("station-key-file", "", "mode-0600 station key file (64 lowercase hex)")
	socketPath := flag.String("station-socket", "", "unix socket path of a unix-mode station listener (endpoint becomes scheme://unix)")
	listen := flag.String("listen", "127.0.0.1:9461", "WebSocket listen address")
	flag.Parse()
	if *endpoint == "" {
		return errors.New("--station-endpoint is required")
	}
	if *keyFile == "" {
		return errors.New("--station-key-file is required")
	}
	httpClient, err := stationHTTPClient(*endpoint, *socketPath)
	if err != nil {
		return err
	}
	stationKey, err := readKeyFile(*keyFile)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return cordinarymailbox.NewServer(*endpoint, stationKey, httpClient).ServeWebSocket(ctx, listener)
}

// stationHTTPClient validates the endpoint form and builds the transport
// before the plugin listener opens: only absolute http(s) URLs are
// admitted, a query or fragment would swallow the appended native route,
// and --station-socket dials a unix-mode station listener that speaks
// cleartext HTTP only. TCP endpoints keep the default transport so proxy
// deployments still reach the station.
func stationHTTPClient(endpoint, socketPath string) (*http.Client, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("--station-endpoint %q is not an absolute URL", endpoint)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("--station-endpoint scheme %q is not http or https", parsed.Scheme)
	}
	// The extension client appends "/v1/native/..." to the endpoint string
	// verbatim, so a query or fragment delimiter — even an empty one,
	// which url.Parse records only as ForceQuery or drops outright —
	// would swallow the route. The delimiters are rejected in the raw
	// endpoint.
	if strings.ContainsAny(endpoint, "?#") {
		return nil, fmt.Errorf("--station-endpoint %q must not carry a query or fragment", endpoint)
	}
	if socketPath == "" {
		return &http.Client{Transport: http.DefaultTransport}, nil
	}
	if parsed.Scheme != "http" {
		return nil, fmt.Errorf("--station-socket serves cleartext HTTP; --station-endpoint scheme %q cannot reach it", parsed.Scheme)
	}
	info, err := os.Stat(socketPath)
	if err != nil {
		return nil, fmt.Errorf("--station-socket: %w", err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return nil, fmt.Errorf("--station-socket %q is not a socket", socketPath)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil // a unix station never routes through a proxy
	transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext(ctx, "unix", socketPath)
	}
	return &http.Client{Transport: transport}, nil
}
