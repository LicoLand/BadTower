package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/LicoLand/BadTower/internal/filelock"
	"github.com/LicoLand/BadTower/internal/mailbox"
	"github.com/LicoLand/BadTower/internal/stationconfig"
)

const shutdownGrace = 10 * time.Second

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("BadTower stopped", "error", err)
		os.Exit(1)
	}
}

// openMailboxStore is the store opener serve() uses; tests substitute it
// to inject storage faults below the real HTTP surface.
var openMailboxStore = mailbox.OpenStore

func run(arguments []string) error {
	flagSet := flag.NewFlagSet("badtower", flag.ContinueOnError)
	configPath := flagSet.String("config", "", "strict badtower.station.config.v1 path")
	if err := flagSet.Parse(arguments); err != nil {
		return err
	}
	if *configPath == "" {
		return errors.New("--config is required")
	}
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return serve(*configPath, signalCtx)
}

func serve(configPath string, signalCtx context.Context) error {
	config, err := stationconfig.LoadConfig(configPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	stationKey, err := stationconfig.LoadStationKey(config.StationKeyFile)
	if err != nil {
		return err
	}
	store, err := openMailboxStore(config.DataRoot, mailbox.Options{CapacityBytes: config.MailboxCapacityBytes})
	if err != nil {
		return fmt.Errorf("open mailbox store: %w", err)
	}
	handler, err := mailbox.NewHandler(store, mailbox.HandlerOptions{
		StationKey:     stationKey,
		AllowPlaintext: config.Transport.Mode == "unix" || config.Transport.AllowPlaintext,
	})
	if err != nil {
		_ = store.Close()
		return err
	}

	listener, err := openListener(config.Transport)
	if err != nil {
		_ = store.Close()
		return err
	}
	if config.Transport.Mode == "tcp" && !config.Transport.AllowPlaintext {
		tlsConfig, err := loadTLSConfig(config.Transport.TLSCertificateFile, config.Transport.TLSPrivateKeyFile)
		if err != nil {
			_ = listener.Close()
			_ = store.Close()
			return err
		}
		listener = tls.NewListener(listener, tlsConfig)
	}

	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- server.Serve(listener)
	}()
	slog.Info("BadTower mailbox station started", "listen", listener.Addr().String())

	select {
	case <-signalCtx.Done():
	case err := <-errCh:
		_ = store.Close()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("serve: %w", err)
	case <-store.Fault():
		// A latched fatal storage fault runs the same bounded graceful
		// shutdown: the in-flight request finishes, then the process
		// exits non-zero so an exit-based supervisor restarts it onto a
		// reopened store instead of serving forever on a dead engine.
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	shutdownErr := server.Shutdown(shutdownCtx)
	if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) && shutdownErr == nil {
		shutdownErr = fmt.Errorf("serve: %w", err)
	}
	if err := store.Close(); err != nil && shutdownErr == nil {
		shutdownErr = fmt.Errorf("close mailbox store: %w", err)
	}
	return shutdownErr
}

func openListener(transport stationconfig.TransportConfig) (net.Listener, error) {
	if transport.Mode == "unix" {
		return openUnixListener(transport.SocketPath)
	}
	listener, err := net.Listen("tcp", transport.Listen)
	if err != nil {
		return nil, fmt.Errorf("open tcp listener: %w", err)
	}
	return listener, nil
}

// openUnixListener serializes stale-socket cleanup and bind on a sibling
// lock file: the probe, unlink and bind run under one lock per socket path
// so a racing startup can never unlink a listener another process just
// bound. The loser then observes a live socket and refuses instead.
func openUnixListener(path string) (net.Listener, error) {
	release, err := filelock.Lock(path + ".lock")
	if err != nil {
		return nil, fmt.Errorf("open unix listener: %w", err)
	}
	defer release()
	if err := removeStaleSocket(path); err != nil {
		return nil, err
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("open unix listener: %w", err)
	}
	return listener, nil
}

// removeStaleSocket clears the path for a unix bind without destroying
// unrelated state: a non-socket path and a socket that still accepts
// connections are refused, and only a socket verified stale — refusing
// connections — is removed.
func removeStaleSocket(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open unix listener: %w", err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("open unix listener: %q is not a socket", path)
	}
	conn, err := net.DialTimeout("unix", path, time.Second)
	if err == nil {
		conn.Close()
		return fmt.Errorf("open unix listener: %q is a live socket", path)
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return fmt.Errorf("open unix listener: cannot verify %q is stale: %w", path, err)
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("open unix listener: %w", err)
	}
	return nil
}

func loadTLSConfig(certificateFile, privateKeyFile string) (*tls.Config, error) {
	certificate, err := tls.LoadX509KeyPair(certificateFile, privateKeyFile)
	if err != nil {
		return nil, fmt.Errorf("load tls config: %w", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{certificate},
		MinVersion:   tls.VersionTLS12,
	}, nil
}

// CheckConfig validates configuration without opening the data root.
func CheckConfig(path string) error {
	_, err := stationconfig.LoadConfig(path)
	return err
}
