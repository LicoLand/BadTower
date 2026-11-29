// Package stationconfig owns the strict badtower.station.config.v1 process
// configuration for one mailbox-contract Station node: the durable store
// root, the station key that mints and verifies btm1/btr1 material, the
// per-mailbox storage ceiling, and the single data-plane listener.
package stationconfig

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/LicoLand/BadTower/internal/strictjson"
)

const (
	ConfigSchema               = "badtower.station.config.v1"
	DefaultDataRoot            = "data/mailbox-v1"
	DefaultTCPListen           = "127.0.0.1:7443"
	DefaultMailboxCapacityByte = 1_000_000_000
	maxConfigBytes             = 1 << 20
)

// Config is the strict badtower.station.config.v1 process configuration.
type Config struct {
	Schema   string `json:"schema"`
	DataRoot string `json:"dataRoot"`
	// StationKeyFile names a file holding the 32-byte station key as 64
	// lowercase hex digits. The key mints btm1 credentials and btr1
	// revocation bodies and never appears in the document itself.
	StationKeyFile string `json:"stationKeyFile"`
	// MailboxCapacityBytes is the per-mailbox storage ceiling; absent means
	// the contract default of 1 GiB.
	MailboxCapacityBytes int64           `json:"mailboxCapacityBytes,omitempty"`
	Transport            TransportConfig `json:"transport"`
}

// TransportConfig selects the data-plane listener.
type TransportConfig struct {
	Mode               string `json:"mode"`
	Listen             string `json:"listen,omitempty"`
	SocketPath         string `json:"socketPath,omitempty"`
	TLSCertificateFile string `json:"tlsCertificateFile,omitempty"`
	TLSPrivateKeyFile  string `json:"tlsPrivateKeyFile,omitempty"`
	// AllowPlaintext permits a cleartext TCP listener (local or
	// proxy-terminated deployments). A unix socket is always cleartext and
	// needs no flag.
	AllowPlaintext bool `json:"allowPlaintext,omitempty"`
}

// LoadConfig reads and validates one strict configuration file.
func LoadConfig(path string) (Config, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}
	if len(content) > maxConfigBytes {
		return Config{}, errors.New("config exceeds size limit")
	}
	var config Config
	if err := strictjson.Decode(content, &config); err != nil {
		return Config{}, fmt.Errorf("decode config: %w", err)
	}
	return ValidateConfig(config)
}

// ValidateConfig validates one parsed configuration object.
func ValidateConfig(config Config) (Config, error) {
	if config.Schema != ConfigSchema {
		return Config{}, fmt.Errorf("schema must be %q", ConfigSchema)
	}
	if strings.TrimSpace(config.DataRoot) == "" {
		config.DataRoot = DefaultDataRoot
	}
	config.DataRoot = filepath.Clean(config.DataRoot)
	if strings.TrimSpace(config.StationKeyFile) == "" {
		return Config{}, errors.New("stationKeyFile is required")
	}
	if config.MailboxCapacityBytes < 0 {
		return Config{}, errors.New("mailboxCapacityBytes must be positive")
	}
	if config.MailboxCapacityBytes == 0 {
		config.MailboxCapacityBytes = DefaultMailboxCapacityByte
	}

	switch config.Transport.Mode {
	case "tcp":
		if strings.TrimSpace(config.Transport.SocketPath) != "" {
			return Config{}, errors.New("tcp transport must not set socketPath")
		}
		if strings.TrimSpace(config.Transport.Listen) == "" {
			config.Transport.Listen = DefaultTCPListen
		}
		if err := validateListen(config.Transport.Listen); err != nil {
			return Config{}, err
		}
		cert := strings.TrimSpace(config.Transport.TLSCertificateFile) != ""
		key := strings.TrimSpace(config.Transport.TLSPrivateKeyFile) != ""
		switch {
		case cert != key:
			return Config{}, errors.New("tcp transport requires both tls certificate and key files")
		case cert && config.Transport.AllowPlaintext:
			return Config{}, errors.New("tls material and allowPlaintext are mutually exclusive")
		case !cert && !config.Transport.AllowPlaintext:
			return Config{}, errors.New("tcp transport requires tls material or explicit allowPlaintext")
		}
	case "unix":
		if strings.TrimSpace(config.Transport.SocketPath) == "" {
			return Config{}, errors.New("unix transport requires socketPath")
		}
		if strings.TrimSpace(config.Transport.Listen) != "" ||
			config.Transport.TLSCertificateFile != "" || config.Transport.TLSPrivateKeyFile != "" ||
			config.Transport.AllowPlaintext {
			return Config{}, errors.New("unix transport carries no listen, tls or plaintext fields")
		}
	default:
		return Config{}, errors.New("transport.mode must be tcp or unix")
	}
	return config, nil
}

func validateListen(listen string) error {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", listen, err)
	}
	if host == "" {
		return fmt.Errorf("invalid listen address %q: empty host", listen)
	}
	portNumber, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return fmt.Errorf("invalid listen port %q", port)
	}
	if portNumber == 0 {
		return nil // test fixtures may request an ephemeral port
	}
	return nil
}

// LoadStationKey reads the 32-byte station key stored as 64 lowercase hex
// digits (one optional trailing newline).
func LoadStationKey(path string) ([]byte, error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, fmt.Errorf("read station key: %w", err)
	}
	file := os.NewFile(uintptr(fd), path)
	if file == nil {
		syscall.Close(fd)
		return nil, errors.New("station key file could not be opened")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("read station key: %w", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("station key file must be a regular mode-0600 file")
	}
	content, err := io.ReadAll(file)
	if err != nil {
		return nil, fmt.Errorf("read station key: %w", err)
	}
	text := strings.TrimSpace(string(content))
	if len(text) != 64 {
		return nil, errors.New("station key file must hold 64 hex digits")
	}
	key := make([]byte, 32)
	for i := 0; i < 32; i++ {
		high, ok1 := hexNibble(text[i*2])
		low, ok2 := hexNibble(text[i*2+1])
		if !ok1 || !ok2 {
			return nil, errors.New("station key file must hold lowercase hex")
		}
		key[i] = high<<4 | low
	}
	return key, nil
}

func hexNibble(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	}
	return 0, false
}
