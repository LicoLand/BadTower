package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/LicoLand/BadTower/internal/stationconfig"
	extension "github.com/LicoLand/BadTower/pkg/extension/v1"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(arguments []string) error {
	if len(arguments) == 0 {
		return errors.New("usage: badtowerctl <check-config|station-key|credential|revocation|native|revoke> ...")
	}
	switch arguments[0] {
	case "check-config":
		return runCheckConfig(arguments[1:])
	case "station-key":
		return runStationKey(arguments[1:])
	case "credential":
		return runCredential(arguments[1:])
	case "revocation":
		return runRevocation(arguments[1:])
	case "native":
		return runNative(arguments[1:])
	case "revoke":
		return runRevoke(arguments[1:])
	default:
		return fmt.Errorf("unknown command %q", arguments[0])
	}
}

func runCheckConfig(arguments []string) error {
	flagSet := flag.NewFlagSet("check-config", flag.ContinueOnError)
	configPath := flagSet.String("config", "", "configuration path")
	if err := flagSet.Parse(arguments); err != nil {
		return err
	}
	if *configPath == "" {
		return errors.New("--config is required")
	}
	_, err := stationconfig.LoadConfig(*configPath)
	return err
}

func runStationKey(arguments []string) error {
	if len(arguments) == 0 {
		return errors.New("usage: badtowerctl station-key generate --output <file>")
	}
	if arguments[0] != "generate" {
		return fmt.Errorf("unknown station-key command %q", arguments[0])
	}
	flagSet := flag.NewFlagSet("station-key generate", flag.ContinueOnError)
	outputPath := flagSet.String("output", "", "mode-0600 station key output path")
	if err := flagSet.Parse(arguments[1:]); err != nil {
		return err
	}
	if *outputPath == "" {
		return errors.New("usage: badtowerctl station-key generate --output <file>")
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return err
	}
	file, err := os.OpenFile(*outputPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	_, err = file.WriteString(hex.EncodeToString(key) + "\n")
	return err
}

func signMaterial(key, mailboxID []byte, domain string, extra []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(domain))
	mac.Write(mailboxID)
	mac.Write(extra)
	return mac.Sum(nil)
}

func parseMailboxID(text string) ([]byte, error) {
	raw, err := hex.DecodeString(strings.TrimSpace(text))
	if err != nil || len(raw) != 16 {
		return nil, errors.New("mailbox id must be 32 lowercase hex digits")
	}
	return raw, nil
}

func runCredential(arguments []string) error {
	if len(arguments) == 0 || arguments[0] != "mint" {
		return errors.New("usage: badtowerctl credential mint --key-file <file> --mailbox-id <hex> --not-after <unix> [--output <file>]")
	}
	flagSet := flag.NewFlagSet("credential mint", flag.ContinueOnError)
	keyFile := flagSet.String("key-file", "", "mode-0600 station key file")
	mailboxID := flagSet.String("mailbox-id", "", "32 lowercase hex mailbox id")
	notAfter := flagSet.Int64("not-after", 0, "bind deadline as unix seconds")
	outputPath := flagSet.String("output", "", "mode-0600 credential output path; stdout when empty")
	if err := flagSet.Parse(arguments[1:]); err != nil {
		return err
	}
	if *keyFile == "" || *mailboxID == "" || *notAfter <= 0 {
		return errors.New("--key-file, --mailbox-id and --not-after are required")
	}
	key, err := stationconfig.LoadStationKey(*keyFile)
	if err != nil {
		return err
	}
	id, err := parseMailboxID(*mailboxID)
	if err != nil {
		return err
	}
	var deadline [8]byte
	binary.BigEndian.PutUint64(deadline[:], uint64(*notAfter))
	raw := append(append(append([]byte(nil), id...), deadline[:]...), signMaterial(key, id, "btm1", deadline[:])...)
	token := "btm1." + base64.RawURLEncoding.EncodeToString(raw)
	if *outputPath == "" {
		fmt.Println(token)
		return nil
	}
	return os.WriteFile(*outputPath, []byte(token+"\n"), 0o600)
}

func revocationBody(key, mailboxID []byte) []byte {
	return append(append([]byte(nil), mailboxID...), signMaterial(key, mailboxID, "btr1", nil)...)
}

func runRevocation(arguments []string) error {
	if len(arguments) == 0 || arguments[0] != "mint" {
		return errors.New("usage: badtowerctl revocation mint --key-file <file> --mailbox-id <hex> [--output <file>]")
	}
	flagSet := flag.NewFlagSet("revocation mint", flag.ContinueOnError)
	keyFile := flagSet.String("key-file", "", "mode-0600 station key file")
	mailboxID := flagSet.String("mailbox-id", "", "32 lowercase hex mailbox id")
	outputPath := flagSet.String("output", "", "mode-0600 revocation body output path; stdout hex when empty")
	if err := flagSet.Parse(arguments[1:]); err != nil {
		return err
	}
	if *keyFile == "" || *mailboxID == "" {
		return errors.New("--key-file and --mailbox-id are required")
	}
	key, err := stationconfig.LoadStationKey(*keyFile)
	if err != nil {
		return err
	}
	id, err := parseMailboxID(*mailboxID)
	if err != nil {
		return err
	}
	if *outputPath == "" {
		fmt.Println(hex.EncodeToString(revocationBody(key, id)))
		return nil
	}
	return os.WriteFile(*outputPath, revocationBody(key, id), 0o600)
}

func readCredential(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return "", errors.New("credential file must be mode 0600")
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(content)), nil
}

func trustUnixSocketPath(path string) error {
	info, err := os.Stat(filepath.Dir(path))
	if err != nil {
		return err
	}
	owner, ok := info.Sys().(*syscall.Stat_t)
	if !ok || int(owner.Uid) != os.Geteuid() || !info.IsDir() || info.Mode().Perm()&0o077 != 0 {
		return errors.New("unix socket directory must be owner-exclusive mode 0700")
	}
	return nil
}

func dialTrustedUnix(ctx context.Context, path string, trustedUID int) (net.Conn, error) {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, err
	}
	peer, ok := conn.(*net.UnixConn)
	if !ok {
		conn.Close()
		return nil, errors.New("station connection is not a Unix socket")
	}
	raw, err := peer.SyscallConn()
	if err != nil {
		conn.Close()
		return nil, err
	}
	var uid int
	var peerErr error
	if err := raw.Control(func(fd uintptr) { uid, peerErr = stationPeerUID(int(fd)) }); err != nil {
		conn.Close()
		return nil, err
	}
	if peerErr != nil {
		conn.Close()
		return nil, fmt.Errorf("verify station socket peer: %w", peerErr)
	}
	if uid != trustedUID {
		conn.Close()
		return nil, errors.New("station socket peer is not owned by the client account")
	}
	return conn, nil
}

func nativeHTTPClient(socketPath, caFile string) (*http.Client, error) {
	transport := &http.Transport{}
	if socketPath != "" {
		if err := trustUnixSocketPath(socketPath); err != nil {
			return nil, err
		}
		transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialTrustedUnix(ctx, socketPath, os.Geteuid())
		}
		return &http.Client{Transport: transport}, nil
	}
	if caFile != "" {
		raw, err := os.ReadFile(caFile)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(raw) {
			return nil, errors.New("ca file contains no PEM certificates")
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	return &http.Client{Transport: transport}, nil
}

func runNative(arguments []string) error {
	if len(arguments) == 0 {
		return errors.New("usage: badtowerctl native <version|reserve|submit|claim|settle|capacity> --endpoint <url> --credential-file <file> [--socket <unix> | --ca-file <pem>] ...")
	}
	operation := arguments[0]
	flagSet := flag.NewFlagSet("native "+operation, flag.ContinueOnError)
	endpoint := flagSet.String("endpoint", "", "station base URL")
	credentialFile := flagSet.String("credential-file", "", "mode-0600 btm1 credential file")
	socketPath := flagSet.String("socket", "", "unix socket path (endpoint becomes scheme://unix)")
	caFile := flagSet.String("ca-file", "", "PEM root certificate file")
	subject := flagSet.String("subject", "", "64 lowercase hex subject (reserve)")
	handle := flagSet.String("handle", "", "64 lowercase hex handle (submit)")
	packetFile := flagSet.String("packet-file", "", "packet body file (submit)")
	limit := flagSet.Int("limit", extension.InFlightWindow, "claim limit (1..16)")
	sequences := flagSet.String("sequences", "", "comma-separated sequences (claim excludes; settle list)")
	if err := flagSet.Parse(arguments[1:]); err != nil {
		return err
	}
	if *endpoint == "" || *credentialFile == "" {
		return errors.New("--endpoint and --credential-file are required")
	}
	if *socketPath != "" && *caFile != "" {
		return errors.New("--socket and --ca-file are mutually exclusive")
	}
	token, err := readCredential(*credentialFile)
	if err != nil {
		return err
	}
	httpClient, err := nativeHTTPClient(*socketPath, *caFile)
	if err != nil {
		return err
	}
	client := extension.NewClient(*endpoint, token, httpClient)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	switch operation {
	case "version":
		version, err := client.Version(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("contract=%d.%d revision=%d\n", version.Major, version.Minor, version.Revision)
	case "reserve":
		fixed, err := parseFixed(*subject, extension.SubjectBytes)
		if err != nil {
			return err
		}
		var value [extension.SubjectBytes]byte
		copy(value[:], fixed)
		if err := client.Reserve(ctx, value); err != nil {
			return err
		}
		fmt.Println("bound")
	case "submit":
		fixed, err := parseFixed(*handle, extension.HandleBytes)
		if err != nil {
			return err
		}
		if *packetFile == "" {
			return errors.New("--packet-file is required for submit")
		}
		packet, err := os.ReadFile(*packetFile)
		if err != nil {
			return err
		}
		var value [extension.HandleBytes]byte
		copy(value[:], fixed)
		result, err := client.Submit(ctx, value, packet)
		if err != nil {
			return err
		}
		fmt.Printf("outcome=%d reason=%d\n", result.Outcome, result.Reason)
	case "claim":
		exclude, err := parseSequences(*sequences)
		if err != nil {
			return err
		}
		packets, err := client.Claim(ctx, exclude, *limit)
		if err != nil {
			return err
		}
		for _, packet := range packets {
			fmt.Printf("sequence=%d handle=%s bytes=%d\n", packet.Sequence, hex.EncodeToString(packet.Handle[:]), len(packet.Body))
		}
	case "settle":
		list, err := parseSequences(*sequences)
		if err != nil {
			return err
		}
		if len(list) == 0 {
			return errors.New("--sequences is required for settle")
		}
		if err := client.Settle(ctx, list); err != nil {
			return err
		}
		fmt.Println("settled")
	case "capacity":
		capacityBytes, databaseBytes, err := client.Capacity(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("capacity_bytes=%d database_bytes=%d\n", capacityBytes, databaseBytes)
	default:
		return fmt.Errorf("unknown native command %q", operation)
	}
	return nil
}

func runRevoke(arguments []string) error {
	flagSet := flag.NewFlagSet("revoke", flag.ContinueOnError)
	endpoint := flagSet.String("endpoint", "", "station base URL")
	keyFile := flagSet.String("key-file", "", "mode-0600 station key file")
	mailboxID := flagSet.String("mailbox-id", "", "32 lowercase hex mailbox id")
	socketPath := flagSet.String("socket", "", "unix socket path")
	caFile := flagSet.String("ca-file", "", "PEM root certificate file")
	if err := flagSet.Parse(arguments); err != nil {
		return err
	}
	if *endpoint == "" || *keyFile == "" || *mailboxID == "" {
		return errors.New("--endpoint, --key-file and --mailbox-id are required")
	}
	key, err := stationconfig.LoadStationKey(*keyFile)
	if err != nil {
		return err
	}
	id, err := parseMailboxID(*mailboxID)
	if err != nil {
		return err
	}
	httpClient, err := nativeHTTPClient(*socketPath, *caFile)
	if err != nil {
		return err
	}
	request, err := http.NewRequest(http.MethodPost, strings.TrimRight(*endpoint, "/")+"/v1/revoke", strings.NewReader(string(revocationBody(key, id))))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/octet-stream")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	response, err := httpClient.Do(request.WithContext(ctx))
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		return fmt.Errorf("revoke answered status %d", response.StatusCode)
	}
	fmt.Println("revoked")
	return nil
}

func parseFixed(text string, size int) ([]byte, error) {
	raw, err := hex.DecodeString(strings.TrimSpace(text))
	if err != nil || len(raw) != size {
		return nil, fmt.Errorf("value must be %d lowercase hex digits", size*2)
	}
	return raw, nil
}

func parseSequences(text string) ([]uint64, error) {
	if strings.TrimSpace(text) == "" {
		return nil, nil
	}
	parts := strings.Split(text, ",")
	out := make([]uint64, 0, len(parts))
	for _, part := range parts {
		value, err := strconv.ParseUint(strings.TrimSpace(part), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid sequence %q", part)
		}
		out = append(out, value)
	}
	return out, nil
}
