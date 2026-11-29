package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func writeStationKey(t *testing.T) (string, []byte) {
	t.Helper()
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 1)
	}
	path := filepath.Join(t.TempDir(), "station.key")
	if err := os.WriteFile(path, []byte(hex.EncodeToString(key)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path, key
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestStationKeyGenerateProducesLoadableKey(t *testing.T) {
	output := filepath.Join(t.TempDir(), "station.key")
	if err := run([]string{"station-key", "generate", "--output", output}); err != nil {
		t.Fatalf("generate: %v", err)
	}
	info, err := os.Stat(output)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("mode=%o", info.Mode().Perm())
	}
	if key, err := hex.DecodeString(strings.TrimSpace(string(mustRead(t, output)))); err != nil || len(key) != 32 {
		t.Fatalf("key material invalid: %v", err)
	}
}

func TestCredentialMintMatchesContractShape(t *testing.T) {
	keyPath, key := writeStationKey(t)
	mailboxID := make([]byte, 16)
	for i := range mailboxID {
		mailboxID[i] = byte(0xa0 + i)
	}
	notAfter := time.Now().Unix() + 3600
	output := filepath.Join(t.TempDir(), "credential")
	if err := run([]string{
		"credential", "mint", "--key-file", keyPath,
		"--mailbox-id", hex.EncodeToString(mailboxID),
		"--not-after", strconv.FormatInt(notAfter, 10),
		"--output", output,
	}); err != nil {
		t.Fatalf("mint: %v", err)
	}
	token := strings.TrimSpace(string(mustRead(t, output)))
	if !strings.HasPrefix(token, "btm1.") {
		t.Fatalf("token missing btm1 prefix")
	}
	raw, err := base64.RawURLEncoding.DecodeString(token[len("btm1."):])
	if err != nil || len(raw) != 56 {
		t.Fatalf("credential is %d bytes, err=%v", len(raw), err)
	}
	if !bytes.Equal(raw[:16], mailboxID) {
		t.Fatal("mailbox id mismatch")
	}
	if got := int64(binary.BigEndian.Uint64(raw[16:24])); got != notAfter {
		t.Fatalf("notAfter=%d want %d", got, notAfter)
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("btm1"))
	mac.Write(raw[:24])
	if !hmac.Equal(mac.Sum(nil), raw[24:]) {
		t.Fatal("credential signature mismatch")
	}
}

func TestRevocationMintMatchesContractShape(t *testing.T) {
	keyPath, key := writeStationKey(t)
	mailboxID := make([]byte, 16)
	for i := range mailboxID {
		mailboxID[i] = byte(0xb0 + i)
	}
	output := filepath.Join(t.TempDir(), "revocation")
	if err := run([]string{
		"revocation", "mint", "--key-file", keyPath,
		"--mailbox-id", hex.EncodeToString(mailboxID),
		"--output", output,
	}); err != nil {
		t.Fatalf("mint: %v", err)
	}
	raw := mustRead(t, output)
	if len(raw) != 48 || !bytes.Equal(raw[:16], mailboxID) {
		t.Fatalf("revocation body shape wrong: %d bytes", len(raw))
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("btr1"))
	mac.Write(mailboxID)
	if !hmac.Equal(mac.Sum(nil), raw[16:]) {
		t.Fatal("revocation signature mismatch")
	}
}

func TestStationKeyWithoutSubcommandIsUsageError(t *testing.T) {
	if err := run([]string{"station-key"}); err == nil {
		t.Fatal("bare station-key accepted")
	}
}

func TestCheckConfigAcceptsMailboxFixture(t *testing.T) {
	dir := t.TempDir()
	keyPath, _ := writeStationKey(t)
	config := `{
  "schema":"badtower.station.config.v1",
  "dataRoot":"` + filepath.Join(dir, "mailboxes") + `",
  "stationKeyFile":"` + keyPath + `",
  "transport":{"mode":"unix","socketPath":"` + filepath.Join(dir, "badtower.sock") + `"}
}`
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"check-config", "--config", path}); err != nil {
		t.Fatalf("check-config: %v", err)
	}
}

func TestStationKeyGenerateRejectsExistingPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "station.key")
	if err := os.WriteFile(path, []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"station-key", "generate", "--output", path}); err == nil {
		t.Fatal("existing path accepted")
	}
}

func TestTrustUnixSocketPathRejectsSharedTempDirectory(t *testing.T) {
	if err := trustUnixSocketPath(filepath.Join(string(filepath.Separator)+"tmp", "badtower.sock")); err == nil {
		t.Fatal("shared temp directory accepted")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := trustUnixSocketPath(filepath.Join(dir, "badtower.sock")); err != nil {
		t.Fatal(err)
	}
}
