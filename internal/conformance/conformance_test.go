// Package conformance drives the implementation-neutral native-contract
// conformance cases in test/conformance/*.json against the Go native contract
// surface (internal/mailbox) in-process. The runner supplies the three
// injected values any implementation's own harness must own: the station key,
// the configured mailbox capacity and the plaintext policy. Case format:
// test/conformance/README.md.
package conformance

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/LicoLand/BadTower/internal/mailbox"
)

const (
	stationKeyBytes      = 32
	mailboxCapacityBytes = 16 * 1024 * 1024
	caseDirectory        = "../../test/conformance"
)

type fillSpec struct {
	Byte   string `json:"byte"`
	Length int    `json:"length"`
}

type bodySpec struct {
	Bytes  *string   `json:"bytes"`
	Fill   *fillSpec `json:"fill"`
	Submit *struct {
		Mailbox    string    `json:"mailbox"`
		Tag        string    `json:"tag"`
		Packet     *string   `json:"packet"`
		PacketFill *fillSpec `json:"packetFill"`
	} `json:"submit"`
	Claim *struct {
		Limit   int     `json:"limit"`
		Exclude *string `json:"exclude"`
	} `json:"claim"`
	Settle *struct {
		Sequences json.RawMessage `json:"sequences"`
		Pick      []int           `json:"pick"`
	} `json:"settle"`
	Revoke *struct {
		Mailbox string `json:"mailbox"`
		Forged  bool   `json:"forged"`
	} `json:"revoke"`
}

type requestSpec struct {
	Method       string    `json:"method"`
	Path         string    `json:"path"`
	Mailbox      *string   `json:"mailbox"`
	Auth         string    `json:"auth"`
	BindDeadline string    `json:"bindDeadline"`
	Scheme       string    `json:"scheme"`
	ContentType  string    `json:"contentType"`
	Body         *bodySpec `json:"body"`
	Repeat       int       `json:"repeat"`
}

type expectSpec struct {
	Status int `json:"status"`
	Body   *struct {
		Bytes        *string `json:"bytes"`
		Text         *string `json:"text"`
		SubmitResult *struct {
			Outcome string `json:"outcome"`
			Reason  string `json:"reason"`
		} `json:"submitResult"`
		Version *struct {
			Major    int `json:"major"`
			Minor    int `json:"minor"`
			Revision int `json:"revision"`
			Reserved int `json:"reserved"`
		} `json:"version"`
		Capacity *struct {
			CapacityBytes string `json:"capacityBytes"`
			DatabaseBytes string `json:"databaseBytes"`
		} `json:"capacity"`
		Claim *struct {
			Packets []struct {
				Handle string `json:"handle"`
				Body   string `json:"body"`
			} `json:"packets"`
			Count  *int    `json:"count"`
			SaveAs *string `json:"saveAs"`
		} `json:"claim"`
	} `json:"body"`
}

type caseStep struct {
	Request requestSpec `json:"request"`
	Expect  expectSpec  `json:"expect"`
}

type conformanceCase struct {
	Name      string            `json:"name"`
	Mailboxes map[string]string `json:"mailboxes"`
	Assumes   *struct {
		PlaintextAllowed *bool `json:"plaintextAllowed"`
	} `json:"assumes"`
	Steps []caseStep `json:"steps"`
}

type caseFile struct {
	Schema string            `json:"schema"`
	Cases  []conformanceCase `json:"cases"`
}

var outcomeCode = map[string]byte{
	"accepted":  0,
	"rejected":  1,
	"transient": 2,
}

var reasonCode = map[string]byte{
	"none":                 255,
	"invalid-request":      0,
	"target-unavailable":   1,
	"packet-too-large":     2,
	"mailbox-full":         3,
	"internal-unavailable": 4,
}

func mustHex(t *testing.T, text string) []byte {
	t.Helper()
	raw, err := hex.DecodeString(text)
	if err != nil {
		t.Fatalf("invalid hex %q: %v", text, err)
	}
	return raw
}

func inviteToken(mailboxID, key []byte, past bool) string {
	var notAfter [8]byte
	offset := int64(3600)
	if past {
		offset = -3600
	}
	binary.BigEndian.PutUint64(notAfter[:], uint64(time.Now().Unix()+offset))
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("btm1"))
	mac.Write(mailboxID)
	mac.Write(notAfter[:])
	raw := append(append(append([]byte(nil), mailboxID...), notAfter[:]...), mac.Sum(nil)...)
	return "btm1." + base64.RawURLEncoding.EncodeToString(raw)
}

func randomKey(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, stationKeyBytes)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	return key
}

func bodyBytes(t *testing.T, spec *bodySpec, mailboxes map[string][]byte, saved map[string][]uint64, key []byte) []byte {
	t.Helper()
	switch {
	case spec.Bytes != nil:
		return mustHex(t, *spec.Bytes)
	case spec.Fill != nil:
		fill := mustHex(t, spec.Fill.Byte)
		if len(fill) != 1 {
			t.Fatalf("fill byte must be one byte, got %d", len(fill))
		}
		return bytes.Repeat(fill, spec.Fill.Length)
	case spec.Submit != nil:
		target, ok := mailboxes[spec.Submit.Mailbox]
		if !ok {
			t.Fatalf("unknown mailbox %s", spec.Submit.Mailbox)
		}
		tag := mustHex(t, spec.Submit.Tag)
		if len(tag) != 16 {
			t.Fatalf("submit tag must be 16 bytes, got %d", len(tag))
		}
		var packet []byte
		if spec.Submit.PacketFill != nil {
			fill := mustHex(t, spec.Submit.PacketFill.Byte)
			if len(fill) != 1 {
				t.Fatalf("packetFill byte must be one byte, got %d", len(fill))
			}
			packet = bytes.Repeat(fill, spec.Submit.PacketFill.Length)
		} else if spec.Submit.Packet != nil {
			packet = mustHex(t, *spec.Submit.Packet)
		}
		out := append(append([]byte(nil), target...), tag...)
		return append(out, packet...)
	case spec.Claim != nil:
		var exclude []uint64
		if spec.Claim.Exclude != nil {
			var ok bool
			exclude, ok = saved[*spec.Claim.Exclude]
			if !ok {
				t.Fatalf("no saved sequences named %s", *spec.Claim.Exclude)
			}
		}
		out := []byte{byte(spec.Claim.Limit), byte(len(exclude))}
		for _, seq := range exclude {
			var raw [8]byte
			binary.BigEndian.PutUint64(raw[:], seq)
			out = append(out, raw[:]...)
		}
		return out
	case spec.Settle != nil:
		var source []uint64
		if spec.Settle.Sequences[0] == '"' {
			var name string
			if err := json.Unmarshal(spec.Settle.Sequences, &name); err != nil {
				t.Fatalf("invalid sequences name: %v", err)
			}
			var ok bool
			source, ok = saved[name]
			if !ok {
				t.Fatalf("no saved sequences named %s", name)
			}
		} else {
			var literal struct {
				Literal []uint64 `json:"literal"`
			}
			if err := json.Unmarshal(spec.Settle.Sequences, &literal); err != nil {
				t.Fatalf("invalid sequences literal: %v", err)
			}
			source = literal.Literal
		}
		picked := source
		if spec.Settle.Pick != nil {
			picked = make([]uint64, len(spec.Settle.Pick))
			for i, index := range spec.Settle.Pick {
				picked[i] = source[index]
			}
		}
		out := []byte{byte(len(picked))}
		for _, seq := range picked {
			var raw [8]byte
			binary.BigEndian.PutUint64(raw[:], seq)
			out = append(out, raw[:]...)
		}
		return out
	case spec.Revoke != nil:
		target, ok := mailboxes[spec.Revoke.Mailbox]
		if !ok {
			t.Fatalf("unknown mailbox %s", spec.Revoke.Mailbox)
		}
		signKey := key
		if spec.Revoke.Forged {
			signKey = randomKey(t)
		}
		mac := hmac.New(sha256.New, signKey)
		mac.Write([]byte("btr1"))
		mac.Write(target)
		return append(append([]byte(nil), target...), mac.Sum(nil)...)
	default:
		t.Fatal("body spec has no recognized macro")
		return nil
	}
}

type claimedPacket struct {
	sequence uint64
	handle   []byte
	body     []byte
}

func decodeClaim(t *testing.T, body []byte) []claimedPacket {
	t.Helper()
	if len(body) < 1 {
		t.Fatalf("claim body is %d bytes", len(body))
	}
	count := int(body[0])
	packets := make([]claimedPacket, 0, count)
	at := 1
	for i := 0; i < count; i++ {
		if at+8+32+4 > len(body) {
			t.Fatalf("claim body truncated at packet %d", i)
		}
		seq := binary.BigEndian.Uint64(body[at:])
		at += 8
		handle := append([]byte(nil), body[at:at+32]...)
		at += 32
		length := int(binary.BigEndian.Uint32(body[at:]))
		at += 4
		if at+length > len(body) {
			t.Fatalf("claim packet %d body overruns response", i)
		}
		packets = append(packets, claimedPacket{
			sequence: seq,
			handle:   handle,
			body:     append([]byte(nil), body[at:at+length]...),
		})
		at += length
	}
	return packets
}

func runStep(t *testing.T, client *http.Client, baseURL string, step caseStep, mailboxes map[string][]byte, saved map[string][]uint64, key []byte) {
	t.Helper()
	repeat := step.Request.Repeat
	if repeat == 0 {
		repeat = 1
	}
	for i := 0; i < repeat; i++ {
		var requestBody []byte
		if step.Request.Body != nil {
			requestBody = bodyBytes(t, step.Request.Body, mailboxes, saved, key)
		}
		var reader *bytes.Reader
		if requestBody == nil {
			reader = bytes.NewReader(nil)
		} else {
			reader = bytes.NewReader(requestBody)
		}
		request, err := http.NewRequest(step.Request.Method, baseURL+step.Request.Path, reader)
		if err != nil {
			t.Fatalf("%s %s: %v", step.Request.Method, step.Request.Path, err)
		}
		if step.Request.Body != nil {
			contentType := step.Request.ContentType
			if contentType == "" {
				contentType = "application/octet-stream"
			}
			request.Header.Set("Content-Type", contentType)
		} else if step.Request.ContentType != "" {
			request.Header.Set("Content-Type", step.Request.ContentType)
		}
		auth := step.Request.Auth
		if auth == "" {
			if step.Request.Mailbox != nil {
				auth = "valid"
			} else {
				auth = "none"
			}
		}
		if auth != "none" {
			mailboxID, ok := mailboxes[*step.Request.Mailbox]
			if !ok {
				t.Fatalf("unknown mailbox %s", *step.Request.Mailbox)
			}
			signKey := key
			if auth == "forged" {
				signKey = randomKey(t)
			}
			token := inviteToken(mailboxID, signKey, step.Request.BindDeadline == "past")
			request.Header.Set("Authorization", "Bearer "+token)
		}
		if step.Request.Scheme == "http" {
			request.Header.Set("X-Forwarded-Proto", "http")
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatalf("%s %s: %v", step.Request.Method, step.Request.Path, err)
		}
		raw := new(bytes.Buffer)
		if _, err := raw.ReadFrom(response.Body); err != nil {
			response.Body.Close()
			t.Fatalf("%s %s: read body: %v", step.Request.Method, step.Request.Path, err)
		}
		response.Body.Close()
		if response.StatusCode != step.Expect.Status {
			t.Fatalf("%s %s: status %d, want %d",
				step.Request.Method, step.Request.Path, response.StatusCode, step.Expect.Status)
		}
		expected := step.Expect.Body
		if expected == nil {
			continue
		}
		body := raw.Bytes()
		switch {
		case expected.Bytes != nil:
			if got := hex.EncodeToString(body); got != *expected.Bytes {
				t.Fatalf("%s %s: body %s, want %s",
					step.Request.Method, step.Request.Path, got, *expected.Bytes)
			}
		case expected.Text != nil:
			if got := string(body); got != *expected.Text {
				t.Fatalf("%s %s: body %q, want %q",
					step.Request.Method, step.Request.Path, got, *expected.Text)
			}
		case expected.SubmitResult != nil:
			want := []byte{
				outcomeCode[expected.SubmitResult.Outcome],
				reasonCode[expected.SubmitResult.Reason],
			}
			if !bytes.Equal(body, want) {
				t.Fatalf("%s %s: submit result %v, want %v",
					step.Request.Method, step.Request.Path, body, want)
			}
		case expected.Version != nil:
			if len(body) != 8 {
				t.Fatalf("%s %s: version body is %d bytes", step.Request.Method, step.Request.Path, len(body))
			}
			got := []int{
				int(binary.BigEndian.Uint16(body[0:])),
				int(binary.BigEndian.Uint16(body[2:])),
				int(binary.BigEndian.Uint16(body[4:])),
				int(binary.BigEndian.Uint16(body[6:])),
			}
			want := []int{
				expected.Version.Major,
				expected.Version.Minor,
				expected.Version.Revision,
				expected.Version.Reserved,
			}
			for field := range want {
				if got[field] != want[field] {
					t.Fatalf("%s %s: version %v, want %v",
						step.Request.Method, step.Request.Path, got, want)
				}
			}
		case expected.Capacity != nil:
			if len(body) != 16 {
				t.Fatalf("%s %s: capacity body is %d bytes", step.Request.Method, step.Request.Path, len(body))
			}
			if got := binary.BigEndian.Uint64(body[0:]); expected.Capacity.CapacityBytes == "configured" && got != mailboxCapacityBytes {
				t.Fatalf("%s %s: capacityBytes %d, want configured %d",
					step.Request.Method, step.Request.Path, got, uint64(mailboxCapacityBytes))
			}
			if expected.Capacity.DatabaseBytes == "positive" && binary.BigEndian.Uint64(body[8:]) == 0 {
				t.Fatalf("%s %s: databaseBytes is 0, want positive", step.Request.Method, step.Request.Path)
			}
		case expected.Claim != nil:
			packets := decodeClaim(t, body)
			if expected.Claim.SaveAs != nil {
				sequences := make([]uint64, len(packets))
				for index, packet := range packets {
					sequences[index] = packet.sequence
				}
				saved[*expected.Claim.SaveAs] = sequences
			}
			if expected.Claim.Count != nil {
				if len(packets) != *expected.Claim.Count {
					t.Fatalf("%s %s: claim count %d, want %d",
						step.Request.Method, step.Request.Path, len(packets), *expected.Claim.Count)
				}
			} else {
				wantHandles := make([]string, len(expected.Claim.Packets))
				wantBodies := make([]string, len(expected.Claim.Packets))
				for index, packet := range expected.Claim.Packets {
					wantHandles[index] = packet.Handle
					wantBodies[index] = packet.Body
				}
				gotHandles := make([]string, len(packets))
				gotBodies := make([]string, len(packets))
				for index, packet := range packets {
					gotHandles[index] = hex.EncodeToString(packet.handle)
					gotBodies[index] = hex.EncodeToString(packet.body)
				}
				if len(gotHandles) != len(wantHandles) {
					t.Fatalf("%s %s: claim packets %v, want %v",
						step.Request.Method, step.Request.Path, gotHandles, wantHandles)
				}
				for index := range wantHandles {
					if gotHandles[index] != wantHandles[index] || gotBodies[index] != wantBodies[index] {
						t.Fatalf("%s %s: claim packets %v, want %v",
							step.Request.Method, step.Request.Path, gotHandles, wantHandles)
					}
				}
			}
		}
	}
}

func TestNativeContractConformance(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join(caseDirectory, "*.json"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("no conformance case files under %s", caseDirectory)
	}
	sort.Strings(paths)

	allowPlaintext := false
	stationKey := randomKey(t)

	store, err := mailbox.OpenStore(filepath.Join(t.TempDir(), "mailboxes"), mailbox.Options{
		CapacityBytes: mailboxCapacityBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	handler, err := mailbox.NewHandler(store, mailbox.HandlerOptions{
		StationKey:     stationKey,
		AllowPlaintext: allowPlaintext,
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewTLSServer(handler)
	defer server.Close()
	client := server.Client()
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var file caseFile
		if err := json.Unmarshal(raw, &file); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if file.Schema != "badtower-native-conformance/1" {
			t.Fatalf("%s: unsupported schema %q", path, file.Schema)
		}
		t.Run(filepath.Base(path), func(t *testing.T) {
			for _, testCase := range file.Cases {
				if testCase.Assumes != nil && testCase.Assumes.PlaintextAllowed != nil &&
					*testCase.Assumes.PlaintextAllowed != allowPlaintext {
					continue
				}
				t.Run(testCase.Name, func(t *testing.T) {
					mailboxes := make(map[string][]byte, len(testCase.Mailboxes))
					for name, id := range testCase.Mailboxes {
						raw := mustHex(t, id)
						if len(raw) != mailbox.MailboxIDBytes {
							t.Fatalf("mailbox %s id is %d bytes", name, len(raw))
						}
						mailboxes[name] = raw
					}
					saved := make(map[string][]uint64)
					for _, step := range testCase.Steps {
						runStep(t, client, server.URL, step, mailboxes, saved, stationKey)
					}
				})
			}
		})
	}
}
