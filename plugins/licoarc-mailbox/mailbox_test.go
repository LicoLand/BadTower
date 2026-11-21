package licoarcmailbox

// The mainline licoarc.mailbox.v1 test suite ported to Go: the same frame
// encodings, close codes and session semantics as mailbox.test.ts, driven
// over real WebSocket connections against a real mailbox store behind the
// native HTTP contract.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LicoLand/BadTower/internal/mailbox"
	extension "github.com/LicoLand/BadTower/pkg/extension/v1"
)

// ---- fixtures -----------------------------------------------------------

// stationFixture runs an in-process mailbox store behind the native
// contract, like the mainline suite's Cloudflare test environment.
func stationFixture(t *testing.T) (endpoint string, key []byte) {
	t.Helper()
	key = bytes.Repeat([]byte{7}, 32)
	dir := t.TempDir()
	store, err := mailbox.OpenStore(dir, mailbox.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	handler, err := mailbox.NewHandler(store, mailbox.HandlerOptions{StationKey: key, AllowPlaintext: true})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server.URL, key
}

// pluginFixture runs the plugin listener on a real TCP socket.
func pluginFixture(t *testing.T, endpoint string, key []byte) (addr string, server *Server) {
	t.Helper()
	server = NewServer(endpoint, key, nil)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go server.ServeWebSocket(ctx, listener)
	t.Cleanup(func() {
		cancel()
		listener.Close()
	})
	return listener.Addr().String(), server
}

func b64url(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func invite(key, mailboxID []byte, notAfterSec int64) string {
	var notAfter [8]byte
	binary.BigEndian.PutUint64(notAfter[:], uint64(notAfterSec))
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("btm1"))
	mac.Write(mailboxID)
	mac.Write(notAfter[:])
	raw := append(append(append([]byte(nil), mailboxID...), notAfter[:]...), mac.Sum(nil)...)
	return "btm1." + b64url(raw)
}

func freshInvite(key []byte) string {
	mailboxID := make([]byte, 16)
	rand.Read(mailboxID)
	return invite(key, mailboxID, time.Now().Unix()+3600)
}

func inviteFor(key, mailboxID []byte) string {
	return invite(key, mailboxID, time.Now().Unix()+3600)
}

func revokeBody(key, mailboxID []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("btr1"))
	mac.Write(mailboxID)
	return append(append([]byte(nil), mailboxID...), mac.Sum(nil)...)
}

type testDevice struct {
	pub  ed25519.PublicKey
	priv ed25519.PrivateKey
}

func newDevice(t *testing.T) testDevice {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return testDevice{pub: pub, priv: priv}
}

func (d testDevice) hello(nonce []byte) []byte {
	return ed25519.Sign(d.priv, append([]byte(helloContext), nonce...))
}

func handleFor(mailboxID []byte) []byte {
	h := make([]byte, 32)
	copy(h, mailboxID)
	rand.Read(h[16:])
	return h
}

// ---- test websocket client ----------------------------------------------

type wsEvent struct {
	frame *stationFrame
	code  int
	pong  []byte
}

type wsTestConn struct {
	conn   net.Conn
	r      *bufio.Reader
	events chan wsEvent
}

// dialUpgrade performs the raw HTTP exchange for /v1/mailbox and reports the
// status; on 101 the connection is a live WebSocket.
func dialUpgrade(t *testing.T, addr string, headers map[string]string) (int, map[string]string, net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	b.WriteString("GET /v1/mailbox HTTP/1.1\r\nHost: " + addr + "\r\n")
	for k, v := range headers {
		b.WriteString(k + ": " + v + "\r\n")
	}
	b.WriteString("\r\n")
	if _, err := conn.Write([]byte(b.String())); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(conn)
	statusLine, err := r.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	var status int
	if _, err := fmt.Sscanf(statusLine, "HTTP/1.1 %d", &status); err != nil {
		t.Fatalf("bad status line %q", statusLine)
	}
	respHeaders := map[string]string{}
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if line == "\r\n" {
			break
		}
		parts := strings.SplitN(strings.TrimSpace(line), ":", 2)
		if len(parts) == 2 {
			respHeaders[strings.ToLower(parts[0])] = strings.TrimSpace(parts[1])
		}
	}
	return status, respHeaders, conn, r
}

func upgradeHeaders(token string) map[string]string {
	return map[string]string{
		"Upgrade":                "websocket",
		"Connection":             "Upgrade",
		"Sec-WebSocket-Key":      b64url([]byte("0123456789abcdef")),
		"Sec-WebSocket-Protocol": Subprotocol,
		"Authorization":          "Bearer " + token,
	}
}

// connect mirrors the mainline connect(): upgrade plus subprotocol echo.
func connect(t *testing.T, addr, token string) (*wsTestConn, int) {
	t.Helper()
	status, headers, conn, r := dialUpgrade(t, addr, upgradeHeaders(token))
	if status != http.StatusSwitchingProtocols {
		conn.Close()
		return nil, status
	}
	if headers["sec-websocket-protocol"] != Subprotocol {
		conn.Close()
		t.Fatalf("subprotocol not echoed: %v", headers)
	}
	client := &wsTestConn{conn: conn, r: r, events: make(chan wsEvent, 256)}
	go client.pump()
	return client, http.StatusSwitchingProtocols
}

func (c *wsTestConn) pump() {
	for {
		header := make([]byte, 2)
		if _, err := io.ReadFull(c.r, header); err != nil {
			return
		}
		opcode := header[0] & 0x0f
		length := uint64(header[1] & 0x7f)
		if length == 126 {
			var ext [2]byte
			if _, err := io.ReadFull(c.r, ext[:]); err != nil {
				return
			}
			length = uint64(binary.BigEndian.Uint16(ext[:]))
		} else if length == 127 {
			var ext [8]byte
			if _, err := io.ReadFull(c.r, ext[:]); err != nil {
				return
			}
			length = binary.BigEndian.Uint64(ext[:])
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(c.r, payload); err != nil {
			return
		}
		switch opcode {
		case 0x2:
			frame, err := decodeStationFrame(payload)
			if err != nil {
				c.events <- wsEvent{code: -1}
				continue
			}
			c.events <- wsEvent{frame: &frame}
		case 0x8:
			code := 0
			if len(payload) >= 2 {
				code = int(binary.BigEndian.Uint16(payload))
			}
			c.events <- wsEvent{code: code}
		case 0xa:
			c.events <- wsEvent{pong: payload}
		}
	}
}

// sendFragment writes one masked client frame with an explicit FIN bit, so
// tests can emit fragmented messages like a spec-compliant peer.
func (c *wsTestConn) sendFragment(fin bool, opcode byte, payload []byte) {
	head := []byte{opcode}
	if fin {
		head[0] |= 0x80
	}
	var length []byte
	switch {
	case len(payload) < 126:
		length = []byte{0x80 | byte(len(payload))}
	case len(payload) < 65536:
		length = []byte{0x80 | 126, byte(len(payload) >> 8), byte(len(payload))}
	default:
		length = []byte{0x80 | 127, 0, 0, 0, 0,
			byte(uint64(len(payload)) >> 24), byte(uint64(len(payload)) >> 16),
			byte(uint64(len(payload)) >> 8), byte(uint64(len(payload)))}
	}
	head = append(head, length...)
	var mask [4]byte
	rand.Read(mask[:])
	head = append(head, mask[:]...)
	masked := make([]byte, len(payload))
	for i := range payload {
		masked[i] = payload[i] ^ mask[i%4]
	}
	c.conn.Write(head)
	c.conn.Write(masked)
}

// send writes one complete masked client frame.
func (c *wsTestConn) send(opcode byte, payload []byte) {
	c.sendFragment(true, opcode, payload)
}

func (c *wsTestConn) sendFrame(f clientFrame) { c.send(0x2, encodeClientFrame(f)) }
func (c *wsTestConn) sendRaw(b []byte)        { c.send(0x2, b) }
func (c *wsTestConn) sendText(s string)       { c.send(0x1, []byte(s)) }

// sendMaskedFrame writes a frame whose header bytes are supplied verbatim
// (mask bit already set), letting tests emit nonminimal or otherwise
// malformed encodings the well-formed writer never produces.
func (c *wsTestConn) sendMaskedFrame(head, payload []byte) {
	var mask [4]byte
	rand.Read(mask[:])
	masked := make([]byte, len(payload))
	for i := range payload {
		masked[i] = payload[i] ^ mask[i%4]
	}
	c.conn.Write(head)
	c.conn.Write(mask[:])
	c.conn.Write(masked)
}
func (c *wsTestConn) close() {
	c.send(0x8, nil)
	c.conn.Close()
}

func helloFrame(dev testDevice, nonce []byte) clientFrame {
	return clientFrame{kind: frameHello, deviceKey: dev.pub, signature: dev.hello(nonce)}
}

func sendFrame(id uint64, handle, packet []byte) clientFrame {
	return clientFrame{kind: frameSend, requestID: id, handle: handle, packet: packet}
}

func ackFrame(seq uint64) clientFrame { return clientFrame{kind: frameAck, sequence: seq} }

func takeMatching(t *testing.T, c *wsTestConn, pred func(wsEvent) bool) wsEvent {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for i := 0; i < 16; i++ {
		select {
		case ev := <-c.events:
			if pred(ev) {
				return ev
			}
		case <-deadline:
			t.Fatal("no matching frame")
		}
	}
	t.Fatal("no matching frame")
	return wsEvent{}
}

func isResult(ev wsEvent) bool  { return ev.frame != nil && ev.frame.kind == frameResult }
func isDeliver(ev wsEvent) bool { return ev.frame != nil && ev.frame.kind == frameDeliver }
func isDrained(ev wsEvent) bool { return ev.frame != nil && ev.frame.kind == frameDrained }
func isClose(ev wsEvent) bool   { return ev.frame == nil }

// ready mirrors the mainline ready(): CHALLENGE → HELLO → READY.
func ready(t *testing.T, addr, token string, dev testDevice) (*wsTestConn, []byte) {
	t.Helper()
	conn, status := connect(t, addr, token)
	if status != http.StatusSwitchingProtocols {
		t.Fatalf("connect failed %d", status)
	}
	challenge := takeMatching(t, conn, func(ev wsEvent) bool {
		return ev.frame != nil && ev.frame.kind == frameChallenge
	})
	conn.sendFrame(helloFrame(dev, challenge.frame.nonce))
	readyFrame := takeMatching(t, conn, func(ev wsEvent) bool {
		return ev.frame != nil && ev.frame.kind == frameReady
	})
	return conn, readyFrame.frame.mailboxID
}

func randomMailbox(t *testing.T) []byte {
	t.Helper()
	id := make([]byte, 16)
	rand.Read(id)
	return id
}

// ---- edge ---------------------------------------------------------------

func TestEdgeRefusesUnknownPaths(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	for _, path := range []string{"/", "/v1/mailbox/extra", "/v1/other", "/healthz", "/healthz/"} {
		res, err := http.Get("http://" + addr + path)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusNotFound {
			t.Fatalf("%s → %d", path, res.StatusCode)
		}
	}
	req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/mailbox", nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("POST /v1/mailbox → %d", res.StatusCode)
	}
}

func TestEdgeRejectsForgedMalformedCredentials(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	random := func(n int) []byte { b := make([]byte, n); rand.Read(b); return b }
	cases := []string{
		"btm1." + b64url(random(56)),
		"btm1.!!!",
		"btm1." + b64url(random(55)),
		"btm1." + b64url(random(57)),
		"btm1.",
		"bto1." + b64url(random(56)),
		"",
	}
	for _, token := range cases {
		headers := upgradeHeaders(token)
		if token == "" {
			delete(headers, "Authorization")
		}
		status, _, conn, _ := dialUpgrade(t, addr, headers)
		conn.Close()
		if status != http.StatusUnauthorized {
			t.Fatalf("token %.16q → %d", token, status)
		}
	}
}

func TestEdgeRequiresUpgradeAndSubprotocol(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	token := freshInvite(key)

	noUpgrade := upgradeHeaders(token)
	delete(noUpgrade, "Upgrade")
	delete(noUpgrade, "Connection")
	status, _, conn, _ := dialUpgrade(t, addr, noUpgrade)
	conn.Close()
	if status != http.StatusBadRequest {
		t.Fatalf("no upgrade → %d", status)
	}

	noProto := upgradeHeaders(token)
	delete(noProto, "Sec-WebSocket-Protocol")
	status, _, conn, _ = dialUpgrade(t, addr, noProto)
	conn.Close()
	if status != http.StatusBadRequest {
		t.Fatalf("no subprotocol → %d", status)
	}

	wrongProto := upgradeHeaders(token)
	wrongProto["Sec-WebSocket-Protocol"] = "other"
	status, _, conn, _ = dialUpgrade(t, addr, wrongProto)
	conn.Close()
	if status != http.StatusBadRequest {
		t.Fatalf("wrong subprotocol → %d", status)
	}
}

// ---- session ------------------------------------------------------------

func TestChallengeHelloReadyBindsDeviceKey(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	mailboxID := randomMailbox(t)
	conn, echoed := ready(t, addr, inviteFor(key, mailboxID), newDevice(t))
	if !bytes.Equal(echoed, mailboxID) {
		t.Fatalf("ready mailbox %x ≠ invite %x", echoed, mailboxID)
	}
	conn.close()
}

func TestBadSignatureAndPreReadyFrameClose1008(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)

	conn, status := connect(t, addr, freshInvite(key))
	if status != http.StatusSwitchingProtocols {
		t.Fatalf("connect failed %d", status)
	}
	challenge := takeMatching(t, conn, func(ev wsEvent) bool {
		return ev.frame != nil && ev.frame.kind == frameChallenge
	})
	_ = challenge
	dev := newDevice(t)
	conn.sendFrame(clientFrame{kind: frameHello, deviceKey: dev.pub, signature: make([]byte, 64)})
	closed := takeMatching(t, conn, isClose)
	if closed.code != closePolicy {
		t.Fatalf("bad signature close %d", closed.code)
	}

	conn2, status := connect(t, addr, freshInvite(key))
	if status != http.StatusSwitchingProtocols {
		t.Fatalf("connect failed %d", status)
	}
	takeMatching(t, conn2, func(ev wsEvent) bool {
		return ev.frame != nil && ev.frame.kind == frameChallenge
	})
	conn2.sendFrame(ackFrame(1))
	closed = takeMatching(t, conn2, isClose)
	if closed.code != closePolicy {
		t.Fatalf("pre-ready frame close %d", closed.code)
	}
}

func TestSecondDeviceKeyCloses4003(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	mailboxID := randomMailbox(t)
	first, _ := ready(t, addr, inviteFor(key, mailboxID), newDevice(t))
	first.close()

	other := newDevice(t)
	conn, status := connect(t, addr, inviteFor(key, mailboxID))
	if status != http.StatusSwitchingProtocols {
		t.Fatalf("connect failed %d", status)
	}
	challenge := takeMatching(t, conn, func(ev wsEvent) bool {
		return ev.frame != nil && ev.frame.kind == frameChallenge
	})
	conn.sendFrame(helloFrame(other, challenge.frame.nonce))
	closed := takeMatching(t, conn, isClose)
	if closed.code != closeSubjectMismatch {
		t.Fatalf("second key close %d", closed.code)
	}
}

func TestExpiredBindWindow(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	mailboxID := randomMailbox(t)
	expired := invite(key, mailboxID, time.Now().Unix()-60)

	// Expired while unbound: refused at the gate.
	_, status := connect(t, addr, expired)
	if status != http.StatusForbidden {
		t.Fatalf("expired unbound → %d", status)
	}

	dev := newDevice(t)
	bound, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	bound.close()

	// Expired but already bound: the device still reaches ready.
	again, status := connect(t, addr, expired)
	if status != http.StatusSwitchingProtocols {
		t.Fatalf("expired bound → %d", status)
	}
	challenge := takeMatching(t, again, func(ev wsEvent) bool {
		return ev.frame != nil && ev.frame.kind == frameChallenge
	})
	again.sendFrame(helloFrame(dev, challenge.frame.nonce))
	readyFrame := takeMatching(t, again, func(ev wsEvent) bool {
		return ev.frame != nil
	})
	if readyFrame.frame.kind != frameReady {
		t.Fatalf("expired bound got kind %d", readyFrame.frame.kind)
	}
	again.close()
}

// ---- delivery -----------------------------------------------------------

func TestOnlinePacketAcceptedDeliveredDrained(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	mailboxID := randomMailbox(t)
	receiver, _ := ready(t, addr, inviteFor(key, mailboxID), newDevice(t))
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))

	packet := make([]byte, 64)
	rand.Read(packet)
	sender.sendFrame(sendFrame(7, handleFor(mailboxID), packet))
	result := takeMatching(t, sender, isResult)
	if result.frame.requestID != 7 || result.frame.outcome != outcomeAccepted {
		t.Fatalf("result %+v", result.frame)
	}
	deliver := takeMatching(t, receiver, isDeliver)
	if !bytes.Equal(deliver.frame.handle[:16], mailboxID) || !bytes.Equal(deliver.frame.packet, packet) {
		t.Fatalf("deliver %+v", deliver.frame)
	}
	receiver.sendFrame(ackFrame(deliver.frame.sequence))
	takeMatching(t, receiver, isDrained)
	receiver.close()
	sender.close()
}

func TestOfflinePacketsDeliverInOrder(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	mailboxID := randomMailbox(t)
	dev := newDevice(t)
	owner, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	owner.close()
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))

	packets := [][]byte{make([]byte, 8), make([]byte, 9), make([]byte, 10)}
	for i := range packets {
		rand.Read(packets[i])
		sender.sendFrame(sendFrame(uint64(i+1), handleFor(mailboxID), packets[i]))
		result := takeMatching(t, sender, isResult)
		if result.frame.outcome != outcomeAccepted {
			t.Fatalf("store %d refused", i)
		}
	}

	again, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	var seqs []uint64
	for i := 0; i < 3; i++ {
		deliver := takeMatching(t, again, isDeliver)
		if !bytes.Equal(deliver.frame.packet, packets[i]) {
			t.Fatalf("deliver %d packet mismatch", i)
		}
		seqs = append(seqs, deliver.frame.sequence)
		again.sendFrame(ackFrame(deliver.frame.sequence))
	}
	for i := 1; i < len(seqs); i++ {
		if seqs[i] <= seqs[i-1] {
			t.Fatalf("deliveries out of order: %v", seqs)
		}
	}
	takeMatching(t, again, isDrained)
	again.close()
	sender.close()
}

func TestRedeliversUnacked(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	mailboxID := randomMailbox(t)
	dev := newDevice(t)
	owner, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))

	sender.sendFrame(sendFrame(1, handleFor(mailboxID), bytes.Repeat([]byte{3}, 32)))
	takeMatching(t, sender, isResult)
	deliver := takeMatching(t, owner, isDeliver)
	body := deliver.frame.packet
	owner.close()

	again, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	repeat := takeMatching(t, again, isDeliver)
	if !bytes.Equal(repeat.frame.packet, body) {
		t.Fatal("no redelivery")
	}
	again.close()
	sender.close()
}

func TestInFlightWindowCapsAt16(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	mailboxID := randomMailbox(t)
	dev := newDevice(t)
	owner, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	owner.close()
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))

	for i := 0; i < 20; i++ {
		sender.sendFrame(sendFrame(uint64(i+1), handleFor(mailboxID), bytes.Repeat([]byte{byte(i)}, 12)))
		result := takeMatching(t, sender, isResult)
		if result.frame.outcome != outcomeAccepted {
			t.Fatalf("store %d refused", i)
		}
	}
	again, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	seqs := make([]uint64, 0, 16)
	for i := 0; i < 16; i++ {
		deliver := takeMatching(t, again, isDeliver)
		seqs = append(seqs, deliver.frame.sequence)
	}
	// No 17th delivery while the window is full.
	timer := time.After(1500 * time.Millisecond)
	for blocked := true; blocked; {
		select {
		case ev := <-again.events:
			if ev.frame != nil && ev.frame.kind == frameDeliver {
				t.Fatalf("17th deliver seq %d", ev.frame.sequence)
			}
		case <-timer:
			blocked = false
		}
	}
	for _, seq := range seqs {
		again.sendFrame(ackFrame(seq))
	}
	for i := 0; i < 4; i++ {
		takeMatching(t, again, isDeliver)
	}
	again.close()
	sender.close()
}

// ---- capacity and targeting ---------------------------------------------

func TestTargetUnavailablePreservesEarlier(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	mailboxID := randomMailbox(t)
	dev := newDevice(t)
	owner, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	owner.close()
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))

	first := bytes.Repeat([]byte{5}, 32)
	sender.sendFrame(sendFrame(1, handleFor(mailboxID), first))
	if ok := takeMatching(t, sender, isResult); ok.frame.outcome != outcomeAccepted {
		t.Fatal("first store refused")
	}
	sender.sendFrame(sendFrame(2, handleFor(randomMailbox(t)), bytes.Repeat([]byte{1}, 8)))
	rejected := takeMatching(t, sender, isResult)
	if rejected.frame.outcome != outcomeRejected || !rejected.frame.hasFailureClass ||
		rejected.frame.failureClass != failTargetUnavailable {
		t.Fatalf("ghost result %+v", rejected.frame)
	}
	again, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	deliver := takeMatching(t, again, isDeliver)
	if !bytes.Equal(deliver.frame.packet, first) {
		t.Fatal("first packet lost")
	}
	again.close()
	sender.close()
}

func TestSeventeenthOutstandingSendCloses1008(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, server := pluginFixture(t, endpoint, key)
	// Hold every submit open so the in-flight counter can reach 17.
	gate := make(chan struct{})
	t.Cleanup(func() { close(gate) })
	server.newClient = func(bearer string) extension.StationClient {
		return &blockingClient{
			StationClient: extension.NewClient(endpoint, bearer, nil),
			gate:          gate,
		}
	}
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))
	target := handleFor(randomMailbox(t))
	for i := 0; i < 17; i++ {
		sender.sendFrame(sendFrame(uint64(i+1), target, bytes.Repeat([]byte{1}, 8)))
	}
	closed := takeMatching(t, sender, isClose)
	if closed.code != closePolicy {
		t.Fatalf("17th send close %d", closed.code)
	}
	sender.close()
}

type blockingClient struct {
	extension.StationClient
	gate chan struct{}
}

func (c *blockingClient) Submit(ctx context.Context, handle [extension.HandleBytes]byte, packet []byte) (extension.SubmitResult, error) {
	<-c.gate
	return c.StationClient.Submit(ctx, handle, packet)
}

func TestUnboundAndRevokedTargetsReject(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))

	sender.sendFrame(sendFrame(1, handleFor(randomMailbox(t)), bytes.Repeat([]byte{1}, 8)))
	rejected := takeMatching(t, sender, isResult)
	if rejected.frame.outcome != outcomeRejected || rejected.frame.failureClass != failTargetUnavailable {
		t.Fatalf("unbound result %+v", rejected.frame)
	}

	victim := randomMailbox(t)
	owner, _ := ready(t, addr, inviteFor(key, victim), newDevice(t))
	owner.close()
	req, _ := http.NewRequest(http.MethodPost, endpoint+"/v1/revoke", bytes.NewReader(revokeBody(key, victim)))
	req.Header.Set("Content-Type", "application/octet-stream")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("revoke → %d", res.StatusCode)
	}
	sender.sendFrame(sendFrame(2, handleFor(victim), bytes.Repeat([]byte{1}, 8)))
	refused := takeMatching(t, sender, isResult)
	if refused.frame.outcome != outcomeRejected || refused.frame.failureClass != failTargetUnavailable {
		t.Fatalf("revoked result %+v", refused.frame)
	}
	sender.close()
}

// ---- revocation ---------------------------------------------------------

func TestRevokeClosesLiveSocket4001AndRebindRefused(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	mailboxID := randomMailbox(t)
	owner, _ := ready(t, addr, inviteFor(key, mailboxID), newDevice(t))
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))
	sender.sendFrame(sendFrame(1, handleFor(mailboxID), bytes.Repeat([]byte{2}, 24)))
	takeMatching(t, sender, isResult)

	req, _ := http.NewRequest(http.MethodPost, endpoint+"/v1/revoke", bytes.NewReader(revokeBody(key, mailboxID)))
	req.Header.Set("Content-Type", "application/octet-stream")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("revoke → %d", res.StatusCode)
	}
	closed := takeMatching(t, owner, isClose)
	if closed.code != closeRevoked {
		t.Fatalf("live socket close %d", closed.code)
	}
	_, status := connect(t, addr, inviteFor(key, mailboxID))
	if status != http.StatusForbidden {
		t.Fatalf("rebind → %d", status)
	}
	sender.close()
}

func TestForgedRevokeRefused401(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	_ = addr
	mailboxID := randomMailbox(t)
	forged := append(append([]byte(nil), mailboxID...), make([]byte, 32)...)
	req, _ := http.NewRequest(http.MethodPost, endpoint+"/v1/revoke", bytes.NewReader(forged))
	req.Header.Set("Content-Type", "application/octet-stream")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("forged revoke → %d", res.StatusCode)
	}
}

// ---- supersede and malformed input --------------------------------------

func TestSupersedeCloses4000(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	mailboxID := randomMailbox(t)
	dev := newDevice(t)
	first, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	second, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	closed := takeMatching(t, first, isClose)
	if closed.code != closeSuperseded {
		t.Fatalf("superseded close %d", closed.code)
	}
	second.close()
}

func TestMalformedInputsClose1002(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	mailboxID := randomMailbox(t)
	dev := newDevice(t)
	owner, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	owner.close()

	challenge := encodeClientFrame(sendFrame(1, handleFor(mailboxID), []byte{1}))
	stationDirection := encodeStationFrame(stationFrame{kind: frameChallenge, nonce: make([]byte, 32)})
	oversize := func() []byte {
		packet := bytes.Repeat([]byte{0x5a}, maxPacketBytes+1)
		head := append([]byte{0xa4, 0x00, 0x02, 0x01, 0x01, 0x02, 0x58, 0x20}, handleFor(mailboxID)...)
		head = append(head, 0x03, 0x5a, 0x00, 0x08, 0x00, 0x01)
		return append(head, packet...)
	}()
	cases := []struct {
		name string
		raw  []byte
		text bool
	}{
		{"text frame", nil, true},
		{"non-shortest integer", []byte{0xa1, 0x00, 0x18, 0x01}, false},
		{"unknown label", []byte{0xa2, 0x00, 0x03, 0x09, 0x01}, false},
		{"packet over MAX_PACKET_BYTES", oversize, false},
		{"trailing bytes", append(challenge, 0x00), false},
		{"station-direction frame", stationDirection, false},
	}
	for _, tc := range cases {
		sender, _ := ready(t, addr, freshInvite(key), newDevice(t))
		if tc.text {
			sender.sendText("hello not a frame")
		} else {
			sender.sendRaw(tc.raw)
		}
		closed := takeMatching(t, sender, isClose)
		if closed.code != closeMalformed {
			t.Fatalf("%s close %d", tc.name, closed.code)
		}
		sender.close()
	}
	// Nothing malformed was stored.
	again, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	takeMatching(t, again, isDrained)
	again.close()
}

func TestMaxPacketBytesAcceptedAndDelivered(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	mailboxID := randomMailbox(t)
	receiver, _ := ready(t, addr, inviteFor(key, mailboxID), newDevice(t))
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))

	packet := make([]byte, maxPacketBytes)
	for i := range packet {
		packet[i] = byte(i % 251)
	}
	sender.sendFrame(sendFrame(7, handleFor(mailboxID), packet))
	result := takeMatching(t, sender, isResult)
	if result.frame.outcome != outcomeAccepted {
		t.Fatalf("max packet result %+v", result.frame)
	}
	deliver := takeMatching(t, receiver, isDeliver)
	if !bytes.Equal(deliver.frame.packet, packet) {
		t.Fatal("delivered packet mismatch")
	}
	receiver.sendFrame(ackFrame(deliver.frame.sequence))
	sender.close()
	receiver.close()
}

// ---- websocket transport -------------------------------------------------

func isPong(ev wsEvent) bool { return ev.pong != nil }

// A fragmented binary message reassembles into one frame and a ping between
// the fragments is answered without breaking the message.
func TestFragmentedMessageAndPingBetweenFragments(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))

	encoded := encodeClientFrame(sendFrame(9, handleFor(randomMailbox(t)), bytes.Repeat([]byte{4}, 8)))
	mid := len(encoded) / 2
	sender.sendFragment(false, 0x2, encoded[:mid])
	sender.send(0x9, []byte("x"))
	sender.sendFragment(true, 0x0, encoded[mid:])

	pong := takeMatching(t, sender, isPong)
	if !bytes.Equal(pong.pong, []byte("x")) {
		t.Fatalf("pong %q", pong.pong)
	}
	result := takeMatching(t, sender, isResult)
	if result.frame.requestID != 9 {
		t.Fatalf("fragmented send lost: %+v", result.frame)
	}
	sender.close()
}

// Nonminimal extended-length encodings and malformed close bodies reach the
// protocol-error path instead of being accepted as ordinary frames; a valid
// close is still answered normally.
func TestMalformedWireEncodingsClose1002(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	cases := []struct {
		name    string
		head    []byte
		payload []byte
	}{
		{"nonminimal 16-bit length", []byte{0x82, 0x80 | 126, 0x00, 0x0a}, bytes.Repeat([]byte{1}, 10)},
		{"nonminimal 64-bit length", []byte{0x82, 0x80 | 127, 0, 0, 0, 0, 0, 0, 0, 0x0a}, bytes.Repeat([]byte{1}, 10)},
		{"one-byte close body", []byte{0x88, 0x81}, []byte{0x03}},
		{"invalid close code", []byte{0x88, 0x82}, []byte{0x03, 0xe7}},
		{"reserved close code 1015", []byte{0x88, 0x82}, []byte{0x03, 0xf7}},
		{"non-utf8 close reason", []byte{0x88, 0x84}, []byte{0x03, 0xe8, 0xff, 0xff}},
	}
	for _, tc := range cases {
		sender, _ := ready(t, addr, freshInvite(key), newDevice(t))
		sender.sendMaskedFrame(tc.head, tc.payload)
		closed := takeMatching(t, sender, isClose)
		if closed.code != closeMalformed {
			t.Fatalf("%s close %d", tc.name, closed.code)
		}
		sender.close()
	}

	valid, _ := ready(t, addr, freshInvite(key), newDevice(t))
	valid.send(0x8, []byte{0x03, 0xe8})
	closed := takeMatching(t, valid, isClose)
	if closed.code != 1000 {
		t.Fatalf("valid close answered %d", closed.code)
	}
}

// Closing a socket never queues behind a write stalled on a wedged peer:
// the blocked write is interrupted, the transport drops, and no further
// data write is admitted.
func TestCloseInterruptsBlockedWrite(t *testing.T) {
	srv, cli := net.Pipe()
	defer cli.Close()
	c := &wsConn{conn: srv, r: bufio.NewReader(srv)}
	writeErr := make(chan error, 1)
	// net.Pipe is unbuffered: the write stays blocked, holding wmu, until
	// the peer reads or the transport gives up.
	go func() { writeErr <- c.Write([]byte("x")) }()
	done := make(chan struct{})
	go func() { _ = c.Close(closeSuperseded); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("close stalled behind a blocked write")
	}
	if err := <-writeErr; err == nil {
		t.Fatal("blocked write survived close")
	}
	if err := c.Write([]byte("y")); !errors.Is(err, errWSClosed) {
		t.Fatalf("data write after close: %v", err)
	}
}

// pipeReadFrame reads one unmasked server-side frame from a net.Pipe peer.
func pipeReadFrame(t *testing.T, r *bufio.Reader) (opcode byte, payload []byte) {
	t.Helper()
	header := make([]byte, 2)
	if _, err := io.ReadFull(r, header); err != nil {
		t.Fatal(err)
	}
	opcode = header[0] & 0x0f
	length := uint64(header[1] & 0x7f)
	if length == 126 {
		var ext [2]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			t.Fatal(err)
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	} else if length == 127 {
		var ext [8]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			t.Fatal(err)
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	payload = make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		t.Fatal(err)
	}
	return opcode, payload
}

// pipeWriteClientFrame writes one masked client frame into a net.Pipe peer.
func pipeWriteClientFrame(t *testing.T, w io.Writer, opcode byte, payload []byte) {
	t.Helper()
	head := []byte{0x80 | opcode}
	switch {
	case len(payload) < 126:
		head = append(head, 0x80|byte(len(payload)))
	case len(payload) < 65536:
		head = append(head, 0x80|126, byte(len(payload)>>8), byte(len(payload)))
	default:
		head = append(head, 0x80|127, 0, 0, 0, 0,
			byte(len(payload)>>24), byte(len(payload)>>16), byte(len(payload)>>8), byte(len(payload)))
	}
	var mask [4]byte
	rand.Read(mask[:])
	head = append(head, mask[:]...)
	masked := make([]byte, len(payload))
	for i := range payload {
		masked[i] = payload[i] ^ mask[i%4]
	}
	if _, err := w.Write(head); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(masked); err != nil {
		t.Fatal(err)
	}
}

// Supersession cannot wait on a wedged peer: session 1's ready write is
// stalled on an unread transport, and session 2 still reaches ready while
// the stalled socket is torn down.
func TestSupersedeClosesStalledPeer(t *testing.T) {
	endpoint, key := stationFixture(t)
	server := NewServer(endpoint, key, nil)
	dev := newDevice(t)
	mailboxID := randomMailbox(t)
	var fixed [16]byte
	copy(fixed[:], mailboxID)
	token := inviteFor(key, mailboxID)
	connectSession := func(t *testing.T) (net.Conn, *bufio.Reader, []byte) {
		t.Helper()
		srv, cli := net.Pipe()
		r := bufio.NewReader(cli)
		client := extension.NewClient(endpoint, token, nil)
		go server.serve(context.Background(),
			&wsConn{conn: srv, r: bufio.NewReader(srv)},
			&admission{mailboxID: fixed, notAfter: time.Now().Unix() + 3600, bearer: token}, client)
		opcode, payload := pipeReadFrame(t, r)
		if opcode != 0x2 {
			t.Fatalf("challenge opcode %x", opcode)
		}
		frame, err := decodeStationFrame(payload)
		if err != nil || frame.kind != frameChallenge {
			t.Fatalf("challenge %+v %v", frame, err)
		}
		return cli, r, frame.nonce
	}

	// Session 1 answers hello but its peer never reads the ready frame:
	// the ready write stays blocked on the unbuffered pipe.
	cli1, r1, nonce := connectSession(t)
	defer cli1.Close()
	// Deadline while the pipe is still open: a wedged session would time
	// the read out instead of proving teardown.
	if err := cli1.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	pipeWriteClientFrame(t, cli1, 0x2, encodeClientFrame(helloFrame(dev, nonce)))
	deadline := time.Now().Add(5 * time.Second)
	for {
		server.mu.Lock()
		_, registered := server.ready[fixed]
		server.mu.Unlock()
		if registered {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("stalled session never registered")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Session 2 supersedes: closing the stalled socket cannot stall, so
	// session 2's ready still arrives.
	cli2, r2, nonce := connectSession(t)
	defer cli2.Close()
	pipeWriteClientFrame(t, cli2, 0x2, encodeClientFrame(helloFrame(dev, nonce)))
	if err := cli2.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	opcode, payload := pipeReadFrame(t, r2)
	if opcode != 0x2 {
		t.Fatalf("ready opcode %x", opcode)
	}
	frame, err := decodeStationFrame(payload)
	if err != nil || frame.kind != frameReady {
		t.Fatalf("superseding session frame %+v %v", frame, err)
	}

	// The stalled transport is torn down.
	if _, err := r1.ReadByte(); !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("stalled session not torn down: %v", err)
	}
}

// An unsolicited pong is absorbed and the session continues.
func TestUnsolicitedPongIsAbsorbed(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))

	sender.send(0xa, []byte("unsolicited"))
	sender.sendFrame(sendFrame(3, handleFor(randomMailbox(t)), bytes.Repeat([]byte{1}, 8)))
	result := takeMatching(t, sender, isResult)
	if result.frame.requestID != 3 {
		t.Fatalf("session broken after pong: %+v", result.frame)
	}
	sender.close()
}

// ---- failure surfaces ----------------------------------------------------

// Revocation is detected even while the delivery window is full: the live
// socket still closes with 4001 instead of idling on unacked deliveries.
func TestRevokeClosesFullWindowSocket4001(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, _ := pluginFixture(t, endpoint, key)
	mailboxID := randomMailbox(t)
	dev := newDevice(t)
	owner, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	owner.close()
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))
	for i := 0; i < extension.InFlightWindow; i++ {
		sender.sendFrame(sendFrame(uint64(i+1), handleFor(mailboxID), bytes.Repeat([]byte{byte(i)}, 12)))
		if result := takeMatching(t, sender, isResult); result.frame.outcome != outcomeAccepted {
			t.Fatalf("store %d refused", i)
		}
	}
	again, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	for i := 0; i < extension.InFlightWindow; i++ {
		takeMatching(t, again, isDeliver)
	}
	// The window is full and no acks arrive; the revocation must still land.
	req, _ := http.NewRequest(http.MethodPost, endpoint+"/v1/revoke", bytes.NewReader(revokeBody(key, mailboxID)))
	req.Header.Set("Content-Type", "application/octet-stream")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("revoke → %d", res.StatusCode)
	}
	closed := takeMatching(t, again, isClose)
	if closed.code != closeRevoked {
		t.Fatalf("full-window socket close %d", closed.code)
	}
	again.close()
	sender.close()
}

// Revocation is detected even while a delivery write is blocked on a peer
// that stopped reading: the station poll runs independently of the stalled
// socket and the transport is torn down through a real station revoke.
func TestRevokeTearsDownStalledDelivery(t *testing.T) {
	endpoint, key := stationFixture(t)
	server := NewServer(endpoint, key, nil)
	mailboxID := randomMailbox(t)
	var fixed [16]byte
	copy(fixed[:], mailboxID)
	token := inviteFor(key, mailboxID)
	dev := newDevice(t)

	// Bind the mailbox and store one packet so the session has a delivery
	// to write once it is ready.
	seed := extension.NewClient(endpoint, token, nil)
	var subject [extension.SubjectBytes]byte
	copy(subject[:], dev.pub)
	if err := seed.Reserve(context.Background(), subject); err != nil {
		t.Fatal(err)
	}
	var handle [extension.HandleBytes]byte
	copy(handle[:], fixed[:])
	if result, err := seed.Submit(context.Background(), handle, []byte{0x55}); err != nil || result.Outcome != extension.SubmitAccepted {
		t.Fatalf("seed submit: %+v %v", result, err)
	}

	// The peer reads the handshake, then never reads again: the deliver
	// write stays blocked on the unbuffered pipe.
	srv, cli := net.Pipe()
	defer cli.Close()
	r := bufio.NewReader(cli)
	client := extension.NewClient(endpoint, token, nil)
	go server.serve(context.Background(),
		&wsConn{conn: srv, r: bufio.NewReader(srv)},
		&admission{mailboxID: fixed, notAfter: time.Now().Unix() + 3600, bearer: token}, client)
	opcode, payload := pipeReadFrame(t, r)
	if opcode != 0x2 {
		t.Fatalf("challenge opcode %x", opcode)
	}
	challenge, err := decodeStationFrame(payload)
	if err != nil || challenge.kind != frameChallenge {
		t.Fatalf("challenge %+v %v", challenge, err)
	}
	pipeWriteClientFrame(t, cli, 0x2, encodeClientFrame(helloFrame(dev, challenge.nonce)))
	opcode, payload = pipeReadFrame(t, r)
	if opcode != 0x2 {
		t.Fatalf("ready opcode %x", opcode)
	}
	readyFrame, err := decodeStationFrame(payload)
	if err != nil || readyFrame.kind != frameReady {
		t.Fatalf("ready %+v %v", readyFrame, err)
	}

	// A poll cycle lets the delivery loop claim the packet and stall
	// inside the write, then a real station revoke must still tear the
	// socket down.
	time.Sleep(4 * deliverPollInterval)
	req, _ := http.NewRequest(http.MethodPost, endpoint+"/v1/revoke", bytes.NewReader(revokeBody(key, mailboxID)))
	req.Header.Set("Content-Type", "application/octet-stream")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("revoke → %d", res.StatusCode)
	}
	if err := cli.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	// Teardown drains cleanly: a final close frame may still land before
	// the transport drops, but the stream must end — not time out — and
	// the revocation is tombstoned at the plugin edge.
	for {
		if _, err := r.ReadByte(); err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				t.Fatal("stalled session not torn down")
			}
			break
		}
	}
	if !server.tombstoned(fixed) {
		t.Fatal("revoked mailbox not tombstoned")
	}
}

// failOnceSettleClient fails the first Settle across every connection that
// shares the flag, then defers to the real native contract.
type failOnceSettleClient struct {
	extension.StationClient
	failed *int32
}

func (c *failOnceSettleClient) Settle(ctx context.Context, sequences []uint64) error {
	if atomic.CompareAndSwapInt32(c.failed, 0, 1) {
		return errors.New("transient settle failure")
	}
	return c.StationClient.Settle(ctx, sequences)
}

// An unconfirmed settle must not release the in-flight slot: the session
// closes and the stored packet is redelivered on the next connection.
func TestFailedSettleClosesSocketAndRedelivers(t *testing.T) {
	endpoint, key := stationFixture(t)
	addr, server := pluginFixture(t, endpoint, key)
	var failed int32
	server.newClient = func(bearer string) extension.StationClient {
		return &failOnceSettleClient{
			StationClient: extension.NewClient(endpoint, bearer, nil),
			failed:        &failed,
		}
	}
	mailboxID := randomMailbox(t)
	dev := newDevice(t)
	owner, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))
	sender.sendFrame(sendFrame(1, handleFor(mailboxID), bytes.Repeat([]byte{7}, 16)))
	takeMatching(t, sender, isResult)
	deliver := takeMatching(t, owner, isDeliver)
	owner.sendFrame(ackFrame(deliver.frame.sequence))
	closed := takeMatching(t, owner, isClose)
	if closed.code != 1011 {
		t.Fatalf("unconfirmed settle close %d", closed.code)
	}

	again, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	repeat := takeMatching(t, again, isDeliver)
	if repeat.frame.sequence != deliver.frame.sequence {
		t.Fatal("packet lost after unconfirmed settle")
	}
	again.sendFrame(ackFrame(repeat.frame.sequence))
	takeMatching(t, again, isDrained)
	again.close()
	sender.close()
}

// A transient claim failure at the native surface (503) is not a refusal:
// the live socket stays open, no revocation tombstone is recorded, and the
// stored packet is delivered once the station recovers.
func TestTransientClaimFailureDoesNotCloseOrTombstone(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	store, err := mailbox.OpenStore(t.TempDir(), mailbox.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	handler, err := mailbox.NewHandler(store, mailbox.HandlerOptions{StationKey: key, AllowPlaintext: true})
	if err != nil {
		t.Fatal(err)
	}
	var outage atomic.Int32
	station := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if outage.Load() == 1 && r.URL.Path == "/v1/native/claim" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(station.Close)
	addr, server := pluginFixture(t, station.URL, key)

	mailboxID := randomMailbox(t)
	var fixed [16]byte
	copy(fixed[:], mailboxID)
	dev := newDevice(t)
	owner, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	owner.close()
	sender, _ := ready(t, addr, freshInvite(key), newDevice(t))
	sender.sendFrame(sendFrame(1, handleFor(mailboxID), bytes.Repeat([]byte{6}, 16)))
	if result := takeMatching(t, sender, isResult); result.frame.outcome != outcomeAccepted {
		t.Fatal("store refused")
	}
	sender.close()

	outage.Store(1)
	again, _ := ready(t, addr, inviteFor(key, mailboxID), dev)
	select {
	case ev := <-again.events:
		if ev.frame == nil {
			t.Fatalf("socket closed during transient failure: %d", ev.code)
		}
		t.Fatalf("unexpected frame during outage: %+v", ev.frame)
	case <-time.After(400 * time.Millisecond):
	}
	if server.tombstoned(fixed) {
		t.Fatal("transient failure cached as revocation")
	}
	outage.Store(0)
	deliver := takeMatching(t, again, isDeliver)
	if !bytes.Equal(deliver.frame.packet, bytes.Repeat([]byte{6}, 16)) {
		t.Fatal("no delivery after recovery")
	}
	again.close()
}

// ---- reserve refusal caching ---------------------------------------------

// fakeConn drives serve() without a socket: reads are scripted, writes and
// the close code are observed.
type fakeRead struct {
	payload []byte
	binary  bool
	err     error
}

type fakeConn struct {
	reads  chan fakeRead
	writes chan []byte
	closed chan int
}

func newFakeConn() *fakeConn {
	return &fakeConn{
		reads:  make(chan fakeRead, 8),
		writes: make(chan []byte, 8),
		closed: make(chan int, 1),
	}
}

func (c *fakeConn) Read() ([]byte, bool, error) {
	r, ok := <-c.reads
	if !ok {
		return nil, false, io.EOF
	}
	return r.payload, r.binary, r.err
}

func (c *fakeConn) Write(payload []byte) error {
	c.writes <- payload
	return nil
}

func (c *fakeConn) Close(code int) error {
	c.closed <- code
	return nil
}

// refusedClient refuses Reserve; every other call reaches the embedded
// client, which a nil embed panics on — serve() never reaches that far.
type refusedClient struct {
	extension.StationClient
}

func (refusedClient) Reserve(context.Context, [extension.SubjectBytes]byte) error {
	return extension.ErrRefused
}

// driveHello consumes the challenge and queues a valid hello for dev.
func driveHello(t *testing.T, conn *fakeConn, dev testDevice) {
	t.Helper()
	frame, err := decodeStationFrame(<-conn.writes)
	if err != nil || frame.kind != frameChallenge {
		t.Fatalf("challenge: %+v %v", frame, err)
	}
	conn.reads <- fakeRead{payload: encodeClientFrame(helloFrame(dev, frame.nonce)), binary: true}
}

// A refused reserve is cached as a revocation only when the credential's
// bind window is still open; an already-expired credential's refusal is
// ambiguous — it may be a closed bind window — and is not cached.
func TestReserveRefusalCachesOnlyConfirmedRevocation(t *testing.T) {
	server := NewServer("unused", nil, nil)
	dev := newDevice(t)
	var mailboxID [16]byte
	copy(mailboxID[:], randomMailbox(t))

	expired := newFakeConn()
	go server.serve(context.Background(), expired,
		&admission{mailboxID: mailboxID, notAfter: time.Now().Unix() - 60}, refusedClient{})
	driveHello(t, expired, dev)
	if code := <-expired.closed; code != closeRevoked {
		t.Fatalf("expired refusal close %d", code)
	}
	if server.tombstoned(mailboxID) {
		t.Fatal("ambiguous expired-window refusal cached as revocation")
	}

	fresh := newFakeConn()
	go server.serve(context.Background(), fresh,
		&admission{mailboxID: mailboxID, notAfter: time.Now().Unix() + 3600}, refusedClient{})
	driveHello(t, fresh, dev)
	if code := <-fresh.closed; code != closeRevoked {
		t.Fatalf("open-window refusal close %d", code)
	}
	if !server.tombstoned(mailboxID) {
		t.Fatal("confirmed revocation not cached")
	}
}

// hangingCapacityClient blocks inside Capacity until the call's context
// is canceled — a station that accepted the request and stopped
// answering. Reserve binds and Claim idles so the session reaches ready
// and only the revocation poll exercises the hang.
type hangingCapacityClient struct {
	extension.StationClient
	started  chan struct{}
	released chan struct{}
}

func (c *hangingCapacityClient) Reserve(context.Context, [extension.SubjectBytes]byte) error {
	return nil
}

func (c *hangingCapacityClient) Claim(context.Context, []uint64, int) ([]extension.Packet, error) {
	return nil, nil
}

func (c *hangingCapacityClient) Capacity(ctx context.Context) (uint64, uint64, error) {
	select {
	case c.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	select {
	case c.released <- struct{}{}:
	default:
	}
	return 0, 0, ctx.Err()
}

// A revocation poll in flight when the session closes must not outlive
// the session: the Capacity call runs on session-scoped context, so a
// disconnect interrupts it instead of pinning the watcher — and its HTTP
// request — until process shutdown.
func TestClosedSessionInterruptsPendingCapacityPoll(t *testing.T) {
	server := NewServer("unused", nil, nil)
	dev := newDevice(t)
	var mailboxID [16]byte
	copy(mailboxID[:], randomMailbox(t))
	client := &hangingCapacityClient{
		started:  make(chan struct{}, 8),
		released: make(chan struct{}, 8),
	}
	conn := newFakeConn()
	go server.serve(context.Background(), conn,
		&admission{mailboxID: mailboxID, notAfter: time.Now().Unix() + 3600}, client)
	driveHello(t, conn, dev)
	frame, err := decodeStationFrame(<-conn.writes)
	if err != nil || frame.kind != frameReady {
		t.Fatalf("ready: %+v %v", frame, err)
	}
	<-client.started
	// Disconnect: the read side hits EOF, the session finishes, and the
	// pending Capacity call is interrupted with it.
	close(conn.reads)
	select {
	case <-client.released:
	case <-time.After(5 * time.Second):
		t.Fatal("pending Capacity poll outlived the closed session")
	}
	if code := <-conn.closed; code != 1000 {
		t.Fatalf("session close %d", code)
	}
}

// gatedNetConn stubs net.Conn for wsConn write-path tests: every Write
// records its payload; the gateAt-th Write (0-based) also reports it
// started, blocks until release closes, then returns the scripted
// result, while every other Write succeeds in full.
type gatedNetConn struct {
	calls    atomic.Int32
	gateAt   int32
	started  chan struct{}
	release  chan struct{}
	n        int
	err      error
	writes   chan []byte
	deadline chan struct{}
	closed   chan struct{}
}

func newGatedNetConn(gateAt int32, n int, err error) *gatedNetConn {
	return &gatedNetConn{
		gateAt:   gateAt,
		started:  make(chan struct{}, 1),
		release:  make(chan struct{}),
		n:        n,
		err:      err,
		writes:   make(chan []byte, 8),
		deadline: make(chan struct{}, 8),
		closed:   make(chan struct{}, 1),
	}
}

func (c *gatedNetConn) Read([]byte) (int, error) { return 0, io.EOF }

func (c *gatedNetConn) Write(p []byte) (int, error) {
	c.writes <- append([]byte(nil), p...)
	if c.calls.Add(1)-1 != c.gateAt {
		return len(p), nil
	}
	c.started <- struct{}{}
	<-c.release
	return c.n, c.err
}

func (c *gatedNetConn) Close() error {
	c.closed <- struct{}{}
	return nil
}

func (c *gatedNetConn) LocalAddr() net.Addr             { return nil }
func (c *gatedNetConn) RemoteAddr() net.Addr            { return nil }
func (c *gatedNetConn) SetDeadline(time.Time) error     { return nil }
func (c *gatedNetConn) SetReadDeadline(time.Time) error { return nil }
func (c *gatedNetConn) SetWriteDeadline(time.Time) error {
	select {
	case c.deadline <- struct{}{}:
	default:
	}
	return nil
}

// A frame write aborted before its first byte — for example by the write
// deadline Close expires to unblock a wedged peer — left nothing on the
// wire, so the stream is still in sync and the close frame must go out
// instead of the transport dropping silently.
func TestAbortedZeroByteWriteStillSendsCloseFrame(t *testing.T) {
	conn := newGatedNetConn(0, 0, errors.New("i/o timeout"))
	c := &wsConn{conn: conn}
	writeDone := make(chan error, 1)
	go func() { writeDone <- c.writeFrame(0x2, []byte{0xa1, 0x00}) }()
	<-conn.started // the frame write holds the write lock inside Write
	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close(closeMalformed) }()
	<-conn.deadline // Close expired the deadline and now waits on the lock
	close(conn.release)
	if err := <-writeDone; err == nil {
		t.Fatal("aborted frame write reported success")
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("Close: %v", err)
	}
	<-conn.writes // the aborted frame's payload attempt
	select {
	case w := <-conn.writes:
		if want := []byte{0x88, 0x02, 0x03, 0xea}; !bytes.Equal(w, want) {
			t.Fatalf("close frame %x, want %x", w, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("zero-byte write failure suppressed the close frame")
	}
	<-conn.closed
}

// Each frame leaves in one transport operation, so the deadline Close
// expires can never tear a frame between its header and payload: a data
// frame and an empty control frame each reach the conn as a single
// write.
func TestFrameWritesAreSingleTransportOperations(t *testing.T) {
	conn := newGatedNetConn(-1, 0, nil)
	c := &wsConn{conn: conn}
	if err := c.writeFrame(0x2, []byte{0xa1, 0x00}); err != nil {
		t.Fatalf("data frame: %v", err)
	}
	if err := c.writeFrame(0xa, nil); err != nil {
		t.Fatalf("empty frame: %v", err)
	}
	for i, want := range [][]byte{{0x82, 0x02, 0xa1, 0x00}, {0x8a, 0x00}} {
		if w := <-conn.writes; !bytes.Equal(w, want) {
			t.Fatalf("write %d %x, want %x", i, w, want)
		}
	}
	if n := len(conn.writes); n != 0 {
		t.Fatalf("frames split into %d extra transport writes", n)
	}
}

// A frame write aborted after bytes already reached the wire — the
// deadline Close expires can strike while the write is blocked — left a
// partial frame behind, so the stream is desynced and Close drops the
// transport outright instead of appending a close frame.
func TestAbortedMidFrameWriteDropsTransport(t *testing.T) {
	conn := newGatedNetConn(0, 2, errors.New("i/o timeout")) // head went, payload did not
	c := &wsConn{conn: conn}
	writeDone := make(chan error, 1)
	go func() { writeDone <- c.writeFrame(0x2, []byte{0xa1, 0x00}) }()
	<-conn.started // the frame write holds the write lock inside Write
	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close(closeMalformed) }()
	<-conn.deadline // Close expired the deadline and now waits on the lock
	close(conn.release)
	if err := <-writeDone; err == nil {
		t.Fatal("aborted frame write reported success")
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !c.desynced {
		t.Fatal("mid-frame abort left the stream marked in sync")
	}
	if n := len(conn.writes); n != 1 {
		t.Fatalf("close frame appended behind a partial frame: %d writes", n)
	}
	<-conn.closed
}

// A write queued behind a frame that only partially reached the wire —
// a reply or Pong unblocked the moment the failed frame releases the
// write lock, before the session initiates Close — must be refused
// under that same lock instead of appending bytes to the torn stream.
func TestQueuedWriteAfterPartialFrameIsRejected(t *testing.T) {
	conn := newGatedNetConn(0, 2, errors.New("i/o timeout")) // head went, payload did not
	c := &wsConn{conn: conn}
	writeDone := make(chan error, 1)
	go func() { writeDone <- c.writeFrame(0x2, []byte{0xa1, 0x00}) }()
	<-conn.started // the frame write holds the write lock inside Write

	// The queued write can only acquire the lock after the failed frame
	// releases it — still ahead of Close — so it must observe the
	// desync latch and never reach the transport.
	queuedDone := make(chan error, 1)
	go func() { queuedDone <- c.writeFrame(0xa, []byte{0x01}) }()
	close(conn.release)
	if err := <-writeDone; err == nil {
		t.Fatal("aborted frame write reported success")
	}
	if err := <-queuedDone; !errors.Is(err, errWSDesynced) {
		t.Fatalf("queued write after partial frame: %v", err)
	}
	if n := len(conn.writes); n != 1 {
		t.Fatalf("queued write appended to a torn stream: %d writes", n)
	}

	// Close still drops the desynced transport outright.
	if err := c.Close(closeMalformed); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if n := len(conn.writes); n != 1 {
		t.Fatalf("close frame appended behind a partial frame: %d writes", n)
	}
	<-conn.closed
}

// net.Conn may report the full byte count together with an error; the
// frame then reached the wire complete, so the stream stayed in sync and
// Close must still send the close frame even though the write returned
// its error to the caller.
func TestFullCountWriteErrorStillSendsCloseFrame(t *testing.T) {
	conn := newGatedNetConn(0, 4, errors.New("broken pipe")) // the whole frame went out
	c := &wsConn{conn: conn}
	writeDone := make(chan error, 1)
	go func() { writeDone <- c.writeFrame(0x2, []byte{0xa1, 0x00}) }()
	<-conn.started // the frame write holds the write lock inside Write
	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close(closeMalformed) }()
	<-conn.deadline // Close expired the deadline and now waits on the lock
	close(conn.release)
	if err := <-writeDone; err == nil {
		t.Fatal("frame write hid the transport error")
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("Close: %v", err)
	}
	if c.desynced {
		t.Fatal("complete frame marked the stream desynced")
	}
	<-conn.writes // the completed frame
	select {
	case w := <-conn.writes:
		if want := []byte{0x88, 0x02, 0x03, 0xea}; !bytes.Equal(w, want) {
			t.Fatalf("close frame %x, want %x", w, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("full-count write error suppressed the close frame")
	}
	<-conn.closed
}

// An empty frame — a bare Pong, for example — is complete in its single
// write, so a zero-byte abort of that write left the stream in sync and
// the close frame must still go out.
func TestAbortedEmptyFrameStillSendsCloseFrame(t *testing.T) {
	conn := newGatedNetConn(0, 0, errors.New("i/o timeout"))
	c := &wsConn{conn: conn}
	writeDone := make(chan error, 1)
	go func() { writeDone <- c.writeFrame(0xa, nil) }()
	<-conn.started // the frame write holds the write lock inside Write
	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close(closeMalformed) }()
	<-conn.deadline // Close expired the deadline and now waits on the lock
	close(conn.release)
	if err := <-writeDone; err == nil {
		t.Fatal("aborted frame write reported success")
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("Close: %v", err)
	}
	<-conn.writes // the aborted empty frame
	select {
	case w := <-conn.writes:
		if want := []byte{0x88, 0x02, 0x03, 0xea}; !bytes.Equal(w, want) {
			t.Fatalf("close frame %x, want %x", w, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("zero-byte empty-frame failure suppressed the close frame")
	}
	<-conn.closed
}
