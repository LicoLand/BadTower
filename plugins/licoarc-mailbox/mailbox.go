// Package licoarcmailbox implements the licoarc.mailbox.v1 external plugin:
// a WebSocket listener carrying the mainline's closed deterministic-CBOR
// frame grammar onto the protocol-neutral BadTower mailbox native contract.
//
// Frame grammar (deterministic CBOR, unsigned-int labels in strictly
// ascending order, closed label sets per type):
//
//	client -> {0:1, 1:key32, 2:sig64}              hello: Ed25519 device key + signature over "licoarc-mailbox-hello-v1"‖nonce
//	client -> {0:2, 1:reqId, 2:handle32, 3:packet} send
//	client -> {0:3, 1:seq}                         ack
//	server -> {0:16, 1:nonce32}                    challenge
//	server -> {0:17, 1:mailbox16}                  ready
//	server -> {0:18, 1:reqId, 2:outcome[, 3:class][, 4:retryAfterMs]}
//	server -> {0:19, 1:seq, 2:handle32, 3:packet}  deliver
//	server -> {0:20}                               drained
//
// The plugin is a separately packaged process holding the same authority the
// mainline in-process adapter holds at the station edge: it verifies btm1
// upgrade credentials with the configured station key, then forwards the
// caller's own credential on every native contract call — the packet surface
// never sees a key. No protocol negotiation or translation exists beyond
// this frame mapping; close codes, in-flight windows and outcome vocabulary
// are the mainline's.
package licoarcmailbox

import (
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"net/http"
	"sync"
	"time"

	extension "github.com/LicoLand/BadTower/pkg/extension/v1"
)

// Subprotocol is the frozen external protocol line and the only admitted
// Sec-WebSocket-Protocol token.
const Subprotocol = "licoarc.mailbox.v1"

const helloContext = "licoarc-mailbox-hello-v1"
const maxOutstandingSends = 16

// WebSocket close codes, exactly the mainline session's.
const (
	closeMalformed       = 1002
	closePolicy          = 1008
	closeSuperseded      = 4000
	closeRevoked         = 4001
	closeSubjectMismatch = 4003
)

const deliverPollInterval = 25 * time.Millisecond

// Conn is the socket abstraction the session drives; tests may substitute.
// Read returns one complete message payload and whether it is binary; the
// session closes text messages with 1002 exactly like the mainline.
type Conn interface {
	Read() (payload []byte, binary bool, err error)
	Write(payload []byte) error
	Close(code int) error
}

// Server accepts plugin sockets and tracks one ready socket per mailbox.
type Server struct {
	endpoint   string
	stationKey []byte
	httpClient *http.Client
	// newClient resolves the native contract client for one caller
	// credential; nil selects the default HTTP binding. Tests substitute a
	// client to control submit timing.
	newClient func(bearer string) extension.StationClient

	mu         sync.Mutex
	ready      map[[16]byte]*Session
	tombstones map[[16]byte]struct{}
}

func NewServer(endpoint string, stationKey []byte, httpClient *http.Client) *Server {
	return &Server{
		endpoint:   endpoint,
		stationKey: stationKey,
		httpClient: httpClient,
		ready:      map[[16]byte]*Session{},
		tombstones: map[[16]byte]struct{}{},
	}
}

func (s *Server) clientFor(bearer string) extension.StationClient {
	if s.newClient != nil {
		return s.newClient(bearer)
	}
	return extension.NewClient(s.endpoint, bearer, s.httpClient)
}

// revoke tombstones a mailbox the station refused; later upgrades for it
// fail at the gate exactly like the mainline edge's canBind check.
func (s *Server) revoke(mailboxID [16]byte) {
	s.mu.Lock()
	s.tombstones[mailboxID] = struct{}{}
	s.mu.Unlock()
}

func (s *Server) tombstoned(mailboxID [16]byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.tombstones[mailboxID]
	return ok
}

// admission is a verified btm1 upgrade credential.
type admission struct {
	mailboxID [16]byte
	notAfter  int64
	bearer    string
}

// verifyBearer checks an `Authorization: Bearer btm1.<…>` header in constant
// time — the same credential shape the native contract verifies.
func (s *Server) verifyBearer(r *http.Request) (*admission, bool) {
	const prefix = "Bearer btm1."
	header := r.Header.Get("Authorization")
	if len(header) <= len(prefix) || header[:len(prefix)] != prefix {
		return nil, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(header[len(prefix):])
	if err != nil || len(raw) != 56 {
		return nil, false
	}
	mac := hmac.New(sha256.New, s.stationKey)
	mac.Write([]byte("btm1"))
	mac.Write(raw[:16])
	mac.Write(raw[16:24])
	if subtle.ConstantTimeCompare(mac.Sum(nil), raw[24:]) != 1 {
		return nil, false
	}
	return &admission{
		mailboxID: [16]byte(raw[:16]),
		notAfter:  int64(binary.BigEndian.Uint64(raw[16:24])),
		bearer:    header[len("Bearer "):],
	}, true
}

// handler is the plugin's edge equivalent: GET /v1/mailbox with the
// licoarc.mailbox.v1 subprotocol and a verified btm1 credential. An expired
// credential admits only an already-bound mailbox; a mailbox the station
// tombstoned refuses outright — the mainline canBind check.
func (s *Server) handler(ctx context.Context) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/mailbox" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if !isMailboxUpgrade(r) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		adm, ok := s.verifyBearer(r)
		if !ok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if s.tombstoned(adm.mailboxID) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		client := s.clientFor(adm.bearer)
		if adm.notAfter <= time.Now().Unix() {
			if _, _, err := client.Capacity(r.Context()); err != nil {
				if errors.Is(err, extension.ErrRefused) {
					// Unbound or revoked with a closed bind window: closed.
					w.WriteHeader(http.StatusForbidden)
				} else {
					// Transient station or storage failure is not a
					// refusal: the caller may retry.
					w.WriteHeader(http.StatusServiceUnavailable)
				}
				return
			}
		}
		conn, err := upgrade(w, r)
		if err != nil {
			return
		}
		go s.serve(ctx, conn, adm, client)
	}
}

// Session is one client socket lifecycle.
type Session struct {
	server    *Server
	conn      Conn
	client    extension.StationClient
	mailboxID [16]byte

	// cancel ends the session-scoped context when the session closes, so
	// a native call in flight — a capacity poll against a station that
	// stopped answering — is interrupted instead of outliving it.
	cancel context.CancelFunc

	writeMu sync.Mutex

	mu          sync.Mutex
	pending     int
	unacked     map[uint64]struct{}
	drainedSent bool

	done      chan struct{}
	closeOnce sync.Once
}

// serve runs one connection through challenge/hello/ready then the frame
// loop, byte-for-byte the mainline session semantics.
func (s *Server) serve(ctx context.Context, conn Conn, adm *admission, client extension.StationClient) {
	sessCtx, sessCancel := context.WithCancel(ctx)
	sess := &Session{
		server:    s,
		conn:      conn,
		client:    client,
		mailboxID: adm.mailboxID,
		cancel:    sessCancel,
		unacked:   map[uint64]struct{}{},
		done:      make(chan struct{}),
	}
	defer sess.finish()

	nonce := make([]byte, 32)
	if _, err := rand.Read(nonce); err != nil {
		return
	}
	if !sess.send(stationFrame{kind: frameChallenge, nonce: nonce}) {
		return
	}
	payload, binaryMsg, err := conn.Read()
	if err != nil {
		if errors.Is(err, errWSProtocol) {
			sess.close(closeMalformed)
		}
		return
	}
	if !binaryMsg {
		sess.close(closeMalformed)
		return
	}
	f, err := decodeClientFrame(payload)
	if err != nil {
		sess.close(closeMalformed)
		return
	}
	if f.kind != frameHello {
		sess.close(closePolicy)
		return
	}
	proof := make([]byte, 0, len(helloContext)+len(nonce))
	proof = append(proof, helloContext...)
	proof = append(proof, nonce...)
	if !ed25519.Verify(ed25519.PublicKey(f.deviceKey), proof, f.signature) {
		sess.close(closePolicy)
		return
	}
	var subject [extension.SubjectBytes]byte
	copy(subject[:], f.deviceKey)
	switch err := client.Reserve(sessCtx, subject); {
	case err == nil:
	case errors.Is(err, extension.ErrSubjectMismatch):
		sess.close(closeSubjectMismatch)
		return
	case errors.Is(err, extension.ErrRefused):
		// Refusal while the credential's bind window is still open confirms
		// revocation; a credential that already expired cannot distinguish
		// it from a closed bind window, so that refusal is not cached.
		if adm.notAfter > time.Now().Unix() {
			s.revoke(sess.mailboxID)
		}
		sess.close(closeRevoked)
		return
	default:
		// Transient station or storage failure: retryable by reconnect,
		// and never cached as a revocation.
		sess.close(1011)
		return
	}
	s.mu.Lock()
	prev := s.ready[sess.mailboxID]
	s.ready[sess.mailboxID] = sess
	s.mu.Unlock()
	if prev != nil {
		prev.close(closeSuperseded)
	}
	go sess.watchRevocation(sessCtx)
	if !sess.send(stationFrame{kind: frameReady, mailboxID: sess.mailboxID[:]}) {
		return
	}
	go sess.deliver(sessCtx)
	sess.readLoop(sessCtx)
}

// finish stops the delivery loop and unregisters the session; it also
// answers a client-initiated close with a normal close frame.
func (sess *Session) finish() {
	sess.close(1000)
	sess.server.mu.Lock()
	if sess.server.ready[sess.mailboxID] == sess {
		delete(sess.server.ready, sess.mailboxID)
	}
	sess.server.mu.Unlock()
}

// close terminates the socket once with a WebSocket close code. The
// session context is canceled first so a native call in flight is
// interrupted with the session.
func (sess *Session) close(code int) {
	sess.closeOnce.Do(func() {
		sess.cancel()
		sess.conn.Close(code)
		close(sess.done)
	})
}

// send writes one station frame; a failed write drops the socket like the
// mainline's 1011 path, leaving stored packets for the next connection.
func (sess *Session) send(f stationFrame) bool {
	sess.writeMu.Lock()
	err := sess.conn.Write(encodeStationFrame(f))
	sess.writeMu.Unlock()
	if err != nil {
		sess.close(1011)
		return false
	}
	return true
}

func (sess *Session) readLoop(ctx context.Context) {
	for {
		payload, binaryMsg, err := sess.conn.Read()
		if err != nil {
			if errors.Is(err, errWSProtocol) {
				sess.close(closeMalformed)
			}
			return
		}
		if !binaryMsg {
			sess.close(closeMalformed)
			return
		}
		f, err := decodeClientFrame(payload)
		if err != nil {
			sess.close(closeMalformed)
			return
		}
		switch f.kind {
		case frameSend:
			sess.mu.Lock()
			if sess.pending >= maxOutstandingSends {
				sess.mu.Unlock()
				sess.close(closePolicy)
				return
			}
			sess.pending++
			sess.mu.Unlock()
			go sess.submit(ctx, f)
		case frameAck:
			switch err := sess.client.Settle(ctx, []uint64{f.sequence}); {
			case errors.Is(err, extension.ErrRefused):
				sess.server.revoke(sess.mailboxID)
				sess.close(closeRevoked)
				return
			case err != nil:
				// Settlement is unconfirmed: close so reconnect replays the
				// packet instead of releasing the in-flight slot early.
				sess.close(1011)
				return
			}
			sess.mu.Lock()
			delete(sess.unacked, f.sequence)
			sess.drainedSent = false
			sess.mu.Unlock()
		default:
			sess.close(closePolicy)
			return
		}
	}
}

// submit stores one packet and answers one result frame with the mainline
// outcome/failure-class vocabulary.
func (sess *Session) submit(ctx context.Context, f clientFrame) {
	defer func() {
		sess.mu.Lock()
		sess.pending--
		sess.mu.Unlock()
	}()
	result := stationFrame{kind: frameResult, requestID: f.requestID}
	var handle [extension.HandleBytes]byte
	copy(handle[:], f.handle)
	submit, err := sess.client.Submit(ctx, handle, f.packet)
	switch {
	case err != nil:
		result.outcome = outcomeTransient
		result.failureClass = failInternalUnavailable
		result.hasFailureClass = true
	default:
		result.outcome = uint64(submit.Outcome)
		if submit.Outcome != extension.SubmitAccepted {
			result.hasFailureClass = true
			switch submit.Reason {
			case extension.SubmitReasonTargetUnavailable:
				result.failureClass = failTargetUnavailable
			case extension.SubmitReasonMailboxFull:
				result.failureClass = failMailboxFull
			default:
				result.failureClass = failInternalUnavailable
			}
		}
	}
	sess.send(result)
}

// watchRevocation keeps revocation detection independent of the socket:
// a peer that stops reading can hold a delivery write blocked indefinitely,
// and the session would never reach the station's next refusal on its own.
// The capacity poll detects the revoke and closes the transport out from
// under any stalled write; the delivery loop's own claim covers the
// unblocked path.
func (sess *Session) watchRevocation(ctx context.Context) {
	for {
		select {
		case <-sess.done:
			return
		case <-ctx.Done():
			return
		case <-time.After(deliverPollInterval):
		}
		if _, _, err := sess.client.Capacity(ctx); errors.Is(err, extension.ErrRefused) {
			sess.server.revoke(sess.mailboxID)
			sess.close(closeRevoked)
			return
		}
	}
}

// deliver replays unsettled packets into the socket's in-flight window and
// emits drained once the mailbox has nothing left — the mainline fill()
// semantics driven by a poll since the store lives in another process.
func (sess *Session) deliver(ctx context.Context) {
	for {
		sess.mu.Lock()
		room := extension.InFlightWindow - len(sess.unacked)
		if room < 0 {
			room = 0
		}
		// Poll every cycle — even with a full delivery window — so a
		// revoked mailbox is detected instead of idling forever on
		// unacknowledged deliveries.
		exclude := make([]uint64, 0, len(sess.unacked))
		for seq := range sess.unacked {
			exclude = append(exclude, seq)
		}
		packets, err := sess.client.Claim(ctx, exclude, room)
		if err != nil {
			sess.mu.Unlock()
			if errors.Is(err, extension.ErrRefused) {
				sess.server.revoke(sess.mailboxID)
				sess.close(closeRevoked)
				return
			}
		} else {
			for _, p := range packets {
				sess.unacked[p.Sequence] = struct{}{}
			}
			if len(packets) > 0 {
				sess.drainedSent = false
			}
			sess.mu.Unlock()
			for _, p := range packets {
				if !sess.send(stationFrame{
					kind:     frameDeliver,
					sequence: p.Sequence,
					handle:   p.Handle[:],
					packet:   p.Body,
				}) {
					return
				}
			}
			sess.mu.Lock()
			drained := len(sess.unacked) == 0 && !sess.drainedSent
			if drained {
				sess.drainedSent = true
			}
			sess.mu.Unlock()
			if drained && !sess.send(stationFrame{kind: frameDrained}) {
				return
			}
		}
		select {
		case <-sess.done:
			return
		case <-ctx.Done():
			return
		case <-time.After(deliverPollInterval):
		}
	}
}
