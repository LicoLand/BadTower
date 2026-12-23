// The native HTTP binding: the station's own protocol-neutral mailbox
// contract, usable without any compatibility listener. Every /v1/native route
// is admitted by the same btm1 bearer credential; request and response bodies
// are fixed opaque binary fields — no text, no negotiation.
//
//	POST /v1/native/reserve   body: subject(32)
//	                          → 200 bound | 403 closed | 409 different subject | 503
//	POST /v1/native/submit    body: handle(32) ‖ packet(1..524288)
//	                          → 200 body: outcome(1) ‖ reason(1)
//	POST /v1/native/claim     body: limit(1) ‖ count(1) ‖ sequence(u64 BE)×
//	                          → 200 body: count(1) ‖ [sequence(u64 BE) ‖
//	                            handle(32) ‖ length(u32 BE) ‖ body]× | 403 | 503
//	POST /v1/native/settle    body: count(1) ‖ sequence(u64 BE)× → 204 | 403 | 503
//	GET  /v1/native/capacity  → 200 body: capacityBytes(u64 BE) ‖
//	                            databaseBytes(u64 BE) | 403 | 503
//	GET  /v1/native/version   → 200 body: major(u16 BE) ‖ minor(u16 BE) ‖
//	                            revision(u16 BE) ‖ reserved(u16 BE)
//	POST /v1/revoke           body: mailboxId(16) ‖ HMAC(key,"btr1"‖mailboxId)
//	GET  /healthz             → "ok\n", unauthenticated liveness
//
// Reserve binds the credential's mailbox to one opaque subject; Submit routes
// by the handle's first 16 bytes to the target mailbox; Claim and Settle act
// on the credential's own mailbox and require it to be bound. A 403 is a
// stable refusal of the mailbox itself — unbound, revoked, or a closed bind
// window — while a 503 reports transient storage failure and is safe to
// retry; nothing durable is decided by a 503.
package mailbox

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"io"
	"net/http"
)

const (
	credentialPrefix   = "btm1."
	credentialBytes    = 56 // mailboxId(16) ‖ notAfter(8) ‖ hmac(32)
	revokeBodyBytes    = 48 // mailboxId(16) ‖ hmac(32)
	submitMaxBytes     = HandleBytes + MaxPacketBytes
	claimMaxBytes      = 2 + InFlightWindow*8
	settleMaxBytes     = 1 + InFlightWindow*8
	octetStream        = "application/octet-stream"
	nativeRoutePrefix  = "/v1/native/"
	forwardedProtoHead = "X-Forwarded-Proto"
)

// ContractVersion is the native contract compatibility identifier. Clients
// negotiate on major.minor; revision only records editorial or non-wire
// corrections.
var ContractVersion = struct {
	Major    uint16
	Minor    uint16
	Revision uint16
}{Major: 1, Minor: 0, Revision: 0}

const (
	outcomeAccepted  = 0
	outcomeRejected  = 1
	outcomeTransient = 2
)

const (
	reasonNone                = 255
	reasonInvalidRequest      = 0
	reasonTargetUnavailable   = 1
	reasonPacketTooLarge      = 2
	reasonMailboxFull         = 3
	reasonInternalUnavailable = 4
)

// HandlerOptions configures the native contract HTTP surface.
type HandlerOptions struct {
	// StationKey is the 32-byte HMAC key that mints btm1 credentials and btr1
	// revocation bodies. It never leaves the verifier.
	StationKey []byte
	// AllowPlaintext permits non-TLS requests; deployments terminate TLS and
	// refuse plaintext unless this is set.
	AllowPlaintext bool
}

// NewHandler serves the native contract surface over one Store.
func NewHandler(store *Store, opts HandlerOptions) (http.Handler, error) {
	if len(opts.StationKey) != 32 {
		return nil, errInvalidStationKey
	}
	h := &handler{store: store, opts: opts}
	return http.HandlerFunc(h.serve), nil
}

var errInvalidStationKey = errorString("mailbox: station key must be 32 bytes")

type errorString string

func (e errorString) Error() string { return string(e) }

type handler struct {
	store *Store
	opts  HandlerOptions
}

type admission struct {
	mailboxID [MailboxIDBytes]byte
	notAfter  int64
}

var securityHeaders = map[string]string{
	"Cache-Control":          "no-store",
	"Referrer-Policy":        "no-referrer",
	"X-Content-Type-Options": "nosniff",
}

func secure(w http.ResponseWriter) {
	for name, value := range securityHeaders {
		w.Header().Set(name, value)
	}
	w.Header().Del("Access-Control-Allow-Origin")
}

func emptyNoStore(w http.ResponseWriter, status int) {
	secure(w)
	w.WriteHeader(status)
}

func octetResponse(w http.ResponseWriter, status int, body []byte) {
	secure(w)
	w.Header().Set("Content-Type", octetStream)
	w.WriteHeader(status)
	w.Write(body)
}

// effectiveScheme reports the request's wire scheme: the standard proxy
// header when present, otherwise the transport's own TLS state.
func effectiveScheme(r *http.Request) string {
	if proto := r.Header.Get(forwardedProtoHead); proto != "" {
		return proto
	}
	if r.TLS != nil {
		return "https"
	}
	return "http"
}

func (h *handler) serve(w http.ResponseWriter, r *http.Request) {
	if effectiveScheme(r) != "https" && !h.opts.AllowPlaintext {
		emptyNoStore(w, http.StatusForbidden)
		return
	}
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/healthz":
		secure(w)
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		io.WriteString(w, "ok\n")
	case r.Method == http.MethodPost && r.URL.Path == "/v1/revoke":
		h.serveRevoke(w, r)
	case len(r.URL.Path) > len(nativeRoutePrefix) &&
		r.URL.Path[:len(nativeRoutePrefix)] == nativeRoutePrefix:
		h.serveNative(w, r)
	default:
		emptyNoStore(w, http.StatusNotFound)
	}
}

func (h *handler) sign(parts ...[]byte) []byte {
	mac := hmac.New(sha256.New, h.opts.StationKey)
	for _, part := range parts {
		mac.Write(part)
	}
	return mac.Sum(nil)
}

// verifyBearer checks an `Authorization: Bearer btm1.<…>` header in constant
// time. Every failure is indistinguishable.
func (h *handler) verifyBearer(r *http.Request) (*admission, bool) {
	token := r.Header.Get("Authorization")
	if len(token) <= len("Bearer ") || token[:len("Bearer ")] != "Bearer " {
		return nil, false
	}
	token = token[len("Bearer "):]
	if len(token) <= len(credentialPrefix) || token[:len(credentialPrefix)] != credentialPrefix {
		return nil, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(token[len(credentialPrefix):])
	if err != nil || len(raw) != credentialBytes {
		return nil, false
	}
	var mailboxID [MailboxIDBytes]byte
	copy(mailboxID[:], raw[:MailboxIDBytes])
	notAfter := int64(binary.BigEndian.Uint64(raw[MailboxIDBytes : MailboxIDBytes+8]))
	expected := h.sign([]byte("btm1"), raw[:MailboxIDBytes], raw[MailboxIDBytes:MailboxIDBytes+8])
	if subtle.ConstantTimeCompare(expected, raw[MailboxIDBytes+8:]) != 1 {
		return nil, false
	}
	return &admission{mailboxID: mailboxID, notAfter: notAfter}, true
}

// verifyRevocation checks a revocation body
// (mailboxId ‖ HMAC(key,"btr1"‖mailboxId)) and returns the destroyed mailbox.
func (h *handler) verifyRevocation(body []byte) ([MailboxIDBytes]byte, bool) {
	var mailboxID [MailboxIDBytes]byte
	if len(body) != revokeBodyBytes {
		return mailboxID, false
	}
	copy(mailboxID[:], body[:MailboxIDBytes])
	expected := h.sign([]byte("btr1"), body[:MailboxIDBytes])
	if subtle.ConstantTimeCompare(expected, body[MailboxIDBytes:]) != 1 {
		return mailboxID, false
	}
	return mailboxID, true
}

func (h *handler) serveRevoke(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Content-Type") != octetStream {
		emptyNoStore(w, http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, revokeBodyBytes+1))
	if err != nil {
		emptyNoStore(w, http.StatusUnauthorized)
		return
	}
	mailboxID, ok := h.verifyRevocation(body)
	if !ok {
		emptyNoStore(w, http.StatusUnauthorized)
		return
	}
	if err := h.store.Revoke(mailboxID); err != nil {
		emptyNoStore(w, http.StatusServiceUnavailable)
		return
	}
	emptyNoStore(w, http.StatusNoContent)
}

// readBody enforces the closed octet-stream content type and the route's body
// ceiling. A violation or overlong body returns ok=false → caller answers 400.
func readBody(w http.ResponseWriter, r *http.Request, maxBytes int) ([]byte, bool) {
	if r.Header.Get("Content-Type") != octetStream {
		return nil, false
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, int64(maxBytes)+1))
	if err != nil || len(body) > maxBytes {
		return nil, false
	}
	return body, true
}

func u64list(body []byte, offset, count int) []uint64 {
	out := make([]uint64, count)
	for i := 0; i < count; i++ {
		out[i] = binary.BigEndian.Uint64(body[offset+i*8:])
	}
	return out
}

func (h *handler) serveNative(w http.ResponseWriter, r *http.Request) {
	seen, ok := h.verifyBearer(r)
	if !ok {
		emptyNoStore(w, http.StatusUnauthorized)
		return
	}
	own := seen.mailboxID

	switch {
	case r.Method == http.MethodGet && r.URL.Path == nativeRoutePrefix+"version":
		body := make([]byte, 8)
		binary.BigEndian.PutUint16(body[0:], ContractVersion.Major)
		binary.BigEndian.PutUint16(body[2:], ContractVersion.Minor)
		binary.BigEndian.PutUint16(body[4:], ContractVersion.Revision)
		octetResponse(w, http.StatusOK, body)

	case r.Method == http.MethodPost && r.URL.Path == nativeRoutePrefix+"reserve":
		subject, ok := readBody(w, r, SubjectBytes)
		if !ok || len(subject) != SubjectBytes {
			emptyNoStore(w, http.StatusBadRequest)
			return
		}
		var fixed [SubjectBytes]byte
		copy(fixed[:], subject)
		result, err := h.store.Reserve(own, fixed, seen.notAfter)
		if err != nil {
			emptyNoStore(w, http.StatusServiceUnavailable)
			return
		}
		switch result {
		case ReserveBound:
			emptyNoStore(w, http.StatusOK)
		case ReserveSubjectMismatch:
			emptyNoStore(w, http.StatusConflict)
		default:
			emptyNoStore(w, http.StatusForbidden)
		}

	case r.Method == http.MethodPost && r.URL.Path == nativeRoutePrefix+"submit":
		payload, ok := readBody(w, r, submitMaxBytes)
		if !ok || len(payload) <= HandleBytes {
			emptyNoStore(w, http.StatusBadRequest)
			return
		}
		var handle [HandleBytes]byte
		copy(handle[:], payload[:HandleBytes])
		var target [MailboxIDBytes]byte
		copy(target[:], handle[:MailboxIDBytes])
		result, err := h.store.SubmitFrom(own, target, handle, payload[HandleBytes:])
		if err != nil {
			result = SubmitResult{Outcome: SubmitTransient, Reason: SubmitReasonInternalUnavailable}
		}
		octetResponse(w, http.StatusOK, encodeSubmitResult(result))

	case r.Method == http.MethodPost && r.URL.Path == nativeRoutePrefix+"claim":
		payload, ok := readBody(w, r, claimMaxBytes)
		if !ok || len(payload) < 2 {
			emptyNoStore(w, http.StatusBadRequest)
			return
		}
		limit, count := int(payload[0]), int(payload[1])
		if limit > InFlightWindow || len(payload) != 2+count*8 {
			emptyNoStore(w, http.StatusBadRequest)
			return
		}
		packets, bound, err := h.store.Claim(own, u64list(payload, 2, count), limit)
		if err != nil {
			emptyNoStore(w, http.StatusServiceUnavailable)
			return
		}
		if !bound {
			emptyNoStore(w, http.StatusForbidden)
			return
		}
		octetResponse(w, http.StatusOK, encodePackets(packets))

	case r.Method == http.MethodPost && r.URL.Path == nativeRoutePrefix+"settle":
		payload, ok := readBody(w, r, settleMaxBytes)
		if !ok || len(payload) < 1 {
			emptyNoStore(w, http.StatusBadRequest)
			return
		}
		count := int(payload[0])
		if len(payload) != 1+count*8 {
			emptyNoStore(w, http.StatusBadRequest)
			return
		}
		settled, err := h.store.Settle(own, u64list(payload, 1, count))
		if err != nil {
			emptyNoStore(w, http.StatusServiceUnavailable)
			return
		}
		if !settled {
			emptyNoStore(w, http.StatusForbidden)
			return
		}
		emptyNoStore(w, http.StatusNoContent)

	case r.Method == http.MethodGet && r.URL.Path == nativeRoutePrefix+"capacity":
		capacityBytes, databaseBytes, bound, err := h.store.CapacityInfo(own)
		if err != nil {
			emptyNoStore(w, http.StatusServiceUnavailable)
			return
		}
		if !bound {
			emptyNoStore(w, http.StatusForbidden)
			return
		}
		body := make([]byte, 16)
		binary.BigEndian.PutUint64(body[0:], capacityBytes)
		binary.BigEndian.PutUint64(body[8:], databaseBytes)
		octetResponse(w, http.StatusOK, body)

	default:
		emptyNoStore(w, http.StatusNotFound)
	}
}

func encodeSubmitResult(result SubmitResult) []byte {
	var outcome, reason byte
	switch result.Outcome {
	case SubmitAccepted:
		outcome, reason = outcomeAccepted, reasonNone
	case SubmitRejected:
		outcome = outcomeRejected
		switch result.Reason {
		case SubmitReasonTargetUnavailable:
			reason = reasonTargetUnavailable
		default:
			reason = reasonInvalidRequest
		}
	default:
		outcome = outcomeTransient
		switch result.Reason {
		case SubmitReasonMailboxFull:
			reason = reasonMailboxFull
		default:
			reason = reasonInternalUnavailable
		}
	}
	return []byte{outcome, reason}
}

func encodePackets(packets []Packet) []byte {
	total := 1
	for _, packet := range packets {
		total += 8 + HandleBytes + 4 + len(packet.Body)
	}
	out := make([]byte, total)
	out[0] = byte(len(packets))
	at := 1
	for _, packet := range packets {
		binary.BigEndian.PutUint64(out[at:], packet.Sequence)
		at += 8
		copy(out[at:], packet.Handle[:])
		at += HandleBytes
		binary.BigEndian.PutUint32(out[at:], uint32(len(packet.Body)))
		at += 4
		copy(out[at:], packet.Body)
		at += len(packet.Body)
	}
	return out
}
