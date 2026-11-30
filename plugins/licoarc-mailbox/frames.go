// Mailbox transport v1 frame codec: eight deterministic-CBOR closed maps
// over the canonical codec, byte-for-byte the mainline
// licoarc.mailbox.v1 grammar. Label 0 is the frame type; every other label
// is closed per type — an unknown, duplicate, unordered or wrongly-sized
// member, or any trailing byte, rejects the whole frame.
package licoarcmailbox

const (
	// maxPacketBytes is the mainline MAX_PACKET_BYTES packet ceiling.
	maxPacketBytes = 524288
	// maxFrameBytes is the mainline MAX_FRAME_BYTES wire ceiling.
	maxFrameBytes = maxPacketBytes + 128
)

// Frame types: label 0 values on the closed grammar.
const (
	frameHello = 1
	frameSend  = 2
	frameAck   = 3

	frameChallenge = 16
	frameReady     = 17
	frameResult    = 18
	frameDeliver   = 19
	frameDrained   = 20
)

// Result outcome and failure-class vocabulary, exactly the mainline's.
const (
	outcomeAccepted  = 0
	outcomeRejected  = 1
	outcomeTransient = 2

	failTargetUnavailable   = 1
	failMailboxFull         = 3
	failInternalUnavailable = 4
	maxRetryAfter           = 60000
	maxRequestID            = 4294967295
)

// clientFrame is one decoded client-direction frame.
type clientFrame struct {
	kind      uint64
	requestID uint64
	sequence  uint64
	deviceKey []byte
	signature []byte
	handle    []byte
	packet    []byte
}

// stationFrame is one decoded or to-be-encoded station-direction frame.
type stationFrame struct {
	kind            uint64
	requestID       uint64
	outcome         uint64
	failureClass    uint64
	hasFailureClass bool
	retryAfterMs    uint64
	hasRetryAfter   bool
	nonce           []byte
	mailboxID       []byte
	sequence        uint64
	handle          []byte
	packet          []byte
}

func entries(buf []byte) (map[uint64][]byte, error) {
	if len(buf) > maxFrameBytes {
		return nil, cborError("oversized frame")
	}
	reader := &cborReader{buf: buf}
	list, err := reader.mapEntries()
	if err != nil {
		return nil, err
	}
	out := make(map[uint64][]byte, len(list))
	for _, entry := range list {
		out[entry.key] = entry.value
	}
	if err := reader.end(); err != nil {
		return nil, err
	}
	return out, nil
}

func uintAt(m map[uint64][]byte, label, max uint64) (uint64, error) {
	raw, ok := m[label]
	if !ok {
		return 0, cborError("missing label")
	}
	reader := &cborReader{buf: raw}
	value, err := reader.uint()
	if err != nil {
		return 0, err
	}
	if value > max {
		return 0, cborError("uint out of range")
	}
	return value, nil
}

func bytesAt(m map[uint64][]byte, label uint64, min, max int) ([]byte, error) {
	raw, ok := m[label]
	if !ok {
		return nil, cborError("missing label")
	}
	reader := &cborReader{buf: raw}
	value, err := reader.bytes()
	if err != nil {
		return nil, err
	}
	if len(value) < min || len(value) > max {
		return nil, cborError("bstr out of range")
	}
	return value, nil
}

func requireLabels(m map[uint64][]byte, allowed ...uint64) error {
	for key := range m {
		ok := false
		for _, label := range allowed {
			if key == label {
				ok = true
				break
			}
		}
		if !ok {
			return cborError("unknown label")
		}
	}
	return nil
}

// decodeClientFrame decodes one hello/send/ack frame, rejecting every
// deviation the mainline codec rejects.
func decodeClientFrame(buf []byte) (clientFrame, error) {
	m, err := entries(buf)
	if err != nil {
		return clientFrame{}, err
	}
	kind, err := uintAt(m, 0, maxSafeInt)
	if err != nil {
		return clientFrame{}, err
	}
	switch kind {
	case frameHello:
		if err := requireLabels(m, 0, 1, 2); err != nil {
			return clientFrame{}, err
		}
		key, err := bytesAt(m, 1, 32, 32)
		if err != nil {
			return clientFrame{}, err
		}
		sig, err := bytesAt(m, 2, 64, 64)
		if err != nil {
			return clientFrame{}, err
		}
		return clientFrame{kind: kind, deviceKey: key, signature: sig}, nil
	case frameSend:
		if err := requireLabels(m, 0, 1, 2, 3); err != nil {
			return clientFrame{}, err
		}
		requestID, err := uintAt(m, 1, maxRequestID)
		if err != nil {
			return clientFrame{}, err
		}
		handle, err := bytesAt(m, 2, 32, 32)
		if err != nil {
			return clientFrame{}, err
		}
		packet, err := bytesAt(m, 3, 1, maxPacketBytes)
		if err != nil {
			return clientFrame{}, err
		}
		return clientFrame{kind: kind, requestID: requestID, handle: handle, packet: packet}, nil
	case frameAck:
		if err := requireLabels(m, 0, 1); err != nil {
			return clientFrame{}, err
		}
		sequence, err := uintAt(m, 1, maxSafeInt)
		if err != nil {
			return clientFrame{}, err
		}
		return clientFrame{kind: kind, sequence: sequence}, nil
	default:
		return clientFrame{}, cborError("unknown client frame type")
	}
}

// decodeStationFrame decodes one station-direction frame; the test client
// uses it to assert the wire grammar byte-for-byte.
func decodeStationFrame(buf []byte) (stationFrame, error) {
	m, err := entries(buf)
	if err != nil {
		return stationFrame{}, err
	}
	kind, err := uintAt(m, 0, maxSafeInt)
	if err != nil {
		return stationFrame{}, err
	}
	switch kind {
	case frameChallenge:
		if err := requireLabels(m, 0, 1); err != nil {
			return stationFrame{}, err
		}
		nonce, err := bytesAt(m, 1, 32, 32)
		if err != nil {
			return stationFrame{}, err
		}
		return stationFrame{kind: kind, nonce: nonce}, nil
	case frameReady:
		if err := requireLabels(m, 0, 1); err != nil {
			return stationFrame{}, err
		}
		mailboxID, err := bytesAt(m, 1, 16, 16)
		if err != nil {
			return stationFrame{}, err
		}
		return stationFrame{kind: kind, mailboxID: mailboxID}, nil
	case frameResult:
		if err := requireLabels(m, 0, 1, 2, 3, 4); err != nil {
			return stationFrame{}, err
		}
		requestID, err := uintAt(m, 1, maxRequestID)
		if err != nil {
			return stationFrame{}, err
		}
		outcome, err := uintAt(m, 2, 2)
		if err != nil {
			return stationFrame{}, err
		}
		frame := stationFrame{kind: kind, requestID: requestID, outcome: outcome}
		if _, ok := m[3]; ok {
			failureClass, err := uintAt(m, 3, 4)
			if err != nil {
				return stationFrame{}, err
			}
			frame.failureClass, frame.hasFailureClass = failureClass, true
		}
		if _, ok := m[4]; ok {
			retryAfter, err := uintAt(m, 4, maxRetryAfter)
			if err != nil {
				return stationFrame{}, err
			}
			frame.retryAfterMs, frame.hasRetryAfter = retryAfter, true
		}
		return frame, nil
	case frameDeliver:
		if err := requireLabels(m, 0, 1, 2, 3); err != nil {
			return stationFrame{}, err
		}
		sequence, err := uintAt(m, 1, maxSafeInt)
		if err != nil {
			return stationFrame{}, err
		}
		handle, err := bytesAt(m, 2, 32, 32)
		if err != nil {
			return stationFrame{}, err
		}
		packet, err := bytesAt(m, 3, 1, maxPacketBytes)
		if err != nil {
			return stationFrame{}, err
		}
		return stationFrame{kind: kind, sequence: sequence, handle: handle, packet: packet}, nil
	case frameDrained:
		if err := requireLabels(m, 0); err != nil {
			return stationFrame{}, err
		}
		return stationFrame{kind: kind}, nil
	default:
		return stationFrame{}, cborError("unknown station frame type")
	}
}

// encodeClientFrame encodes one client-direction frame; the test client
// uses it to drive the session.
func encodeClientFrame(f clientFrame) []byte {
	w := &cborWriter{}
	switch f.kind {
	case frameHello:
		w.mapHeader(3)
		w.uint(0)
		w.uint(frameHello)
		w.uint(1)
		w.bytes(f.deviceKey)
		w.uint(2)
		w.bytes(f.signature)
	case frameSend:
		w.mapHeader(4)
		w.uint(0)
		w.uint(frameSend)
		w.uint(1)
		w.uint(f.requestID)
		w.uint(2)
		w.bytes(f.handle)
		w.uint(3)
		w.bytes(f.packet)
	case frameAck:
		w.mapHeader(2)
		w.uint(0)
		w.uint(frameAck)
		w.uint(1)
		w.uint(f.sequence)
	}
	return w.out
}

// encodeStationFrame encodes one station-direction frame, byte-for-byte the
// mainline encoder's output.
func encodeStationFrame(f stationFrame) []byte {
	w := &cborWriter{}
	switch f.kind {
	case frameChallenge:
		w.mapHeader(2)
		w.uint(0)
		w.uint(frameChallenge)
		w.uint(1)
		w.bytes(f.nonce)
	case frameReady:
		w.mapHeader(2)
		w.uint(0)
		w.uint(frameReady)
		w.uint(1)
		w.bytes(f.mailboxID)
	case frameResult:
		extra := uint64(0)
		if f.hasFailureClass {
			extra++
		}
		if f.hasRetryAfter {
			extra++
		}
		w.mapHeader(3 + extra)
		w.uint(0)
		w.uint(frameResult)
		w.uint(1)
		w.uint(f.requestID)
		w.uint(2)
		w.uint(f.outcome)
		if f.hasFailureClass {
			w.uint(3)
			w.uint(f.failureClass)
		}
		if f.hasRetryAfter {
			w.uint(4)
			w.uint(f.retryAfterMs)
		}
	case frameDeliver:
		w.mapHeader(4)
		w.uint(0)
		w.uint(frameDeliver)
		w.uint(1)
		w.uint(f.sequence)
		w.uint(2)
		w.bytes(f.handle)
		w.uint(3)
		w.bytes(f.packet)
	case frameDrained:
		w.mapHeader(1)
		w.uint(0)
		w.uint(frameDrained)
	}
	return w.out
}
