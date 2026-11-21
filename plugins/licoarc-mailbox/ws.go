package licoarcmailbox

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// errWSProtocol marks a WebSocket-level violation; the session maps it to
// close 1002 like the mainline's malformed path.
var errWSProtocol = errors.New("websocket: protocol violation")

// errWSClosed refuses new data writes once closure has begun.
var errWSClosed = errors.New("websocket: closed")

// errWSDesynced refuses writes after a partial frame left the wire
// position unknown; more bytes would only corrupt the stream further.
var errWSDesynced = errors.New("websocket: stream desynchronized")

// closeWriteGrace bounds the best-effort close frame send before the
// transport drops; a stalled peer cannot hold the socket open past it.
const closeWriteGrace = 100 * time.Millisecond

// isMailboxUpgrade reports whether a request is this listener's
// `/v1/mailbox` upgrade: a websocket upgrade carrying the
// licoarc.mailbox.v1 subprotocol token.
func isMailboxUpgrade(r *http.Request) bool {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		return false
	}
	for _, part := range strings.Split(r.Header.Get("Sec-WebSocket-Protocol"), ",") {
		if strings.TrimSpace(part) == Subprotocol {
			return true
		}
	}
	return false
}

// ServeWebSocket upgrades HTTP requests on the listener and runs sessions.
func (s *Server) ServeWebSocket(ctx context.Context, listener net.Listener) error {
	server := &http.Server{Handler: s.handler(ctx)}
	go func() { <-ctx.Done(); server.Close() }()
	err := server.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// upgrade completes the RFC 6455 handshake and answers the negotiated
// licoarc.mailbox.v1 subprotocol like the mainline's accept().
func upgrade(w http.ResponseWriter, r *http.Request) (*wsConn, error) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
		return nil, errors.New("hijack unsupported")
	}
	key := r.Header.Get("Sec-Websocket-Key")
	if key == "" {
		http.Error(w, "missing key", http.StatusBadRequest)
		return nil, errors.New("missing key")
	}
	conn, buffered, err := hijacker.Hijack()
	if err != nil {
		return nil, err
	}
	sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	_, err = buffered.WriteString("HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + base64.StdEncoding.EncodeToString(sum[:]) + "\r\n" +
		"Sec-WebSocket-Protocol: " + Subprotocol + "\r\n\r\n")
	if err != nil {
		conn.Close()
		return nil, err
	}
	if err := buffered.Flush(); err != nil {
		conn.Close()
		return nil, err
	}
	return &wsConn{conn: conn, r: buffered.Reader}, nil
}

// wsConn is a minimal RFC 6455 server-side socket. Client frames must be
// masked; fragmented data messages are reassembled up to the mailbox frame
// bound, and every write — data and control alike — serializes under one
// lock so control bytes can never interleave inside a data frame.
type wsConn struct {
	conn    net.Conn
	r       *bufio.Reader
	wmu     sync.Mutex
	closing atomic.Bool
	// desynced records a frame write interrupted mid-frame (guarded by
	// wmu): the wire state is unknown, so queued writes are refused and
	// Close drops the transport outright instead of appending a close
	// frame behind partial bytes.
	desynced bool
}

// readFrame parses one wire frame and returns its FIN bit, opcode and
// unmasked payload. RSV bits, the mask bit, extended lengths and the
// control-frame rules are enforced here.
func (c *wsConn) readFrame() (fin bool, opcode byte, payload []byte, err error) {
	header := make([]byte, 2)
	if _, err := io.ReadFull(c.r, header); err != nil {
		return false, 0, nil, err
	}
	if header[0]&0x70 != 0 {
		return false, 0, nil, errWSProtocol
	}
	fin = header[0]&0x80 != 0
	opcode = header[0] & 0x0f
	length := uint64(header[1] & 0x7f)
	if length == 126 {
		var ext [2]byte
		if _, err := io.ReadFull(c.r, ext[:]); err != nil {
			return false, 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
		if length < 126 {
			return false, 0, nil, errWSProtocol
		}
	} else if length == 127 {
		var ext [8]byte
		if _, err := io.ReadFull(c.r, ext[:]); err != nil {
			return false, 0, nil, err
		}
		if ext[0]&0x80 != 0 {
			return false, 0, nil, errWSProtocol
		}
		length = binary.BigEndian.Uint64(ext[:])
		if length < 65536 {
			return false, 0, nil, errWSProtocol
		}
	}
	if length > maxFrameBytes {
		return false, 0, nil, errWSProtocol
	}
	if header[1]&0x80 == 0 {
		return false, 0, nil, errWSProtocol
	}
	if opcode >= 0x8 && (!fin || length > 125) {
		return false, 0, nil, errWSProtocol
	}
	var mask [4]byte
	if _, err := io.ReadFull(c.r, mask[:]); err != nil {
		return false, 0, nil, err
	}
	payload = make([]byte, length)
	if _, err := io.ReadFull(c.r, payload); err != nil {
		return false, 0, nil, err
	}
	for i := range payload {
		payload[i] ^= mask[i%4]
	}
	return fin, opcode, payload, nil
}

// Read returns one reassembled message. Continuation frames complete a
// fragmented message up to the mailbox frame bound; ping is answered with
// pong, pong is absorbed, and a close frame ends the stream.
func (c *wsConn) Read() ([]byte, bool, error) {
	var message []byte
	var dataOpcode byte
	inMessage := false
	for {
		fin, opcode, payload, err := c.readFrame()
		if err != nil {
			return nil, false, err
		}
		switch opcode {
		case 0x8:
			// A close body is empty or a 2-byte code with a valid value
			// and a UTF-8 reason; anything else is malformed, not a
			// normal disconnect.
			if len(payload) == 1 {
				return nil, false, errWSProtocol
			}
			if len(payload) >= 2 {
				if !validCloseCode(binary.BigEndian.Uint16(payload)) ||
					!utf8.Valid(payload[2:]) {
					return nil, false, errWSProtocol
				}
			}
			return nil, false, io.EOF
		case 0x9: // ping -> pong
			if err := c.writeFrame(0xa, payload); err != nil {
				return nil, false, err
			}
			continue
		case 0xa: // pong
			continue
		case 0x0:
			if !inMessage {
				return nil, false, errWSProtocol
			}
		case 0x1, 0x2:
			if inMessage {
				return nil, false, errWSProtocol
			}
			inMessage = true
			dataOpcode = opcode
		default:
			return nil, false, errWSProtocol
		}
		if len(message)+len(payload) > maxFrameBytes {
			return nil, false, errWSProtocol
		}
		message = append(message, payload...)
		if fin {
			return message, dataOpcode == 0x2, nil
		}
	}
}

// validCloseCode reports whether a close status code is defined for the
// wire: protocol codes 1000–1014 except the reserved 1004/1005/1006, or
// application codes 3000–4999. 1015 is reserved and must never appear.
func validCloseCode(code uint16) bool {
	switch {
	case code >= 3000 && code <= 4999:
		return true
	case code >= 1000 && code <= 1014:
		return code != 1004 && code != 1005 && code != 1006
	}
	return false
}

func (c *wsConn) Write(payload []byte) error { return c.writeFrame(0x2, payload) }

func (c *wsConn) writeFrame(opcode byte, payload []byte) error {
	head := []byte{0x80 | opcode}
	switch {
	case len(payload) < 126:
		head = append(head, byte(len(payload)))
	case len(payload) < 65536:
		head = append(head, 126, byte(len(payload)>>8), byte(len(payload)))
	default:
		head = append(head, 127, 0, 0, 0, 0, byte(len(payload)>>24), byte(len(payload)>>16), byte(len(payload)>>8), byte(len(payload)))
	}
	// The header and payload leave in one transport operation so the
	// write deadline Close expires can never tear the frame between
	// them; an aborted write's total progress then decides whether the
	// stream stayed in sync.
	frame := append(head, payload...)
	c.wmu.Lock()
	defer c.wmu.Unlock()
	// The closure gate and the desync latch are rechecked under the
	// write lock so a write already queued behind an in-flight frame
	// can never reach the transport after closure begins or append
	// bytes to a torn partial frame.
	if c.closing.Load() {
		return errWSClosed
	}
	if c.desynced {
		return errWSDesynced
	}
	if n, err := c.conn.Write(frame); err != nil {
		// A write that failed before its first byte — for example one
		// aborted by the deadline Close expires — left the stream in
		// sync, and a write that put every byte on the wire completed
		// the frame despite its error; only a partial frame corrupts
		// the stream.
		if n > 0 && n < len(frame) {
			c.desynced = true
		}
		return err
	}
	return nil
}

// Close sends a WebSocket close frame carrying the code and closes the
// transport. Closure is not queued behind an in-flight write: expiring the
// write deadline first unblocks a write stalled on a wedged peer, so
// revocation and supersession always tear the socket down. A frame
// interrupted mid-write leaves the stream desynced — the transport drops
// outright instead of appending a close frame behind partial bytes.
func (c *wsConn) Close(code int) error {
	if c.closing.CompareAndSwap(false, true) {
		_ = c.conn.SetWriteDeadline(time.Now())
		c.wmu.Lock()
		if !c.desynced {
			frame := []byte{0x88, 0x02, byte(code >> 8), byte(code)}
			_ = c.conn.SetWriteDeadline(time.Now().Add(closeWriteGrace))
			_, _ = c.conn.Write(frame)
		}
		c.wmu.Unlock()
	}
	return c.conn.Close()
}
