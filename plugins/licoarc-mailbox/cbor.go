// Minimal deterministic-CBOR codec for the mailbox transport v1 frame
// grammar, byte-for-byte the mainline codec contract.
//
// Admitted: definite shortest unsigned integers, definite byte strings,
// definite arrays, and unsigned-key maps in strictly ascending label order.
// Rejected: tags, text, floats, indefinite lengths, non-shortest integers,
// duplicate or unordered labels, unsafe integers, and trailing bytes.
package licoarcmailbox

import (
	"encoding/binary"
	"errors"
)

// cborError reports one grammar violation; the session maps it to close 1002.
type cborError string

func (e cborError) Error() string { return "cbor: " + string(e) }

const maxSafeInt = uint64(1)<<53 - 1

type cborReader struct {
	buf []byte
	pos int
}

type cborEntry struct {
	key   uint64
	value []byte
}

func (r *cborReader) remaining() int { return len(r.buf) - r.pos }

func (r *cborReader) head() (byte, byte, error) {
	if r.pos >= len(r.buf) {
		return 0, 0, cborError("truncated head")
	}
	b := r.buf[r.pos]
	r.pos++
	return b >> 5, b & 0x1f, nil
}

func (r *cborReader) argument(info byte) (uint64, error) {
	switch {
	case info < 24:
		return uint64(info), nil
	case info == 24:
		if r.pos+1 > len(r.buf) {
			return 0, cborError("truncated argument")
		}
		v := uint64(r.buf[r.pos])
		if v < 24 {
			return 0, cborError("non-shortest integer")
		}
		r.pos++
		return v, nil
	case info == 25:
		if r.pos+2 > len(r.buf) {
			return 0, cborError("truncated argument")
		}
		v := uint64(binary.BigEndian.Uint16(r.buf[r.pos:]))
		if v < 256 {
			return 0, cborError("non-shortest integer")
		}
		r.pos += 2
		return v, nil
	case info == 26:
		if r.pos+4 > len(r.buf) {
			return 0, cborError("truncated argument")
		}
		v := uint64(binary.BigEndian.Uint32(r.buf[r.pos:]))
		if v < 65536 {
			return 0, cborError("non-shortest integer")
		}
		r.pos += 4
		return v, nil
	case info == 27:
		if r.pos+8 > len(r.buf) {
			return 0, cborError("truncated argument")
		}
		v := binary.BigEndian.Uint64(r.buf[r.pos:])
		if v > maxSafeInt {
			return 0, cborError("unsafe integer")
		}
		if v < 4294967296 {
			return 0, cborError("non-shortest integer")
		}
		r.pos += 8
		return v, nil
	default:
		return 0, cborError("reserved or indefinite length")
	}
}

func (r *cborReader) uint() (uint64, error) {
	major, info, err := r.head()
	if err != nil {
		return 0, err
	}
	if major != 0 {
		return 0, cborError("expected unsigned integer")
	}
	return r.argument(info)
}

func (r *cborReader) bytes() ([]byte, error) {
	major, info, err := r.head()
	if err != nil {
		return nil, err
	}
	if major != 2 {
		return nil, cborError("expected byte string")
	}
	n, err := r.argument(info)
	if err != nil {
		return nil, err
	}
	if n > uint64(r.remaining()) {
		return nil, cborError("truncated byte string")
	}
	out := r.buf[r.pos : r.pos+int(n)]
	r.pos += int(n)
	return out, nil
}

// mapEntries reads one definite map whose keys are unsigned integers in
// strictly ascending order. Values are copy-free slices of the buffer.
func (r *cborReader) mapEntries() ([]cborEntry, error) {
	major, info, err := r.head()
	if err != nil {
		return nil, err
	}
	if major != 5 {
		return nil, cborError("expected map")
	}
	count, err := r.argument(info)
	if err != nil {
		return nil, err
	}
	entries := make([]cborEntry, 0, count)
	var previous uint64
	for i := uint64(0); i < count; i++ {
		key, err := r.uint()
		if err != nil {
			return nil, err
		}
		if i > 0 && key <= previous {
			return nil, cborError("unordered or duplicate label")
		}
		previous = key
		start := r.pos
		if err := r.skipValue(); err != nil {
			return nil, err
		}
		entries = append(entries, cborEntry{key: key, value: r.buf[start:r.pos]})
	}
	return entries, nil
}

// skipValue advances past exactly one value without decoding it.
func (r *cborReader) skipValue() error {
	major, info, err := r.head()
	if err != nil {
		return err
	}
	n, err := r.argument(info)
	if err != nil {
		return err
	}
	switch major {
	case 2:
		if n > uint64(r.remaining()) {
			return cborError("truncated byte string")
		}
		r.pos += int(n)
		return nil
	case 4:
		for i := uint64(0); i < n; i++ {
			if err := r.skipValue(); err != nil {
				return err
			}
		}
		return nil
	case 5:
		for i := uint64(0); i < 2*n; i++ {
			if err := r.skipValue(); err != nil {
				return err
			}
		}
		return nil
	case 0:
		return nil
	default:
		return cborError("disallowed major type")
	}
}

func (r *cborReader) end() error {
	if r.remaining() != 0 {
		return cborError("trailing bytes")
	}
	return nil
}

type cborWriter struct {
	out []byte
}

func (w *cborWriter) headWithMajor(major byte, n uint64) {
	switch {
	case n < 24:
		w.out = append(w.out, major<<5|byte(n))
	case n < 256:
		w.out = append(w.out, major<<5|24, byte(n))
	case n < 65536:
		w.out = append(w.out, major<<5|25, byte(n>>8), byte(n))
	case n < 4294967296:
		w.out = append(w.out, major<<5|26, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	default:
		w.out = append(w.out, major<<5|27,
			byte(n>>56), byte(n>>48), byte(n>>40), byte(n>>32),
			byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	}
}

func (w *cborWriter) uint(n uint64)        { w.headWithMajor(0, n) }
func (w *cborWriter) mapHeader(n uint64)   { w.headWithMajor(5, n) }
func (w *cborWriter) bytesHeader(n uint64) { w.headWithMajor(2, n) }
func (w *cborWriter) bytes(b []byte) {
	w.bytesHeader(uint64(len(b)))
	w.out = append(w.out, b...)
}

var errFrameSize = errors.New("cbor: oversized frame")
