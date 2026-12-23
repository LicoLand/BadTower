// The complete native capability available to an external plugin: the
// mailbox contract's Reserve, Submit, Claim, Settle, capacity, and contract
// version calls over the station's HTTP surface. It deliberately exposes no
// store, scheduler, topology, listener, or process lifecycle.
package extension

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
)

const (
	// MailboxIDBytes is the fixed station mailbox id size.
	MailboxIDBytes = 16
	// SubjectBytes is the fixed opaque subject identifier size.
	SubjectBytes = 32
	// HandleBytes is the fixed packet handle size (mailbox id ‖ tag).
	HandleBytes = 32
	// MaxPacketBytes is the contract ceiling for one packet body.
	MaxPacketBytes = 524288
	// InFlightWindow is the largest claim limit the contract admits.
	InFlightWindow = 16
)

var (
	// ErrCredentialRejected maps HTTP 401: the btm1 credential failed
	// verification.
	ErrCredentialRejected = errors.New("extension: credential rejected")
	// ErrRefused maps HTTP 403: the mailbox is unbound, revoked, or the
	// bind window is closed. It is a stable refusal, never a transient
	// fault, so a caller may durably conclude the mailbox is unavailable.
	ErrRefused = errors.New("extension: refused")
	// ErrUnavailable maps HTTP 503: transient station storage failure.
	// It is retryable and carries no verdict on the mailbox itself.
	ErrUnavailable = errors.New("extension: temporarily unavailable")
	// ErrSubjectMismatch maps HTTP 409: a different subject is bound.
	ErrSubjectMismatch = errors.New("extension: subject mismatch")
	// ErrMalformed maps HTTP 400: the request body violated the contract.
	ErrMalformed = errors.New("extension: malformed request")
)

// SubmitOutcome classifies one Submit attempt.
type SubmitOutcome int

const (
	SubmitAccepted SubmitOutcome = iota
	SubmitRejected
	SubmitTransient
)

// SubmitReason classifies a non-accepted Submit outcome.
type SubmitReason int

const (
	SubmitReasonNone SubmitReason = iota
	SubmitReasonInvalidRequest
	SubmitReasonTargetUnavailable
	SubmitReasonPacketTooLarge
	SubmitReasonMailboxFull
	SubmitReasonInternalUnavailable
)

// SubmitResult is the stable outcome of one Submit.
type SubmitResult struct {
	Outcome SubmitOutcome
	Reason  SubmitReason
}

// Packet is one claimed packet row.
type Packet struct {
	Sequence uint64
	Handle   [HandleBytes]byte
	Body     []byte
}

// ContractVersion is the negotiated compatibility identifier.
type ContractVersion struct {
	Major, Minor, Revision, Reserved uint16
}

// StationClient is the complete native capability available to an external
// plugin.
type StationClient interface {
	Version(ctx context.Context) (ContractVersion, error)
	Reserve(ctx context.Context, subject [SubjectBytes]byte) error
	Submit(ctx context.Context, handle [HandleBytes]byte, packet []byte) (SubmitResult, error)
	Claim(ctx context.Context, exclude []uint64, limit int) ([]Packet, error)
	Settle(ctx context.Context, sequences []uint64) error
	Capacity(ctx context.Context) (capacityBytes, databaseBytes uint64, err error)
}

// Client is a StationClient over the station's HTTP surface, admitted by one
// caller-supplied btm1 bearer credential.
type Client struct {
	base   string
	bearer string
	http   *http.Client
}

// NewClient returns a StationClient rooted at baseURL (for example
// "https://station.example" or "https://127.0.0.1:7443"). httpClient may be
// nil for a default client; callers needing unix sockets or pinned CA
// material supply their own transport.
func NewClient(baseURL, bearer string, httpClient *http.Client) *Client {
	for len(baseURL) > 0 && baseURL[len(baseURL)-1] == '/' {
		baseURL = baseURL[:len(baseURL)-1]
	}
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	return &Client{base: baseURL, bearer: bearer, http: httpClient}
}

func (client *Client) call(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequestWithContext(ctx, method, client.base+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/octet-stream")
	}
	request.Header.Set("Authorization", "Bearer "+client.bearer)
	response, err := client.http.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, int64(1+InFlightWindow)*(8+HandleBytes+4+MaxPacketBytes)))
	if err != nil {
		return 0, nil, err
	}
	return response.StatusCode, raw, nil
}

func statusError(status int) error {
	switch status {
	case http.StatusUnauthorized:
		return ErrCredentialRejected
	case http.StatusForbidden:
		return ErrRefused
	case http.StatusServiceUnavailable:
		return ErrUnavailable
	case http.StatusConflict:
		return ErrSubjectMismatch
	case http.StatusBadRequest:
		return ErrMalformed
	default:
		return fmt.Errorf("extension: unexpected status %d", status)
	}
}

// Version reports the contract compatibility identifier.
func (client *Client) Version(ctx context.Context) (ContractVersion, error) {
	status, body, err := client.call(ctx, http.MethodGet, "/v1/native/version", nil)
	if err != nil {
		return ContractVersion{}, err
	}
	if status != http.StatusOK || len(body) != 8 {
		return ContractVersion{}, statusError(status)
	}
	return ContractVersion{
		Major:    binary.BigEndian.Uint16(body[0:]),
		Minor:    binary.BigEndian.Uint16(body[2:]),
		Revision: binary.BigEndian.Uint16(body[4:]),
		Reserved: binary.BigEndian.Uint16(body[6:]),
	}, nil
}

// Reserve binds the credential's mailbox to one opaque subject: nil means
// bound, ErrSubjectMismatch means a different subject is bound, ErrRefused
// means revoked or bind-window-closed.
func (client *Client) Reserve(ctx context.Context, subject [SubjectBytes]byte) error {
	status, _, err := client.call(ctx, http.MethodPost, "/v1/native/reserve", subject[:])
	if err != nil {
		return err
	}
	if status == http.StatusOK {
		return nil
	}
	return statusError(status)
}

// Submit stores one packet in the handle's target mailbox.
func (client *Client) Submit(ctx context.Context, handle [HandleBytes]byte, packet []byte) (SubmitResult, error) {
	body := make([]byte, 0, HandleBytes+len(packet))
	body = append(body, handle[:]...)
	body = append(body, packet...)
	status, raw, err := client.call(ctx, http.MethodPost, "/v1/native/submit", body)
	if err != nil {
		return SubmitResult{}, err
	}
	if status != http.StatusOK {
		return SubmitResult{}, statusError(status)
	}
	if len(raw) != 2 {
		return SubmitResult{}, fmt.Errorf("extension: submit result is %d bytes", len(raw))
	}
	var result SubmitResult
	switch raw[0] {
	case 0:
		result = SubmitResult{Outcome: SubmitAccepted, Reason: SubmitReasonNone}
	case 1:
		result = SubmitResult{Outcome: SubmitRejected, Reason: SubmitReasonInvalidRequest}
	case 2:
		result = SubmitResult{Outcome: SubmitTransient, Reason: SubmitReasonInternalUnavailable}
	default:
		return SubmitResult{}, fmt.Errorf("extension: unknown submit outcome %d", raw[0])
	}
	switch raw[1] {
	case 0:
		result.Reason = SubmitReasonInvalidRequest
	case 1:
		result.Reason = SubmitReasonTargetUnavailable
	case 2:
		result.Reason = SubmitReasonPacketTooLarge
	case 3:
		result.Reason = SubmitReasonMailboxFull
	case 4:
		result.Reason = SubmitReasonInternalUnavailable
	}
	return result, nil
}

// Claim returns the oldest unsettled packets not in exclude, up to limit.
// ErrRefused reports an unbound or revoked mailbox.
func (client *Client) Claim(ctx context.Context, exclude []uint64, limit int) ([]Packet, error) {
	if limit > InFlightWindow {
		limit = InFlightWindow
	}
	body := make([]byte, 0, 2+len(exclude)*8)
	body = append(body, byte(limit), byte(len(exclude)))
	for _, sequence := range exclude {
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], sequence)
		body = append(body, raw[:]...)
	}
	status, raw, err := client.call(ctx, http.MethodPost, "/v1/native/claim", body)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, statusError(status)
	}
	if len(raw) < 1 {
		return nil, errors.New("extension: claim body truncated")
	}
	count := int(raw[0])
	packets := make([]Packet, 0, count)
	at := 1
	for i := 0; i < count; i++ {
		if at+8+HandleBytes+4 > len(raw) {
			return nil, errors.New("extension: claim packet truncated")
		}
		var packet Packet
		packet.Sequence = binary.BigEndian.Uint64(raw[at:])
		at += 8
		copy(packet.Handle[:], raw[at:at+HandleBytes])
		at += HandleBytes
		length := int(binary.BigEndian.Uint32(raw[at:]))
		at += 4
		if at+length > len(raw) {
			return nil, errors.New("extension: claim packet overruns body")
		}
		packet.Body = append([]byte(nil), raw[at:at+length]...)
		at += length
		packets = append(packets, packet)
	}
	return packets, nil
}

// Settle deletes stored packets by sequence; ErrRefused reports an unbound
// or revoked mailbox.
func (client *Client) Settle(ctx context.Context, sequences []uint64) error {
	body := make([]byte, 0, 1+len(sequences)*8)
	body = append(body, byte(len(sequences)))
	for _, sequence := range sequences {
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], sequence)
		body = append(body, raw[:]...)
	}
	status, _, err := client.call(ctx, http.MethodPost, "/v1/native/settle", body)
	if err != nil {
		return err
	}
	if status == http.StatusNoContent {
		return nil
	}
	return statusError(status)
}

// Capacity reports the configured per-mailbox ceiling and measured stored
// bytes; ErrRefused reports an unbound or revoked mailbox.
func (client *Client) Capacity(ctx context.Context) (uint64, uint64, error) {
	status, raw, err := client.call(ctx, http.MethodGet, "/v1/native/capacity", nil)
	if err != nil {
		return 0, 0, err
	}
	if status != http.StatusOK {
		return 0, 0, statusError(status)
	}
	if len(raw) != 16 {
		return 0, 0, errors.New("extension: capacity body truncated")
	}
	return binary.BigEndian.Uint64(raw[0:]), binary.BigEndian.Uint64(raw[8:]), nil
}
