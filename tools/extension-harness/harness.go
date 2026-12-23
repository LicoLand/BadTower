package extensionharness

import (
	"context"
	"errors"

	extension "github.com/LicoLand/BadTower/pkg/extension/v1"
)

var ErrBudgetExceeded = errors.New("external plugin budget exceeded")

// BoundedClient applies one descriptor's local process budgets around an
// ordinary native Station client. It owns no Station lifecycle and does not
// alter the underlying client's availability when the wrapper is exhausted or
// discarded.
type BoundedClient struct {
	client   extension.StationClient
	active   chan struct{}
	admitted chan struct{}
	maxBytes uint64
}

func NewBoundedClient(client extension.StationClient, descriptor extension.Descriptor) (*BoundedClient, error) {
	if client == nil || descriptor.Validate() != nil {
		return nil, extension.ErrInvalidDescriptor
	}
	return &BoundedClient{
		client:   client,
		active:   make(chan struct{}, descriptor.Budgets.MaxConcurrentCalls),
		admitted: make(chan struct{}, descriptor.Budgets.MaxConcurrentCalls+descriptor.Budgets.MaxQueuedCalls),
		maxBytes: descriptor.Budgets.MaxRequestBytes,
	}, nil
}

func (client *BoundedClient) call(ctx context.Context, requestBytes uint64, invoke func() error) error {
	if requestBytes > client.maxBytes {
		return ErrBudgetExceeded
	}
	select {
	case client.admitted <- struct{}{}:
	default:
		return ErrBudgetExceeded
	}
	defer func() { <-client.admitted }()
	select {
	case client.active <- struct{}{}:
		defer func() { <-client.active }()
		return invoke()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (client *BoundedClient) Version(ctx context.Context) (version extension.ContractVersion, err error) {
	err = client.call(ctx, 0, func() error { version, err = client.client.Version(ctx); return err })
	return version, err
}

func (client *BoundedClient) Reserve(ctx context.Context, subject [extension.SubjectBytes]byte) (err error) {
	return client.call(ctx, extension.SubjectBytes, func() error { return client.client.Reserve(ctx, subject) })
}

func (client *BoundedClient) Submit(ctx context.Context, handle [extension.HandleBytes]byte, packet []byte) (result extension.SubmitResult, err error) {
	err = client.call(ctx, uint64(extension.HandleBytes+len(packet)), func() error {
		result, err = client.client.Submit(ctx, handle, packet)
		return err
	})
	return result, err
}

func (client *BoundedClient) Claim(ctx context.Context, exclude []uint64, limit int) (packets []extension.Packet, err error) {
	err = client.call(ctx, uint64(2+8*len(exclude)), func() error {
		packets, err = client.client.Claim(ctx, exclude, limit)
		return err
	})
	return packets, err
}

func (client *BoundedClient) Settle(ctx context.Context, sequences []uint64) (err error) {
	return client.call(ctx, uint64(1+8*len(sequences)), func() error { return client.client.Settle(ctx, sequences) })
}

func (client *BoundedClient) Capacity(ctx context.Context) (capacityBytes, databaseBytes uint64, err error) {
	err = client.call(ctx, 0, func() error {
		capacityBytes, databaseBytes, err = client.client.Capacity(ctx)
		return err
	})
	return capacityBytes, databaseBytes, err
}
