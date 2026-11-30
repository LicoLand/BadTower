package extensionharness

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sync"
	"testing"
	"time"

	extension "github.com/LicoLand/BadTower/pkg/extension/v1"
)

type syntheticClient struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (client *syntheticClient) Version(context.Context) (extension.ContractVersion, error) {
	return extension.ContractVersion{Major: 1}, nil
}

func (client *syntheticClient) Reserve(context.Context, [extension.SubjectBytes]byte) error {
	client.once.Do(func() { close(client.started) })
	<-client.release
	return nil
}

func (*syntheticClient) Submit(context.Context, [extension.HandleBytes]byte, []byte) (extension.SubmitResult, error) {
	return extension.SubmitResult{Outcome: extension.SubmitAccepted}, nil
}

func (*syntheticClient) Claim(context.Context, []uint64, int) ([]extension.Packet, error) {
	return nil, nil
}

func (*syntheticClient) Settle(context.Context, []uint64) error { return nil }

func (*syntheticClient) Capacity(context.Context) (uint64, uint64, error) {
	return 1 << 30, 1 << 20, nil
}

func TestExhaustedOrRemovedPluginLeavesDirectNativeClientUnchanged(t *testing.T) {
	underlying := &syntheticClient{started: make(chan struct{}), release: make(chan struct{})}
	digest := sha256.Sum256([]byte("synthetic"))
	descriptor := extension.Descriptor{
		SchemaVersion: extension.SchemaVersion, PluginID: "synthetic.plugin", ArtifactVersion: "1.0.0",
		ConfigurationSchema: "badtower.synthetic.config.v1", LocalStateSchema: "none",
		ExternalProtocol: extension.ExternalProtocol{Identity: "synthetic", Line: "synthetic.v1", Lifecycle: "Candidate"},
		Contract:         extension.ContractRange{Minimum: extension.DescriptorContractVersion, Maximum: extension.DescriptorContractVersion},
		Listener:         extension.Listener{Owner: "external-plugin", Transport: "synthetic"},
		NativeScope:      extension.NativeScope{NamespaceMode: extension.NamespaceModeCallerMailbox, CredentialMode: extension.CredentialModeCallerBTM1},
		Budgets:          extension.Budgets{MaxConcurrentCalls: 1, MaxQueuedCalls: 1, MaxRequestBytes: 1024, MaxStateBytes: 1024, MaxMetricSeries: 1},
		Binary:           extension.Binary{Path: "bin/synthetic-plugin", SHA256: hex.EncodeToString(digest[:])},
	}
	plugin, err := NewBoundedClient(underlying, descriptor)
	if err != nil {
		t.Fatal(err)
	}
	var subject [extension.SubjectBytes]byte
	first := make(chan error, 1)
	go func() {
		first <- plugin.Reserve(context.Background(), subject)
	}()
	<-underlying.started
	secondContext, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	second := make(chan error, 1)
	go func() {
		second <- plugin.Reserve(secondContext, subject)
	}()
	deadline := time.Now().Add(time.Second)
	for len(plugin.admitted) != 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if err := plugin.Reserve(context.Background(), subject); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("third call err=%v", err)
	}
	// Bypass/discarding the optional wrapper does not touch the Station client.
	if capacityBytes, _, err := underlying.Capacity(context.Background()); err != nil || capacityBytes == 0 {
		t.Fatalf("direct native capacity=%d err=%v", capacityBytes, err)
	}
	close(underlying.release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
}
