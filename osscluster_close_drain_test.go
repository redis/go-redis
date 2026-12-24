package redis

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"
)

type blockingClusterPipelineHook struct {
	enteredOnce sync.Once
	entered     chan struct{}
	release     chan struct{}
}

func newBlockingClusterPipelineHook() *blockingClusterPipelineHook {
	return &blockingClusterPipelineHook{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (h *blockingClusterPipelineHook) DialHook(next DialHook) DialHook { return next }
func (h *blockingClusterPipelineHook) ProcessHook(next ProcessHook) ProcessHook {
	return func(ctx context.Context, cmd Cmder) error {
		h.enteredOnce.Do(func() { close(h.entered) })
		<-h.release
		return nil
	}
}
func (h *blockingClusterPipelineHook) ProcessPipelineHook(next ProcessPipelineHook) ProcessPipelineHook {
	return func(ctx context.Context, cmds []Cmder) error {
		h.enteredOnce.Do(func() { close(h.entered) })
		<-h.release
		return nil
	}
}

// newHermeticClusterClient returns a one-node cluster client that never dials.
// Hooks go on the node client: the autopipeliner sends through it.
func newHermeticClusterClient(t *testing.T, nodeHooks ...Hook) *ClusterClient {
	t.Helper()
	cc := NewClusterClient(&ClusterOptions{
		Addrs: []string{"127.0.0.1:1"},
		ClusterSlots: func(ctx context.Context) ([]ClusterSlot, error) {
			return []ClusterSlot{{
				Start: 0,
				End:   16383,
				Nodes: []ClusterNode{{Addr: "127.0.0.1:1"}},
			}}, nil
		},
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return nil, context.Canceled
		},
		DisableRoutingPolicies: true,
		MaxRedirects:           1,
		MaxRetries:             0,
		MinRetryBackoff:        time.Millisecond,
		MaxRetryBackoff:        time.Millisecond,
	})
	cc.OnNewNode(func(c *Client) {
		for _, h := range nodeHooks {
			c.AddHook(h)
		}
	})
	t.Cleanup(func() { _ = cc.Close() })
	return cc
}

func waitForAutoPipelinerClosed(t *testing.T, ap *AutoPipeliner) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		if ap.IsClosed() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("AutoPipeliner.Close never claimed the shutdown CAS")
}

// TestClusterCloseWaitsForAutopipelinerDrain verifies that when another caller
// already claimed AutoPipeliner.Close's shutdown CAS and is draining a batch,
// ClusterClient.Close waits for WaitClosed before tearing down cluster nodes.
func TestClusterCloseWaitsForAutopipelinerDrain(t *testing.T) {
	block := newBlockingClusterPipelineHook()
	cc := newHermeticClusterClient(t, block)

	ap, err := cc.AutoPipeline()
	if err != nil {
		t.Fatalf("AutoPipeline: %v", err)
	}

	setDone := make(chan struct{})
	go func() {
		_ = ap.Set(context.Background(), "k", "v", 0).Err()
		close(setDone)
	}()
	select {
	case <-block.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("batch dispatch never reached the blocking hook")
	}

	apCloseDone := make(chan error, 1)
	go func() { apCloseDone <- ap.Close() }()
	waitForAutoPipelinerClosed(t, ap)

	ccCloseDone := make(chan error, 1)
	go func() { ccCloseDone <- cc.Close() }()

	select {
	case err := <-ccCloseDone:
		close(block.release)
		t.Fatalf("ClusterClient.Close returned (err=%v) while AutoPipeliner drain was still in flight", err)
	case <-time.After(150 * time.Millisecond):
	}

	cc.nodes.mu.RLock()
	nodesClosed := cc.nodes.closed
	cc.nodes.mu.RUnlock()
	if nodesClosed {
		close(block.release)
		t.Fatal("clusterNodes closed before AutoPipeliner drain completed")
	}

	close(block.release)

	select {
	case <-setDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Set did not finish after releasing hook")
	}
	select {
	case <-apCloseDone:
	case <-time.After(2 * time.Second):
		t.Fatal("AutoPipeliner.Close did not finish after releasing hook")
	}
	select {
	case <-ccCloseDone:
	case <-time.After(2 * time.Second):
		t.Fatal("ClusterClient.Close did not finish after drain completed")
	}
}

// TestClusterCloseConcurrentWaitsForDrain verifies that a second concurrent
// ClusterClient.Close does not race ahead to close clusterNodes while the first
// Close is still draining an active autopipeliner.
func TestClusterCloseConcurrentWaitsForDrain(t *testing.T) {
	block := newBlockingClusterPipelineHook()
	cc := newHermeticClusterClient(t, block)

	ap, err := cc.AutoPipeline()
	if err != nil {
		t.Fatalf("AutoPipeline: %v", err)
	}

	setDone := make(chan struct{})
	go func() {
		_ = ap.Set(context.Background(), "k", "v", 0).Err()
		close(setDone)
	}()
	select {
	case <-block.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("batch dispatch never reached the blocking hook")
	}

	firstClose := make(chan error, 1)
	go func() { firstClose <- cc.Close() }()
	waitForAutoPipelinerClosed(t, ap)

	secondClose := make(chan error, 1)
	go func() { secondClose <- cc.Close() }()

	select {
	case err := <-secondClose:
		close(block.release)
		t.Fatalf("second concurrent ClusterClient.Close returned (err=%v) while first Close was still draining", err)
	case <-time.After(150 * time.Millisecond):
	}

	cc.nodes.mu.RLock()
	nodesClosed := cc.nodes.closed
	cc.nodes.mu.RUnlock()
	if nodesClosed {
		close(block.release)
		t.Fatal("clusterNodes closed by second concurrent Close before drain completed")
	}

	close(block.release)

	for _, ch := range []chan error{firstClose, secondClose} {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatal("ClusterClient.Close did not finish after releasing hook")
		}
	}
	<-setDone
}

// TestClusterCloseWaitsForEvictedAutopipelinerDrain verifies that an
// autopipeliner evicted from the cache slot (after its own Close claimed the
// CAS and a new autopipeliner was created) is still awaited by
// ClusterClient.Close before clusterNodes are torn down.
func TestClusterCloseWaitsForEvictedAutopipelinerDrain(t *testing.T) {
	block := newBlockingClusterPipelineHook()
	cc := newHermeticClusterClient(t, block)

	ap1, err := cc.AutoPipeline()
	if err != nil {
		t.Fatalf("first AutoPipeline: %v", err)
	}

	setDone := make(chan struct{})
	go func() {
		_ = ap1.Set(context.Background(), "k", "v", 0).Err()
		close(setDone)
	}()
	select {
	case <-block.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("batch dispatch never reached the blocking hook")
	}

	ap1CloseDone := make(chan error, 1)
	go func() { ap1CloseDone <- ap1.Close() }()
	waitForAutoPipelinerClosed(t, ap1)

	// Recreate while ap1 is still draining: ap2 replaces ap1 in the cache slot.
	ap2, err := cc.AutoPipeline()
	if err != nil {
		close(block.release)
		t.Fatalf("second AutoPipeline: %v", err)
	}
	if ap2 == ap1 {
		close(block.release)
		t.Fatal("expected a new autopipeliner after ap1.Close")
	}

	ccCloseDone := make(chan error, 1)
	go func() { ccCloseDone <- cc.Close() }()

	select {
	case err := <-ccCloseDone:
		close(block.release)
		t.Fatalf("ClusterClient.Close returned (err=%v) while evicted ap1 was still draining", err)
	case <-time.After(150 * time.Millisecond):
	}

	close(block.release)
	<-setDone
	<-ap1CloseDone
	select {
	case <-ccCloseDone:
	case <-time.After(2 * time.Second):
		t.Fatal("ClusterClient.Close did not finish after ap1 drain completed")
	}
}

// TestClusterTrackAutopipelinerPrunesDrained verifies that already-drained
// autopipeliners are pruned when new ones are built, and that tail slots in the
// backing array are cleared so drained instances are not retained for GC.
func TestClusterTrackAutopipelinerPrunesDrained(t *testing.T) {
	cc := newHermeticClusterClient(t)

	ap1, err := cc.AutoPipeline()
	if err != nil {
		t.Fatalf("ap1: %v", err)
	}
	if err := ap1.Close(); err != nil {
		t.Fatalf("ap1.Close: %v", err)
	}
	ap2, err := cc.AsyncAutoPipeline()
	if err != nil {
		t.Fatalf("ap2: %v", err)
	}
	if err := ap2.Close(); err != nil {
		t.Fatalf("ap2.Close: %v", err)
	}
	ap3, err := cc.AutoPipeline()
	if err != nil {
		t.Fatalf("ap3: %v", err)
	}

	cc.autopipelinerMu.Lock()
	tracked := cc.builtAutopipeliners
	full := tracked[:cap(tracked)]
	cc.autopipelinerMu.Unlock()

	if len(tracked) != 1 || tracked[0] != ap3 {
		t.Fatalf("tracked = %d entries (first == ap3: %v), want only ap3", len(tracked), len(tracked) > 0 && tracked[0] == ap3)
	}
	for i := len(tracked); i < len(full); i++ {
		if full[i] != nil {
			t.Fatalf("backing array slot %d still references a drained autopipeliner", i)
		}
	}
}
