package maintnotifications

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
)

// TestHandoffRetryPreservesPendingUntilRetryCompletes verifies that when a
// handoff attempt fails transiently and schedules a retry, the connection stays
// in the pending map while the retry is queued and executing (rather than
// having its pending entry immediately deleted after re-enqueue).
func TestHandoffRetryPreservesPendingUntilRetryCompletes(t *testing.T) {
	retryDialStarted := make(chan struct{})
	releaseRetryDial := make(chan struct{})
	var dialAttempts atomic.Int32

	baseDialer := func(ctx context.Context, network, addr string) (net.Conn, error) {
		switch dialAttempts.Add(1) {
		case 1:
			// First handoff attempt fails transiently so a retry is scheduled.
			return nil, errors.New("temporary dial failure")
		default:
			close(retryDialStarted)
			<-releaseRetryDial
			c1, c2 := net.Pipe()
			t.Cleanup(func() {
				_ = c1.Close()
				_ = c2.Close()
			})
			return c1, nil
		}
	}

	cfg := DefaultConfig()
	cfg.HandoffTimeout = 300 * time.Millisecond
	cfg.MaxHandoffRetries = 2
	cfg.MaxWorkers = 2
	cfg.HandoffQueueSize = 8

	ph := NewPoolHook(baseDialer, "tcp", cfg, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = ph.Shutdown(ctx)
	})

	orig1, orig2 := net.Pipe()
	t.Cleanup(func() {
		_ = orig1.Close()
		_ = orig2.Close()
	})
	cn := pool.NewConn(orig1)
	cn.GetStateMachine().Transition(pool.StateInitializing)
	cn.GetStateMachine().Transition(pool.StateIdle)
	cn.SetInitConnFunc(func(ctx context.Context, _ *pool.Conn) error {
		return nil
	})
	if err := cn.MarkForHandoff("127.0.0.1:6380", 42); err != nil {
		t.Fatalf("MarkForHandoff: %v", err)
	}

	if err := ph.workerManager.queueHandoff(cn); err != nil {
		t.Fatalf("queueHandoff: %v", err)
	}

	// Wait for the retry attempt to enter the dialer.
	select {
	case <-retryDialStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("retry handoff never started")
	}

	// While the retry is actively executing, the connection must still be
	// tracked as pending so OnPut cannot queue a duplicate concurrent handoff.
	if !ph.IsHandoffPending(cn) {
		close(releaseRetryDial)
		t.Fatal("IsHandoffPending() = false while retry handoff is in flight; retry callback deleted its own pending entry")
	}

	close(releaseRetryDial)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && ph.IsHandoffPending(cn) {
		time.Sleep(time.Millisecond)
	}
	if ph.IsHandoffPending(cn) {
		t.Fatal("IsHandoffPending() remained true after retry handoff completed")
	}
}

// TestQueueHandoffStoresPendingBeforeWorkerCanDelete verifies that storing in
// pending happens-before sending to handoffQueue, so a fast worker completing a
// request immediately cannot Delete before Store and strand the connection ID.
func TestQueueHandoffStoresPendingBeforeWorkerCanDelete(t *testing.T) {
	baseDialer := func(ctx context.Context, network, addr string) (net.Conn, error) {
		c1, c2 := net.Pipe()
		t.Cleanup(func() {
			_ = c1.Close()
			_ = c2.Close()
		})
		return c1, nil
	}

	cfg := DefaultConfig()
	cfg.MaxWorkers = 4
	cfg.HandoffQueueSize = 16
	cfg.MaxHandoffRetries = 1

	ph := NewPoolHook(baseDialer, "tcp", cfg, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = ph.Shutdown(ctx)
	})

	// Warm up a worker and run rapid back-to-back handoffs on closed/instant
	// connections so the worker deletes pending as quickly as possible.
	for i := 0; i < 100; i++ {
		c1, c2 := net.Pipe()
		cn := pool.NewConn(c1)
		cn.GetStateMachine().Transition(pool.StateInitializing)
		cn.GetStateMachine().Transition(pool.StateIdle)
		cn.SetInitConnFunc(func(ctx context.Context, _ *pool.Conn) error {
			return nil
		})
		if err := cn.MarkForHandoff("127.0.0.1:6380", int64(i+1)); err != nil {
			t.Fatalf("MarkForHandoff[%d]: %v", i, err)
		}
		if err := ph.workerManager.queueHandoff(cn); err != nil {
			t.Fatalf("queueHandoff[%d]: %v", i, err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && ph.IsHandoffPending(cn) {
			time.Sleep(time.Millisecond)
		}
		_ = c1.Close()
		_ = c2.Close()
		if ph.IsHandoffPending(cn) {
			t.Fatalf("iteration %d: conn %d stranded in pending map after handoff completed", i, cn.GetID())
		}
	}
}

// TestQueueHandoffClearsPendingOnQueueFullAndShutdown verifies that failed
// enqueue attempts never leave a stale entry in the pending map.
func TestQueueHandoffClearsPendingOnQueueFullAndShutdown(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxWorkers = 0
	cfg.HandoffQueueSize = 1

	ph := NewPoolHook(nil, "tcp", cfg, nil)
	hwm := ph.workerManager

	// Fill the single queue slot directly so the next queueHandoff times out.
	hwm.handoffQueue <- HandoffRequest{ConnID: 99999}

	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	cn := pool.NewConn(c1)
	if err := cn.MarkForHandoff("127.0.0.1:6380", 1); err != nil {
		t.Fatalf("MarkForHandoff: %v", err)
	}

	if err := hwm.queueHandoff(cn); !errors.Is(err, ErrHandoffQueueFull) {
		t.Fatalf("queueHandoff on full queue = %v, want ErrHandoffQueueFull", err)
	}
	if ph.IsHandoffPending(cn) {
		t.Fatal("pending map leaked entry after ErrHandoffQueueFull")
	}

	// Drain dummy entry and shut down, then verify ErrShutdown also leaves pending empty.
	<-hwm.handoffQueue
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = ph.Shutdown(ctx)

	if err := hwm.queueHandoff(cn); !errors.Is(err, ErrShutdown) {
		t.Fatalf("queueHandoff after shutdown = %v, want ErrShutdown", err)
	}
	if ph.IsHandoffPending(cn) {
		t.Fatal("pending map leaked entry after ErrShutdown")
	}
}

// TestQueueHandoffDistinguishesHandoffSequences verifies that a new handoff
// sequence arriving after a previous worker cleared handoff state (but before
// it deleted its pending entry) is still enqueued rather than deduplicated,
// and that the old worker's cleanup does not delete the newer sequence's entry.
func TestQueueHandoffDistinguishesHandoffSequences(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxWorkers = 0
	cfg.HandoffQueueSize = 4

	ph := NewPoolHook(nil, "tcp", cfg, nil)
	hwm := ph.workerManager

	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	cn := pool.NewConn(c1)
	cn.GetStateMachine().Transition(pool.StateInitializing)
	cn.GetStateMachine().Transition(pool.StateIdle)

	// Simulate an older handoff (seqID=1) that already called ClearHandoffState()
	// on cn but has not yet removed its pending map entry.
	hwm.pending.Store(cn.GetID(), int64(1))

	// A new MOVING notification (seqID=2) marks and claims the idle connection.
	if err := cn.MarkForHandoff("127.0.0.1:6381", 2); err != nil {
		t.Fatalf("MarkForHandoff(seq=2): %v", err)
	}
	claimed, ok := cn.ClaimIdleForHandoff()
	if !ok {
		t.Fatal("ClaimIdleForHandoff() = false, want true")
	}
	if err := hwm.queueHandoff(cn); err != nil {
		t.Fatalf("queueHandoff(seq=2): %v", err)
	}
	cn.MarkHandoffQueued(claimed)

	// The new sequence must have been enqueued into handoffQueue.
	select {
	case req := <-hwm.handoffQueue:
		if req.SeqID != 2 || req.Endpoint != "127.0.0.1:6381" {
			t.Fatalf("queued request = (seq=%d, endpoint=%q), want (2, 127.0.0.1:6381)", req.SeqID, req.Endpoint)
		}
	default:
		t.Fatal("seq=2 handoff was dropped as duplicate of stale seq=1 pending entry")
	}

	// Duplicate enqueue of the same sequence (seq=2) must still be deduplicated.
	if err := cn.MarkForHandoff("127.0.0.1:6381", 2); err != nil {
		t.Fatalf("re-MarkForHandoff(seq=2): %v", err)
	}
	if err := hwm.queueHandoff(cn); err != nil {
		t.Fatalf("duplicate queueHandoff(seq=2): %v", err)
	}
	if got := len(hwm.handoffQueue); got != 0 {
		t.Fatalf("duplicate seq=2 enqueued %d extra request(s), want 0", got)
	}

	// Old worker's cleanup for seq=1 must not delete seq=2's pending entry.
	hwm.pending.CompareAndDelete(cn.GetID(), int64(1))
	if val, ok := hwm.pending.Load(cn.GetID()); !ok || val != int64(2) {
		t.Fatalf("pending[%d] after stale seq=1 cleanup = (%v, %v), want (2, true)", cn.GetID(), val, ok)
	}

	// OnPut must also distinguish sequences: a newer seq=3 should be queued even
	// while seq=2 is still recorded in pending.
	cn.ClearHandoffState()
	cn.GetStateMachine().Transition(pool.StateInUse)
	if err := cn.MarkForHandoff("127.0.0.1:6382", 3); err != nil {
		t.Fatalf("MarkForHandoff(seq=3): %v", err)
	}
	shouldPool, shouldRemove, err := ph.OnPut(context.Background(), cn)
	if err != nil || !shouldPool || shouldRemove {
		t.Fatalf("OnPut(seq=3) = (%v, %v, %v), want (true, false, nil)", shouldPool, shouldRemove, err)
	}
	select {
	case req := <-hwm.handoffQueue:
		if req.SeqID != 3 || req.Endpoint != "127.0.0.1:6382" {
			t.Fatalf("OnPut queued request = (seq=%d, endpoint=%q), want (3, 127.0.0.1:6382)", req.SeqID, req.Endpoint)
		}
	default:
		t.Fatal("OnPut skipped seq=3 because stale seq=2 was still in pending")
	}
}
