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
