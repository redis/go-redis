package maintnotifications

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
)

// TestHandoffWorkerShutdownConcurrentEnqueueRace exercises concurrent
// queueHandoff (which spawns on-demand workers via ensureWorkerAvailable) and
// Shutdown under -race. Before synchronizing worker spawning and enqueueing
// with shutdown, workerWg.Add(1) raced with workerWg.Wait(), causing a race
// detector failure or WaitGroup reuse panic and stranding requests in pending.
func TestHandoffWorkerShutdownConcurrentEnqueueRace(t *testing.T) {
	for iter := 0; iter < 50; iter++ {
		cfg := DefaultConfig()
		cfg.MaxWorkers = 4
		cfg.HandoffQueueSize = 16
		cfg.HandoffTimeout = 100 * time.Millisecond

		ph := NewPoolHook(func(ctx context.Context, _, _ string) (net.Conn, error) {
			return nil, errors.New("dial blocked")
		}, "tcp", cfg, nil)

		var conns []*pool.Conn
		var pipes []net.Conn
		for i := 0; i < 6; i++ {
			c1, c2 := net.Pipe()
			pipes = append(pipes, c1, c2)
			cn := pool.NewConn(c1)
			cn.GetStateMachine().Transition(pool.StateInitializing)
			cn.GetStateMachine().Transition(pool.StateIdle)
			if err := cn.MarkForHandoff("127.0.0.1:6380", int64(i+1)); err != nil {
				t.Fatalf("MarkForHandoff: %v", err)
			}
			conns = append(conns, cn)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, cn := range conns {
			wg.Add(1)
			go func(cn *pool.Conn) {
				defer wg.Done()
				<-start
				_ = ph.workerManager.queueHandoff(cn)
			}(cn)
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := ph.Shutdown(ctx); err != nil {
				t.Errorf("iter %d: Shutdown error: %v", iter, err)
			}
		}()

		close(start)
		wg.Wait()

		// After Shutdown returns, no pending entries may be stranded and
		// active worker count must be exactly 0.
		if got := ph.GetCurrentWorkers(); got != 0 {
			t.Fatalf("iter %d: activeWorkers = %d after Shutdown, want 0", iter, got)
		}
		var stranded int
		ph.GetPendingMap().Range(func(_, _ any) bool {
			stranded++
			return true
		})
		if stranded != 0 {
			t.Fatalf("iter %d: %d pending handoff(s) stranded after Shutdown", iter, stranded)
		}

		for _, c := range pipes {
			_ = c.Close()
		}
	}
}

// TestHandoffWorkerShutdownStopsPendingRetryTimers verifies that retry backoff
// timers scheduled via processHandoffRequest are stopped and cleaned up when
// Shutdown runs, rather than firing after Shutdown returns.
func TestHandoffWorkerShutdownStopsPendingRetryTimers(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxWorkers = 1
	cfg.HandoffQueueSize = 4
	cfg.HandoffTimeout = 120 * time.Millisecond
	cfg.MaxHandoffRetries = 3

	var dialCalls atomic.Int32
	ph := NewPoolHook(func(ctx context.Context, _, _ string) (net.Conn, error) {
		dialCalls.Add(1)
		return nil, errors.New("temporary dial failure")
	}, "tcp", cfg, nil)

	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	cn := pool.NewConn(c1)
	cn.GetStateMachine().Transition(pool.StateInitializing)
	cn.GetStateMachine().Transition(pool.StateIdle)
	if err := cn.MarkForHandoff("127.0.0.1:6380", 42); err != nil {
		t.Fatalf("MarkForHandoff: %v", err)
	}

	if err := ph.workerManager.queueHandoff(cn); err != nil {
		t.Fatalf("queueHandoff: %v", err)
	}

	// Wait deterministically until the retry backoff timer is armed.
	hwm := ph.workerManager
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		hwm.mu.RLock()
		n := len(hwm.retryTimers)
		hwm.mu.RUnlock()
		if n > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	hwm.mu.RLock()
	armed := len(hwm.retryTimers)
	hwm.mu.RUnlock()
	if armed != 1 {
		t.Fatalf("expected 1 armed retry timer before Shutdown, got %d", armed)
	}

	// Shut down immediately while the 500ms retry timer is armed.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := ph.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// Shutdown must have cleaned up the pending map entry immediately (before
	// the 500ms retry backoff timer could fire).
	if ph.IsHandoffPending(cn) {
		t.Fatal("pending map still contains connection after Shutdown with armed retry timer")
	}

	// Calling Shutdown a second time must be idempotent and never panic.
	if err := ph.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}

	// Ensure no additional dial attempt fires after Shutdown.
	beforeWait := dialCalls.Load()
	time.Sleep(650 * time.Millisecond)
	if afterWait := dialCalls.Load(); afterWait != beforeWait {
		t.Fatalf("retry fired after Shutdown: dialCalls went from %d to %d", beforeWait, afterWait)
	}
}

type recordingRemovePool struct {
	pool.Pooler
	mu            sync.Mutex
	removed       int
	ctxErr        error
	removedSignal chan struct{}
}

func (p *recordingRemovePool) RemoveWithoutTurn(ctx context.Context, cn *pool.Conn, _ error) {
	p.mu.Lock()
	p.removed++
	p.ctxErr = ctx.Err()
	p.mu.Unlock()
	_ = cn.Close()
	select {
	case p.removedSignal <- struct{}{}:
	default:
	}
}

// TestHandoffWorkerNonRetryableFailureClosesSynchronously verifies that when a
// handoff fails without retry, RemoveWithoutTurn runs synchronously before the
// worker completes (and receives a non-cancelled context).
func TestHandoffWorkerNonRetryableFailureClosesSynchronously(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxWorkers = 1
	cfg.HandoffQueueSize = 4
	cfg.HandoffTimeout = 200 * time.Millisecond
	cfg.MaxHandoffRetries = 1

	recPool := &recordingRemovePool{removedSignal: make(chan struct{}, 1)}
	ph := NewPoolHook(func(ctx context.Context, _, _ string) (net.Conn, error) {
		return nil, errors.New("dial failed")
	}, "tcp", cfg, nil)
	ph.SetPool(recPool)

	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	cn := pool.NewConn(c1)
	cn.GetStateMachine().Transition(pool.StateInitializing)
	cn.GetStateMachine().Transition(pool.StateIdle)
	// Exceed MaxHandoffRetries on first attempt so handoff fails non-retryably.
	if err := cn.MarkForHandoff("127.0.0.1:6380", 7); err != nil {
		t.Fatalf("MarkForHandoff: %v", err)
	}
	cn.IncrementAndGetHandoffRetries(1)

	if err := ph.workerManager.queueHandoff(cn); err != nil {
		t.Fatalf("queueHandoff: %v", err)
	}

	select {
	case <-recPool.removedSignal:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for RemoveWithoutTurn")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := ph.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	recPool.mu.Lock()
	defer recPool.mu.Unlock()
	if recPool.removed != 1 {
		t.Fatalf("removed = %d, want 1", recPool.removed)
	}
	if recPool.ctxErr != nil {
		t.Fatalf("RemoveWithoutTurn received cancelled ctx: %v", recPool.ctxErr)
	}
}

// TestCircuitBreakerManagerShutdownIdempotent verifies that calling
// CircuitBreakerManager.Shutdown multiple times is safe and does not panic.
func TestCircuitBreakerManagerShutdownIdempotent(t *testing.T) {
	cbm := newCircuitBreakerManager(DefaultConfig())
	cbm.Shutdown()
	cbm.Shutdown()
}
