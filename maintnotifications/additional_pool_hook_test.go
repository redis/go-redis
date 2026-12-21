package maintnotifications

import (
	"context"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
)

// countingPool records how many pool hooks were added and removed so a test can
// assert a maintnotifications hook is attached to (and detached from) a pool.
type countingPool struct {
	pool.Pooler
	added    int
	removed  int
	onRemove func()
}

func (p *countingPool) AddPoolHook(pool.PoolHook) { p.added++ }
func (p *countingPool) RemovePoolHook(pool.PoolHook) {
	p.removed++
	if p.onRemove != nil {
		p.onRemove()
	}
}

// TestInitPoolHookForPool verifies that a dedicated pool (e.g. a client's
// pipeline connection pool) receives an independent maintnotifications pool hook,
// and that the hook is detached on Close. This guards the regression where the
// dedicated pipeline pool never got the MOVING/MIGRATING handoff hook, so
// autopipelined/pipelined commands ran on connections without handoff handling.
func TestInitPoolHookForPool(t *testing.T) {
	client := &MockClient{options: &MockOptions{}}
	primary := &countingPool{}
	pipelinePool := &countingPool{}

	manager, err := NewManager(client, primary, DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}
	dialer := func(context.Context, string, string) (net.Conn, error) { return nil, nil }

	manager.InitPoolHook(dialer)
	manager.InitPoolHookForPool(pipelinePool, dialer)

	if primary.added != 1 {
		t.Fatalf("primary pool: expected 1 hook added, got %d", primary.added)
	}
	if pipelinePool.added != 1 {
		t.Fatalf("pipeline pool: expected 1 hook added, got %d", pipelinePool.added)
	}

	// The additional hook must be a distinct instance bound to its own pool, so
	// failed-handoff removals target the pipeline pool, not the primary pool.
	if len(manager.additionalPoolHooks) != 1 {
		t.Fatalf("expected 1 additional pool hook tracked, got %d", len(manager.additionalPoolHooks))
	}
	if manager.additionalPoolHooks[0].hook == manager.poolHooksRef {
		t.Fatal("additional pool hook must be a separate instance from the primary hook")
	}
	if manager.additionalPoolHooks[0].pool != pipelinePool {
		t.Fatal("additional pool hook bound to the wrong pool")
	}

	if err := manager.Close(); err != nil {
		t.Fatalf("manager close failed: %v", err)
	}
	if pipelinePool.removed != 1 {
		t.Fatalf("pipeline pool: expected hook removed on Close, got %d removals", pipelinePool.removed)
	}
}

// TestInitPoolHookForPoolNil is a no-op guard: a nil pool must not panic or
// register a hook.
func TestInitPoolHookForPoolNil(t *testing.T) {
	client := &MockClient{options: &MockOptions{}}
	manager, err := NewManager(client, &countingPool{}, DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}
	manager.InitPoolHookForPool(nil, func(context.Context, string, string) (net.Conn, error) { return nil, nil })
	if len(manager.additionalPoolHooks) != 0 {
		t.Fatal("nil pool must not register an additional hook")
	}
}

// TestCloseRetriesAdditionalHookAfterShutdownError pins Close's put-back
// semantics: when an additional pool hook's Shutdown fails (a handoff worker
// that won't drain within the budget), the failed hook — and any not yet
// processed — must be restored so a RETRIED Close still shuts it down and
// detaches it from its pool. The original code nilled the slice before the
// loop, so a retried Close silently skipped teardown and leaked the hook.
func TestCloseRetriesAdditionalHookAfterShutdownError(t *testing.T) {
	client := &MockClient{options: &MockOptions{}}
	primary := &countingPool{}
	pipelinePool := &countingPool{}

	manager, err := NewManager(client, primary, DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}
	manager.shutdownTimeout = 50 * time.Millisecond // seam: fail fast, not in 10s

	dialer := func(context.Context, string, string) (net.Conn, error) { return nil, nil }
	manager.InitPoolHook(dialer)
	manager.InitPoolHookForPool(pipelinePool, dialer)

	hook := manager.additionalPoolHooks[0].hook
	// A handoff worker that won't drain: Shutdown waits on workerWg and must
	// time out against the shortened budget.
	hook.workerManager.workerWg.Add(1)

	// Register during Close, after primary shutdown but before the
	// additional hook times out. A failed Close must not lose this handoff.
	primary.onRemove = func() {
		if err := manager.TrackMovingOperationWithConnID(t.Context(), "node:6379", time.Time{}, 1, 1); err != nil {
			t.Errorf("track during Close: %v", err)
		}
	}
	if err := manager.Close(); err == nil {
		t.Fatal("Close must fail while a hook's workers cannot drain")
	}
	if len(manager.additionalPoolHooks) != 1 {
		t.Fatalf("failed Close must put the hook back for retry, tracked=%d", len(manager.additionalPoolHooks))
	}
	if pipelinePool.removed != 0 {
		t.Fatalf("hook must stay attached after the failed Close, removals=%d", pipelinePool.removed)
	}
	if manager.closed.Load() {
		t.Fatal("manager must reopen after a failed Close so the caller can retry")
	}

	primary.onRemove = nil
	key := MovingOperationKey{SeqID: 1, ConnID: 1}
	if manager.GetActiveOperationCount() != 1 || manager.GetActiveMovingOperations()[key] == nil {
		t.Error("failed Close lost the active handoff")
	}

	// Worker drains; the retried Close finishes the job.
	hook.workerManager.workerWg.Done()
	if err := manager.Close(); err != nil {
		t.Fatalf("retried Close: %v", err)
	}
	if manager.GetActiveOperationCount() != 0 || len(manager.GetActiveMovingOperations()) != 0 {
		t.Error("retried Close left an active handoff")
	}
	if len(manager.additionalPoolHooks) != 0 {
		t.Fatalf("retried Close must consume the restored hook, tracked=%d", len(manager.additionalPoolHooks))
	}
	if pipelinePool.removed != 1 {
		t.Fatalf("retried Close must detach the hook from its pool, removals=%d", pipelinePool.removed)
	}
}

type concurrentRetiringPool struct {
	pool.Pooler
	added   atomic.Int32
	removed atomic.Int32
}

func (p *concurrentRetiringPool) AddPoolHook(pool.PoolHook)    { p.added.Add(1) }
func (p *concurrentRetiringPool) RemovePoolHook(pool.PoolHook) { p.removed.Add(1) }
func (p *concurrentRetiringPool) RetireConns(context.Context, []*pool.Conn, string) {
}

func countCircuitBreakerCleanupGoroutines() int {
	buf := make([]byte, 64<<10)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Count(string(buf[:n]), "(*CircuitBreakerManager).cleanupLoop(")
		}
		buf = make([]byte, len(buf)*2)
	}
}

// TestInitPoolHookForPoolConcurrentWithCloseRetire guards against a data race
// in retireMaintNotificationsConns reading len(additionalPoolHooks) outside
// hooksMu while InitPoolHookForPool appends under hooksMu, and verifies every
// attached hook is detached when Close finishes.
func TestInitPoolHookForPoolConcurrentWithCloseRetire(t *testing.T) {
	dialer := func(context.Context, string, string) (net.Conn, error) { return nil, nil }

	for i := 0; i < 64; i++ {
		client := &MockClient{options: &MockOptions{}}
		primary := &concurrentRetiringPool{}
		pipelinePool := &concurrentRetiringPool{}

		manager, err := NewManager(client, primary, DefaultConfig())
		if err != nil {
			t.Fatalf("failed to create manager: %v", err)
		}
		// Ensure retireMaintNotificationsConns does not early-return on an empty set.
		c1, c2 := net.Pipe()
		cn := pool.NewConn(c1)
		manager.TrackMaintNotificationsConn(cn)

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			manager.InitPoolHookForPool(pipelinePool, dialer)
		}()
		go func() {
			defer wg.Done()
			<-start
			if err := manager.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()

		close(start)
		wg.Wait()

		_ = c1.Close()
		_ = c2.Close()

		if added, removed := pipelinePool.added.Load(), pipelinePool.removed.Load(); added != removed {
			t.Fatalf("iteration %d: pipelinePool hooks leaked (added=%d, removed=%d)", i, added, removed)
		}
	}
}

// TestInitPoolHookForPoolClosedDoesNotLeakCleanupLoop verifies that calling
// InitPoolHookForPool on a closed Manager does not construct a PoolHook and
// leak its CircuitBreakerManager cleanupLoop goroutine.
func TestInitPoolHookForPoolClosedDoesNotLeakCleanupLoop(t *testing.T) {
	client := &MockClient{options: &MockOptions{}}
	primary := &concurrentRetiringPool{}
	pipelinePool := &concurrentRetiringPool{}

	manager, err := NewManager(client, primary, DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}
	if err := manager.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	before := countCircuitBreakerCleanupGoroutines()
	dialer := func(context.Context, string, string) (net.Conn, error) { return nil, nil }
	for i := 0; i < 5; i++ {
		manager.InitPoolHookForPool(pipelinePool, dialer)
	}
	// Let any newly spawned goroutines enter cleanupLoop so the stack count reflects them.
	for i := 0; i < 10; i++ {
		runtime.Gosched()
	}
	after := countCircuitBreakerCleanupGoroutines()

	if pipelinePool.added.Load() != 0 {
		t.Fatalf("closed manager must not attach hooks, added=%d", pipelinePool.added.Load())
	}
	if after > before {
		t.Fatalf("InitPoolHookForPool on closed manager leaked %d CircuitBreakerManager.cleanupLoop goroutines (before=%d, after=%d)", after-before, before, after)
	}
}
