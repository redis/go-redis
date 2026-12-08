package pool

import (
	"context"
	"errors"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"
)

// TestHook for testing hook functionality
type TestHook struct {
	OnGetCalled    int
	OnPutCalled    int
	OnRemoveCalled int
	GetError       error
	PutError       error
	ShouldPool     bool
	ShouldRemove   bool
	ShouldAccept   bool
}

func (th *TestHook) OnGet(ctx context.Context, conn *Conn, isNewConn bool) (bool, error) {
	th.OnGetCalled++
	return th.ShouldAccept, th.GetError
}

func (th *TestHook) OnPut(ctx context.Context, conn *Conn) (shouldPool bool, shouldRemove bool, err error) {
	th.OnPutCalled++
	return th.ShouldPool, th.ShouldRemove, th.PutError
}

func (th *TestHook) OnRemove(ctx context.Context, conn *Conn, reason error) {
	th.OnRemoveCalled++
}

func TestPoolHookManager(t *testing.T) {
	manager := NewPoolHookManager()

	// Test initial state
	if manager.GetHookCount() != 0 {
		t.Errorf("Expected 0 hooks initially, got %d", manager.GetHookCount())
	}

	// Add hooks
	hook1 := &TestHook{ShouldPool: true, ShouldAccept: true}
	hook2 := &TestHook{ShouldPool: true, ShouldAccept: true}

	manager.AddHook(hook1)
	manager.AddHook(hook2)

	if manager.GetHookCount() != 2 {
		t.Errorf("Expected 2 hooks after adding, got %d", manager.GetHookCount())
	}

	// Test ProcessOnGet
	ctx := context.Background()
	conn := &Conn{} // Mock connection

	accept, err := manager.ProcessOnGet(ctx, conn, false)
	if err != nil {
		t.Errorf("ProcessOnGet should not error: %v", err)
	}
	if !accept {
		t.Error("Expected accept to be true")
	}

	if hook1.OnGetCalled != 1 {
		t.Errorf("Expected hook1.OnGetCalled to be 1, got %d", hook1.OnGetCalled)
	}

	if hook2.OnGetCalled != 1 {
		t.Errorf("Expected hook2.OnGetCalled to be 1, got %d", hook2.OnGetCalled)
	}

	// Test ProcessOnPut
	shouldPool, shouldRemove, err := manager.ProcessOnPut(ctx, conn)
	if err != nil {
		t.Errorf("ProcessOnPut should not error: %v", err)
	}

	if !shouldPool {
		t.Error("Expected shouldPool to be true")
	}

	if shouldRemove {
		t.Error("Expected shouldRemove to be false")
	}

	if hook1.OnPutCalled != 1 {
		t.Errorf("Expected hook1.OnPutCalled to be 1, got %d", hook1.OnPutCalled)
	}

	if hook2.OnPutCalled != 1 {
		t.Errorf("Expected hook2.OnPutCalled to be 1, got %d", hook2.OnPutCalled)
	}

	// Remove a hook
	manager.RemoveHook(hook1)

	if manager.GetHookCount() != 1 {
		t.Errorf("Expected 1 hook after removing, got %d", manager.GetHookCount())
	}
}

func TestHookErrorHandling(t *testing.T) {
	manager := NewPoolHookManager()

	// Hook that returns error on Get
	errorHook := &TestHook{
		GetError:     errors.New("test error"),
		ShouldPool:   true,
		ShouldAccept: true,
	}

	normalHook := &TestHook{ShouldPool: true, ShouldAccept: true}

	manager.AddHook(errorHook)
	manager.AddHook(normalHook)

	ctx := context.Background()
	conn := &Conn{}

	// Test that error stops processing
	accept, err := manager.ProcessOnGet(ctx, conn, false)
	if err == nil {
		t.Error("Expected error from ProcessOnGet")
	}
	if accept {
		t.Error("Expected accept to be false")
	}

	if errorHook.OnGetCalled != 1 {
		t.Errorf("Expected errorHook.OnGetCalled to be 1, got %d", errorHook.OnGetCalled)
	}

	// normalHook should not be called due to error
	if normalHook.OnGetCalled != 0 {
		t.Errorf("Expected normalHook.OnGetCalled to be 0, got %d", normalHook.OnGetCalled)
	}
}

// TestGetFreesTurnWhenHookFailsNewConn pins that Get releases its pool turn when
// an OnGet hook fails a freshly dialed connection. A leaked turn makes the next
// Get wait out PoolTimeout instead of dialing.
func TestGetFreesTurnWhenHookFailsNewConn(t *testing.T) {
	p := NewConnPool(&Options{
		Dialer: func(ctx context.Context) (net.Conn, error) {
			return &net.TCPConn{}, nil
		},
		PoolSize:           1,
		MaxConcurrentDials: 1,
		DialTimeout:        time.Second,
		PoolTimeout:        100 * time.Millisecond,
	})
	defer p.Close()

	hookErr := errors.New("hook error")
	p.AddPoolHook(&TestHook{GetError: hookErr})

	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if _, err := p.Get(ctx); !errors.Is(err, hookErr) {
			t.Fatalf("Get #%d err = %v, want %v", i+1, err, hookErr)
		}
	}
	if n := p.QueueLen(); n != 0 {
		t.Fatalf("pool turns held after failed Gets = %d, want 0", n)
	}
}

func TestHookShouldRemove(t *testing.T) {
	manager := NewPoolHookManager()

	// Hook that says to remove connection
	removeHook := &TestHook{
		ShouldPool:   false,
		ShouldRemove: true,
		ShouldAccept: true,
	}

	normalHook := &TestHook{ShouldPool: true, ShouldAccept: true}

	manager.AddHook(removeHook)
	manager.AddHook(normalHook)

	ctx := context.Background()
	conn := &Conn{}

	shouldPool, shouldRemove, err := manager.ProcessOnPut(ctx, conn)
	if err != nil {
		t.Errorf("ProcessOnPut should not error: %v", err)
	}

	if shouldPool {
		t.Error("Expected shouldPool to be false")
	}

	if !shouldRemove {
		t.Error("Expected shouldRemove to be true")
	}

	if removeHook.OnPutCalled != 1 {
		t.Errorf("Expected removeHook.OnPutCalled to be 1, got %d", removeHook.OnPutCalled)
	}

	// normalHook should not be called due to early return
	if normalHook.OnPutCalled != 0 {
		t.Errorf("Expected normalHook.OnPutCalled to be 0, got %d", normalHook.OnPutCalled)
	}
}

func TestPoolWithHooks(t *testing.T) {
	// Create a pool with hooks
	hookManager := NewPoolHookManager()
	testHook := &TestHook{ShouldPool: true, ShouldAccept: true}
	hookManager.AddHook(testHook)

	opt := &Options{
		Dialer: func(ctx context.Context) (net.Conn, error) {
			return &net.TCPConn{}, nil // Mock connection
		},
		PoolSize:           1,
		MaxConcurrentDials: 1,
		DialTimeout:        time.Second,
	}

	pool := NewConnPool(opt)
	defer pool.Close()

	// Add hook to pool after creation
	pool.AddPoolHook(testHook)

	// Verify hooks are initialized
	manager := pool.hookManager.Load()
	if manager == nil {
		t.Error("Expected hookManager to be initialized")
	}

	if manager.GetHookCount() != 1 {
		t.Errorf("Expected 1 hook in pool, got %d", manager.GetHookCount())
	}

	// Test adding hook to pool
	additionalHook := &TestHook{ShouldPool: true, ShouldAccept: true}
	pool.AddPoolHook(additionalHook)

	manager = pool.hookManager.Load()
	if manager.GetHookCount() != 2 {
		t.Errorf("Expected 2 hooks after adding, got %d", manager.GetHookCount())
	}

	// Test removing hook from pool
	pool.RemovePoolHook(additionalHook)

	manager = pool.hookManager.Load()
	if manager.GetHookCount() != 1 {
		t.Errorf("Expected 1 hook after removing, got %d", manager.GetHookCount())
	}
}

// TestCloseConnInvokesOnRemove guards against a regression where (*ConnPool).CloseConn
// removed a connection from the pool without notifying pool hooks via OnRemove,
// causing per-connection state (e.g. streaming credentials listeners) to leak
// for every stale-conn close, idle/lifetime expiry, or health-check failure.
func TestCloseConnInvokesOnRemove(t *testing.T) {
	opt := &Options{
		Dialer: func(ctx context.Context) (net.Conn, error) {
			return &net.TCPConn{}, nil
		},
		PoolSize:           1,
		MaxConcurrentDials: 1,
		DialTimeout:        time.Second,
	}

	p := NewConnPool(opt)
	defer p.Close()

	hook := &TestHook{ShouldPool: true, ShouldAccept: true}
	p.AddPoolHook(hook)

	ctx := context.Background()
	cn, err := p.NewConn(ctx)
	if err != nil {
		t.Fatalf("NewConn failed: %v", err)
	}

	// The underlying net.TCPConn{} is a zero value, so cn.Close() may report
	// "invalid argument" — we don't care about the close error, only about
	// whether the OnRemove hook fired before the close.
	_ = p.CloseConn(ctx, cn, CloseReasonStale, MetricStateIdle)

	if hook.OnRemoveCalled != 1 {
		t.Errorf("Expected OnRemove to fire once for CloseConn, got %d", hook.OnRemoveCalled)
	}
}

// closeOnPutHook is a PoolHook whose OnPut drives the connection to StateClosed while still
// asking for it to be pooled, so that Put reaches the StateClosed-on-Put branch of putConn.
type closeOnPutHook struct {
	onRemoveCalled int
}

func (h *closeOnPutHook) OnGet(ctx context.Context, conn *Conn, isNewConn bool) (bool, error) {
	return true, nil
}

func (h *closeOnPutHook) OnPut(ctx context.Context, conn *Conn) (bool, bool, error) {
	conn.GetStateMachine().Transition(StateClosed)
	return true, false, nil
}

func (h *closeOnPutHook) OnRemove(ctx context.Context, conn *Conn, reason error) {
	h.onRemoveCalled++
}

func TestPutConnEvictsOnIdleFullInvokesOnRemove(t *testing.T) {
	opt := &Options{
		Dialer: func(ctx context.Context) (net.Conn, error) {
			return &net.TCPConn{}, nil
		},
		PoolSize:           2,
		MaxIdleConns:       1,
		MaxConcurrentDials: 2,
		DialTimeout:        time.Second,
	}

	p := NewConnPool(opt)
	defer p.Close()

	hook := &TestHook{ShouldPool: true, ShouldAccept: true}
	p.AddPoolHook(hook)

	ctx := context.Background()
	cn1, err := p.newConn(ctx, true)
	if err != nil {
		t.Fatalf("newConn cn1 failed: %v", err)
	}
	cn1.GetStateMachine().Transition(StateInUse)
	cn2, err := p.newConn(ctx, true)
	if err != nil {
		t.Fatalf("newConn cn2 failed: %v", err)
	}
	cn2.GetStateMachine().Transition(StateInUse)

	p.putConnWithoutTurn(ctx, cn1) // pools: idle=1
	p.putConnWithoutTurn(ctx, cn2) // idle pool full -> evicted on Put

	if hook.OnRemoveCalled != 1 {
		t.Errorf("Expected OnRemove to fire once for idle-full eviction, got %d", hook.OnRemoveCalled)
	}
	if got := p.Stats().StaleConns; got != 1 {
		t.Errorf("Expected StaleConns=1, got %d", got)
	}
}

func TestPutConnStateClosedByHookInvokesOnRemove(t *testing.T) {
	opt := &Options{
		Dialer: func(ctx context.Context) (net.Conn, error) {
			return &net.TCPConn{}, nil
		},
		PoolSize:           1,
		MaxIdleConns:       1,
		MaxConcurrentDials: 1,
		DialTimeout:        time.Second,
	}

	p := NewConnPool(opt)
	defer p.Close()

	hook := &closeOnPutHook{}
	p.AddPoolHook(hook)

	ctx := context.Background()
	cn, err := p.newConn(ctx, true)
	if err != nil {
		t.Fatalf("newConn failed: %v", err)
	}
	cn.GetStateMachine().Transition(StateInUse)

	p.putConnWithoutTurn(ctx, cn) // OnPut sets StateClosed -> StateClosed-on-Put branch

	if hook.onRemoveCalled != 1 {
		t.Errorf("Expected OnRemove to fire once for StateClosed-on-Put, got %d", hook.onRemoveCalled)
	}
}

// TestFilterInvokesOnRemove checks Filter runs OnRemove for the idle conns it
// drops, so per-connection hook state (e.g. streaming credentials listeners)
// does not leak on every Sentinel failover.
func TestFilterInvokesOnRemove(t *testing.T) {
	opt := &Options{
		Dialer: func(ctx context.Context) (net.Conn, error) {
			c, _ := net.Pipe()
			return c, nil
		},
		PoolSize:           1,
		MaxConcurrentDials: 1,
		DialTimeout:        time.Second,
		PoolTimeout:        time.Second,
	}

	p := NewConnPool(opt)
	defer p.Close()

	hook := &TestHook{ShouldPool: true, ShouldAccept: true}
	p.AddPoolHook(hook)

	ctx := context.Background()
	cn, err := p.Get(ctx)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	p.Put(ctx, cn)

	_ = p.Filter(func(*Conn) bool { return true })

	if hook.OnRemoveCalled != 1 {
		t.Errorf("Expected OnRemove to fire once for Filter, got %d", hook.OnRemoveCalled)
	}
	if n := p.Len(); n != 0 {
		t.Errorf("Expected Len=0 after Filter, got %d", n)
	}
}

type closedStateCheckingHook struct {
	mu      sync.Mutex
	calls   int
	closed  []bool
	reasons []error
	connIDs []uint64
}

func (h *closedStateCheckingHook) OnGet(context.Context, *Conn, bool) (bool, error) {
	return true, nil
}

func (h *closedStateCheckingHook) OnPut(context.Context, *Conn) (bool, bool, error) {
	return true, false, nil
}

func (h *closedStateCheckingHook) OnRemove(_ context.Context, conn *Conn, reason error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls++
	h.closed = append(h.closed, conn.IsClosed())
	h.reasons = append(h.reasons, reason)
	h.connIDs = append(h.connIDs, conn.GetID())
}

// TestOnRemoveObservesClosedState verifies that every ConnPool removal path
// transitions the connection to StateClosed before invoking OnRemove hooks,
// matching reaper.go so hooks guarding on IsClosed cannot resurrect per-conn
// state after OnRemove clears it.
func TestOnRemoveObservesClosedState(t *testing.T) {
	newPool := func(maxIdle int32) (*ConnPool, *closedStateCheckingHook) {
		p := NewConnPool(&Options{
			Dialer: func(ctx context.Context) (net.Conn, error) {
				c, _ := net.Pipe()
				return c, nil
			},
			PoolSize:           4,
			MaxIdleConns:       maxIdle,
			MaxConcurrentDials: 4,
			DialTimeout:        time.Second,
			PoolTimeout:        time.Second,
		})
		h := &closedStateCheckingHook{}
		p.AddPoolHook(h)
		return p, h
	}

	assertClosedOnRemove := func(t *testing.T, name string, h *closedStateCheckingHook, wantCalls int) {
		t.Helper()
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.calls != wantCalls {
			t.Fatalf("%s: OnRemove calls = %d, want %d", name, h.calls, wantCalls)
		}
		for i, closed := range h.closed {
			if !closed {
				t.Errorf("%s: OnRemove call %d saw IsClosed()=false, want true", name, i)
			}
		}
	}

	ctx := context.Background()

	t.Run("Remove", func(t *testing.T) {
		p, h := newPool(0)
		defer p.Close()
		cn, err := p.Get(ctx)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		p.Remove(ctx, cn, errors.New("broken"))
		assertClosedOnRemove(t, "Remove", h, 1)
	})

	t.Run("CloseConn", func(t *testing.T) {
		p, h := newPool(0)
		defer p.Close()
		cn, err := p.NewConn(ctx)
		if err != nil {
			t.Fatalf("NewConn: %v", err)
		}
		_ = p.CloseConn(ctx, cn, CloseReasonStale, MetricStateIdle)
		assertClosedOnRemove(t, "CloseConn", h, 1)
	})

	t.Run("RetireConns", func(t *testing.T) {
		p, h := newPool(0)
		defer p.Close()
		cn, err := p.Get(ctx)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		p.Put(ctx, cn)
		p.RetireConns(ctx, []*Conn{cn}, CloseReasonMaintNotificationsDisabled)
		assertClosedOnRemove(t, "RetireConns", h, 1)
	})

	t.Run("Filter", func(t *testing.T) {
		p, h := newPool(0)
		defer p.Close()
		cn, err := p.Get(ctx)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		p.Put(ctx, cn)
		_ = p.Filter(func(*Conn) bool { return true })
		assertClosedOnRemove(t, "Filter", h, 1)
	})

	t.Run("PutIdleEviction", func(t *testing.T) {
		p, h := newPool(1)
		defer p.Close()
		cn1, err := p.newConn(ctx, true)
		if err != nil {
			t.Fatalf("newConn cn1: %v", err)
		}
		cn1.GetStateMachine().Transition(StateInUse)
		cn2, err := p.newConn(ctx, true)
		if err != nil {
			t.Fatalf("newConn cn2: %v", err)
		}
		cn2.GetStateMachine().Transition(StateInUse)
		p.putConnWithoutTurn(ctx, cn1)
		p.putConnWithoutTurn(ctx, cn2)
		assertClosedOnRemove(t, "PutIdleEviction", h, 1)
	})
}

// TestPoolCloseInvokesOnRemove verifies that ConnPool.Close notifies hooks via
// OnRemove for every tracked connection (with IsClosed() == true), so per-conn
// hook state is not orphaned when the pool shuts down.
func TestPoolCloseInvokesOnRemove(t *testing.T) {
	p := NewConnPool(&Options{
		Dialer: func(ctx context.Context) (net.Conn, error) {
			c, _ := net.Pipe()
			return c, nil
		},
		PoolSize:           2,
		MaxConcurrentDials: 2,
		DialTimeout:        time.Second,
		PoolTimeout:        time.Second,
	})
	h := &closedStateCheckingHook{}
	p.AddPoolHook(h)

	ctx := context.Background()
	cn1, err := p.Get(ctx)
	if err != nil {
		t.Fatalf("Get cn1: %v", err)
	}
	cn2, err := p.Get(ctx)
	if err != nil {
		t.Fatalf("Get cn2: %v", err)
	}
	p.Put(ctx, cn1)
	p.Put(ctx, cn2)

	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.calls != 2 {
		t.Fatalf("OnRemove calls on pool Close = %d, want 2", h.calls)
	}
	for i := range h.closed {
		if !h.closed[i] {
			t.Errorf("OnRemove call %d saw IsClosed()=false, want true", i)
		}
		if h.reasons[i] != ErrClosed {
			t.Errorf("OnRemove call %d reason = %v, want ErrClosed", i, h.reasons[i])
		}
	}
}

type orderRecordingHook struct {
	name  string
	mu    *sync.Mutex
	order *[]string
}

func (h *orderRecordingHook) record() {
	h.mu.Lock()
	*h.order = append(*h.order, h.name)
	h.mu.Unlock()
}

func (h *orderRecordingHook) OnGet(context.Context, *Conn, bool) (bool, error) {
	h.record()
	return true, nil
}

func (h *orderRecordingHook) OnPut(context.Context, *Conn) (bool, bool, error) {
	h.record()
	return true, false, nil
}

func (h *orderRecordingHook) OnRemove(context.Context, *Conn, error) {
	h.record()
}

// TestPoolHookManagerRemovePreservesOrder verifies that removing a hook
// preserves the registration order of the remaining hooks for both direct
// PoolHookManager callers and ConnPool.RemovePoolHook.
func TestPoolHookManagerRemovePreservesOrder(t *testing.T) {
	t.Run("PoolHookManager", func(t *testing.T) {
		var mu sync.Mutex
		var order []string
		h1 := &orderRecordingHook{name: "h1", mu: &mu, order: &order}
		h2 := &orderRecordingHook{name: "h2", mu: &mu, order: &order}
		h3 := &orderRecordingHook{name: "h3", mu: &mu, order: &order}

		manager := NewPoolHookManager()
		manager.AddHook(h1)
		manager.AddHook(h2)
		manager.AddHook(h3)
		manager.RemoveHook(h1)

		want := []string{"h2", "h3"}
		ctx := context.Background()
		conn := &Conn{}

		order = nil
		if accept, err := manager.ProcessOnGet(ctx, conn, false); err != nil || !accept {
			t.Fatalf("ProcessOnGet = (%v, %v), want (true, nil)", accept, err)
		}
		if !reflect.DeepEqual(order, want) {
			t.Fatalf("ProcessOnGet order = %v, want %v", order, want)
		}

		order = nil
		if shouldPool, shouldRemove, err := manager.ProcessOnPut(ctx, conn); err != nil || !shouldPool || shouldRemove {
			t.Fatalf("ProcessOnPut = (%v, %v, %v), want (true, false, nil)", shouldPool, shouldRemove, err)
		}
		if !reflect.DeepEqual(order, want) {
			t.Fatalf("ProcessOnPut order = %v, want %v", order, want)
		}

		order = nil
		manager.ProcessOnRemove(ctx, conn, nil)
		if !reflect.DeepEqual(order, want) {
			t.Fatalf("ProcessOnRemove order = %v, want %v", order, want)
		}
	})

	t.Run("ConnPool", func(t *testing.T) {
		p := NewConnPool(&Options{
			Dialer: func(ctx context.Context) (net.Conn, error) {
				c, _ := net.Pipe()
				return c, nil
			},
			PoolSize:           1,
			MaxConcurrentDials: 1,
			DialTimeout:        time.Second,
			PoolTimeout:        time.Second,
		})
		defer p.Close()

		var mu sync.Mutex
		var order []string
		h1 := &orderRecordingHook{name: "h1", mu: &mu, order: &order}
		h2 := &orderRecordingHook{name: "h2", mu: &mu, order: &order}
		h3 := &orderRecordingHook{name: "h3", mu: &mu, order: &order}

		p.AddPoolHook(h1)
		p.AddPoolHook(h2)
		p.AddPoolHook(h3)
		p.RemovePoolHook(h1)

		ctx := context.Background()
		cn, err := p.Get(ctx)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		want := []string{"h2", "h3"}
		if !reflect.DeepEqual(order, want) {
			t.Fatalf("ConnPool Get hook order = %v, want %v", order, want)
		}
		p.Put(ctx, cn)
	})
}

type rendezvousHook struct {
	name    string
	entered chan struct{}
	release chan struct{}
	mu      *sync.Mutex
	seen    *[]string
}

func (h *rendezvousHook) step() {
	if h.entered != nil {
		close(h.entered)
	}
	if h.release != nil {
		<-h.release
	}
	h.mu.Lock()
	*h.seen = append(*h.seen, h.name)
	h.mu.Unlock()
}

func (h *rendezvousHook) OnGet(context.Context, *Conn, bool) (bool, error) {
	h.step()
	return true, nil
}

func (h *rendezvousHook) OnPut(context.Context, *Conn) (bool, bool, error) {
	h.step()
	return true, false, nil
}

func (h *rendezvousHook) OnRemove(context.Context, *Conn, error) {
	h.step()
}

// TestPoolHookManagerConcurrentProcessAndMutate verifies that ProcessOnGet,
// ProcessOnPut, and ProcessOnRemove iterate an immutable snapshot and do not
// race with concurrent RemoveHook/AddHook mutations or observe mutated elements
// mid-iteration.
func TestPoolHookManagerConcurrentProcessAndMutate(t *testing.T) {
	ctx := context.Background()
	conn := &Conn{}

	cases := []struct {
		name string
		run  func(*PoolHookManager)
	}{
		{
			name: "ProcessOnGet",
			run: func(m *PoolHookManager) {
				if accept, err := m.ProcessOnGet(ctx, conn, false); err != nil || !accept {
					t.Errorf("ProcessOnGet = (%v, %v), want (true, nil)", accept, err)
				}
			},
		},
		{
			name: "ProcessOnPut",
			run: func(m *PoolHookManager) {
				if shouldPool, shouldRemove, err := m.ProcessOnPut(ctx, conn); err != nil || !shouldPool || shouldRemove {
					t.Errorf("ProcessOnPut = (%v, %v, %v), want (true, false, nil)", shouldPool, shouldRemove, err)
				}
			},
		},
		{
			name: "ProcessOnRemove",
			run: func(m *PoolHookManager) {
				m.ProcessOnRemove(ctx, conn, nil)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var seen []string

			entered := make(chan struct{})
			release := make(chan struct{})

			h1 := &rendezvousHook{name: "h1", entered: entered, release: release, mu: &mu, seen: &seen}
			h2 := &rendezvousHook{name: "h2", mu: &mu, seen: &seen}
			h3 := &rendezvousHook{name: "h3", mu: &mu, seen: &seen}

			manager := NewPoolHookManager()
			manager.AddHook(h1)
			manager.AddHook(h2)

			done := make(chan struct{})
			go func() {
				defer close(done)
				tc.run(manager)
			}()

			<-entered
			// Mutate the manager while the iterator is paused between elements.
			// On the old in-place slice implementation, RemoveHook+AddHook
			// overwrote the backing array shared with the active iterator.
			manager.RemoveHook(h1)
			manager.AddHook(h3)
			close(release)
			<-done

			want := []string{"h1", "h2"}
			mu.Lock()
			got := append([]string(nil), seen...)
			mu.Unlock()
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("in-flight %s saw %v, want snapshot %v", tc.name, got, want)
			}
		})
	}
}

type noopPoolHook struct{}

func (*noopPoolHook) OnGet(context.Context, *Conn, bool) (bool, error) { return true, nil }
func (*noopPoolHook) OnPut(context.Context, *Conn) (bool, bool, error) { return true, false, nil }
func (*noopPoolHook) OnRemove(context.Context, *Conn, error)           {}

// TestPoolHookManagerConcurrentRace exercises concurrent reads (ProcessOnGet,
// ProcessOnPut, ProcessOnRemove, GetHooks, GetHookCount, Clone) against
// concurrent AddHook/RemoveHook mutations under -race.
func TestPoolHookManagerConcurrentRace(t *testing.T) {
	ctx := context.Background()
	conn := &Conn{}

	manager := NewPoolHookManager()
	h1 := &noopPoolHook{}
	h2 := &noopPoolHook{}
	h3 := &noopPoolHook{}
	manager.AddHook(h1)
	manager.AddHook(h2)

	stop := make(chan struct{})
	var writerWg sync.WaitGroup
	writerWg.Add(1)
	go func() {
		defer writerWg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				manager.RemoveHook(h1)
				manager.AddHook(h3)
				manager.RemoveHook(h3)
				manager.AddHook(h1)
			}
		}
	}()

	var readersWg sync.WaitGroup
	for i := 0; i < 4; i++ {
		readersWg.Add(1)
		go func() {
			defer readersWg.Done()
			for j := 0; j < 1000; j++ {
				_, _ = manager.ProcessOnGet(ctx, conn, false)
				_, _, _ = manager.ProcessOnPut(ctx, conn)
				manager.ProcessOnRemove(ctx, conn, nil)
				_ = manager.GetHookCount()
				_ = manager.GetHooks()
				_ = manager.Clone()
			}
		}()
	}

	readersWg.Wait()
	close(stop)
	writerWg.Wait()
}
