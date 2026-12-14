package pool

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type atomicStubPooler struct {
	cn      *Conn
	puts    atomic.Int32
	removes atomic.Int32
}

func (s *atomicStubPooler) NewConn(context.Context) (*Conn, error) { return s.cn, nil }
func (s *atomicStubPooler) CloseConn(context.Context, *Conn, string, string) error {
	return nil
}
func (s *atomicStubPooler) Get(context.Context) (*Conn, error) { return s.cn, nil }
func (s *atomicStubPooler) Put(context.Context, *Conn)         { s.puts.Add(1) }
func (s *atomicStubPooler) Remove(_ context.Context, _ *Conn, _ error) {
	s.removes.Add(1)
}
func (s *atomicStubPooler) RemoveWithoutTurn(ctx context.Context, cn *Conn, reason error) {
	s.Remove(ctx, cn, reason)
}
func (s *atomicStubPooler) Len() int                { return 1 }
func (s *atomicStubPooler) IdleLen() int            { return 0 }
func (s *atomicStubPooler) Size() int               { return 1 }
func (s *atomicStubPooler) Stats() *Stats           { return &Stats{} }
func (s *atomicStubPooler) Close() error            { return nil }
func (s *atomicStubPooler) AddPoolHook(PoolHook)    {}
func (s *atomicStubPooler) RemovePoolHook(PoolHook) {}

// TestStickyConnPoolGetRejectsBadConnAfterRemove verifies that a goroutine
// already parked on StickyConnPool.Get cannot receive a connection that the
// current holder marks bad via Remove.
func TestStickyConnPoolGetRejectsBadConnAfterRemove(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	stub := &atomicStubPooler{cn: NewConn(client)}
	p := NewStickyConnPool(stub)
	ctx := context.Background()

	cn, err := p.Get(ctx)
	if err != nil {
		t.Fatalf("first Get: %v", err)
	}

	type getRes struct {
		cn  *Conn
		err error
	}
	resCh := make(chan getRes, 1)
	go func() {
		got, err := p.Get(ctx)
		resCh <- getRes{cn: got, err: err}
	}()

	// Give the waiter a moment to pass the initial badConnError check and block on <-p.ch.
	time.Sleep(10 * time.Millisecond)
	p.Remove(ctx, cn, errors.New("connection broken"))

	select {
	case res := <-resCh:
		var badErr BadConnError
		if !errors.As(res.err, &badErr) {
			t.Fatalf("blocked Get after Remove = (%v, %v), want BadConnError", res.cn, res.err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked Get did not return after Remove")
	}

	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := stub.removes.Load(); got != 1 {
		t.Fatalf("parent Remove calls = %d, want 1", got)
	}
}

// TestStickyConnPoolGetRejectsBadConnAfterCloseOnPut verifies that a goroutine
// already parked on StickyConnPool.Get cannot receive a connection marked
// close-on-put when the current holder calls Put.
func TestStickyConnPoolGetRejectsBadConnAfterCloseOnPut(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	stub := &atomicStubPooler{cn: NewConn(client)}
	p := NewStickyConnPool(stub)
	ctx := context.Background()

	cn, err := p.Get(ctx)
	if err != nil {
		t.Fatalf("first Get: %v", err)
	}

	type getRes struct {
		cn  *Conn
		err error
	}
	resCh := make(chan getRes, 1)
	go func() {
		got, err := p.Get(ctx)
		resCh <- getRes{cn: got, err: err}
	}()

	time.Sleep(10 * time.Millisecond)
	cn.MarkCloseOnPut("unread replies")
	p.Put(ctx, cn)

	select {
	case res := <-resCh:
		var badErr BadConnError
		if !errors.As(res.err, &badErr) {
			t.Fatalf("blocked Get after CloseOnPut = (%v, %v), want BadConnError", res.cn, res.err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked Get did not return after Put(CloseOnPut)")
	}

	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := stub.removes.Load(); got != 1 {
		t.Fatalf("parent Remove calls = %d, want 1", got)
	}
}

// TestStickyConnPoolGetRespectsContextCancellation verifies that StickyConnPool.Get
// honors both an already-cancelled context and cancellation while blocked waiting
// for the connection to be returned.
func TestStickyConnPoolGetRespectsContextCancellation(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	stub := &atomicStubPooler{cn: NewConn(client)}
	p := NewStickyConnPool(stub)
	bg := context.Background()

	cn, err := p.Get(bg)
	if err != nil {
		t.Fatalf("first Get: %v", err)
	}

	// Case 1: context cancelled while blocked waiting on <-p.ch.
	waitCtx, cancel := context.WithCancel(bg)
	errCh := make(chan error, 1)
	go func() {
		_, err := p.Get(waitCtx)
		errCh <- err
	}()

	time.Sleep(10 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Get with cancelled ctx = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Get did not unblock when ctx was cancelled")
	}

	// Return conn so p.ch is non-empty, then verify an already-cancelled ctx fails.
	p.Put(bg, cn)

	expiredCtx, cancelExpired := context.WithCancel(bg)
	cancelExpired()
	if got, err := p.Get(expiredCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Get with already-cancelled ctx = (%v, %v), want context.Canceled", got, err)
	}

	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := stub.puts.Load(); got != 1 {
		t.Fatalf("parent Put calls = %d, want 1", got)
	}
}

// TestStickyConnPoolGetBadConnConcurrentCloseRemovesOnce exercises concurrent
// waiters, Remove, and Close under -race to confirm the underlying connection is
// removed from the parent pool exactly once.
func TestStickyConnPoolGetBadConnConcurrentCloseRemovesOnce(t *testing.T) {
	for i := 0; i < 50; i++ {
		client, server := net.Pipe()
		stub := &atomicStubPooler{cn: NewConn(client)}
		p := NewStickyConnPool(stub)
		bg := context.Background()

		cn, err := p.Get(bg)
		if err != nil {
			_ = client.Close()
			_ = server.Close()
			t.Fatalf("iter %d: first Get: %v", i, err)
		}

		var wg sync.WaitGroup
		for w := 0; w < 3; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				got, err := p.Get(bg)
				if err == nil {
					t.Errorf("iter %d: waiter received bad conn %v without error", i, got)
				}
			}()
		}

		p.Remove(bg, cn, errors.New("broken"))
		_ = p.Close()
		wg.Wait()

		_ = client.Close()
		_ = server.Close()
		if got := stub.removes.Load(); got != 1 {
			t.Fatalf("iter %d: parent Remove calls = %d, want 1", i, got)
		}
	}
}
