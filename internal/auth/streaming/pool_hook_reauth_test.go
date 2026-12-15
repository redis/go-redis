package streaming

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
)

func newTestPooledConn(t *testing.T) (*pool.Conn, func()) {
	t.Helper()
	c1, c2 := net.Pipe()
	cn := pool.NewConn(c1)
	cn.GetStateMachine().Transition(pool.StateInitializing)
	cn.GetStateMachine().Transition(pool.StateIdle)
	return cn, func() {
		_ = cn.Close()
		_ = c1.Close()
		_ = c2.Close()
	}
}

// TestPooledReAuthCoalescesInFlightRotations verifies that when newer
// credential rotations arrive while a pooled connection's re-auth worker is
// running, the worker coalesces them and applies the latest rotation before
// returning the connection to IDLE and clearing tracking state.
func TestPooledReAuthCoalescesInFlightRotations(t *testing.T) {
	hook := NewReAuthPoolHook(2, 2*time.Second)
	cn, cleanup := newTestPooledConn(t)
	defer cleanup()

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var mu sync.Mutex
	var applied []int

	mkFn := func(version int) func(error) {
		return func(err error) {
			if err != nil {
				t.Errorf("rotation %d got unexpected err: %v", version, err)
				return
			}
			if version == 1 {
				close(firstStarted)
				<-releaseFirst
			}
			mu.Lock()
			applied = append(applied, version)
			mu.Unlock()
		}
	}

	hook.MarkForReAuth(cn.GetID(), mkFn(1))
	_, _, _ = hook.OnPut(context.Background(), cn)

	select {
	case <-firstStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("first pooled re-auth did not start")
	}

	// Rotations 2 and 3 arrive while rotation 1 is in flight; rotation 3
	// supersedes rotation 2 and must run before the worker exits.
	hook.MarkForReAuth(cn.GetID(), mkFn(2))
	hook.MarkForReAuth(cn.GetID(), mkFn(3))
	close(releaseFirst)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !hook.hasReAuth(cn.GetID()) && cn.GetStateMachine().GetState() == pool.StateIdle {
			break
		}
		time.Sleep(time.Millisecond)
	}

	if hook.hasReAuth(cn.GetID()) {
		t.Fatal("pooled connection still has pending/scheduled re-auth after in-flight worker completed")
	}
	if state := cn.GetStateMachine().GetState(); state != pool.StateIdle {
		t.Fatalf("conn state = %s, want IDLE", state)
	}

	mu.Lock()
	got := append([]int(nil), applied...)
	mu.Unlock()
	if !slices.Equal(got, []int{1, 3}) {
		t.Fatalf("applied rotations = %v, want [1 3]", got)
	}

	// Once IDLE, OnGet must accept the connection immediately.
	accept, err := hook.OnGet(context.Background(), cn, false)
	if err != nil || !accept {
		t.Fatalf("OnGet after re-auth = (%v, %v), want (true, nil)", accept, err)
	}
}

// TestPooledReAuthOnGetNotRejectedOnceIdle verifies that scheduledReAuth is
// cleared BEFORE transitioning UNUSABLE -> IDLE so a caller observing IDLE
// immediately after re-auth completes is never spuriously rejected by OnGet.
func TestPooledReAuthOnGetNotRejectedOnceIdle(t *testing.T) {
	hook := NewReAuthPoolHook(4, 2*time.Second)
	cn, cleanup := newTestPooledConn(t)
	defer cleanup()

	started := make(chan struct{})
	release := make(chan struct{})
	hook.MarkForReAuth(cn.GetID(), func(err error) {
		if err != nil {
			t.Errorf("unexpected err %v", err)
		}
		close(started)
		<-release
	})
	_, _, _ = hook.OnPut(context.Background(), cn)

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("re-auth did not start")
	}

	// Hold scheduledLock for reading while the callback returns: if the worker
	// transitions UNUSABLE -> IDLE before clearing scheduledReAuth, the conn
	// becomes IDLE while OnGet would still reject it.
	hook.scheduledLock.RLock()
	close(release)
	time.Sleep(30 * time.Millisecond)
	stateWhileScheduled := cn.GetStateMachine().GetState()
	hook.scheduledLock.RUnlock()

	if stateWhileScheduled == pool.StateIdle {
		t.Fatal("connection became IDLE while scheduledReAuth was still set (spurious OnGet rejection window)")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err := cn.GetStateMachine().AwaitAndTransition(ctx, pool.ValidFromIdle(), pool.StateInUse)
	cancel()
	if err != nil {
		t.Fatalf("failed to acquire IDLE conn: %v", err)
	}

	accept, hookErr := hook.OnGet(context.Background(), cn, false)
	cn.GetStateMachine().Transition(pool.StateIdle)
	if hookErr != nil || !accept {
		t.Fatalf("OnGet rejected conn after IDLE transition: accept=%v err=%v", accept, hookErr)
	}
}

// TestPooledReAuthPanicRestoresIdleState verifies that a panicking reAuthFn
// does not leave the pooled connection wedged in StateUnusable and still
// allows a newer pending rotation to execute.
func TestPooledReAuthPanicRestoresIdleState(t *testing.T) {
	hook := NewReAuthPoolHook(2, 2*time.Second)
	cn, cleanup := newTestPooledConn(t)
	defer cleanup()

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondRan := make(chan struct{})

	hook.MarkForReAuth(cn.GetID(), func(error) {
		close(firstStarted)
		<-releaseFirst
		panic("boom in reauth")
	})
	_, _, _ = hook.OnPut(context.Background(), cn)

	select {
	case <-firstStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("first re-auth did not start")
	}

	hook.MarkForReAuth(cn.GetID(), func(err error) {
		if err != nil {
			t.Errorf("second re-auth got err: %v", err)
		}
		close(secondRan)
	})
	close(releaseFirst)

	select {
	case <-secondRan:
	case <-time.After(2 * time.Second):
		t.Fatal("pending rotation did not run after first rotation panicked")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !hook.hasReAuth(cn.GetID()) && cn.GetStateMachine().GetState() == pool.StateIdle {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if state := cn.GetStateMachine().GetState(); state != pool.StateIdle {
		t.Fatalf("conn state after panicking re-auth = %s, want IDLE", state)
	}
}

// TestPooledReAuthClosedWhileWaitingSkipsErrorCallback verifies that closing a
// connection while a re-auth worker is awaiting IDLE does not invoke reAuthFn
// with ErrStateMachineClosed as a spurious re-auth failure.
func TestPooledReAuthClosedWhileWaitingSkipsErrorCallback(t *testing.T) {
	hook := NewReAuthPoolHook(1, 2*time.Second)
	cn, cleanup := newTestPooledConn(t)
	defer cleanup()

	// Hold the connection IN_USE so the re-auth worker blocks in AwaitAndTransition.
	if !cn.CompareAndSwapUsed(false, true) {
		t.Fatal("failed to transition conn to IN_USE")
	}

	var callbackErr atomic.Value
	var callbackCalled atomic.Bool
	hook.MarkForReAuth(cn.GetID(), func(err error) {
		callbackCalled.Store(true)
		if err != nil {
			callbackErr.Store(err)
		}
	})
	_, _, _ = hook.OnPut(context.Background(), cn)

	// Wait until the worker holds the single semaphore slot and enters AwaitAndTransition.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hook.workers.TryAcquire() {
			hook.workers.Release()
			time.Sleep(time.Millisecond)
			continue
		}
		break
	}
	time.Sleep(25 * time.Millisecond)

	// Close the connection while the worker is awaiting IDLE.
	_ = cn.Close()

	// Wait for the worker to exit and clear scheduledReAuth.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && hook.hasReAuth(cn.GetID()) {
		time.Sleep(time.Millisecond)
	}

	if callbackCalled.Load() {
		t.Fatalf("reAuthFn was spuriously invoked for closed conn with err=%v", callbackErr.Load())
	}

	// Contrast: a genuine timeout on an open connection must still report an error.
	hookTimeout := NewReAuthPoolHook(2, 30*time.Millisecond)
	cn2, cleanup2 := newTestPooledConn(t)
	defer cleanup2()
	if !cn2.CompareAndSwapUsed(false, true) {
		t.Fatal("failed to transition cn2 to IN_USE")
	}
	errCh := make(chan error, 1)
	hookTimeout.MarkForReAuth(cn2.GetID(), func(err error) {
		errCh <- err
	})
	_, _, _ = hookTimeout.OnPut(context.Background(), cn2)
	select {
	case err := <-errCh:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timeout error = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected timeout error callback for open IN_USE connection")
	}
}
