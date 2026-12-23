package redis

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
)

// fdHandoffSimHook performs a maintenance handoff the way the
// maintnotifications pool hook and worker do: on Put of a marked conn it
// marks it queued (unusable), then a worker dials the new endpoint, swaps the
// socket with SetNetConnAndInitConn, closes the old socket and clears the
// handoff state.
type fdHandoffSimHook struct {
	addr string
	done chan struct{}
	n    atomic.Int32
	err  atomic.Pointer[error]
}

func (h *fdHandoffSimHook) OnGet(_ context.Context, cn *pool.Conn, _ bool) (bool, error) {
	if !cn.IsUsable() {
		return false, errors.New("conn queued for handoff")
	}
	return true, nil
}

func (h *fdHandoffSimHook) OnPut(_ context.Context, cn *pool.Conn) (bool, bool, error) {
	if !cn.ShouldHandoff() {
		return true, false, nil
	}
	if err := cn.MarkQueuedForHandoff(); err != nil {
		return false, true, nil
	}
	go func() {
		defer close(h.done)
		old := cn.GetNetConn()
		nc, err := net.Dial("tcp", h.addr)
		if err == nil {
			err = cn.SetNetConnAndInitConn(context.Background(), nc)
		}
		if err != nil {
			h.err.Store(&err)
			return
		}
		_ = old.Close()
		cn.ClearHandoffState()
		h.n.Add(1)
	}()
	return true, false, nil
}

func (h *fdHandoffSimHook) OnRemove(context.Context, *pool.Conn, error) {}

// A tracked FD pipe conn marked for handoff (as the MOVING handler does) while
// misses and an own write are in flight: the session ends with a clean
// recycle, the handoff swaps the socket through the pool hooks, the old
// socket's entries are evicted (init generation bumped), every entry left in
// the cache is covered by a live tracking conn, later misses are stored again,
// a foreign write still invalidates, and no reservation or ticket leaks.
func TestFDCSC_HandoffOnTrackedPipe(t *testing.T) {
	for _, m := range fdCSCModes[:2] {
		t.Run(m.name, func(t *testing.T) { testFDCSCHandoff(t, m) })
	}
}

func testFDCSCHandoff(t *testing.T, m fdCSCMode) {
	ctx := context.Background()
	s := newCSCFaultServer(t)
	f := newForeignClient(t, s)
	keys := []string{"k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8"}
	for _, k := range keys {
		f.Set(ctx, k, "v1", 0)
	}
	f.Set(ctx, "w", "old", 0)
	// Replies stay held while the test sets up the handoff; a read timeout
	// there would end the session with a conn error (conn removed, no Put, no
	// handoff), so keep it well above the hold.
	c, lc := newFDCSCClient(t, s, func(o *Options) { o.ReadTimeout = 30 * time.Second })
	h := &fdHandoffSimHook{addr: s.addr, done: make(chan struct{})}
	c.loadPipelinePool().pool.AddPoolHook(h)
	ap := newFDCSCAP(t, c, m, AutoPipelineOptions{
		FullDuplexMaxHold: 30 * time.Second, FullDuplexIdleTimeout: 30 * time.Second,
	})

	if v := ap.Get(ctx, "w").Val(); v != "old" {
		t.Fatalf("warm-up read: %q", v)
	}
	cn := ap.fd.curConn.Load()
	if cn == nil {
		t.Fatal("engine holds no conn")
	}
	gen := c.cscConnInitGen(cn.GetID())
	if gen == 0 {
		t.Fatal("pipe conn is not tracked")
	}
	recycles := ap.fd.recycles.Load()

	// Misses k1..k4 and SET w are executed; their replies (and every later
	// frame on the conn) are held.
	s.HoldReplies(faultOnPipe(faultCmd("get", "k1")), true)
	var wg sync.WaitGroup
	got := make([]string, len(keys))
	read := func(i int) {
		defer wg.Done()
		got[i], _ = ap.Get(ctx, keys[i]).Result()
	}
	// Register each Executed waiter before the command is sent: a waiter
	// added after the server ran the command never fires.
	for i := 0; i < 4; i++ {
		executed := s.Executed(faultCmd("get", keys[i]))
		wg.Add(1)
		go read(i)
		waitClosed(t, executed, keys[i])
	}
	var setErr error
	setExecuted := s.Executed(faultCmd("set", "w"))
	wg.Add(1)
	go func() {
		defer wg.Done()
		setErr = ap.Set(ctx, "w", "new", 0).Err()
	}()
	waitClosed(t, setExecuted, "SET w")

	// MOVING arrives: mark the held conn; k5..k8 are submitted after it.
	if err := cn.MarkForHandoff(s.addr, 1); err != nil {
		t.Fatal(err)
	}
	for i := 4; i < len(keys); i++ {
		wg.Add(1)
		go read(i)
	}
	s.ReleaseReplies()
	wg.Wait()
	for i, k := range keys {
		if got[i] != "v1" {
			t.Fatalf("%s = %q, want v1", k, got[i])
		}
	}
	if setErr != nil {
		t.Fatal("SET w:", setErr)
	}
	if v := ap.Get(ctx, "w").Val(); v != "new" {
		t.Fatalf("read after own write: %q", v)
	}

	select {
	case <-h.done:
	case <-time.After(5 * time.Second):
		t.Fatal("handoff never ran")
	}
	if e := h.err.Load(); e != nil {
		t.Fatal("handoff:", *e)
	}
	if ap.fd.recycles.Load() <= recycles {
		t.Fatal("session did not recycle on the handoff mark")
	}
	if g := c.cscConnInitGen(cn.GetID()); g <= gen {
		t.Fatalf("init generation %d after handoff, was %d", g, gen)
	}

	// Every entry still cached is covered by a live tracking conn.
	for _, k := range append(keys, "w") {
		if fdCached(lc, c, fdGet(ctx, k)) && len(s.Armed(k)) == 0 {
			t.Fatalf("%s is cached but no live conn tracks it", k)
		}
	}

	// Misses after the handoff are stored and then hit.
	for _, k := range keys {
		_ = ap.Get(ctx, k).Val()
		hits := c.CSCStats().Hits
		if v := ap.Get(ctx, k).Val(); v != "v1" || c.CSCStats().Hits != hits+1 {
			t.Fatalf("%s after handoff: %q, hit=%v", k, v, c.CSCStats().Hits != hits)
		}
	}

	// A foreign write still invalidates every key.
	for _, k := range keys {
		f.Set(ctx, k, "v2", 0)
	}
	for _, k := range keys {
		deadline := time.Now().Add(2 * time.Second)
		for ap.Get(ctx, k).Val() != "v2" {
			if time.Now().After(deadline) {
				t.Fatalf("%s: stale after a foreign write (no invalidation)", k)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	barrierWaitFor(t, 3*time.Second, func() bool { return lc.barrier.pendingTotal() == 0 })
	t.Log("handoffs:", h.n.Load(), "recycles:", ap.fd.recycles.Load()-recycles, "conn", strconv.FormatUint(cn.GetID(), 10))
}
