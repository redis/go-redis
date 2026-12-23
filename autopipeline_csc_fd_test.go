package redis

import (
	"context"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/maintnotifications"
)

// Design A read path (13.3/13.4/13.11) on the fault server: full-duplex
// autopipeliner on a standalone client with the built-in cache.

type fdCSCMode struct {
	name  string
	async bool
	pipes int
}

var fdCSCModes = []fdCSCMode{
	{"blocking", false, 1},
	{"async", true, 1},
	{"blocking/pipes=2", false, 2},
	{"async/pipes=2", true, 2},
}

func newFDCSCClient(t *testing.T, s *cscFaultServer, edit ...func(*Options)) (*Client, *LocalCache) {
	t.Helper()
	c, lc := newBarrierTestClient(t, s, append([]func(*Options){func(o *Options) {
		o.PipelinePoolSize = 4
	}}, edit...)...)
	t.Cleanup(func() { assertNoInProgress(t, lc) })
	return c, lc
}

func newFDCSCAP(t *testing.T, c *Client, m fdCSCMode, o AutoPipelineOptions) *AutoPipeliner {
	t.Helper()
	o.FullDuplex = true
	o.FullDuplexPipes = m.pipes
	var ap *AutoPipeliner
	var err error
	if m.async {
		ap, err = c.AsyncAutoPipelineWithOptions(&o)
	} else {
		ap, err = c.AutoPipelineWithOptions(&o)
	}
	if err != nil {
		t.Fatal(err)
	}
	if !ap.cscReadPath() {
		t.Fatal("FD autopipeliner is not on the cache read path")
	}
	t.Cleanup(func() { _ = ap.Close() })
	return ap
}

// assertNoInProgress fails when a reservation outlives the test (a missed
// cancel or fulfill path).
func assertNoInProgress(t testing.TB, lc *LocalCache) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := 0
		for i := range lc.shards {
			s := &lc.shards[i]
			s.mu.RLock()
			n += s.pending.n
			s.mu.RUnlock()
		}
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d reservations still IN_PROGRESS at teardown", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func newForeignClient(t *testing.T, s *cscFaultServer) *Client {
	t.Helper()
	c := NewClient(&Options{
		Addr: s.addr, Protocol: 3, DisableIdentity: true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func fdCached(lc *LocalCache, c *Client, cmd Cmder) bool {
	key, ok := cscRenderEntryKey(c.cscKeyPrefix, c.metadataView().cscFingerprint, cmd)
	if !ok {
		return false
	}
	s := lc.shardFor(key)
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.entries[key]
	return ok && e.state == cacheEntryValid
}

func fdGet(ctx context.Context, key string) *StringCmd { return NewStringCmd(ctx, "get", key) }

// A miss rides the pipe with CLIENT CACHING YES and is stored; the next read
// is a hit at submit that sends nothing.
func TestFDCSC_PublishAndHit(t *testing.T) {
	for _, m := range fdCSCModes {
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			newForeignClient(t, s).Set(ctx, "k", "v1", 0)
			c, lc := newFDCSCClient(t, s)
			ap := newFDCSCAP(t, c, m, AutoPipelineOptions{})
			if v := ap.Get(ctx, "k").Val(); v != "v1" {
				t.Fatalf("miss = %q", v)
			}
			if !fdCached(lc, c, fdGet(ctx, "k")) {
				t.Fatal("miss was not stored")
			}
			gets, h := s.Count("get"), c.CSCStats().Hits
			if v := ap.Get(ctx, "k").Val(); v != "v1" {
				t.Fatalf("hit = %q", v)
			}
			if s.Count("get") != gets || c.CSCStats().Hits != h+1 {
				t.Fatal("second read was not a hit at submit")
			}
			if n := s.Count("client"); n == 0 {
				t.Fatal("no CLIENT command seen")
			}
		})
	}
}

// A foreign write's push is read in stream order before the next reply on
// the pipe, and by the idle probe when the pipe is idle.
func TestFDCSC_IdleDrain(t *testing.T) {
	for _, probeOn := range []bool{true, false} {
		t.Run("probe="+strconv.FormatBool(probeOn), func(t *testing.T) {
			if !probeOn {
				old := cscFDIdleProbe
				cscFDIdleProbe = time.Hour
				t.Cleanup(func() { cscFDIdleProbe = old })
			}
			ctx := context.Background()
			s := newCSCFaultServer(t)
			w := newForeignClient(t, s)
			w.Set(ctx, "k", "v1", 0)
			c, _ := newFDCSCClient(t, s)
			ap := newFDCSCAP(t, c, fdCSCModes[0], AutoPipelineOptions{FullDuplexIdleTimeout: time.Hour})
			ap.Get(ctx, "k")
			if v := ap.Get(ctx, "k").Val(); v != "v1" {
				t.Fatal(v)
			}
			w.Set(ctx, "k", "v2", 0)
			time.Sleep(100 * time.Millisecond)
			v := ap.Get(ctx, "k").Val()
			if probeOn && v != "v2" {
				t.Fatalf("stale hit %q after the idle probe interval", v)
			}
			if !probeOn && v != "v1" {
				t.Fatalf("negative control: want the stale %q without the idle probe, got %q", "v1", v)
			}
			// Any pipe traffic drains the push in stream order.
			ap.Get(WithoutCache(ctx), "other")
			if v := ap.Get(ctx, "k").Val(); v != "v2" {
				t.Fatalf("after in-stream drain: %q", v)
			}
		})
	}
}

// Stream-order exemption: the push for an own write, read on the same pipe
// before the re-read's reply, does not evict the re-read's reservation.
// Negative control: with the exemption off the re-read is not stored. Never
// stale either way.
func TestFDCSC_PushHeldWhilePipelinedReread(t *testing.T) {
	for _, exempt := range []bool{true, false} {
		t.Run("exemption="+strconv.FormatBool(exempt), func(t *testing.T) {
			if !exempt {
				cscPipeExemption = false
				t.Cleanup(func() { cscPipeExemption = true })
			}
			ctx := context.Background()
			s := newCSCFaultServer(t)
			newForeignClient(t, s).Set(ctx, "k", "v1", 0)
			c, lc := newFDCSCClient(t, s)
			ap := newFDCSCAP(t, c, fdCSCModes[0], AutoPipelineOptions{FullDuplexIdleTimeout: time.Hour})
			ap.Get(ctx, "k") // stored; the pipe conn is armed for k
			// Own write: its push to the pipe conn is set aside until the
			// re-read is on the wire.
			s.HoldPushes(func(fc *faultConn) bool { return fc.onPipe() })
			if err := ap.Set(ctx, "k", "v2", 0).Err(); err != nil {
				t.Fatal(err)
			}
			waitReleased(t, lc)
			s.HoldRequests(faultOnPipe(faultCmd("get", "k")), true)
			done := make(chan string, 1)
			go func() { done <- ap.Get(ctx, "k").Val() }()
			barrierWaitFor(t, 3*time.Second, func() bool { return s.HeldRequests() == 1 })
			s.ReleasePushes()
			s.ReleaseRequests()
			if v := <-done; v != "v2" {
				t.Fatalf("re-read = %q", v)
			}
			cached := fdCached(lc, c, fdGet(ctx, "k"))
			if cached != exempt {
				t.Fatalf("re-read stored=%v, want %v", cached, exempt)
			}
			if v := ap.Get(ctx, "k").Val(); v != "v2" {
				t.Fatalf("stale %q", v)
			}
		})
	}
}

// Reorder of push, CLIENT CACHING ack and reply for a foreign write racing a
// reserved read on the pipe. A push before the reply means the read ran after
// the write: the new value is stored. A push after the reply deletes the
// stored old value. Never stale.
func TestFDCSC_Reorder(t *testing.T) {
	for _, order := range []string{"push,ack,reply", "ack,push,reply", "ack,reply,push"} {
		t.Run(order, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			w := newForeignClient(t, s)
			w.Set(ctx, "k", "v1", 0)
			c, lc := newFDCSCClient(t, s)
			ap := newFDCSCAP(t, c, fdCSCModes[0], AutoPipelineOptions{FullDuplexIdleTimeout: time.Hour})
			ap.Get(ctx, "k") // arms the pipe conn for k
			c.csc.Flush()    // the next read is a reserved miss
			done := make(chan string, 1)
			want := "v2"
			switch order {
			case "push,ack,reply":
				s.HoldRequests(faultOnPipe(faultCmd("client")), true)
				go func() { done <- ap.Get(ctx, "k").Val() }()
				barrierWaitFor(t, 3*time.Second, func() bool { return s.HeldRequests() >= 1 })
				w.Set(ctx, "k", "v2", 0)
				s.ReleaseRequests()
			case "ack,push,reply":
				s.HoldRequests(faultOnPipe(faultCmd("get", "k")), true)
				go func() { done <- ap.Get(ctx, "k").Val() }()
				barrierWaitFor(t, 3*time.Second, func() bool { return s.HeldRequests() == 1 })
				w.Set(ctx, "k", "v2", 0)
				s.ReleaseRequests()
			case "ack,reply,push":
				want = "v1"
				s.HoldReplies(faultOnPipe(faultCmd("get", "k")), true)
				applied := s.Executed(faultOnPipe(faultCmd("get", "k")))
				go func() { done <- ap.Get(ctx, "k").Val() }()
				waitClosed(t, applied, "GET executed")
				w.Set(ctx, "k", "v2", 0)
				s.ReleaseReplies()
			}
			if v := <-done; v != want {
				t.Fatalf("read = %q, want %q", v, want)
			}
			// The push after a reply is drained by the next pipe read.
			ap.Get(WithoutCache(ctx), "other")
			if v := ap.Get(ctx, "k").Val(); v != "v2" {
				t.Fatalf("stale %q after %s", v, order)
			}
			_ = lc
		})
	}
}

// Own writes: queued behind, on the wire, and acknowledged before the
// invalidation push arrives. A read submitted after the write never returns
// the old cached value.
func TestFDCSC_OwnWrite(t *testing.T) {
	for _, m := range fdCSCModes[:2] {
		for _, phase := range []string{"queued", "on-wire", "acked-push-held"} {
			t.Run(m.name+"/"+phase, func(t *testing.T) {
				ctx := context.Background()
				s := newCSCFaultServer(t)
				newForeignClient(t, s).Set(ctx, "k", "v1", 0)
				c, lc := newFDCSCClient(t, s)
				ap := newFDCSCAP(t, c, m, AutoPipelineOptions{})
				ap.Get(ctx, "k")
				if v := ap.Get(ctx, "k").Val(); v != "v1" {
					t.Fatal(v)
				}
				var setDone <-chan error
				switch phase {
				case "queued":
					s.HoldRequests(faultOnPipe(faultCmd("set", "k")), true)
					setDone = startWrite(apBarrierMode{fd: true, async: m.async}, func() Cmder { return ap.Set(ctx, "k", "v2", 0) })
					barrierWaitFor(t, 3*time.Second, func() bool { return s.HeldRequests() == 1 })
				case "on-wire":
					s.HoldReplies(faultOnPipe(faultCmd("set", "k")), true)
					applied := s.Executed(faultOnPipe(faultCmd("set", "k")))
					setDone = startWrite(apBarrierMode{fd: true, async: m.async}, func() Cmder { return ap.Set(ctx, "k", "v2", 0) })
					waitClosed(t, applied, "SET applied")
				case "acked-push-held":
					s.HoldPushes(func(fc *faultConn) bool { return true })
					if err := ap.Set(ctx, "k", "v2", 0).Err(); err != nil {
						t.Fatal(err)
					}
				}
				h := c.CSCStats().Hits
				get := ap.Get(ctx, "k")
				if phase != "acked-push-held" {
					// The read rides the pipe behind the write.
					s.ReleaseRequests()
					s.ReleaseReplies()
					if err := waitErr(t, setDone); err != nil {
						t.Fatal(err)
					}
				}
				if v := get.Val(); v != "v2" {
					t.Fatalf("read after own write = %q", v)
				}
				if c.CSCStats().Hits != h {
					t.Fatal("read after own write was a cache hit")
				}
				s.ReleasePushes()
				waitReleased(t, lc)
			})
		}
	}
}

// F1 on the async face: a read submitted before an own write returns the
// pre-write value and is not stored when the write followed it.
func TestFDCSC_AsyncOrder(t *testing.T) {
	ctx := context.Background()
	t.Run("GET-SET", func(t *testing.T) {
		s := newCSCFaultServer(t)
		newForeignClient(t, s).Set(ctx, "k", "v1", 0)
		c, lc := newFDCSCClient(t, s)
		ap := newFDCSCAP(t, c, fdCSCModes[1], AutoPipelineOptions{})
		get := ap.Get(ctx, "k")
		set := ap.Set(ctx, "k", "v2", 0)
		get2 := ap.Get(ctx, "k")
		if get.Val() != "v1" || set.Err() != nil || get2.Val() != "v2" {
			t.Fatal(get.Val(), set.Err(), get2.Val())
		}
		waitReleased(t, lc)
		if v := ap.Get(ctx, "k").Val(); v != "v2" {
			t.Fatalf("stale %q", v)
		}
	})
	t.Run("LRANGE-DEL", func(t *testing.T) {
		s := newCSCFaultServer(t)
		newForeignClient(t, s).RPush(ctx, "l", "a", "b")
		c, lc := newFDCSCClient(t, s)
		ap := newFDCSCAP(t, c, fdCSCModes[1], AutoPipelineOptions{})
		lr := ap.LRange(ctx, "l", 0, -1)
		del := ap.Del(ctx, "l")
		lr2 := ap.LRange(ctx, "l", 0, -1)
		if len(lr.Val()) != 2 || del.Val() != 1 || len(lr2.Val()) != 0 {
			t.Fatal(lr.Val(), del.Val(), lr2.Val())
		}
		waitReleased(t, lc)
		if v := ap.LRange(ctx, "l", 0, -1).Val(); len(v) != 0 {
			t.Fatalf("stale %v", v)
		}
	})
}

// Two pipelined misses of one key: one reservation, one CLIENT CACHING YES.
func TestFDCSC_SingleFlight(t *testing.T) {
	ctx := context.Background()
	s := newCSCFaultServer(t)
	newForeignClient(t, s).Set(ctx, "k", "v", 0)
	c, _ := newFDCSCClient(t, s)
	ap := newFDCSCAP(t, c, fdCSCModes[1], AutoPipelineOptions{})
	s.HoldRequests(faultOnPipe(faultCmd("client")), true)
	a := ap.Get(ctx, "k")
	b := ap.Get(ctx, "k")
	barrierWaitFor(t, 3*time.Second, func() bool { return s.HeldRequests() >= 1 })
	s.ReleaseRequests()
	if a.Val() != "v" || b.Val() != "v" {
		t.Fatal(a.Val(), b.Val())
	}
	if n := s.Count("client"); n == 0 {
		t.Fatal("no prefix")
	}
	if got := countCaching(s); got != 1 {
		t.Fatalf("%d CLIENT CACHING YES for two misses of one key", got)
	}
}

func countCaching(s *cscFaultServer) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, e := range s.execLog {
		if strings.Contains(strings.ToLower(e), "client caching yes") {
			n++
		}
	}
	return n
}

// A rejected CLIENT CACHING: the reply is returned, nothing is stored, the
// stream stays in sync.
func TestFDCSC_OptInAckRejected(t *testing.T) {
	ctx := context.Background()
	s := newCSCFaultServer(t)
	newForeignClient(t, s).Set(ctx, "k", "v", 0)
	c, lc := newFDCSCClient(t, s)
	ap := newFDCSCAP(t, c, fdCSCModes[0], AutoPipelineOptions{FullDuplexIdleTimeout: time.Hour})
	ap.Get(WithoutCache(ctx), "warm") // the session conn is up and tracked
	s.Override(func(fc *faultConn, a []string) bool {
		return fc.onPipe() && len(a) > 1 && strings.EqualFold(a[0], "client") && strings.EqualFold(a[1], "caching")
	}, "-ERR caching refused\r\n", true)
	if v := ap.Get(ctx, "k").Val(); v != "v" {
		t.Fatal(v)
	}
	if fdCached(lc, c, fdGet(ctx, "k")) {
		t.Fatal("stored a read whose CLIENT CACHING was rejected")
	}
	if v := ap.Get(WithoutCache(ctx), "k").Val(); v != "v" {
		t.Fatal("stream out of sync", v)
	}
}

// A pipe conn whose OPTIN tracking was rejected stays untracked: FD reads on
// it send no prefix and store nothing (PR 3 deviation).
func TestFDCSC_UntrackedSessionNeverStores(t *testing.T) {
	ctx := context.Background()
	s := newCSCFaultServer(t)
	newForeignClient(t, s).Set(ctx, "k", "v", 0)
	s.Override(func(fc *faultConn, a []string) bool {
		return len(a) > 3 && strings.EqualFold(a[0], "client") && strings.EqualFold(a[1], "tracking") && strings.EqualFold(a[3], "optin")
	}, "-ERR no optin\r\n", false)
	c, lc := newFDCSCClient(t, s)
	ap := newFDCSCAP(t, c, fdCSCModes[0], AutoPipelineOptions{})
	for i := 0; i < 3; i++ {
		if v := ap.Get(ctx, "k").Val(); v != "v" {
			t.Fatal(v)
		}
	}
	if fdCached(lc, c, fdGet(ctx, "k")) || countCaching(s) != 0 {
		t.Fatal("untracked session stored a read or sent a prefix")
	}
	if !c.autopipelineCSCActive() {
		t.Fatal("CSC was disabled by a pipe conn's rejection")
	}
}

// A retryable reply on a reserved read: the reservation is cancelled, the
// read is retried off the pipe, no error is cached.
func TestFDCSC_RetryableReply(t *testing.T) {
	ctx := context.Background()
	s := newCSCFaultServer(t)
	newForeignClient(t, s).Set(ctx, "k", "v", 0)
	c, _ := newFDCSCClient(t, s, func(o *Options) { o.MaxRetries = 2 })
	ap := newFDCSCAP(t, c, fdCSCModes[0], AutoPipelineOptions{})
	s.Override(faultOnPipe(faultCmd("get", "k")), "-LOADING Redis is loading\r\n", true)
	if v, err := ap.Get(ctx, "k").Result(); err != nil || v != "v" {
		t.Fatal(v, err)
	}
	if v, err := ap.Get(ctx, "k").Result(); err != nil || v != "v" {
		t.Fatal("cached error?", v, err)
	}
}

// Kill the pipe conn with reserved reads unacknowledged: they are replayed
// on a new conn and published there once; the old conn's entries go.
func TestFDCSC_ConnErrorReplay(t *testing.T) {
	ctx := context.Background()
	s := newCSCFaultServer(t)
	w := newForeignClient(t, s)
	w.Set(ctx, "old", "o", 0)
	w.Set(ctx, "k", "v", 0)
	c, lc := newFDCSCClient(t, s, func(o *Options) { o.MaxRetries = 3 })
	ap := newFDCSCAP(t, c, fdCSCModes[1], AutoPipelineOptions{})
	ap.Get(ctx, "old").Val()
	if !fdCached(lc, c, fdGet(ctx, "old")) {
		t.Fatal("setup: old not stored")
	}
	s.HoldRequests(faultOnPipe(faultCmd("get", "k")), true)
	get := ap.Get(ctx, "k")
	barrierWaitFor(t, 3*time.Second, func() bool { return s.HeldRequests() == 1 })
	if s.DropConns(func(fc *faultConn) bool { return fc.onPipe() && fc.tracked }) == 0 {
		t.Fatal("no pipe conn to drop")
	}
	s.ReleaseRequests()
	if v, err := get.Result(); err != nil || v != "v" {
		t.Fatal(v, err)
	}
	if fdCached(lc, c, fdGet(ctx, "old")) {
		t.Fatal("entry owned by the dropped conn survived")
	}
	barrierWaitFor(t, 3*time.Second, func() bool { return fdCached(lc, c, fdGet(ctx, "k")) })
}

// Session recycle (max hold) with reserved reads in flight: every reply is
// published once; the returned conn stays covered by the pool drainer.
func TestFDCSC_SessionRecycleMidFlight(t *testing.T) {
	ctx := context.Background()
	s := newCSCFaultServer(t)
	w := newForeignClient(t, s)
	for i := 0; i < 64; i++ {
		w.Set(ctx, "r"+strconv.Itoa(i), "v", 0)
	}
	c, lc := newFDCSCClient(t, s, func(o *Options) { o.ClientSideCacheConfig.DrainInterval = 5 * time.Millisecond })
	ap := newFDCSCAP(t, c, fdCSCModes[1], AutoPipelineOptions{FullDuplexMaxHold: time.Millisecond, FullDuplexIdleTimeout: time.Millisecond})
	var cmds []*StringCmd
	for i := 0; i < 64; i++ {
		cmds = append(cmds, ap.Get(ctx, "r"+strconv.Itoa(i)))
		if i%8 == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	for _, cmd := range cmds {
		if cmd.Val() != "v" {
			t.Fatal(cmd.Val(), cmd.Err())
		}
	}
	time.Sleep(20 * time.Millisecond) // sessions end, conns idle in the pool
	w.Set(ctx, "r0", "new", 0)
	barrierWaitFor(t, 3*time.Second, func() bool { return ap.Get(ctx, "r0").Val() == "new" })
	_ = lc
}

// FullDuplexPipes=2: MSET a b runs on pipe(a) and is held on the wire; a read
// of b on pipe(b) neither hits nor stores the old value.
func TestFDCSC_WritePipeA_ReadPipeB(t *testing.T) {
	ctx := context.Background()
	s := newCSCFaultServer(t)
	w := newForeignClient(t, s)
	c, lc := newFDCSCClient(t, s)
	ap := newFDCSCAP(t, c, fdCSCModes[2], AutoPipelineOptions{})
	a, b := "a", ""
	for i := 0; i < 100 && b == ""; i++ {
		if k := "b" + strconv.Itoa(i); ap.fdForKey(k) != ap.fdForKey(a) {
			b = k
		}
	}
	w.MSet(ctx, a, "1", b, "1")
	ap.Get(ctx, b)
	if !fdCached(lc, c, fdGet(ctx, b)) {
		t.Fatal("setup: b not stored")
	}
	s.HoldReplies(faultOnPipe(faultCmd("mset")), true)
	applied := s.Executed(faultOnPipe(faultCmd("mset")))
	done := startWrite(apBarrierMode{fd: true}, func() Cmder { return ap.MSet(ctx, a, "2", b, "2") })
	waitClosed(t, applied, "MSET applied")
	h := c.CSCStats().Hits
	if v := ap.Get(ctx, b).Val(); v != "2" || c.CSCStats().Hits != h {
		t.Fatalf("read on the other pipe = %q (hit=%v)", v, c.CSCStats().Hits != h)
	}
	if fdCached(lc, c, fdGet(ctx, b)) {
		t.Fatal("read on the other pipe stored while the write was pending")
	}
	s.ReleaseReplies()
	if err := waitErr(t, done); err != nil {
		t.Fatal(err)
	}
	waitReleased(t, lc)
}

// Close with reserved reads in flight leaves no reservation IN_PROGRESS
// (asserted by the client's teardown check).
func TestFDCSC_CancelPaths(t *testing.T) {
	ctx := context.Background()
	s := newCSCFaultServer(t)
	w := newForeignClient(t, s)
	for i := 0; i < 32; i++ {
		w.Set(ctx, "c"+strconv.Itoa(i), "v", 0)
	}
	c, lc := newFDCSCClient(t, s)
	o := AutoPipelineOptions{FullDuplex: true}
	ap, err := c.AsyncAutoPipelineWithOptions(&o)
	if err != nil {
		t.Fatal(err)
	}
	s.HoldReplies(faultOnPipe(faultCmd("get", "c5")), true)
	var cmds []*StringCmd
	for i := 0; i < 32; i++ {
		cmds = append(cmds, ap.Get(ctx, "c"+strconv.Itoa(i)))
	}
	go func() {
		time.Sleep(50 * time.Millisecond)
		s.ReleaseReplies()
	}()
	_ = ap.Close()
	for _, cmd := range cmds {
		_ = cmd.Err()
	}
	// Cancelled submit context: the read is not sent; nothing stays reserved.
	ap2 := newFDCSCAP(t, c, fdCSCModes[1], AutoPipelineOptions{})
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	_ = ap2.Get(cctx, "c1").Err()
	assertNoInProgress(t, lc)
}

// The tracking-mode policy and marks go through cscDecide: in OPT-IN mode an
// unmarked FD read is not stored, a WithCache read is.
func TestFDCSC_TrackingModePolicy(t *testing.T) {
	ctx := context.Background()
	s := newCSCFaultServer(t)
	newForeignClient(t, s).Set(ctx, "k", "v", 0)
	c, lc := newFDCSCClient(t, s, func(o *Options) { o.ClientSideCacheTrackingMode = TrackingModeOptIn })
	ap := newFDCSCAP(t, c, fdCSCModes[0], AutoPipelineOptions{})
	ap.Get(ctx, "k")
	if fdCached(lc, c, fdGet(ctx, "k")) {
		t.Fatal("OPT-IN: unmarked read stored")
	}
	ap.Get(WithCache(ctx), "k")
	if !fdCached(lc, c, fdGet(WithCache(ctx), "k")) {
		t.Fatal("OPT-IN: WithCache read not stored")
	}
	h := c.CSCStats().Hits
	ap.Get(WithoutCache(ctx), "k")
	if c.CSCStats().Hits != h {
		t.Fatal("WithoutCache read was a hit")
	}
}

type fdCSCCountHook struct{ n atomic.Int32 }

func (h *fdCSCCountHook) DialHook(next DialHook) DialHook { return next }
func (h *fdCSCCountHook) ProcessHook(next ProcessHook) ProcessHook {
	return func(ctx context.Context, cmd Cmder) error {
		h.n.Add(1)
		return next(ctx, cmd)
	}
}

func (h *fdCSCCountHook) ProcessPipelineHook(next ProcessPipelineHook) ProcessPipelineHook {
	return next
}

// A hit runs inside the ProcessHook chain when hooks exist.
func TestFDCSC_HitRunsHooks(t *testing.T) {
	ctx := context.Background()
	s := newCSCFaultServer(t)
	newForeignClient(t, s).Set(ctx, "k", "v", 0)
	c, _ := newFDCSCClient(t, s)
	h := &fdCSCCountHook{}
	c.AddHook(h)
	ap := newFDCSCAP(t, c, fdCSCModes[0], AutoPipelineOptions{})
	ap.Get(ctx, "k")
	before, hits := h.n.Load(), c.CSCStats().Hits
	if v := ap.Get(ctx, "k").Val(); v != "v" || c.CSCStats().Hits != hits+1 {
		t.Fatal("not a hit", v)
	}
	if h.n.Load() != before+1 {
		t.Fatalf("hook ran %d times for a hit, want 1", h.n.Load()-before)
	}
}

// Hook-free blocking hit with a reused command and a cached nil allocates
// nothing.
func TestFDCSC_HitAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector drops sync.Pool items")
	}
	ctx := context.Background()
	s := newCSCFaultServer(t)
	c, _ := newFDCSCClient(t, s)
	ap := newFDCSCAP(t, c, fdCSCModes[0], AutoPipelineOptions{})
	cmd := NewStringCmd(ctx, "get", "missing")
	_ = ap.Process(ctx, cmd) // stores the nil reply
	hits := c.CSCStats().Hits
	allocs := testing.AllocsPerRun(200, func() { _ = ap.Process(ctx, cmd) })
	if c.CSCStats().Hits < hits+200 {
		t.Fatal("not served from the cache")
	}
	if allocs != 0 {
		t.Fatalf("%.1f allocs per hit, want 0", allocs)
	}
}

// Out of scope: HD, Unordered, cluster and MultiDB autopipeliners keep
// master's read handling (no FD cache read path).
func TestFDCSC_OutOfScope(t *testing.T) {
	s := newCSCFaultServer(t)
	c, _ := newFDCSCClient(t, s)
	for _, o := range []AutoPipelineOptions{{}, {Unordered: true}} {
		ap, err := c.AutoPipelineWithOptions(&o)
		if err != nil {
			t.Fatal(err)
		}
		if ap.cscReadPath() {
			t.Fatalf("%+v is on the FD cache read path", o)
		}
		_ = ap.Close()
	}
	noPipe, _ := newBarrierTestClient(t, s, func(o *Options) { o.PipelinePoolSize = -1 })
	ap, err := noPipe.AutoPipelineWithOptions(&AutoPipelineOptions{FullDuplex: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ap.Close()
	if ap.cscReadPath() {
		t.Fatal("FD without a pipeline pool is on the read path")
	}
}
