package redis

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/maintnotifications"
)

// Write-side G3 tests for the CSC write barrier on autopipeliners. The AP
// does not serve cache hits in this slice, so the plain Client sharing the
// cache is the observer: while an AP write is pending, a read through the
// client must not hit or populate the cache; after the write is acknowledged
// it must.

type apBarrierMode struct {
	name  string
	fd    bool
	async bool
}

var apBarrierModes = []apBarrierMode{
	{"HD/blocking", false, false},
	{"HD/async", false, true},
	{"FD/blocking", true, false},
	{"FD/async", true, true},
}

func newBarrierTestClient(t *testing.T, s *cscFaultServer, edit ...func(*Options)) (*Client, *LocalCache) {
	t.Helper()
	opt := &Options{
		Addr: s.addr, Protocol: 3, DisableIdentity: true, PoolSize: 4,
		ReadTimeout: time.Second, WriteTimeout: time.Second,
		ClientSideCacheConfig:    &ClientSideCacheConfig{MaxEntries: 128, DrainInterval: time.Hour},
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	}
	for _, e := range edit {
		e(opt)
	}
	c := NewClient(opt)
	lc, ok := c.csc.(*LocalCache)
	if !ok {
		t.Fatal("client has no LocalCache")
	}
	t.Cleanup(func() { assertNoCSCTicketLeak(t, lc) })
	t.Cleanup(func() { _ = c.Close() })
	return c, lc
}

func newBarrierTestAP(t *testing.T, c *Client, m apBarrierMode, o AutoPipelineOptions) *AutoPipeliner {
	t.Helper()
	o.FullDuplex = m.fd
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
	if ap.cscWrites == nil {
		t.Fatal("autopipeliner does not register writes")
	}
	t.Cleanup(func() { _ = ap.Close() })
	return ap
}

// primeCached sets key to val with the plain client and caches it.
func primeCached(t *testing.T, c *Client, key, val string) {
	t.Helper()
	ctx := context.Background()
	if err := c.Set(ctx, key, val, 0).Err(); err != nil {
		t.Fatal(err)
	}
	if v := c.Get(ctx, key).Val(); v != val {
		t.Fatalf("prime GET = %q", v)
	}
	h := c.CSCStats().Hits
	if v := c.Get(ctx, key).Val(); v != val || c.CSCStats().Hits != h+1 {
		t.Fatalf("prime: second GET did not hit (v=%q)", v)
	}
}

// assertUncachedRead reads key twice through c: both reads must return want
// and neither may hit the cache.
func assertUncachedRead(t *testing.T, c *Client, key, want string) {
	t.Helper()
	ctx := context.Background()
	h := c.CSCStats().Hits
	for i := 0; i < 2; i++ {
		if v := c.Get(ctx, key).Val(); v != want {
			t.Fatalf("read %d of %q = %q, want %q", i, key, v, want)
		}
	}
	if got := c.CSCStats().Hits; got != h {
		t.Fatalf("read of %q hit the cache while its write was pending", key)
	}
}

// assertCachedRead reads key until it hits: every read must return want and
// the cache must serve it within three reads. The first re-read may be
// fetched but not cached: the server's push for the pre-write read is still
// owed to the pool conn and evicts it when read (the pipe exemption does not
// apply to it).
func assertCachedRead(t *testing.T, c *Client, key, want string) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		h := c.CSCStats().Hits
		if v := c.Get(ctx, key).Val(); v != want {
			t.Fatalf("read %d of %q = %q, want %q", i, key, v, want)
		}
		if c.CSCStats().Hits != h {
			return
		}
	}
	t.Fatalf("%q was never served from the cache after its write", key)
}

func waitReleased(t *testing.T, lc *LocalCache) {
	t.Helper()
	barrierWaitFor(t, 3*time.Second, func() bool { return lc.barrier.pendingTotal() == 0 })
}

// startWrite runs fn on the AP's face: async returns at once, blocking runs
// on a goroutine. The returned channel yields fn's error at completion.
func startWrite(m apBarrierMode, fn func() Cmder) <-chan error {
	done := make(chan error, 1)
	if m.async {
		cmd := fn()
		go func() { done <- cmd.Err() }()
		return done
	}
	go func() { done <- fn().Err() }()
	return done
}

func waitErr(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("write did not complete")
		return nil
	}
}

// H2: the write was applied but not acknowledged.
func TestAPCSC_G3_OnWire(t *testing.T) {
	for _, m := range apBarrierModes {
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, lc := newBarrierTestClient(t, s)
			ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
			primeCached(t, c, "k", "v1")

			s.HoldReplies(faultOnUntracked(faultCmd("set", "k")), true)
			applied := s.Executed(faultCmd("set", "k"))
			done := startWrite(m, func() Cmder { return ap.Set(ctx, "k", "v2", 0) })
			waitClosed(t, applied, "SET applied")

			if lc.barrier.pendingTotal() == 0 {
				t.Fatal("write is not registered")
			}
			assertUncachedRead(t, c, "k", "v2")
			s.ReleaseReplies()
			if err := waitErr(t, done); err != nil {
				t.Fatal(err)
			}
			waitReleased(t, lc)
			assertCachedRead(t, c, "k", "v2")
		})
	}
}

// H1 + H3: the write is queued (sent, not applied); after its ack the old
// entry must be gone.
func TestAPCSC_G3_Queued(t *testing.T) {
	for _, m := range apBarrierModes {
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, lc := newBarrierTestClient(t, s)
			ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
			primeCached(t, c, "k", "v1")

			s.HoldRequests(faultOnUntracked(faultCmd("set", "k")), true)
			done := startWrite(m, func() Cmder { return ap.Set(ctx, "k", "v2", 0) })
			barrierWaitFor(t, 3*time.Second, func() bool { return s.HeldRequests() == 1 })

			assertUncachedRead(t, c, "k", "v1")
			s.ReleaseRequests()
			if err := waitErr(t, done); err != nil {
				t.Fatal(err)
			}
			waitReleased(t, lc)
			assertCachedRead(t, c, "k", "v2")
		})
	}
}

// Writes that do not go through AutoPipeliner.submit still register (C2).
func TestAPCSC_G3_OffSubmitPaths(t *testing.T) {
	type path struct {
		name  string
		hold  faultMatch
		write func(ctx context.Context, ap *AutoPipeliner) error
	}
	paths := []path{
		{"Do", faultCmd("set", "k"), func(ctx context.Context, ap *AutoPipeliner) error {
			return ap.Do(ctx, "set", "k", "v2").Err()
		}},
		{"DoRaw", faultCmd("set", "k"), func(ctx context.Context, ap *AutoPipeliner) error {
			return ap.DoRaw(ctx, "set", "k", "v2").Err()
		}},
		{"Pipeline", faultCmd("set", "k"), func(ctx context.Context, ap *AutoPipeliner) error {
			pipe := ap.Pipeline()
			pipe.Set(ctx, "k", "v2", 0)
			pipe.Get(ctx, "other")
			_, err := pipe.Exec(ctx)
			if errors.Is(err, Nil) {
				err = nil
			}
			return err
		}},
		{"TxPipeline", faultCmd("exec"), func(ctx context.Context, ap *AutoPipeliner) error {
			_, err := ap.TxPipelined(ctx, func(p Pipeliner) error {
				p.Set(ctx, "k", "v2", 0)
				return nil
			})
			return err
		}},
		{"Pipelined", faultCmd("set", "k"), func(ctx context.Context, ap *AutoPipeliner) error {
			_, err := ap.Pipelined(ctx, func(p Pipeliner) error {
				p.Set(ctx, "k", "v2", 0)
				return nil
			})
			return err
		}},
		{"TxPipelineExec", faultCmd("exec"), func(ctx context.Context, ap *AutoPipeliner) error {
			pipe := ap.TxPipeline()
			pipe.Set(ctx, "k", "v2", 0)
			_, err := pipe.Exec(ctx)
			return err
		}},
		{"FDPipelined", faultCmd("set", "k"), func(ctx context.Context, ap *AutoPipeliner) error {
			return ap.FDPipelined(ctx, []Cmder{NewStatusCmd(ctx, "set", "k", "v2")})
		}},
		{"Eval", faultCmd("eval"), func(ctx context.Context, ap *AutoPipeliner) error {
			// Script runner: global barrier. The fake server's EVAL does not
			// write, so SET runs first and the observer expects v2.
			if err := ap.Set(ctx, "k", "v2", 0).Err(); err != nil {
				return err
			}
			if err := ap.Eval(ctx, "return 1", []string{"x"}).Err(); err != nil && !errors.Is(err, Nil) {
				return err
			}
			return nil
		}},
	}
	for _, m := range apBarrierModes {
		for _, p := range paths {
			if p.name == "FDPipelined" && !m.fd {
				continue // FDPipelined needs a full-duplex autopipeliner
			}
			t.Run(m.name+"/"+p.name, func(t *testing.T) {
				ctx := context.Background()
				s := newCSCFaultServer(t)
				c, lc := newBarrierTestClient(t, s)
				ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
				primeCached(t, c, "k", "v1")

				s.HoldReplies(p.hold, true)
				name := "set"
				if p.name == "TxPipeline" || p.name == "TxPipelineExec" {
					name = "exec"
				} else if p.name == "Eval" {
					name = "eval"
				}
				applied := s.Executed(faultCmd(name))
				done := make(chan error, 1)
				go func() { done <- p.write(ctx, ap) }()
				waitClosed(t, applied, name+" applied")

				if lc.barrier.pendingTotal() == 0 {
					t.Fatal("write is not registered")
				}
				assertUncachedRead(t, c, "k", "v2")
				s.ReleaseReplies()
				if err := waitErr(t, done); err != nil {
					t.Fatal(err)
				}
				waitReleased(t, lc)
				assertCachedRead(t, c, "k", "v2")
			})
		}
	}
}

// A blocking-class write is diverted off the pipe and still registers.
func TestAPCSC_G3_DivertedWrite(t *testing.T) {
	for _, m := range apBarrierModes {
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, lc := newBarrierTestClient(t, s)
			ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
			primeCached(t, c, "dst", "v1")

			s.HoldReplies(faultCmd("blmove"), true)
			applied := s.Executed(faultCmd("blmove"))
			done := startWrite(m, func() Cmder { return ap.BLMove(ctx, "src", "dst", "LEFT", "LEFT", 0) })
			waitClosed(t, applied, "BLMOVE applied")
			assertUncachedRead(t, c, "dst", "v1")
			s.ReleaseReplies()
			_ = waitErr(t, done)
			waitReleased(t, lc)
			assertCachedRead(t, c, "dst", "v1")
		})
	}
}

// FD: the pipe conn dies with the write unacked; the write is replayed or
// fails. The barrier holds until the final settle.
func TestAPCSC_G3_FDReplay(t *testing.T) {
	for _, m := range apBarrierModes {
		if !m.fd {
			continue
		}
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, lc := newBarrierTestClient(t, s)
			ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
			primeCached(t, c, "k", "v1")

			s.HoldRequests(faultOnUntracked(faultCmd("set", "k")), true)
			done := startWrite(m, func() Cmder { return ap.Set(ctx, "k", "v2", 0) })
			barrierWaitFor(t, 3*time.Second, func() bool { return s.HeldRequests() == 1 })
			if s.DropConns(func(fc *faultConn) bool { return !fc.Tracked() }) == 0 {
				t.Fatal("no pipe conn to drop")
			}
			assertUncachedRead(t, c, "k", "v1")
			err := waitErr(t, done)
			if err != nil {
				// Failed with an unknown outcome: the hold keeps the key dirty.
				if lc.barrier.pendingTotal() == 0 {
					t.Fatalf("write failed (%v) and released at once", err)
				}
				t.Logf("write failed after the drop (%v); held", err)
				barrierWaitFor(t, 3*time.Second, func() bool { return lc.barrier.pendingTotal() == 0 })
				return
			}
			waitReleased(t, lc)
			assertCachedRead(t, c, "k", "v2")
		})
	}
}

// FD: a retryable reply moves the write to a pooled conn; the barrier holds
// until the off-pipe retry finishes.
func TestAPCSC_G3_RetryOnNormalConn(t *testing.T) {
	for _, m := range apBarrierModes {
		if !m.fd {
			continue
		}
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, lc := newBarrierTestClient(t, s, func(o *Options) {
				o.MaxRetries = 2
				o.MinRetryBackoff = time.Millisecond
				o.MaxRetryBackoff = time.Millisecond
			})
			ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
			primeCached(t, c, "k", "v1")

			s.Override(faultOnUntracked(faultCmd("set", "k")), "-LOADING Redis is loading the dataset in memory\r\n", true)
			s.HoldReplies(faultOnTracked(faultCmd("set", "k")), true)
			applied := s.Executed(faultOnTracked(faultCmd("set", "k")))
			done := startWrite(m, func() Cmder { return ap.Set(ctx, "k", "v2", 0) })
			waitClosed(t, applied, "retried SET applied")
			assertUncachedRead(t, c, "k", "v2")
			s.ReleaseReplies()
			if err := waitErr(t, done); err != nil {
				t.Fatal(err)
			}
			waitReleased(t, lc)
			assertCachedRead(t, c, "k", "v2")
		})
	}
}

// FD Pipeline(): the first command gets a retryable reply, so the whole batch
// is re-run on a pooled conn. The batch ticket must outlive the first FD
// completion (review F4).
func TestAPCSC_G3_FDPipelineRerun(t *testing.T) {
	for _, m := range apBarrierModes {
		if !m.fd {
			continue
		}
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, lc := newBarrierTestClient(t, s, func(o *Options) {
				o.MaxRetries = 2
				o.MinRetryBackoff = time.Millisecond
				o.MaxRetryBackoff = time.Millisecond
			})
			ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
			primeCached(t, c, "k", "v1")

			s.Override(faultCmd("set", "k"), "-LOADING Redis is loading the dataset in memory\r\n", true)
			s.HoldReplies(faultCmd("set", "k"), true)
			applied := s.Executed(faultCmd("set", "k"))
			done := make(chan error, 1)
			go func() {
				pipe := ap.Pipeline()
				pipe.Set(ctx, "k", "v2", 0)
				pipe.Incr(ctx, "n")
				_, err := pipe.Exec(ctx)
				done <- err
			}()
			waitClosed(t, applied, "re-run SET applied")
			assertUncachedRead(t, c, "k", "v2")
			s.ReleaseReplies()
			if err := waitErr(t, done); err != nil {
				t.Fatal(err)
			}
			waitReleased(t, lc)
			assertCachedRead(t, c, "k", "v2")
		})
	}
}

// An async caller that stops waiting does not release the write.
func TestAPCSC_G3_WriterCancelled(t *testing.T) {
	for _, m := range apBarrierModes {
		if !m.async {
			continue
		}
		t.Run(m.name, func(t *testing.T) {
			s := newCSCFaultServer(t)
			c, lc := newBarrierTestClient(t, s)
			ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
			primeCached(t, c, "k", "v1")

			ctx, cancel := context.WithCancel(context.Background())
			s.HoldReplies(faultOnUntracked(faultCmd("set", "k")), true)
			applied := s.Executed(faultCmd("set", "k"))
			cmd := NewStatusCmd(ctx, "set", "k", "v2")
			f := ap.Submit(ctx, cmd)
			waitClosed(t, applied, "SET applied")
			cancel()
			if err := f.WaitContext(ctx); !errors.Is(err, context.Canceled) {
				t.Fatalf("WaitContext = %v", err)
			}
			if lc.barrier.pendingTotal() == 0 {
				t.Fatal("cancelling the waiter released the write")
			}
			assertUncachedRead(t, c, "k", "v2")
			s.ReleaseReplies()
			if err := f.Wait(); err != nil {
				t.Fatal(err)
			}
			waitReleased(t, lc)
			assertCachedRead(t, c, "k", "v2")
		})
	}
}

// Rejections at submit release at once, without the D4 hold.
func TestAPCSC_G3_Unsent(t *testing.T) {
	for _, m := range apBarrierModes {
		t.Run(m.name+"/closed", func(t *testing.T) {
			s := newCSCFaultServer(t)
			c, lc := newBarrierTestClient(t, s)
			ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
			_ = ap.Close()
			ctx := context.Background()
			for _, err := range []error{ap.Set(ctx, "k", "v", 0).Err(), ap.Do(ctx, "set", "k", "v").Err()} {
				if !errors.Is(err, ErrClosed) {
					t.Fatalf("err = %v", err)
				}
			}
			if n := lc.barrier.pendingTotal(); n != 0 {
				t.Fatalf("rejected write still registered (%d)", n)
			}
		})
		// MaxQueuedCommands applies to the HD engine only (FD blocks on its window).
		if !m.async || m.fd {
			continue
		}
		t.Run(m.name+"/queue-full", func(t *testing.T) {
			s := newCSCFaultServer(t)
			c, lc := newBarrierTestClient(t, s)
			ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{MaxQueuedCommands: 1})
			ctx := context.Background()
			s.HoldReplies(faultOnUntracked(faultCmd("set", "a")), true)
			applied := s.Executed(faultCmd("set", "a"))
			first := ap.Set(ctx, "a", "1", 0)
			waitClosed(t, applied, "first SET applied")
			if err := ap.Set(ctx, "b", "1", 0).Err(); !errors.Is(err, ErrAutoPipelineQueueFull) {
				t.Fatalf("err = %v", err)
			}
			if n := lc.barrier.pendingTotal(); n != 1 {
				t.Fatalf("pendingTotal = %d, want 1 (only the accepted write)", n)
			}
			s.ReleaseReplies()
			if err := first.Err(); err != nil {
				t.Fatal(err)
			}
			waitReleased(t, lc)
		})
	}
}

// C3: on an unordered HD config a solo GET runs through Process (cache path)
// while an earlier SET to the same key is still unacknowledged in another
// batch. C4: same for a WithCache-marked read diverted to Process.
func TestAPCSC_SoloAndMarkedHoles(t *testing.T) {
	for _, marked := range []bool{false, true} {
		name := "solo"
		if marked {
			name = "marked"
		}
		t.Run(name, func(t *testing.T) {
			s := newCSCFaultServer(t)
			c, lc := newBarrierTestClient(t, s)
			ap := newBarrierTestAP(t, c, apBarrierMode{async: true},
				AutoPipelineOptions{Unordered: true, MaxConcurrentBatches: 2})
			primeCached(t, c, "k", "v1")
			ctx := context.Background()

			s.HoldReplies(faultOnUntracked(faultCmd("set", "k")), true)
			applied := s.Executed(faultCmd("set", "k"))
			set := ap.Set(ctx, "k", "v2", 0)
			waitClosed(t, applied, "SET applied")
			rctx := ctx
			if marked {
				rctx = WithCache(ctx)
			}
			h := c.CSCStats().Hits
			if v := ap.Get(rctx, "k").Val(); v != "v2" {
				t.Fatalf("GET after a pending SET = %q, want v2 (a stale cache hit)", v)
			}
			if c.CSCStats().Hits != h {
				t.Fatal("GET hit the cache while the SET was pending")
			}
			s.ReleaseReplies()
			if err := set.Err(); err != nil {
				t.Fatal(err)
			}
			waitReleased(t, lc)
			assertCachedRead(t, c, "k", "v2")
		})
	}
}

// Clients without CSC, or with CSC disabled, never register.
func TestAPCSC_NoCSCNoRegistrar(t *testing.T) {
	s := newCSCFaultServer(t)
	c := NewClient(&Options{
		Addr: s.addr, Protocol: 3, DisableIdentity: true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	t.Cleanup(func() { _ = c.Close() })
	ap, err := c.AutoPipelineWithOptions(&AutoPipelineOptions{FullDuplex: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ap.Close()
	if ap.cscWrites != nil {
		t.Fatal("registrar on a client without CSC")
	}
	if err := ap.Set(context.Background(), "k", "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
}

// A SET through FDPipelined registers with the barrier: with the
// invalidation push held, the plain client's next read is not served the old
// cached value.
func TestAPCSC_G3_FDPipelinedWriteThenRead(t *testing.T) {
	for _, m := range apBarrierModes {
		if !m.fd {
			continue
		}
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, _ := newBarrierTestClient(t, s)
			ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
			primeCached(t, c, "k", "v1")
			s.HoldPushes(func(*faultConn) bool { return true })
			if err := ap.FDPipelined(ctx, []Cmder{NewStatusCmd(ctx, "set", "k", "v2")}); err != nil {
				t.Fatal(err)
			}
			if v := c.Get(ctx, "k").Val(); v != "v2" {
				t.Fatalf("read after FDPipelined SET = %q, want v2", v)
			}
			s.ReleasePushes()
		})
	}
}

// A nil batch member is rejected with ErrFDPipelineDiverts, as without CSC,
// instead of panicking in the write barrier.
func TestAPCSC_FDPipelinedNilMember(t *testing.T) {
	for _, m := range apBarrierModes {
		if !m.fd {
			continue
		}
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, _ := newBarrierTestClient(t, s)
			ap := newBarrierTestAP(t, c, m, AutoPipelineOptions{})
			primeCached(t, c, "k", "v1")
			for _, batch := range [][]Cmder{
				{nil},
				{NewStatusCmd(ctx, "set", "k", "v2"), nil},
			} {
				if err := ap.FDPipelined(ctx, batch); !errors.Is(err, ErrFDPipelineDiverts) {
					t.Fatalf("FDPipelined(%v): err=%v, want ErrFDPipelineDiverts", batch, err)
				}
			}
		})
	}
}
