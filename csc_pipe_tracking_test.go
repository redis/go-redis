package redis

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/maintnotifications"
)

// Pipeline-pool tracking (T1-T6): with CSC on, pipeline-pool
// conns run CLIENT TRACKING ON OPTIN whatever the client's tracking mode.
// Nothing sends CLIENT CACHING YES on them yet, so no read on them is
// tracked, and plain pipelines behave as before.

var cscPipeModes = []TrackingMode{TrackingModePlain, TrackingModeOptIn, TrackingModeOptOut}

func newPipeTestClient(t *testing.T, s *cscFaultServer, mode TrackingMode, edit ...func(*Options)) (*Client, *LocalCache) {
	t.Helper()
	return newBarrierTestClient(t, s, append([]func(*Options){func(o *Options) {
		o.ClientSideCacheTrackingMode = mode
		o.PipelinePoolSize = 1
	}}, edit...)...)
}

// pipeServerID returns the fault-server id of the client's only pipeline
// conn (PipelinePoolSize 1, no concurrent pipeline, so no spill).
func pipeServerID(t *testing.T, c *Client) int {
	t.Helper()
	ctx := context.Background()
	var id *IntCmd
	if _, err := c.Pipelined(ctx, func(p Pipeliner) error {
		id = p.ClientID(ctx)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return int(id.Val())
}

func assertPipeUnarmed(t *testing.T, s *cscFaultServer, pipeID int, keys ...string) {
	t.Helper()
	for _, k := range keys {
		for _, id := range s.Armed(k) {
			if id == pipeID {
				t.Fatalf("the pipeline conn is armed for %q", k)
			}
		}
	}
}

// TestFDCSC_PipelineMembersUntracked: plain pipelines, transactions, HD
// batches and FD reads on a pipeline conn arm nothing on the server, send no
// CLIENT CACHING, and return the server's values.
func TestFDCSC_PipelineMembersUntracked(t *testing.T) {
	for _, mode := range cscPipeModes {
		t.Run(mode.String(), func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, _ := newPipeTestClient(t, s, mode)
			for _, k := range []string{"a", "b", "c", "d", "e"} {
				if err := c.Set(ctx, k, "v"+k, 0).Err(); err != nil {
					t.Fatal(err)
				}
			}
			pipeID := pipeServerID(t, c)
			if got := s.TrackModes()[pipeID]; got != "optin" {
				t.Fatalf("pipeline conn tracking = %q, want optin", got)
			}

			cmds, err := c.Pipelined(ctx, func(p Pipeliner) error {
				p.Get(ctx, "a")
				p.MGet(ctx, "a", "b")
				return nil
			})
			if err != nil || cmds[0].(*StringCmd).Val() != "va" ||
				!reflect.DeepEqual(cmds[1].(*SliceCmd).Val(), []interface{}{"va", "vb"}) {
				t.Fatal("pipeline", err, cmds)
			}
			if _, err := c.TxPipelined(ctx, func(p Pipeliner) error {
				p.Get(ctx, "b")
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			hd, err := c.AsyncAutoPipelineWithOptions(&AutoPipelineOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer hd.Close()
			var hdCmds []*StringCmd
			for i := 0; i < 8; i++ {
				hdCmds = append(hdCmds, hd.Get(WithoutCache(ctx), "c"))
			}
			for _, g := range hdCmds {
				if g.Val() != "vc" {
					t.Fatal("HD GET", g)
				}
			}

			for _, async := range []bool{false, true} {
				var fd *AutoPipeliner
				if async {
					fd, err = c.AsyncAutoPipelineWithOptions(&AutoPipelineOptions{FullDuplex: true})
				} else {
					fd, err = c.AutoPipelineWithOptions(&AutoPipelineOptions{FullDuplex: true})
				}
				if err != nil {
					t.Fatal(err)
				}
				// An uncached FD read (a cacheable one is a cache miss now,
				// tracked by design; see autopipeline_csc_fd_test.go).
				if v := fd.Get(WithoutCache(ctx), "d").Val(); v != "vd" {
					t.Fatal("FD GET", v)
				}
				p := fd.Pipeline()
				g := p.Get(ctx, "e")
				if _, err := p.Exec(ctx); err != nil || g.Val() != "ve" {
					t.Fatal("FD pipeline", err, g)
				}
				_ = fd.Close()
			}

			assertPipeUnarmed(t, s, pipeID, "a", "b", "c", "d", "e")
			if n := s.CountOn(pipeID, "client", "caching"); n != 0 {
				t.Fatalf("%d CLIENT CACHING commands on the pipeline conn", n)
			}
			if got := s.TrackModes()[pipeID]; got != "optin" {
				t.Fatalf("pipeline conn replaced or retracked: %q", got)
			}
		})
	}
}

// TestCSCPipeConn_PlainPipelineUnchanged: the same pipelines return the same
// replies on a CSC client (pipeline conns tracked OPTIN) as on a client
// without CSC, leave the cache alone, and survive the null push FLUSHDB now
// sends to the pipeline conn.
func TestCSCPipeConn_PlainPipelineUnchanged(t *testing.T) {
	run := func(t *testing.T, c *Client) []string {
		ctx := context.Background()
		var out []string
		record := func(cmds []Cmder, err error) {
			out = append(out, fmt.Sprintf("err=%v", err))
			for _, cmd := range cmds {
				out = append(out, cmd.String())
			}
		}
		record(c.Pipelined(ctx, func(p Pipeliner) error {
			p.Set(ctx, "k", "1", 0)
			p.Get(ctx, "k")
			p.Incr(ctx, "k")
			p.MGet(ctx, "k", "missing")
			p.Get(ctx, "missing")
			p.Del(ctx, "k")
			return nil
		}))
		record(c.TxPipelined(ctx, func(p Pipeliner) error {
			p.Set(ctx, "t", "x", 0)
			p.Get(ctx, "t")
			return nil
		}))
		record(c.Pipelined(ctx, func(p Pipeliner) error {
			p.FlushDB(ctx)
			return nil
		}))
		record(c.Pipelined(ctx, func(p Pipeliner) error {
			p.Get(ctx, "t")
			p.Set(ctx, "u", "y", 0)
			p.Get(ctx, "u")
			return nil
		}))
		return out
	}

	base := newCSCFaultServer(t)
	plain := NewClient(&Options{
		Addr: base.addr, Protocol: 3, DisableIdentity: true, PipelinePoolSize: 1,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	t.Cleanup(func() { _ = plain.Close() })
	want := run(t, plain)

	for _, mode := range cscPipeModes {
		t.Run(mode.String(), func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, lc := newPipeTestClient(t, s, mode)
			if err := c.Get(WithCache(ctx), "other").Err(); err != Nil {
				t.Fatal(err)
			}
			st := lc.Stats()
			got := run(t, c)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("replies differ from a client without CSC:\n got  %q\n want %q", got, want)
			}
			// Pipelines neither read nor fill the cache.
			if after := lc.Stats(); after.Hits != st.Hits || after.Misses != st.Misses {
				t.Fatalf("pipelines touched the cache: %+v -> %+v", st, after)
			}
			pipeID := pipeServerID(t, c)
			assertPipeUnarmed(t, s, pipeID, "k", "t", "u", "missing")
			if v := c.Get(ctx, "u").Val(); v != "y" {
				t.Fatalf("GET after the pipelines = %q", v)
			}
		})
	}
}

// ownEntry publishes a cache entry for key owned by cn under its current
// init generation, as a pipelined read on cn will.
func ownEntry(t *testing.T, c *Client, lc *LocalCache, cn *pool.Conn, key string) string {
	t.Helper()
	ck := "test-owned:" + key
	tok, fetch := lc.Reserve(ck, []string{cscNamespacedKey(c.cscKeyPrefix, key)})
	if !fetch || tok == 0 {
		t.Fatal("reserve failed")
	}
	gen := c.cscConnInitGen(cn.GetID())
	if gen == 0 {
		t.Fatal("pipeline conn has no init generation (not tracked)")
	}
	if !c.cscHook().fulfillOwnedIfCovered(ck, tok, cn.GetID(), gen, []byte("v")) {
		t.Fatal("publish failed")
	}
	return ck
}

func hasEntry(lc *LocalCache, ck string) bool {
	s := lc.shardFor(ck)
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.entries[ck]
	return ok
}

// TestCSCPipeConn_Coverage: entries owned by a pipeline conn are evicted when
// the pipeline pool removes the conn (OnRemove), when the conn closes (close
// hook), and before a handoff replaces its socket (reinit hook).
func TestCSCPipeConn_Coverage(t *testing.T) {
	ctx := context.Background()
	s := newCSCFaultServer(t)
	c, lc := newPipeTestClient(t, s, TrackingModePlain)
	pp := c.getPipelinePool()
	errGone := errors.New("test: removed")

	t.Run("remove", func(t *testing.T) {
		cn, err := pp.Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.initPooledConn(ctx, pp, cn); err != nil {
			t.Fatal(err)
		}
		if !cn.CscOptInOnly() {
			t.Fatal("pipeline conn not marked OPTIN")
		}
		ck := ownEntry(t, c, lc, cn, "r")
		pp.Remove(ctx, cn, errGone)
		if hasEntry(lc, ck) {
			t.Fatal("entry owned by a removed pipeline conn survived")
		}
		if c.cscConnInitGen(cn.GetID()) != 0 {
			t.Fatal("removed conn kept its init generation")
		}
	})

	t.Run("close", func(t *testing.T) {
		cn, err := pp.Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.initPooledConn(ctx, pp, cn); err != nil {
			t.Fatal(err)
		}
		ck := ownEntry(t, c, lc, cn, "c")
		_ = cn.Close()
		if hasEntry(lc, ck) {
			t.Fatal("entry owned by a closed pipeline conn survived")
		}
		pp.Remove(ctx, cn, errGone)
	})

	t.Run("reinit", func(t *testing.T) {
		cn, err := pp.Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.initPooledConn(ctx, pp, cn); err != nil {
			t.Fatal(err)
		}
		ck := ownEntry(t, c, lc, cn, "h")
		gen := c.cscConnInitGen(cn.GetID())
		nc, err := net.Dial("tcp", s.addr)
		if err != nil {
			t.Fatal(err)
		}
		cn.GetStateMachine().Transition(pool.StateUnusable)
		if err := cn.SetNetConnAndInitConn(ctx, nc); err != nil {
			t.Fatal(err)
		}
		if hasEntry(lc, ck) {
			t.Fatal("entry owned by the old socket survived the reinit")
		}
		if got := c.cscConnInitGen(cn.GetID()); got != gen+1 {
			t.Fatalf("init generation %d -> %d, want +1", gen, got)
		}
		if !cn.CscOptInOnly() {
			t.Fatal("reinitialized pipeline conn lost its OPTIN mark")
		}
		pp.Remove(ctx, cn, errGone)
	})
}

// TestCSCPipeConn_DrainerSweepsIdle: an invalidation pushed to an idle
// pipeline conn is read by the background drainer, which deletes the entry.
func TestCSCPipeConn_DrainerSweepsIdle(t *testing.T) {
	ctx := context.Background()
	s := newCSCFaultServer(t)
	c, lc := newPipeTestClient(t, s, TrackingModePlain, func(o *Options) {
		o.ClientSideCacheConfig.DrainInterval = 5 * time.Millisecond
	})
	pipeID := pipeServerID(t, c) // dials the pipeline conn; it is idle now
	pp := c.getPipelinePool()
	cn, err := pp.Get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ck := ownEntry(t, c, lc, cn, "k")
	pp.Put(ctx, cn)
	s.ArmConn(pipeID, "k")

	other := NewClient(&Options{
		Addr: s.addr, Protocol: 3, DisableIdentity: true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	t.Cleanup(func() { _ = other.Close() })
	if err := other.Set(ctx, "k", "new", 0).Err(); err != nil {
		t.Fatal(err)
	}
	barrierWaitFor(t, 2*time.Second, func() bool { return !hasEntry(lc, ck) })
}

// TestFDCSC_SessionOnTrackedPipeConn: with CSC on, the FD session leases a
// pipeline conn (tracked OPTIN), also while the main pool is free, and never
// a main-pool conn.
func TestFDCSC_SessionOnTrackedPipeConn(t *testing.T) {
	for _, mode := range cscPipeModes {
		t.Run(mode.String(), func(t *testing.T) {
			ctx := context.Background()
			s := newCSCFaultServer(t)
			c, _ := newPipeTestClient(t, s, mode)
			pipeID := pipeServerID(t, c)
			fd, err := c.AsyncAutoPipelineWithOptions(&AutoPipelineOptions{FullDuplex: true})
			if err != nil {
				t.Fatal(err)
			}
			defer fd.Close()
			var wg sync.WaitGroup
			for i := 0; i < 32; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_ = fd.Get(WithoutCache(ctx), "fdkey").Err()
				}()
			}
			wg.Wait()
			if n := s.CountOn(pipeID, "get", "fdkey"); n != 32 {
				t.Fatalf("pipeline conn served %d of 32 FD reads", n)
			}
			if got := s.TrackModes()[pipeID]; got != "optin" {
				t.Fatalf("FD session conn tracking = %q, want optin", got)
			}
		})
	}
}
