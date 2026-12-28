package redis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/maintnotifications"
)

// cscValueServer holds one value. GET returns it, SET replaces it. It never
// sends an invalidation, so a cached value goes away only when the client
// evicts it.
type cscValueServer struct {
	addr    string
	version atomic.Int32
	gets    atomic.Int32
	absent  atomic.Bool
	moved   atomic.Pointer[string]
	onSet   atomic.Pointer[func() (drop bool)]
}

func newCSCValueServer(t testing.TB) *cscValueServer {
	s := &cscValueServer{}
	s.addr = "127.0.0.1" + newClusterCSCTestServer(t, func(name string) string {
		if fn := s.onSet.Load(); fn != nil && name == "set" && (*fn)() {
			return dropTestRESPConn
		}
		if to := s.moved.Load(); to != nil && (name == "get" || name == "set") {
			return "-MOVED 1 " + *to + "\r\n"
		}
		switch name {
		case "hello":
			return "%0\r\n"
		case "ping":
			return "+PONG\r\n"
		case "get":
			s.gets.Add(1)
			if s.absent.Load() {
				return "_\r\n"
			}
			v := fmt.Sprintf("v%d", s.version.Load())
			return fmt.Sprintf("$%d\r\n%s\r\n", len(v), v)
		case "set":
			s.version.Add(1)
			return "+OK\r\n"
		case "exec":
			return "*1\r\n+OK\r\n"
		default:
			return "+OK\r\n"
		}
	})
	return s
}

func cscNodesTestCluster(addr string) *ClusterOptions {
	return clusterCSCTestOptions(func() []ClusterSlot {
		return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{{Addr: addr}}}}
	})
}

func cscNodesTestOptions(addr string) *Options {
	return &Options{
		Addr: addr, Protocol: 3, DisableIdentity: true, MaxRetries: -1,
		ClientSideCacheConfig:    &ClientSideCacheConfig{MaxEntries: 128},
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	}
}

type cscNodesClient interface {
	AutoPipeline() (*AutoPipeliner, error)
	AsyncAutoPipeline() (*AutoPipeliner, error)
}

// forEachCSCNodesClient runs fn on both faces of a cluster, a MultiDB client
// with a standalone member and one with a cluster member. MultiDB retries once,
// so that one failed command does not open the member's breaker.
func forEachCSCNodesClient(t *testing.T, fn func(t *testing.T, ap *AutoPipeliner, s *cscValueServer)) {
	clients := map[string]func(t *testing.T, addr string) cscNodesClient{
		"cluster": func(t *testing.T, addr string) cscNodesClient {
			c := NewClusterClient(cscNodesTestCluster(addr))
			t.Cleanup(func() { _ = c.Close() })
			return c
		},
		"multidb-standalone": func(t *testing.T, addr string) cscNodesClient {
			return newFDTestMultiDBRetries(t, 1, MultiDBClientConfig{Options: cscNodesTestOptions(addr), Weight: 1})
		},
		"multidb-cluster": func(t *testing.T, addr string) cscNodesClient {
			return newFDTestMultiDBRetries(t, 1, MultiDBClientConfig{ClusterOptions: cscNodesTestCluster(addr), Weight: 1})
		},
	}
	for name, newClient := range clients {
		for _, async := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/async=%t", name, async), func(t *testing.T) {
				s := newCSCValueServer(t)
				c := newClient(t, s.addr)
				get := c.AutoPipeline
				if async {
					get = c.AsyncAutoPipeline
				}
				ap, err := get()
				if err != nil {
					t.Fatal(err)
				}
				fn(t, ap, s)
			})
		}
	}
}

func wantCSCGet(t *testing.T, ap *AutoPipeliner, ctx context.Context, want string) {
	t.Helper()
	if got, err := ap.Get(ctx, "key").Result(); got != want || err != nil {
		t.Fatalf("GET = %q, %v; want %q", got, err, want)
	}
}

func TestAutoPipelineNodeCacheHit(t *testing.T) {
	forEachCSCNodesClient(t, func(t *testing.T, ap *AutoPipeliner, s *cscValueServer) {
		ctx := context.Background()
		for i := 0; i < 10; i++ {
			wantCSCGet(t, ap, ctx, "v0")
			wantCSCGet(t, ap, WithCache(ctx), "v0")
		}
		if got := s.gets.Load(); got != 1 {
			t.Fatalf("server got %d GETs, want 1", got)
		}
		wantCSCGet(t, ap, WithoutCache(ctx), "v0")
		if got := s.gets.Load(); got != 2 {
			t.Fatalf("server got %d GETs after WithoutCache, want 2", got)
		}
	})
}

// A cluster does not store an absent key: another node can create it during a
// slot migration without an invalidation from this one.
func TestAutoPipelineNodeCacheAbsentKey(t *testing.T) {
	s := newCSCValueServer(t)
	s.absent.Store(true)
	c := NewClusterClient(cscNodesTestCluster(s.addr))
	defer c.Close()
	ap, err := c.AutoPipeline()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := ap.Get(context.Background(), "key").Err(); err != Nil {
			t.Fatalf("GET = %v, want Nil", err)
		}
	}
	if got := s.gets.Load(); got != 2 {
		t.Fatalf("server got %d GETs, want 2", got)
	}
}

// A read after an own write returns the new value, whatever path the write
// took.
func TestAutoPipelineNodeCacheReadsOwnWrites(t *testing.T) {
	ctx := context.Background()
	writes := map[string]func(ap *AutoPipeliner) error{
		"pipe": func(ap *AutoPipeliner) error { return ap.Set(ctx, "key", "x", 0).Err() },
		"do":   func(ap *AutoPipeliner) error { return ap.Do(ctx, "set", "key", "x").Err() },
		"pipeline": func(ap *AutoPipeliner) error {
			_, err := ap.Pipelined(ctx, func(p Pipeliner) error { p.Set(ctx, "key", "x", 0); return nil })
			return err
		},
		"tx": func(ap *AutoPipeliner) error {
			_, err := ap.TxPipelined(ctx, func(p Pipeliner) error { p.Set(ctx, "key", "x", 0); return nil })
			return err
		},
		"watch": func(ap *AutoPipeliner) error {
			return ap.Watch(ctx, func(tx *Tx) error { return tx.Set(ctx, "key", "x", 0).Err() }, "key")
		},
	}
	forEachCSCNodesClient(t, func(t *testing.T, ap *AutoPipeliner, s *cscValueServer) {
		n := 0
		for name, write := range writes {
			wantCSCGet(t, ap, ctx, fmt.Sprintf("v%d", n))
			if err := write(ap); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			n++
			if got := ap.Get(ctx, "key").Val(); got != fmt.Sprintf("v%d", n) {
				t.Errorf("%s: GET = %q after the write, want v%d", name, got, n)
			}
		}
	})
}

// A redirected write evicts the key from the node it ran on.
func TestAutoPipelineClusterCacheMovedWrite(t *testing.T) {
	ctx := context.Background()
	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprintf("async=%t", async), func(t *testing.T) {
			from, to := newCSCValueServer(t), newCSCValueServer(t)
			from.moved.Store(&to.addr)
			c := NewClusterClient(cscNodesTestCluster(from.addr))
			defer c.Close()
			dst, err := c.nodes.GetOrCreate(to.addr)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 2; i++ {
				if got := dst.Client.Get(ctx, "key").Val(); got != "v0" {
					t.Fatalf("destination GET = %q", got)
				}
			}
			if got := to.gets.Load(); got != 1 {
				t.Fatalf("destination cache not warm: %d GETs", got)
			}
			get := c.AutoPipeline
			if async {
				get = c.AsyncAutoPipeline
			}
			ap, err := get()
			if err != nil {
				t.Fatal(err)
			}
			if err := ap.Set(ctx, "key", "x", 0).Err(); err != nil {
				t.Fatal(err)
			}
			if got := dst.Client.Get(ctx, "key").Val(); got != "v1" {
				t.Fatalf("destination GET = %q after the redirected write, want v1", got)
			}
		})
	}
}

// A write whose connection drops is run again outside the pipe. Its key is
// evicted from the node the second run ends on.
func TestAutoPipelineClusterCacheDroppedWrite(t *testing.T) {
	ctx := context.Background()
	for _, multi := range []bool{false, true} {
		t.Run(fmt.Sprintf("multidb=%t", multi), func(t *testing.T) {
			from, to := newCSCValueServer(t), newCSCValueServer(t)
			opt := cscNodesTestCluster(from.addr)
			var c *ClusterClient
			var ap *AutoPipeliner
			var err error
			if multi {
				mdb := newFDTestMultiDB(t, MultiDBClientConfig{ClusterOptions: opt, Weight: 1})
				c = mdb.core.dbs[0].cc
				ap, err = mdb.AutoPipeline()
			} else {
				c = NewClusterClient(opt)
				defer c.Close()
				ap, err = c.AutoPipeline()
			}
			if err != nil {
				t.Fatal(err)
			}
			dst, err := c.nodes.GetOrCreate(to.addr)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 2; i++ {
				if got := dst.Client.Get(ctx, "key").Val(); got != "v0" {
					t.Fatalf("destination GET = %q", got)
				}
			}
			if got := to.gets.Load(); got != 1 {
				t.Fatalf("destination cache not warm: %d GETs", got)
			}
			var drops atomic.Int32
			drop := func() bool {
				if drops.Add(1) > 1 {
					return false
				}
				from.moved.Store(&to.addr)
				return true
			}
			from.onSet.Store(&drop)
			if err := ap.Set(ctx, "key", "x", 0).Err(); err != nil {
				t.Fatal(err)
			}
			if got := to.version.Load(); got != 1 || drops.Load() < 2 {
				t.Fatalf("the write did not move: %d SETs on the destination, %d on the source", got, drops.Load())
			}
			if got := dst.Client.Get(ctx, "key").Val(); got != "v1" {
				t.Fatalf("destination GET = %q after the write, want v1", got)
			}
		})
	}
}

// A redirected read evicts the key from the node that sent the redirect.
func TestAutoPipelineClusterCacheMovedRead(t *testing.T) {
	ctx := context.Background()
	from, to := newCSCValueServer(t), newCSCValueServer(t)
	c := NewClusterClient(cscNodesTestCluster(from.addr))
	defer c.Close()
	ap, err := c.AutoPipeline()
	if err != nil {
		t.Fatal(err)
	}
	wantCSCGet(t, ap, ctx, "v0")
	to.version.Store(7)
	from.moved.Store(&to.addr)
	wantCSCGet(t, ap, WithoutCache(ctx), "v7")
	wantCSCGet(t, ap, ctx, "v7")
}

// A failover starts from an empty cache: the member may have lost
// invalidations while it was not active.
func TestAutoPipelineMultiDBCacheFailback(t *testing.T) {
	ctx := context.Background()
	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprintf("async=%t", async), func(t *testing.T) {
			a, b := newCSCValueServer(t), newCSCValueServer(t)
			b.version.Store(100)
			mdb := newFDTestMultiDB(t,
				MultiDBClientConfig{Options: cscNodesTestOptions(a.addr), Weight: 1},
				MultiDBClientConfig{Options: cscNodesTestOptions(b.addr), Weight: 0.5})
			get := mdb.AutoPipeline
			if async {
				get = mdb.AsyncAutoPipeline
			}
			ap, err := get()
			if err != nil {
				t.Fatal(err)
			}
			wantCSCGet(t, ap, ctx, "v0")
			if err := mdb.SetActiveDatabase(ctx, 1); err != nil {
				t.Fatal(err)
			}
			wantCSCGet(t, ap, ctx, "v100")
			a.version.Store(1) // changed while a was not active
			if err := mdb.SetActiveDatabase(ctx, 0); err != nil {
				t.Fatal(err)
			}
			wantCSCGet(t, ap, ctx, "v1")
		})
	}
}

// A member without a pipe runs its writes on the fallback lane.
func TestAutoPipelineMultiDBCacheFallbackLane(t *testing.T) {
	ctx := context.Background()
	s := newCSCValueServer(t)
	opt := cscNodesTestOptions(s.addr)
	opt.PipelinePoolSize = -1
	mdb := newFDTestMultiDB(t, MultiDBClientConfig{Options: opt, Weight: 1})
	ap, err := mdb.AsyncAutoPipeline()
	if err != nil {
		t.Fatal(err)
	}
	if got := mdb.Get(ctx, "key").Val(); got != "v0" {
		t.Fatalf("GET = %q", got)
	}
	if err := ap.Set(ctx, "key", "x", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if got := mdb.Get(ctx, "key").Val(); got != "v1" {
		t.Fatalf("GET = %q after the write, want v1", got)
	}
}

// A command rejected by a closed node pipe goes to a new one and leaves
// nothing behind in the cache of the old one.
func TestAutoPipelineClusterCacheChildClosed(t *testing.T) {
	ctx := context.Background()
	s := newCSCValueServer(t)
	c := NewClusterClient(cscNodesTestCluster(s.addr))
	defer c.Close()
	ap, err := c.AutoPipeline()
	if err != nil {
		t.Fatal(err)
	}
	wantCSCGet(t, ap, ctx, "v0")
	node, _ := c.MasterForKey(ctx, "key")
	child, _ := ap.clusterFD.getOrCreateChild(node)
	_ = child.Close()
	_ = child.WaitClosed()

	lc := node.csc.(*LocalCache)
	lc.Flush()
	get, set := NewStringCmd(ctx, "get", "key"), NewStatusCmd(ctx, "set", "key", "x")
	for _, cmd := range []Cmder{get, set} {
		b, hit, divert := ap.clusterFD.submitChild(ctx, cmd, child, fdOutcomeToken{})
		if b != completedBatch || hit || divert || !errors.Is(cmd.Err(), ErrClosed) {
			t.Fatalf("%v on a closed pipe: hit=%v divert=%v err=%v", cmd.Name(), hit, divert, cmd.Err())
		}
		cmd.SetErr(nil)
	}
	if n := lc.Len(); n != 0 {
		t.Fatalf("%d reservations left in the cache", n)
	}
	if set.hasCSCTicket() || lc.barrier.dirty(lc.barrier.hashKey(node.cscKeyPrefix, "key")) {
		t.Fatal("the rejected write is still registered")
	}
	wantCSCGet(t, ap, ctx, "v0")
	if err := ap.Set(ctx, "key", "x", 0).Err(); err != nil {
		t.Fatal(err)
	}
	wantCSCGet(t, ap, ctx, "v1")
}

// Real servers: own writes are read back at once, writes of another client
// arrive by invalidation, and the pipe connections track.
func TestAutoPipelineClusterCacheLive(t *testing.T) {
	writer := dialClusterFDTest(t)
	defer writer.Close()
	ctx := context.Background()
	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprintf("async=%t", async), func(t *testing.T) {
			c := NewClusterClient(&ClusterOptions{
				Addrs: clusterFDTestAddrs, Protocol: 3,
				ClientSideCacheConfig: &ClientSideCacheConfig{MaxEntries: 1024},
			})
			defer c.Close()
			get := c.AutoPipeline
			if async {
				get = c.AsyncAutoPipeline
			}
			ap, err := get()
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 16)
			for g := 0; g < cap(done); g++ {
				go func() {
					key := fmt.Sprintf("apcsc:%t:%d", async, g)
					for i := 0; i < 300; i++ {
						want := fmt.Sprint(i)
						if err := ap.Set(ctx, key, want, time.Minute).Err(); err != nil {
							done <- err
							return
						}
						for r := 0; r < 3; r++ {
							if got, err := ap.Get(ctx, key).Result(); err != nil || got != want {
								done <- fmt.Errorf("%s = %q, %v; want %s", key, got, err, want)
								return
							}
						}
					}
					done <- nil
				}()
			}
			for g := 0; g < cap(done); g++ {
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}
			if c.CSCStats().Hits == 0 {
				t.Fatal("no cache hits")
			}
			key := fmt.Sprintf("apcsc:%t:0", async)
			if err := writer.Set(ctx, key, "foreign", time.Minute).Err(); err != nil {
				t.Fatal(err)
			}
			clusterCSCLiveEventually(t, func() bool { return ap.Get(ctx, key).Val() == "foreign" })

			node, err := c.MasterForKey(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			child, _ := ap.clusterFD.getOrCreateChild(node)
			if child == nil || !child.cscFD {
				t.Fatal("the node pipe has no cache read path")
			}
			list, err := node.ClientList(ctx).Result()
			if err != nil {
				t.Fatal(err)
			}
			tracked := 0
			for _, line := range strings.Split(list, "\n") {
				if _, flags, ok := strings.Cut(line, " flags="); ok && strings.Contains(strings.Fields(flags)[0], "t") {
					tracked++
				}
			}
			if tracked == 0 {
				t.Fatal("no tracked connection on the node")
			}
		})
	}
}

// Commands that leave the pipe pay no allocation for the eviction.
func TestCSCOwnWritesEvictAllocs(t *testing.T) {
	ctx := context.Background()
	s := newCSCValueServer(t)
	off := cscNodesTestOptions(s.addr)
	off.ClientSideCacheConfig = nil
	cc := NewClusterClient(cscNodesTestCluster(s.addr))
	defer cc.Close()
	if err := cc.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if got := len(cc.appendCSCClients(nil)); got != 1 {
		t.Fatalf("%d cached nodes, want 1", got)
	}
	for name, w := range map[string]*cscOwnWrites{
		"cluster":     newClusterCSCOwnWrites(cc),
		"multidb":     {mdb: newFDTestMultiDB(t, MultiDBClientConfig{Options: cscNodesTestOptions(s.addr), Weight: 1}).core},
		"multidb-off": {mdb: newFDTestMultiDB(t, MultiDBClientConfig{Options: off, Weight: 1}).core},
	} {
		for _, cmd := range []Cmder{NewStringCmd(ctx, "get", "key"), NewStatusCmd(ctx, "set", "key", "x")} {
			if n := testing.AllocsPerRun(200, func() { w.evict(nil, cmd) }); n != 0 {
				t.Errorf("%s: evict(%s) allocates %v times", name, cmd.Name(), n)
			}
		}
	}
}

// A write that leaves the pipe and loses its reply may still be applied later. Until
// the hold ends, a read must not store the old value: the server sends no
// invalidation here, so a stored value would hide the late write.
func TestAutoPipelineNodeCacheLateWrite(t *testing.T) {
	writes := map[string]func(ctx context.Context, ap *AutoPipeliner) error{
		"divert": func(ctx context.Context, ap *AutoPipeliner) error {
			cmd := NewStatusCmd(ctx, "set", "key", "x")
			cmd.setReadTimeout(50 * time.Millisecond) // a per-command timeout leaves the pipe
			_ = ap.Process(ctx, cmd)
			return cmd.Err()
		},
		"pipeline": func(ctx context.Context, ap *AutoPipeliner) error {
			ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			defer cancel()
			_, err := ap.Pipelined(ctx, func(p Pipeliner) error { return p.Set(ctx, "key", "x", 0).Err() })
			return err
		},
		"watch": func(ctx context.Context, ap *AutoPipeliner) error {
			ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			defer cancel()
			return ap.Watch(ctx, func(tx *Tx) error { return tx.Set(ctx, "key", "x", 0).Err() }, "key")
		},
	}
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			forEachCSCNodesClient(t, func(t *testing.T, ap *AutoPipeliner, s *cscValueServer) {
				ctx := context.Background()
				wantCSCGet(t, ap, ctx, "v0")
				lose := func() bool { return true } // the reply never comes
				s.onSet.Store(&lose)
				if err := write(ctx, ap); !cscWriteOutcomeUnknown(err) {
					t.Fatalf("write = %v, want an unknown outcome", err)
				}
				wantCSCGet(t, ap, ctx, "v0")
				s.version.Store(1) // the server applies the write late
				wantCSCGet(t, ap, ctx, "v1")
			})
		})
	}
}
