package redis_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// A SCAN cursor is valid only on the shard that returned it, so every page of
// one iteration must reach the same shard, whatever the cursor value.
func TestRingScanPagesStayOnOneShard(t *testing.T) {
	ctx := context.Background()
	ring := redis.NewRing(&redis.RingOptions{
		Addrs: map[string]string{
			"a": "127.0.0.1:1", "b": "127.0.0.1:2", "c": "127.0.0.1:3", "d": "127.0.0.1:4",
		},
		HeartbeatFrequency: time.Hour,
		Dialer: func(context.Context, string, string) (net.Conn, error) {
			t.Error("unexpected dial")
			return nil, net.ErrClosed
		},
	})
	defer ring.Close()

	var mu sync.Mutex
	seen := map[string]int{}
	if err := ring.ForEachShard(ctx, func(_ context.Context, c *redis.Client) error {
		c.AddHook(shardRecorderHook{addr: c.Options().Addr, mu: &mu, seen: seen})
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	const n = 40
	for cursor := uint64(0); cursor < n; cursor++ {
		ring.Scan(ctx, cursor, "", 10)
		ring.ScanType(ctx, cursor, "key:*", 10, "string")
		ring.Do(ctx, "scan", cursor, "count", 10)
		pipe := ring.Pipeline()
		pipe.Scan(ctx, cursor, "", 10)
		_, _ = pipe.Exec(ctx)
	}

	if len(seen) != 1 {
		t.Fatalf("SCAN pages reached %d shards, want 1: %v", len(seen), seen)
	}
	for addr, got := range seen {
		if got != 4*n {
			t.Fatalf("shard %s got %d SCAN pages, want %d", addr, got, 4*n)
		}
	}
}

// ringScanRing returns a Ring over the three ring shards of the test
// environment, or skips the test when one is not reachable.
func ringScanRing(t *testing.T) *redis.Ring {
	t.Helper()
	ring := redis.NewRing(&redis.RingOptions{
		Addrs: map[string]string{
			"ringShardOne":   ":" + ringShard1Port,
			"ringShardTwo":   ":" + ringShard2Port,
			"ringShardThree": ":" + ringShard3Port,
		},
	})
	t.Cleanup(func() { _ = ring.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := ring.ForEachShard(ctx, func(ctx context.Context, c *redis.Client) error {
		return c.Ping(ctx).Err()
	}); err != nil {
		t.Skipf("ring shards not reachable: %v", err)
	}
	return ring
}

// ringScanFill writes n string keys named by key, deletes them when the test
// ends, and returns them with the number of shards that own them.
func ringScanFill(t *testing.T, ring *redis.Ring, n int, key func(i int) string) (map[string]bool, int) {
	t.Helper()
	ctx := context.Background()
	want := make(map[string]bool, n)
	owners := map[string]bool{}
	t.Cleanup(func() {
		for k := range want {
			ring.Del(ctx, k)
		}
	})
	for i := 0; i < n; i++ {
		k := key(i)
		if err := ring.Set(ctx, k, i, time.Minute).Err(); err != nil {
			t.Fatalf("SET %s: %v", k, err)
		}
		want[k] = true
		owner, err := ring.GetShardClientForKey(k)
		if err != nil {
			t.Fatal(err)
		}
		owners[owner.Options().Addr] = true
	}
	return want, len(owners)
}

// ringScanExpect checks that the iterator returns every key of want and no
// other. SCAN can return a key twice, so duplicates are allowed.
func ringScanExpect(t *testing.T, it *redis.ScanIterator, want map[string]bool) {
	t.Helper()
	got := map[string]bool{}
	for it.Next(context.Background()) {
		if !want[it.Val()] {
			t.Fatalf("scan returned unknown key %q", it.Val())
		}
		got[it.Val()] = true
	}
	if err := it.Err(); err != nil {
		t.Fatalf("iterator: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("scan returned %d keys, want %d", len(got), len(want))
	}
}

// scanPageHook records the cursor of every SCAN page that reaches addr.
type scanPageHook struct {
	addr  string
	mu    *sync.Mutex
	pages *[][2]string // addr, cursor
}

func (h scanPageHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h scanPageHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "scan" {
			h.mu.Lock()
			*h.pages = append(*h.pages, [2]string{h.addr, fmt.Sprint(cmd.Args()[1])})
			h.mu.Unlock()
		}
		return next(ctx, cmd)
	}
}

func (h scanPageHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// A SCAN iterator on a Ring returns the keys of every shard: it starts on the
// shard a SCAN without a walk goes to, then scans each other shard from
// cursor 0. Before, it returned the keys of that first shard only.
func TestRingScanIteratorCoversEveryShard(t *testing.T) {
	ctx := context.Background()
	ring := ringScanRing(t)
	prefix := fmt.Sprintf("ringscan:%d", time.Now().UnixNano())
	want, owners := ringScanFill(t, ring, 300, func(i int) string { return fmt.Sprintf("%s:%d", prefix, i) })
	if owners < 3 {
		t.Fatalf("keys on %d shard(s), want 3", owners)
	}

	var mu sync.Mutex
	var ringPages, shardPages [][2]string
	ring.AddHook(scanPageHook{mu: &mu, pages: &ringPages})
	if err := ring.ForEachShard(ctx, func(_ context.Context, c *redis.Client) error {
		c.AddHook(scanPageHook{addr: c.Options().Addr, mu: &mu, pages: &shardPages})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	ringScanExpect(t, ring.Scan(ctx, 0, prefix+":*", 10).Iterator(), want)

	if len(ringPages) != len(shardPages) {
		t.Fatalf("ring hooks saw %d SCAN pages, shards got %d", len(ringPages), len(shardPages))
	}
	first, err := ring.GetShardClientForKey("")
	if err != nil {
		t.Fatal(err)
	}
	if shardPages[0][0] != first.Options().Addr {
		t.Fatalf("the walk started on %s, want %s", shardPages[0][0], first.Options().Addr)
	}
	starts := map[string]int{}
	for _, page := range shardPages {
		if page[1] == "0" {
			starts[page[0]]++
		}
	}
	if len(starts) != 3 {
		t.Fatalf("the walk started %d shard(s), want 3: %v", len(starts), starts)
	}
	for addr, n := range starts {
		if n != 1 {
			t.Fatalf("shard %s was started %d times, want 1", addr, n)
		}
	}

	ringScanExpect(t, ring.ScanType(ctx, 0, prefix+":*", 10, "string").Iterator(), want)
	got := map[string]bool{}
	for k := range ring.Scan(ctx, 0, prefix+":*", 10).Iterator().Vals(ctx) {
		got[k] = true
	}
	if len(got) != len(want) {
		t.Fatalf("Vals returned %d keys, want %d", len(got), len(want))
	}
}

// A hash-tag MATCH routes by its tag, so the iterator scans the tag's shard
// only. A wildcard in the tag can match keys of any shard, so it walks them.
func TestRingScanHashTagMatch(t *testing.T) {
	ctx := context.Background()
	ring := ringScanRing(t)
	tag := fmt.Sprintf("ringscantag-%d", time.Now().UnixNano())

	var mu sync.Mutex
	var pages [][2]string
	if err := ring.ForEachShard(ctx, func(_ context.Context, c *redis.Client) error {
		c.AddHook(scanPageHook{addr: c.Options().Addr, mu: &mu, pages: &pages})
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	tagged, _ := ringScanFill(t, ring, 50, func(i int) string { return fmt.Sprintf("{%s}:%d", tag, i) })
	ringScanExpect(t, ring.Scan(ctx, 0, "{"+tag+"}:*", 5).Iterator(), tagged)
	owner, err := ring.GetShardClientForKey("{" + tag + "}")
	if err != nil {
		t.Fatal(err)
	}
	for _, page := range pages {
		if page[0] != owner.Options().Addr {
			t.Fatalf("SCAN page reached %s, want only %s", page[0], owner.Options().Addr)
		}
	}

	wild, owners := ringScanFill(t, ring, 100, func(i int) string { return fmt.Sprintf("{%s-%d}:x", tag, i) })
	if owners < 2 {
		t.Fatalf("keys on %d shard(s), want several", owners)
	}
	ringScanExpect(t, ring.Scan(ctx, 0, "{"+tag+"-*}:x", 10).Iterator(), wild)
}

// scanReplyHook answers SCAN without the network: one key, its address, and
// cursor 0, or err.
type scanReplyHook struct {
	addr string
	err  error
}

func (h scanReplyHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h scanReplyHook) ProcessHook(redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		if h.err != nil {
			return h.err
		}
		cmd.(*redis.ScanCmd).SetVal([]string{h.addr}, 0)
		return nil
	}
}

func (h scanReplyHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// A shard that fails mid-walk ends the iteration with its error instead of
// being skipped, which would drop its keys without an error.
func TestRingScanStopsOnShardError(t *testing.T) {
	ctx := context.Background()
	ring := ringScanNoDial(t, map[string]string{"a": "127.0.0.1:1", "b": "127.0.0.1:2", "c": "127.0.0.1:3"})
	first, err := ring.GetShardClientForKey("")
	if err != nil {
		t.Fatal(err)
	}
	errShard := errors.New("shard failed")
	var failed string
	for _, c := range ring.GetShardClients() {
		h := scanReplyHook{addr: c.Options().Addr}
		if c != first && failed == "" {
			failed, h.err = h.addr, errShard
		}
		c.AddHook(h)
	}

	it := ring.Scan(ctx, 0, "", 10).Iterator()
	var got []string
	for it.Next(ctx) {
		got = append(got, it.Val())
	}
	if !errors.Is(it.Err(), errShard) {
		t.Fatalf("iterator error = %v, want %v", it.Err(), errShard)
	}
	if len(got) == 0 || got[0] != first.Options().Addr {
		t.Fatalf("keys before the failed shard = %v, want the first shard %s first", got, first.Options().Addr)
	}
	for _, k := range got {
		if k == failed {
			t.Fatalf("got a key of the failed shard %s", failed)
		}
	}
}

// ringScanNoDial returns a Ring whose shards must be answered by hooks.
func ringScanNoDial(t *testing.T, addrs map[string]string) *redis.Ring {
	t.Helper()
	ring := redis.NewRing(&redis.RingOptions{
		Addrs:              addrs,
		HeartbeatFrequency: time.Hour,
		Dialer: func(context.Context, string, string) (net.Conn, error) {
			t.Error("unexpected dial")
			return nil, net.ErrClosed
		},
	})
	t.Cleanup(func() { _ = ring.Close() })
	return ring
}
