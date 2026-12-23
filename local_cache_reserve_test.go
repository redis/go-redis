package redis

import (
	"context"
	"math/rand"
	"strconv"
	"sync"
	"testing"
)

// Shard count: large entry-capped caches use 128 shards; small and
// memory-capped caches keep 16 (or 1 below the sharding threshold).
func TestLocalCache_ShardCount(t *testing.T) {
	for _, tc := range []struct {
		cfg  CacheConfig
		want int
	}{
		{CacheConfig{MaxEntries: 32}, 1},
		{CacheConfig{MaxEntries: 10000}, 16},
		{CacheConfig{MaxEntries: largeCacheShardThreshold - 1}, 16},
		{CacheConfig{MaxEntries: largeCacheShardThreshold}, 128},
		{CacheConfig{MaxEntries: 1 << 16}, 128},
		{CacheConfig{MaxMemoryBytes: 64 << 20}, 16},
		{CacheConfig{MaxEntries: 1 << 16, MaxMemoryBytes: 64 << 20}, 16},
		{CacheConfig{}, 16}, // default 10000 entries
	} {
		if got := len(NewLocalCache(tc.cfg).shards); got != tc.want {
			t.Errorf("%+v: %d shards, want %d", tc.cfg, got, tc.want)
		}
	}
	if got := len(newLocalCache(CacheConfig{MaxEntries: 1 << 16}, 64).shards); got != 64 {
		t.Errorf("fixed shard count: %d, want 64", got)
	}
}

// Reserve does not evict: Valid entries stay at the cap and are replaced in
// fulfill; placeholders are bounded on their own.
func TestLocalCache_ReserveDoesNotEvict(t *testing.T) {
	c := NewLocalCache(CacheConfig{MaxEntries: 4})
	for _, k := range []string{"a", "b", "c", "d"} {
		c.set(k, []string{k}, []byte(k))
	}
	tok, _ := c.Reserve("e", []string{"e"})
	if tok == 0 {
		t.Fatal("reserve refused")
	}
	if c.Len() != 5 {
		t.Fatalf("reserve evicted: Len=%d, want 4 Valid + 1 placeholder", c.Len())
	}
	if !c.FulfillOwned("e", tok, 0, []byte("e")) {
		t.Fatal("fulfill failed")
	}
	if c.Len() != 4 {
		t.Fatalf("fulfill did not evict: Len=%d", c.Len())
	}
	if _, ok := c.Get(context.Background(), "a"); ok {
		t.Fatal("victim should be the oldest unread entry (a)")
	}
}

// The pending limit: MaxEntries/8 clamped to [min(64, MaxEntries), 65536],
// split exactly across shards; beyond it a miss is fetched uncached and
// counted.
func TestLocalCache_PendingLimit(t *testing.T) {
	for _, tc := range []struct{ maxEntries, want int }{
		{4, 4},
		{32, 32},
		{64, 64},
		{512, 64},
		{10000, 1250},
		{largeCacheShardThreshold, 2048},
		{1 << 20, 1 << 16},
	} {
		c := NewLocalCache(CacheConfig{MaxEntries: tc.maxEntries})
		sum := 0
		for i := range c.shards {
			sum += c.shards[i].maxPending
		}
		if sum != tc.want {
			t.Errorf("MaxEntries=%d: pending limit %d, want %d", tc.maxEntries, sum, tc.want)
		}
	}
	if got := NewLocalCache(CacheConfig{MaxMemoryBytes: 1 << 20}).shards[0].maxPending; got != 0 {
		t.Errorf("memory-only cache: maxPending %d, want 0 (bytes bound placeholders)", got)
	}

	const limit = 32
	c := NewLocalCache(CacheConfig{MaxEntries: limit}) // one shard
	toks := make([]uint64, 0, limit)
	for i := 0; i < limit; i++ {
		k := "k" + strconv.Itoa(i)
		tok, fetch := c.Reserve(k, []string{k})
		if tok == 0 || !fetch {
			t.Fatalf("reserve %d refused below the limit", i)
		}
		toks = append(toks, tok)
	}
	tok, fetch := c.Reserve("over", []string{"over"})
	if tok != 0 || !fetch {
		t.Fatalf("reserve at the limit: token %d fetch %v, want 0 true", tok, fetch)
	}
	if st := c.Stats(); st.PendingLimitBypasses != 1 || st.Entries != limit {
		t.Fatalf("stats %+v: want 1 bypass, %d entries", st, limit)
	}
	if !c.FulfillOwned("k0", toks[0], 0, []byte("v")) {
		t.Fatal("fulfill failed")
	}
	if tok, _ := c.Reserve("over", []string{"over"}); tok == 0 {
		t.Fatal("reserve refused after a placeholder was fulfilled")
	}
}

// Without fulfills, reservations stop at the pending limit: stored + pending
// stays within MaxEntries + MaxEntries/8.
func TestLocalCache_PendingLimitBoundsTotal(t *testing.T) {
	maxEntries := largeCacheShardThreshold
	c := NewLocalCache(CacheConfig{MaxEntries: maxEntries})
	for i := 0; i < 2*maxEntries; i++ {
		k := "s" + strconv.Itoa(i)
		c.set(k, []string{k}, []byte("v"))
	}
	for i := 0; i < maxEntries; i++ {
		k := "p" + strconv.Itoa(i)
		c.Reserve(k, []string{k})
	}
	if n, bound := c.Len(), maxEntries+maxEntries/pendingLimitDiv; n > bound {
		t.Fatalf("%d entries, bound %d", n, bound)
	}
	if st := c.Stats(); st.PendingLimitBypasses == 0 {
		t.Fatal("no pending-limit bypass counted")
	}
}

// Under concurrent reserve / fulfill / cancel / delete / flush, with workers
// holding many reservations open, every shard keeps at most maxEntries Valid
// entries and at most maxPending placeholders (checked under the shard lock),
// the cache stays within MaxEntries + its pending limit, and the eviction
// lists stay consistent.
func TestLocalCache_CapacityBoundStress(t *testing.T) {
	for _, maxEntries := range []int{64, 1000, largeCacheShardThreshold} {
		c := NewLocalCache(CacheConfig{MaxEntries: maxEntries})
		pendingLimit := max(maxEntries/pendingLimitDiv, min(pendingLimitMin, maxEntries))
		stop := make(chan struct{})
		var checker sync.WaitGroup
		var mu sync.Mutex
		bad := ""
		var peak int
		checker.Add(1)
		go func() {
			defer checker.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// Per-shard snapshots, not one instant; each part is within
				// its shard's caps, so the sum is within the cache's bound.
				total := 0
				for i := range c.shards {
					s := &c.shards[i]
					s.mu.RLock()
					valid, pending := len(s.entries)-s.pending.n, s.pending.n
					over := valid > s.maxEntries || pending > s.maxPending
					s.mu.RUnlock()
					total += valid + pending
					if over {
						mu.Lock()
						bad = "shard " + strconv.Itoa(i) + ": valid " + strconv.Itoa(valid) + ", pending " + strconv.Itoa(pending)
						mu.Unlock()
					}
				}
				peak = max(peak, total)
			}
		}()
		keys := 4 * maxEntries
		const workerCount, fill = 16, 256
		var workers, filled sync.WaitGroup
		filled.Add(workerCount)
		for g := 0; g < workerCount; g++ {
			workers.Add(1)
			go func(seed int64) {
				defer workers.Done()
				rng := rand.New(rand.NewSource(seed))
				type held struct {
					key string
					tok uint64
				}
				var open []held // reservations kept in flight
				// Fill: every worker reserves fill distinct keys and waits for
				// the others. 16 x 256 = 4096 reservations exceed every tested
				// pending limit (at most 2048), so the limit is reached whatever
				// the goroutine scheduling.
				for j := 0; j < fill; j++ {
					k := "fill:" + strconv.FormatInt(seed, 10) + ":" + strconv.Itoa(j)
					if tok, _ := c.Reserve("get:"+k, []string{k}); tok != 0 {
						open = append(open, held{"get:" + k, tok})
					}
				}
				filled.Done()
				filled.Wait()
				hold := 1 + rng.Intn(fill)
				for i := 0; i < 4000; i++ {
					k := "k" + strconv.Itoa(rng.Intn(keys))
					switch rng.Intn(10) {
					case 0:
						c.DeleteByRedisKey(k)
					case 1:
						if rng.Intn(100) == 0 {
							c.Flush()
						}
					default:
						tok, _ := c.Reserve("get:"+k, []string{k})
						if tok != 0 {
							open = append(open, held{"get:" + k, tok})
						}
					}
					for len(open) > hold {
						h := open[0]
						open = open[1:]
						if rng.Intn(5) == 0 {
							c.Cancel(h.key, h.tok)
						} else {
							c.FulfillOwned(h.key, h.tok, 0, []byte("v"))
						}
					}
				}
				for _, h := range open {
					c.Cancel(h.key, h.tok)
				}
			}(int64(g))
		}
		workers.Wait()
		close(stop)
		checker.Wait()
		if bad != "" {
			t.Fatalf("maxEntries=%d: cap exceeded: %s", maxEntries, bad)
		}
		if bound := maxEntries + pendingLimit; peak > bound {
			t.Fatalf("maxEntries=%d: peak total %d over bound %d", maxEntries, peak, bound)
		}
		checkLRULists(t, c)
		if c.Len() > maxEntries {
			t.Fatalf("maxEntries=%d: %d entries at rest", maxEntries, c.Len())
		}
		if c.Stats().PendingLimitBypasses == 0 {
			t.Errorf("maxEntries=%d: pending limit never reached; the test does not exercise it", maxEntries)
		}
	}
}
