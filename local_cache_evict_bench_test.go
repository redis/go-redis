package redis

import (
	"context"
	"strconv"
	"testing"
)

// BenchmarkLocalCacheInsert measures one miss insert (Reserve + fulfill) of a
// new key. "full": the cache is at MaxEntries, so every insert evicts one
// entry. "below": the cache has room for twice its residents and the new key
// is deleted again, so no eviction runs (the delete stands in for the
// victim's removal). "hot10": full, and a tenth of the residents are read
// between inserts, so their second-chance bits stay set. Lower is better.
func BenchmarkLocalCacheInsert(b *testing.B) {
	for _, n := range []int{1024, 16384, 65536} {
		for _, mode := range []string{"below", "full", "hot10"} {
			b.Run(mode+"/entries="+strconv.Itoa(n), func(b *testing.B) {
				benchmarkLocalCacheInsert(b, n, mode)
			})
		}
	}
}

func benchmarkLocalCacheInsert(b *testing.B, n int, mode string) {
	ctx := context.Background()
	capacity := n
	if mode == "below" {
		capacity = 2 * n
	}
	c := NewLocalCache(CacheConfig{MaxEntries: capacity})
	keys := make([]string, n)
	for i := range keys {
		keys[i] = "get:k" + strconv.Itoa(i)
		tok, _ := c.Reserve(keys[i], []string{keys[i][4:]})
		c.fulfill(keys[i], tok, 0, []byte("v"))
	}
	// Fresh keys, built outside the timed loop.
	fresh := make([]string, b.N)
	for i := range fresh {
		fresh[i] = "get:n" + strconv.Itoa(i)
	}
	hot := keys[:n/10]
	value := []byte("v")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if mode == "hot10" {
			// Hot keys stay resident under the second-chance rule, so this
			// read hits once the cache is warm.
			_, _ = c.getShared(ctx, hot[i%len(hot)])
		}
		k := fresh[i]
		tok, _ := c.Reserve(k, []string{k[4:]})
		c.fulfill(k, tok, 0, value)
		if mode == "below" {
			c.DeleteByCacheKey(k)
		}
	}
}

// BenchmarkLocalCacheHitFull measures a parallel cache hit on a full cache
// (the per-entry list links must not cost the read path). Lower is better.
func BenchmarkLocalCacheHitFull(b *testing.B) {
	const n = 16384
	ctx := context.Background()
	c := NewLocalCache(CacheConfig{MaxEntries: n})
	keys := make([]string, n)
	for i := range keys {
		keys[i] = "get:k" + strconv.Itoa(i)
		tok, _ := c.Reserve(keys[i], []string{keys[i][4:]})
		c.fulfill(keys[i], tok, 0, []byte("value"))
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			_, _ = c.getShared(ctx, keys[i&(n-1)])
			i += 7
		}
	})
}
