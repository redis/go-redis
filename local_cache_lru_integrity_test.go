package redis

import (
	"context"
	"math/rand"
	"strconv"
	"sync"
	"testing"
	"time"
)

// checkLRULists asserts the eviction lists of every shard match its entries:
// counts add up, each entry is on the list its state selects, links are
// consistent, and a walk visits exactly n entries.
func checkLRULists(t *testing.T, c *LocalCache) {
	t.Helper()
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		err := func() string {
			if s.valid.n+s.validRead.n+s.pending.n != len(s.entries) {
				return "list counts " + strconv.Itoa(s.valid.n+s.validRead.n+s.pending.n) + " != entries " + strconv.Itoa(len(s.entries))
			}
			for _, l := range []*cacheLRU{&s.valid, &s.validRead, &s.pending} {
				n := 0
				var prev *cacheEntry
				for e := l.head; e != nil; e = e.lruNext {
					if e.lru != l || e.lruPrev != prev {
						return "broken link"
					}
					if s.entries[e.cacheKey] != e {
						return "listed entry not in the map"
					}
					wantPending := l == &s.pending
					if (e.state == cacheEntryInProgress) != wantPending {
						return "entry on the wrong list for its state"
					}
					prev = e
					if n++; n > l.n {
						return "walk longer than n"
					}
				}
				if n != l.n || l.tail != prev {
					return "walk length or tail mismatch"
				}
			}
			return ""
		}()
		s.mu.Unlock()
		if err != "" {
			t.Fatalf("shard %d: %s", i, err)
		}
	}
}

// Concurrent random use of every path that links or unlinks an entry, then a
// list integrity check.
func TestLocalCache_LRUListIntegrityStress(t *testing.T) {
	for _, cfg := range []CacheConfig{
		{MaxEntries: 32, StaleTimeout: time.Millisecond, MaxStaleness: 2 * time.Millisecond},
		{MaxEntries: 512, StaleTimeout: time.Millisecond, MaxStaleness: 2 * time.Millisecond},
		{
			MaxMemoryBytes: 2048, StaleTimeout: time.Millisecond,
			Sizer: func(_ string, _ []string, v []byte) int64 { return int64(len(v)) },
		},
		{
			MaxMemoryBytes: 1 << 20, StaleTimeout: time.Millisecond,
			Sizer: func(_ string, _ []string, v []byte) int64 { return int64(len(v)) },
		},
	} {
		c := NewLocalCache(cfg)
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(seed int64) {
				defer wg.Done()
				ctx := context.Background()
				rng := rand.New(rand.NewSource(seed))
				for i := 0; i < 4000; i++ {
					k := "k" + strconv.Itoa(rng.Intn(300))
					ck, rk := "get:"+k, k
					switch rng.Intn(12) {
					case 0, 1, 2:
						_, _ = c.getShared(ctx, ck)
					case 3:
						_, _ = c.peek([]byte(ck), false)
					case 4, 5, 6:
						tok, _ := c.Reserve(ck, []string{rk})
						if tok == 0 {
							break
						}
						switch rng.Intn(4) {
						case 0:
							c.Cancel(ck, tok)
						case 1:
							c.stageRefreshAccess(ck, tok, 1, rng.Intn(2) == 0)
							c.fulfill(ck, tok, uint64(rng.Intn(4)), make([]byte, rng.Intn(300)))
						case 2:
							// Leave it in progress: a later Reserve takes it over.
						default:
							c.fulfill(ck, tok, uint64(rng.Intn(4)), make([]byte, rng.Intn(300)))
						}
					case 7:
						c.DeleteByRedisKey(rk)
					case 8:
						c.DeleteByCacheKey(ck)
					case 9:
						c.EvictByConn(uint64(rng.Intn(4)))
					case 10:
						if rng.Intn(50) == 0 {
							c.Flush()
						}
					case 11:
						wt := c.writeBegin("", []string{rk}, 0)
						_, _ = c.Reserve(ck, []string{rk}) // refused while dirty
						wt.release()
					}
				}
			}(int64(g))
		}
		wg.Wait()
		checkLRULists(t, c)
		// The lists must still drive eviction: fill past the cap.
		for i := 0; i < 2000; i++ {
			c.set("get:f"+strconv.Itoa(i), []string{"f" + strconv.Itoa(i)}, []byte("v"))
		}
		checkLRULists(t, c)
	}
}
