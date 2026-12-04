//go:build cscsim

package redis

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strconv"
	"sync"
	"testing"
)

// Offline eviction-quality check: hit rate of LocalCache at several shard
// counts over skewed and uniform key streams. Run with
//
//	go test -tags cscsim -run TestLocalCacheShardSim -v .
//
// Each op is Get; on a miss Reserve + FulfillOwned (the cache-aside path).

type simCDF []float64

func zipfCDF(n int, s float64) simCDF {
	cdf := make(simCDF, n)
	sum := 0.0
	for i := 0; i < n; i++ {
		sum += 1 / math.Pow(float64(i+1), s)
		cdf[i] = sum
	}
	for i := range cdf {
		cdf[i] /= sum
	}
	return cdf
}

func (c simCDF) draw(r *rand.Rand) int {
	return sort.SearchFloat64s(c, r.Float64())
}

func simRun(maxEntries, shards, keySpace int, cdf simCDF, seed int64, goroutines int) float64 {
	c := newLocalCache(CacheConfig{MaxEntries: maxEntries}, shards)
	// Random rank -> key so hot keys do not follow key order.
	perm := rand.New(rand.NewSource(seed ^ 0x5eed)).Perm(keySpace)
	keys := make([]string, keySpace)
	for i := range keys {
		keys[i] = "k" + strconv.Itoa(perm[i])
	}
	warm, measure := 10*maxEntries/goroutines, 20*maxEntries/goroutines
	var mu sync.Mutex
	var hits, ops int
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed*31 + int64(g)))
			h := 0
			for i := 0; i < warm+measure; i++ {
				var k int
				if cdf == nil {
					k = r.Intn(keySpace)
				} else {
					k = cdf.draw(r)
				}
				key := keys[k]
				if _, ok := c.Get(context.Background(), key); ok {
					if i >= warm {
						h++
					}
					continue
				}
				if tok, _ := c.Reserve(key, []string{key}); tok != 0 {
					c.FulfillOwned(key, tok, 0, []byte("v"))
				}
			}
			mu.Lock()
			hits += h
			ops += measure
			mu.Unlock()
		}(g)
	}
	wg.Wait()
	return 100 * float64(hits) / float64(ops)
}

func TestLocalCacheShardSim(t *testing.T) {
	type dist struct {
		name string
		s    float64 // 0 = uniform
	}
	for _, maxEntries := range []int{16384, 65536} {
		for _, ratio := range []int{4, 10} {
			keySpace := ratio * maxEntries
			for _, d := range []dist{{"zipf1.0", 1.0}, {"zipf1.2", 1.2}, {"uniform", 0}} {
				var cdf simCDF
				if d.s > 0 {
					cdf = zipfCDF(keySpace, d.s)
				}
				for _, gr := range []int{1, 4} {
					res := map[int]float64{}
					for _, shards := range []int{16, 64, 128} {
						sum := 0.0
						for seed := int64(1); seed <= 3; seed++ {
							sum += simRun(maxEntries, shards, keySpace, cdf, seed, gr)
						}
						res[shards] = sum / 3
					}
					fmt.Printf("SIM max=%d space=%dx %s g=%d | 16: %.2f | 64: %.2f (%+.2f) | 128: %.2f (%+.2f)\n",
						maxEntries, ratio, d.name, gr, res[16], res[64], res[64]-res[16], res[128], res[128]-res[16])
				}
			}
		}
	}
	// Threshold edge: auto shard count just below / at the 128-shard threshold.
	for _, maxEntries := range []int{largeCacheShardThreshold - 1, largeCacheShardThreshold} {
		keySpace := 8 * maxEntries
		cdf := zipfCDF(keySpace, 1.0)
		n := len(NewLocalCache(CacheConfig{MaxEntries: maxEntries}).shards)
		sum := 0.0
		for seed := int64(1); seed <= 3; seed++ {
			sum += simRun(maxEntries, 0, keySpace, cdf, seed, 1)
		}
		fmt.Printf("EDGE max=%d auto shards=%d zipf1.0 8x g=1: %.2f\n", maxEntries, n, sum/3)
	}
}
