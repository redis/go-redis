package redis

import (
	"math/rand"
	"strconv"
	"testing"
)

// cacheKeySet keeps one key inline and spills to a map from the second; every
// add/remove sequence matches a plain set.
func TestLocalCache_CacheKeySet(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	var k cacheKeySet
	ref := map[string]bool{}
	for i := 0; i < 20000; i++ {
		ck := "c" + strconv.Itoa(rng.Intn(5))
		if rng.Intn(2) == 0 {
			k.add(ck)
			ref[ck] = true
		} else {
			_, empty := k.remove(ck)
			delete(ref, ck)
			if empty != (len(ref) == 0) {
				t.Fatalf("op %d: empty=%v, ref %v", i, empty, ref)
			}
		}
		got := map[string]bool{}
		for _, x := range k.appendTo(nil) {
			got[x] = true
		}
		if len(got) != len(ref) || k.len() != len(ref) {
			t.Fatalf("op %d: set %v, want %v", i, got, ref)
		}
		for x := range ref {
			if !got[x] {
				t.Fatalf("op %d: missing %s", i, x)
			}
		}
	}
}
