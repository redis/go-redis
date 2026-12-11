package redis

import (
	"testing"
	"time"
)

func TestLocalCache_PeekNeverBlocks(t *testing.T) {
	c := newBarrierTestCache(t)
	if _, r := c.peek([]byte("get|k"), true); r != cachePeekMiss {
		t.Fatalf("empty cache: %d", r)
	}
	token, ok := c.Reserve("get|k", []string{barrierTestPrefix + "k"})
	if !ok || token == 0 {
		t.Fatal("Reserve failed")
	}
	done := make(chan cachePeekResult, 1)
	go func() {
		_, r := c.peek([]byte("get|k"), false)
		done <- r
	}()
	select {
	case r := <-done:
		if r != cachePeekInProgress {
			t.Fatalf("reserved entry: %d", r)
		}
	case <-time.After(time.Second):
		t.Fatal("peek parked on an in-progress entry")
	}
	if !c.FulfillOwned("get|k", token, 0, []byte("v")) {
		t.Fatal("Fulfill failed")
	}
	before := c.Stats()
	v, r := c.peek([]byte("get|k"), false)
	if r != cachePeekHit || string(v) != "v" {
		t.Fatalf("published entry: %d %q", r, v)
	}
	if _, r := c.peek([]byte("get|other"), false); r != cachePeekMiss {
		t.Fatalf("other key: %d", r)
	}
	after := c.Stats()
	if after.Hits != before.Hits+1 || after.Misses != before.Misses {
		t.Fatalf("stats: before %+v after %+v (countMiss=false must not count the miss)", before, after)
	}
	c.peek([]byte("get|other"), true)
	if c.Stats().Misses != after.Misses+1 {
		t.Fatal("countMiss=true did not count the miss")
	}
}

func TestLocalCache_PeekMaxStaleness(t *testing.T) {
	c := NewLocalCache(CacheConfig{MaxEntries: 16, MaxStaleness: 10 * time.Millisecond})
	primeEntry(t, c, "get|k", barrierTestPrefix+"k")
	time.Sleep(20 * time.Millisecond)
	if _, r := c.peek([]byte("get|k"), false); r != cachePeekMiss {
		t.Fatalf("stale entry: %d", r)
	}
	if c.Len() != 0 {
		t.Fatal("peek did not evict the stale entry")
	}
}

func TestCSCWriteBarrier_GlobalFlushCounted(t *testing.T) {
	c := newBarrierTestCache(t)
	c.writeBegin(barrierTestPrefix, []string{"k"}, 0).release()
	if n := c.Stats().WriteBarrierFlushes; n != 0 {
		t.Fatalf("keyed write counted as a flush (%d)", n)
	}
	c.writeBeginGlobal(0).release()
	if n := c.Stats().WriteBarrierFlushes; n != 1 {
		t.Fatalf("WriteBarrierFlushes = %d, want 1", n)
	}
	tk := c.writeBegin(barrierTestPrefix, []string{"k"}, 0)
	if token, ok := c.Reserve("get|k", []string{barrierTestPrefix + "k"}); token != 0 || !ok {
		t.Fatal("Reserve admitted a dirty key")
	}
	tk.release()
	if n := c.Stats().WriteBarrierBypasses; n != 1 {
		t.Fatalf("WriteBarrierBypasses = %d, want 1", n)
	}
}

func TestCSCWriteBarrier_ForceGlobalSwitch(t *testing.T) {
	c := newBarrierTestCache(t)
	primeEntry(t, c, "get|a", barrierTestPrefix+"a")
	primeEntry(t, c, "get|b", barrierTestPrefix+"b")
	cscBarrierForceGlobal = true
	tk := c.writeBegin(barrierTestPrefix, []string{"a"}, 0)
	cscBarrierForceGlobal = false
	if !tk.global {
		t.Fatal("forced registration is not global")
	}
	if cacheHasRedisKey(c, barrierTestPrefix+"a") {
		t.Fatal("forced registration did not delete its key")
	}
	if !cacheHasRedisKey(c, barrierTestPrefix+"b") || c.Stats().WriteBarrierFlushes != 0 {
		t.Fatal("forced registration flushed the cache")
	}
	if !c.barrier.dirty(c.barrier.hashKey(barrierTestPrefix, "b")) {
		t.Fatal("forced registration must block every key")
	}
	tk.release()
	if c.barrier.pendingTotal() != 0 {
		t.Fatal("not released")
	}
}
