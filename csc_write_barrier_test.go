package redis

import (
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

const barrierTestPrefix = "0\x000:\x00"

func newBarrierTestCache(t testing.TB) *LocalCache {
	t.Helper()
	c := NewLocalCache(CacheConfig{MaxEntries: 1 << 16})
	t.Cleanup(func() { assertNoCSCTicketLeak(t, c) })
	return c
}

// cacheHasRedisKey reports whether any entry (valid or in progress) is
// indexed under the namespaced key.
func cacheHasRedisKey(c *LocalCache, nsKey string) bool {
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.RLock()
		_, ok := s.byRedisKey[nsKey]
		s.mu.RUnlock()
		if ok {
			return true
		}
	}
	return false
}

// primeEntry publishes a valid entry for cacheKey indexed under nsKeys.
func primeEntry(t testing.TB, c *LocalCache, cacheKey string, nsKeys ...string) {
	t.Helper()
	token, ok := c.Reserve(cacheKey, nsKeys)
	if !ok || token == 0 {
		t.Fatalf("Reserve(%q) = %d, %v", cacheKey, token, ok)
	}
	if !c.FulfillOwned(cacheKey, token, 0, []byte("v")) {
		t.Fatalf("Fulfill(%q) failed", cacheKey)
	}
}

func TestCSCWriteBarrier_HashMatchesNamespaced(t *testing.T) {
	c := newBarrierTestCache(t)
	b := &c.barrier
	for _, k := range []string{"", "k", "user:42", strings.Repeat("x", 300)} {
		if b.hashKey(barrierTestPrefix, k) != b.hashNamespaced(barrierTestPrefix+k) {
			t.Fatalf("hash mismatch for %q", k)
		}
	}
}

func TestCSCWriteBarrier_RegisterRelease(t *testing.T) {
	c := newBarrierTestCache(t)
	b := &c.barrier
	primeEntry(t, c, "get|a", barrierTestPrefix+"a")
	primeEntry(t, c, "mget|a|b", barrierTestPrefix+"a", barrierTestPrefix+"b")
	primeEntry(t, c, "get|c", barrierTestPrefix+"c")

	tk := c.writeBegin(barrierTestPrefix, []string{"a", "a"}, time.Second)
	if cacheHasRedisKey(c, barrierTestPrefix+"a") {
		t.Fatal("entries for a survived writeBegin")
	}
	if !cacheHasRedisKey(c, barrierTestPrefix+"c") {
		t.Fatal("unrelated entry deleted")
	}
	if !b.dirty(b.hashKey(barrierTestPrefix, "a")) || b.dirty(b.hashKey(barrierTestPrefix, "c")) {
		t.Fatal("dirty state wrong")
	}
	if token, ok := c.Reserve("get|a", []string{barrierTestPrefix + "a"}); token != 0 || !ok {
		t.Fatalf("Reserve on dirty key = %d, %v; want 0, true", token, ok)
	}
	if c.Len() != 1 {
		t.Fatalf("refused Reserve left a placeholder: Len=%d", c.Len())
	}
	tk.release()
	tk.release() // idempotent
	if got := b.pendingTotal(); got != 0 {
		t.Fatalf("pendingTotal = %d after release", got)
	}
	primeEntry(t, c, "get|a", barrierTestPrefix+"a")
}

func TestCSCWriteBarrier_WriteBeginKillsPlaceholder(t *testing.T) {
	c := newBarrierTestCache(t)
	token, ok := c.Reserve("get|k", []string{barrierTestPrefix + "k"})
	if token == 0 || !ok {
		t.Fatal("Reserve failed")
	}
	tk := c.writeBegin(barrierTestPrefix, []string{"k"}, 0)
	defer tk.release()
	if c.FulfillOwned("get|k", token, 0, []byte("old")) {
		t.Fatal("a fetch reserved before the write was published")
	}
	if cacheHasRedisKey(c, barrierTestPrefix+"k") {
		t.Fatal("entry exists while the write is pending")
	}
}

func TestCSCWriteBarrier_Global(t *testing.T) {
	c := newBarrierTestCache(t)
	primeEntry(t, c, "get|a", barrierTestPrefix+"a")
	tk := c.writeBeginGlobal(time.Second)
	if c.Len() != 0 {
		t.Fatalf("global write did not flush: Len=%d", c.Len())
	}
	if token, ok := c.Reserve("get|z", []string{barrierTestPrefix + "z"}); token != 0 || !ok {
		t.Fatal("Reserve admitted while a global write is pending")
	}
	tk.release()
	primeEntry(t, c, "get|z", barrierTestPrefix+"z")
}

// keyInStripe returns a key whose hash lands in stripe 0.
func keyInStripe(b *cscWriteBarrier) string {
	for i := 0; ; i++ {
		k := fmt.Sprintf("spill:%d", i)
		if b.hashKey(barrierTestPrefix, k)&(cscBarrierStripes-1) == 0 {
			return k
		}
	}
}

func TestCSCWriteBarrier_SpillStillDeletes(t *testing.T) {
	c := newBarrierTestCache(t)
	b := &c.barrier
	k := keyInStripe(b)
	h := b.hashKey(barrierTestPrefix, k)
	// Fill stripe 0 with other hashes.
	var fill []uint64
	for i := uint64(1); len(fill) < cscBarrierStripeCap; i++ {
		if x := i << 6; x != h {
			if !b.add(x) {
				t.Fatal("stripe filled early")
			}
			fill = append(fill, x)
		}
	}
	primeEntry(t, c, "get|"+k, barrierTestPrefix+k)
	primeEntry(t, c, "get|other", barrierTestPrefix+"other")

	tk := c.writeBegin(barrierTestPrefix, []string{k}, 0)
	if !tk.global || b.spills.Load() != 1 {
		t.Fatalf("expected a spill: global=%v spills=%d", tk.global, b.spills.Load())
	}
	if cacheHasRedisKey(c, barrierTestPrefix+k) {
		t.Fatal("spilled write did not delete its key")
	}
	if !cacheHasRedisKey(c, barrierTestPrefix+"other") {
		t.Fatal("spill flushed unrelated keys")
	}
	if !b.dirty(b.hashKey(barrierTestPrefix, "other")) {
		t.Fatal("spill must block every key")
	}
	tk.release()
	if b.global.Load() != 0 {
		t.Fatal("spill count not released")
	}
	for _, x := range fill {
		b.remove(x)
	}
}

func TestCSCWriteBarrier_SettleHold(t *testing.T) {
	c := newBarrierTestCache(t)
	b := &c.barrier
	h := b.hashKey(barrierTestPrefix, "k")
	cases := []struct {
		name string
		err  error
		hold bool
	}{
		{"nil", nil, false},
		{"redis error", proto.RedisError("ERR x"), false},
		{"redis nil", Nil, false},
		{"queue full", ErrAutoPipelineQueueFull, false},
		{"io", errors.New("read: connection reset"), true},
		{"timeout", context.DeadlineExceeded, true},
		{"closed", ErrClosed, true},
		{"pool timeout", ErrPoolTimeout, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tk := c.writeBegin(barrierTestPrefix, []string{"k"}, 30*time.Millisecond)
			tk.settle(tc.err)
			if got := b.dirty(h); got != tc.hold {
				t.Fatalf("dirty right after settle = %v, want %v", got, tc.hold)
			}
			barrierWaitFor(t, time.Second, func() bool { return !b.dirty(h) })
		})
	}
}

func TestCSCWriteBarrier_CloneDropsTicket(t *testing.T) {
	c := newBarrierTestCache(t)
	cmd := NewStatusCmd(context.Background(), "set", "k", "v")
	tk := c.writeBegin(barrierTestPrefix, []string{"k"}, 0)
	cmd.setCSCTicket(tk)
	var wg sync.WaitGroup
	clones := make([]Cmder, 8)
	for i := range clones {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			clones[i] = cmd.Clone()
		}(i)
	}
	wg.Wait()
	for _, cl := range clones {
		if cl.hasCSCTicket() {
			t.Fatal("Clone copied the write ticket")
		}
		settleCSCTicket(cl)
	}
	if !c.barrier.dirty(c.barrier.hashKey(barrierTestPrefix, "k")) {
		t.Fatal("settling a clone released the original's ticket")
	}
	settleCSCTicket(cmd)
	settleCSCTicket(cmd)
	if c.barrier.pendingTotal() != 0 {
		t.Fatal("ticket not released")
	}
}

// TestCSCWriteBarrier_ConcurrentInvariant checks invariant I under -race:
// between writeBegin and release no entry exists for the written key, while
// readers keep reserving and publishing it.
func TestCSCWriteBarrier_ConcurrentInvariant(t *testing.T) {
	c := newBarrierTestCache(t)
	keys := []string{"a", "b", "c", "d"}
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func(r int) {
			defer readers.Done()
			rnd := rand.New(rand.NewSource(int64(r)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				k := keys[rnd.Intn(len(keys))]
				ck := fmt.Sprintf("get|%s|%d", k, rnd.Intn(2))
				if token, ok := c.Reserve(ck, []string{barrierTestPrefix + k}); ok && token != 0 {
					c.FulfillOwned(ck, token, 0, []byte("v"))
				}
			}
		}(r)
	}
	var violations atomic.Int64
	var writers sync.WaitGroup
	for w := 0; w < 4; w++ {
		writers.Add(1)
		go func(w int) {
			defer writers.Done()
			rnd := rand.New(rand.NewSource(int64(100 + w)))
			for i := 0; i < 2000; i++ {
				var tk *cscWriteTicket
				k := keys[rnd.Intn(len(keys))]
				if rnd.Intn(50) == 0 {
					tk = c.writeBeginGlobal(0)
				} else {
					tk = c.writeBegin(barrierTestPrefix, []string{k}, 0)
				}
				if cacheHasRedisKey(c, barrierTestPrefix+k) {
					violations.Add(1)
				}
				tk.release()
			}
		}(w)
	}
	writers.Wait()
	close(stop)
	readers.Wait()
	if v := violations.Load(); v != 0 {
		t.Fatalf("%d entries existed while their write was pending", v)
	}
	if got := c.barrier.pendingTotal(); got != 0 {
		t.Fatalf("pendingTotal = %d", got)
	}
	c.Flush()
	for i := range c.barrier.present {
		if n := c.barrier.present[i].Load(); n != 0 {
			t.Fatalf("presence slot %d = %d on an empty cache", i, n)
		}
	}
}

func TestCSCWriteKeys_Table(t *testing.T) {
	view := defaultCommandMetadataView()
	ctx := context.Background()
	type obj struct{}
	cases := []struct {
		args  []interface{}
		class cscWriteClass
		keys  []string
	}{
		{[]interface{}{"set", "k", "v"}, cscWriteByKey, []string{"k"}},
		{[]interface{}{"SET", "k", "v", "EX", 10}, cscWriteByKey, []string{"k"}},
		{[]interface{}{"set", 42, "v"}, cscWriteByKey, []string{"42"}},
		{[]interface{}{"set", obj{}, "v"}, cscWriteGlobal, nil},
		{[]interface{}{"incr", "c"}, cscWriteByKey, []string{"c"}},
		{[]interface{}{"hset", "h", "f", "v"}, cscWriteByKey, []string{"h"}},
		{[]interface{}{"expire", "k", 10}, cscWriteByKey, []string{"k"}},
		{[]interface{}{"mset", "a", "1", "b", "2"}, cscWriteByKey, []string{"a", "b"}},
		{[]interface{}{"del", "a", "b", "c"}, cscWriteByKey, []string{"a", "b", "c"}},
		{[]interface{}{"rename", "a", "b"}, cscWriteByKey, []string{"a", "b"}},
		{[]interface{}{"copy", "a", "b"}, cscWriteByKey, []string{"a", "b"}},
		{[]interface{}{"smove", "s", "d", "m"}, cscWriteByKey, []string{"s", "d"}},
		{[]interface{}{"lmove", "s", "d", "left", "right"}, cscWriteByKey, []string{"s", "d"}},
		{[]interface{}{"zunionstore", "dst", 2, "a", "b"}, cscWriteByKey, []string{"dst", "a", "b"}},
		{[]interface{}{"bitop", "and", "d", "a", "b"}, cscWriteByKey, []string{"d", "a", "b"}},
		{[]interface{}{"xreadgroup", "group", "g", "c", "streams", "s1", "s2", ">", ">"}, cscWriteByKey, []string{"s1", "s2"}},
		{[]interface{}{"sort", "k", "store", "d"}, cscWriteByKey, []string{"k", "store", "d"}},
		{[]interface{}{"georadius", "g", 1, 2, 3, "km", "store", "d"}, cscWriteByKey, []string{"g", "1", "2", "3", "km", "store", "d"}},
		{[]interface{}{"flushall"}, cscWriteGlobal, nil},
		{[]interface{}{"flushdb"}, cscWriteGlobal, nil},
		{[]interface{}{"swapdb", 0, 1}, cscWriteGlobal, nil},
		{[]interface{}{"eval", "return 1", 1, "k"}, cscWriteGlobal, nil},
		{[]interface{}{"evalsha", "abc", 0}, cscWriteGlobal, nil},
		{[]interface{}{"fcall", "f", 0}, cscWriteGlobal, nil},
		{[]interface{}{"eval_ro", "return 1", 0}, cscWriteNone, nil},
		{[]interface{}{"no-such-command", "k"}, cscWriteByKey, []string{"k"}},
		{[]interface{}{"no-such-command", "a", 7, []byte("b")}, cscWriteByKey, []string{"a", "7", "b"}},
		{[]interface{}{"no-such-command"}, cscWriteGlobal, nil},
		{[]interface{}{"no-such-command", "a", obj{}}, cscWriteGlobal, nil},
		{[]interface{}{"get", "k"}, cscWriteNone, nil},
		{[]interface{}{"mget", "a", "b"}, cscWriteNone, nil},
		{[]interface{}{"ping"}, cscWriteNone, nil},
		{[]interface{}{"publish", "ch", "m"}, cscWriteNone, nil},
	}
	for _, tc := range cases {
		cmd := NewCmd(ctx, tc.args...)
		keys, class := cscWriteKeys(view, cmd, nil)
		if class != tc.class {
			t.Errorf("%v: class %d, want %d", tc.args, class, tc.class)
			continue
		}
		sort.Strings(keys)
		want := append([]string(nil), tc.keys...)
		sort.Strings(want)
		if fmt.Sprint(keys) != fmt.Sprint(want) {
			t.Errorf("%v: keys %q, want %q", tc.args, keys, want)
		}
	}
}

// Snapshot write commands whose key plan is not complete, by class. A
// command with key specs registers every argument as a key (superset); one
// without key specs registers as global (flushes the cache). A new write
// command with an incomplete plan fails TestCSCWriteKeys_SnapshotIncomplete
// until it is reviewed and listed here. xreadgroup has an incomplete plan but
// resolves through the STREAMS parser; the table test covers it.
var (
	cscWriteIncompleteSuperset = map[string]bool{
		// Optional or pattern keys (STORE, BY/GET, KEYS).
		"georadius": true, "georadiusbymember": true, "migrate": true, "sort": true,
		"xreadgroup": true,
	}
	cscWriteIncompleteGlobal = map[string]bool{
		// Keyless writes.
		"flushall": true, "flushdb": true, "swapdb": true, "trimslots": true,
		"function|delete": true, "function|flush": true, "function|load": true, "function|restore": true,
		// RediSearch index admin.
		"ft._aliasaddifnx": true, "ft._aliasdelifx": true, "ft._alterifnx": true, "ft._createifnx": true,
		"ft._dropifx": true, "ft._dropindexifx": true, "ft.aliasadd": true, "ft.aliasdel": true,
		"ft.aliasupdate": true, "ft.alter": true, "ft.config|set": true, "ft.create": true,
		"ft.dictadd": true, "ft.dictdel": true, "ft.drop": true, "ft.dropindex": true,
		"ft.synadd": true, "ft.synupdate": true,
	}
)

func TestCSCWriteKeys_SnapshotIncomplete(t *testing.T) {
	view := defaultCommandMetadataView()
	var unknown []string
	for name, meta := range view.cscTable {
		if !meta.write {
			continue
		}
		rmeta := view.routingTable[name]
		if rmeta != nil && rmeta.valid && rmeta.keyState == routingKeysKnown && rmeta.keyPlanComplete {
			continue
		}
		superset := rmeta != nil && len(rmeta.keySpecs) > 0
		if superset && !cscWriteIncompleteSuperset[name] || !superset && !cscWriteIncompleteGlobal[name] {
			unknown = append(unknown, fmt.Sprintf("%s(superset=%v)", name, superset))
		}
	}
	sort.Strings(unknown)
	if len(unknown) > 0 {
		t.Fatalf("write commands with an incomplete key plan; review and list them by class:\n%q", unknown)
	}
}

func barrierWaitFor(t testing.TB, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(time.Millisecond)
	}
}

// Test helpers.

// registrations returns the number of key and global registrations so far.
func (b *cscWriteBarrier) registrations() uint64 {
	n := b.flushes.Load()
	for i := range b.stripes {
		st := &b.stripes[i]
		st.mu.Lock()
		n += st.regs
		st.mu.Unlock()
	}
	return n
}

// hashKey hashes prefix + key without building the string.
func (b *cscWriteBarrier) hashKey(prefix, key string) uint64 {
	var h maphash.Hash
	h.SetSeed(b.seed)
	_, _ = h.WriteString(prefix)
	_, _ = h.WriteString(key)
	return h.Sum64()
}

// pendingTotal returns the number of pending registrations. Zero means no
// ticket is live.
func (b *cscWriteBarrier) pendingTotal() int64 {
	n := b.global.Load()
	for i := range b.stripes {
		n += int64(b.stripes[i].pending.Load())
	}
	return n
}
