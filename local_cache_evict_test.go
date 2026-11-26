package redis

import (
	"context"
	"math/rand"
	"sort"
	"strconv"
	"testing"
)

// shardOrder returns the eviction order of the single-shard cache c's Valid
// entries: the unread list, then "|", then the read list, oldest first.
func shardOrder(c *LocalCache) []string {
	s := &c.shards[0]
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []string
	for e := s.valid.head; e != nil; e = e.lruNext {
		out = append(out, e.cacheKey)
	}
	out = append(out, "|")
	for e := s.validRead.head; e != nil; e = e.lruNext {
		out = append(out, e.cacheKey)
	}
	return out
}

func residentKeys(c *LocalCache) []string {
	var out []string
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.RLock()
		for k := range s.entries {
			out = append(out, k)
		}
		s.mu.RUnlock()
	}
	sort.Strings(out)
	return out
}

// The victim is the oldest unread entry; a read entry stays protected until
// every resident has been read (the previous full-scan rule, unchanged). A
// plain CLOCK hand would clear "a" when passing it and evict it at the third
// insert; this rule evicts "e" there.
func TestLocalCache_EvictionO1_VictimOrder(t *testing.T) {
	ctx := context.Background()
	c := NewLocalCache(CacheConfig{MaxEntries: 4})
	for _, k := range []string{"a", "b", "c", "d"} {
		if !c.set(k, []string{k}, []byte(k)) {
			t.Fatal("set", k)
		}
	}
	for _, k := range []string{"a", "c"} {
		if _, ok := c.Get(ctx, k); !ok {
			t.Fatal("get", k)
		}
	}
	steps := []struct{ insert, victim string }{
		{"e", "b"}, // a, c read: oldest unread is b
		{"f", "d"},
		{"g", "e"}, // a, c still protected; CLOCK would take a
	}
	for _, st := range steps {
		before := residentKeys(c)
		if !c.set(st.insert, []string{st.insert}, []byte(st.insert)) {
			t.Fatal("set", st.insert)
		}
		after := map[string]bool{}
		for _, k := range residentKeys(c) {
			after[k] = true
		}
		var gone []string
		for _, k := range before {
			if !after[k] {
				gone = append(gone, k)
			}
		}
		if len(gone) != 1 || gone[0] != st.victim {
			t.Fatalf("insert %s evicted %v, want %s (order %v)", st.insert, gone, st.victim, shardOrder(c))
		}
	}
}

// A key read before every insert is never evicted. A Reserve of a Valid key
// counts as a read: the entry gets the newest age, keeps its bit, and stays
// protected while unread entries exist.
func TestLocalCache_EvictionO1_SecondChance(t *testing.T) {
	ctx := context.Background()
	c := NewLocalCache(CacheConfig{MaxEntries: 3})
	for _, k := range []string{"a", "b", "c"} {
		c.set(k, []string{k}, []byte(k))
	}
	// Hot "a" is read before every insert: it is never evicted.
	for i := 0; i < 10; i++ {
		if _, ok := c.Get(ctx, "a"); !ok {
			t.Fatalf("round %d: hot key evicted (order %v)", i, shardOrder(c))
		}
		k := "n" + strconv.Itoa(i)
		c.set(k, []string{k}, []byte(k))
	}
	// Reserve on a Valid entry: no fetch, entry to the tail with its bit set.
	if tok, fetch := c.Reserve("a", []string{"a"}); tok != 0 || fetch {
		t.Fatal("Reserve of a valid entry must not fetch")
	}
	if o := shardOrder(c); strconvJoin(o) != "n8,n9,a,|," {
		t.Fatalf("Reserve hit did not move the entry to the tail: %v", o)
	}
	// Protected while unread entries exist.
	for i := 0; i < 2; i++ {
		k := "m" + strconv.Itoa(i)
		c.set(k, []string{k}, []byte(k))
	}
	if o := shardOrder(c); strconvJoin(o) != "a,m0,m1,|," {
		t.Fatalf("a lost its protection: %v", o)
	}
}

// A refresh republish restores the old lastAccessNs and bit (the refresh
// horizon needs them) but joins the tail of the eviction list.
func TestLocalCache_EvictionO1_RefreshJoinsTail(t *testing.T) {
	c := NewLocalCache(CacheConfig{MaxEntries: 4})
	for _, k := range []string{"a", "b", "c"} {
		c.set(k, []string{k}, []byte(k))
	}
	tok, _ := c.Reserve("a", []string{"a"})
	if tok != 0 {
		t.Fatal("a is valid")
	}
	c.DeleteByCacheKey("a")
	tok, _ = c.Reserve("a", []string{"a"})
	c.stageRefreshAccess("a", tok, 1, false)
	if !c.fulfill("a", tok, 0, []byte("a2")) {
		t.Fatal("republish failed")
	}
	if o := shardOrder(c); len(o) != 4 || o[2] != "a" {
		t.Fatalf("order %v, want a at the unread tail", o)
	}
	s := &c.shards[0]
	if got := s.entries["a"].lastAccessNs.Load(); got != 1 {
		t.Fatalf("lastAccessNs = %d, want the staged 1", got)
	}
}

// Hand steps per eviction stay bounded and do not grow with the shard size.
func TestLocalCache_EvictionO1_CostIndependentOfShardSize(t *testing.T) {
	ctx := context.Background()
	perEviction := func(n int) float64 {
		c := NewLocalCache(CacheConfig{MaxEntries: n})
		for i := 0; i < n; i++ {
			k := "k" + strconv.Itoa(i)
			c.set(k, []string{k}, []byte("v"))
		}
		hot := n / 10
		for i := 0; i < n; i++ { // warm the hot set's bits
			_, _ = c.Get(ctx, "k"+strconv.Itoa(i%hot))
		}
		var base uint64
		for i := range c.shards {
			base += c.shards[i].evictSteps
		}
		inserts := 4 * n
		for i := 0; i < inserts; i++ {
			_, _ = c.Get(ctx, "k"+strconv.Itoa(i%hot))
			k := "x" + strconv.Itoa(i)
			c.set(k, []string{k}, []byte("v"))
		}
		var steps uint64
		for i := range c.shards {
			steps += c.shards[i].evictSteps
		}
		return float64(steps-base) / float64(inserts)
	}
	small, large := perEviction(1024), perEviction(131072)
	t.Logf("hand steps per eviction: 1024 entries %.2f, 131072 entries %.2f", small, large)
	for _, v := range []float64{small, large} {
		if v > 4 {
			t.Fatalf("%.2f steps per eviction, want <= 4", v)
		}
	}
	if large > small*1.5+0.5 {
		t.Fatalf("cost grows with size: %.2f vs %.2f", large, small)
	}
}

// evictModel is a reference model of one shard's eviction: clock=false is
// the rule LocalCache implements (oldest token with a clear bit, else clear
// every bit and take the oldest token; the previous full scan did the same),
// clock=true a plain CLOCK hand for comparison.
type evictModel struct {
	clock bool
	max   int
	seq   int64
	order []string // clock: list order, head first
	tok   map[string]int64
	bit   map[string]bool
}

func newEvictModel(clock bool, max int) *evictModel {
	return &evictModel{clock: clock, max: max, tok: map[string]int64{}, bit: map[string]bool{}}
}

func (m *evictModel) has(k string) bool { _, ok := m.tok[k]; return ok }

func (m *evictModel) read(k string) bool {
	if !m.has(k) {
		return false
	}
	if len(m.tok)*4 >= m.max*3 { // nearCapacityLocked
		m.bit[k] = true
	}
	return true
}

func (m *evictModel) toBack(k string) {
	for i, x := range m.order {
		if x == k {
			m.order = append(m.order[:i:i], m.order[i+1:]...)
			break
		}
	}
	m.order = append(m.order, k)
}

func (m *evictModel) drop(k string) {
	delete(m.tok, k)
	delete(m.bit, k)
	for i, x := range m.order {
		if x == k {
			m.order = append(m.order[:i:i], m.order[i+1:]...)
			break
		}
	}
}

func (m *evictModel) victim() string {
	if m.clock {
		for {
			k := m.order[0]
			if !m.bit[k] {
				return k
			}
			m.bit[k] = false
			m.toBack(k)
		}
	}
	best, bestAny := "", ""
	var bt, ba int64 = 1 << 62, 1 << 62
	read := false
	for k, t := range m.tok {
		if t < ba {
			ba, bestAny = t, k
		}
		if m.bit[k] {
			read = true
			continue
		}
		if t < bt {
			bt, best = t, k
		}
	}
	if best != "" {
		return best
	}
	if read {
		for k := range m.bit {
			m.bit[k] = false
		}
	}
	return bestAny
}

// reserveHit models Reserve on a Valid key: a new token, the bit set.
func (m *evictModel) reserveHit(k string) {
	m.seq++
	m.tok[k] = m.seq
	m.bit[k] = true
	m.toBack(k)
}

// insert models LocalCache.set on an absent key: Reserve (placeholder, then
// evict Valid entries while over capacity) and fulfill.
func (m *evictModel) insert(k string) {
	if len(m.tok)+1 > m.max {
		m.drop(m.victim())
	}
	m.seq++
	m.tok[k] = m.seq
	m.bit[k] = false
	m.order = append(m.order, k)
}

// The cache matches the reference rule exactly on a random single-shard
// workload; a plain CLOCK hand is run beside it and both hit rates are
// logged (zipf-like reads; higher is better).
func TestLocalCache_EvictionO1_MatchesModel(t *testing.T) {
	ctx := context.Background()
	const max, keys, ops = 32, 200, 20000
	rng := rand.New(rand.NewSource(1))
	zipf := rand.NewZipf(rng, 1.1, 4, keys-1)
	c := NewLocalCache(CacheConfig{MaxEntries: max})
	clock, old := newEvictModel(true, max), newEvictModel(false, max)
	var hitsClock, hitsOld, hitsCache int
	for i := 0; i < ops; i++ {
		k := "k" + strconv.Itoa(int(zipf.Uint64()))
		if rng.Intn(20) == 0 && old.has(k) {
			// Reserve of a Valid key (a racing miss): counts as an access.
			if tok, _ := c.Reserve(k, []string{k}); tok != 0 {
				t.Fatalf("op %d: Reserve of a resident key fetched", i)
			}
			old.reserveHit(k)
			if clock.has(k) {
				clock.reserveHit(k)
			}
			continue
		}
		if clock.read(k) {
			hitsClock++
		}
		if old.read(k) {
			hitsOld++
		}
		if _, ok := c.Get(ctx, k); ok {
			hitsCache++
		} else {
			c.set(k, []string{k}, []byte("v"))
		}
		if !clock.has(k) {
			clock.insert(k)
		}
		if !old.has(k) {
			old.insert(k)
		}
		if i%97 == 0 {
			var want []string
			for k := range old.tok {
				want = append(want, k)
			}
			sort.Strings(want)
			if got := residentKeys(c); strconvJoin(got) != strconvJoin(want) {
				t.Fatalf("op %d: cache %v, model %v", i, got, want)
			}
		}
	}
	if hitsCache != hitsOld {
		t.Fatalf("cache hits %d, reference rule %d", hitsCache, hitsOld)
	}
	t.Logf("hit rate over %d zipf reads, %d keys, cap %d: implemented rule %.2f%%, plain CLOCK %.2f%%",
		ops, keys, max, 100*float64(hitsOld)/ops, 100*float64(hitsClock)/ops)
}

func strconvJoin(s []string) string {
	out := ""
	for _, x := range s {
		out += x + ","
	}
	return out
}
