package redis

import (
	"context"
	"errors"
	"hash/maphash"
	"sync"
	"sync/atomic"
	"time"
)

// Write barrier for client-side caching (see .claude/specs/csc-autopipeline.md).
//
// An own write registers its keys before it is queued and releases them at its
// final settle. Registration marks the keys dirty and then deletes their cache
// entries. Reserve refuses to create a placeholder for a dirty key. So from
// registration until release the cache holds no entry for a written key, and a
// value fetched before the write was acknowledged is never published.
//
// Lock order: a shard lock may be held while a stripe lock is taken (Reserve).
// A stripe lock is never held while a shard lock is taken.

const (
	cscBarrierStripes   = 64 // power of two
	cscBarrierStripeCap = 1024
	cscBarrierInline    = 4
	cscPresenceSlotsMin = 1 << 12 // presence filter size bounds, powers of two
	cscPresenceSlotsMax = 1 << 18

	// cscWriteHoldMin is the minimum D4 hold for a write with an unknown
	// outcome.
	cscWriteHoldMin = time.Second
)

// cscWriteBarrier tracks pending own writes per Redis key. It lives in a
// *LocalCache, so clients that share a cache share the barrier.
type cscWriteBarrier struct {
	seed maphash.Seed
	// global counts pending writes that block every key: writes whose keys
	// are unknown and registrations that spilled from a full stripe.
	global  atomic.Int64
	stripes [cscBarrierStripes]cscBarrierStripe

	// present counts, per hash slot, the redis keys indexed in the cache
	// (summed over shards). A write to a key whose slot is zero has no entry
	// to delete and skips the shard locks. Maintained by setEntryLocked and
	// removeEntryLocked under the shard lock.
	present     []atomic.Int32
	presentMask uint64

	// flushes counts global registrations (each flushes the cache), bypasses
	// the reservations Reserve refused while a key was dirty, spills the
	// registrations that fell back to the global counter.
	flushes  atomic.Uint64
	bypasses atomic.Uint64
	spills   atomic.Uint64
}

type cscBarrierStripe struct {
	// pending is the sum of m's counts. Read without the lock.
	pending atomic.Int32
	mu      sync.Mutex
	m       map[uint64]uint32 // key hash -> pending writes
	regs    uint64            // key registrations (stats), under mu
	_       [32]byte          // keep stripes on separate cache lines
}

func (b *cscWriteBarrier) presence(h uint64) *atomic.Int32 {
	return &b.present[(h>>32)&b.presentMask]
}

// presentAdd adjusts the presence count of a namespaced redis key.
func (b *cscWriteBarrier) presentAdd(nsKey string, d int32) {
	b.presence(b.hashNamespaced(nsKey)).Add(d)
}

// cscWriteTicket is one registered write. It is not pooled: a stale pointer
// to a released ticket must stay harmless.
type cscWriteTicket struct {
	b *cscWriteBarrier
	// global is set when the ticket holds one count in b.global (keys
	// unknown, or a key spilled).
	global bool
	n      uint8
	inline [cscBarrierInline]uint64
	more   []uint64
	// hold is the D4 hold applied when the write ends with a non-Redis error.
	hold time.Duration
	done atomic.Bool
}

// init sizes the presence filter to about four slots per entry (maxEntries 0:
// memory-bounded cache, use the maximum).
func (b *cscWriteBarrier) init(maxEntries int) {
	b.seed = maphash.MakeSeed()
	slots := cscPresenceSlotsMax
	if maxEntries > 0 {
		slots = cscPresenceSlotsMin
		for slots < 4*maxEntries && slots < cscPresenceSlotsMax {
			slots <<= 1
		}
	}
	b.present = make([]atomic.Int32, slots)
	b.presentMask = uint64(slots - 1)
}

// hashNamespaced hashes a namespaced Redis key (prefix + key).
func (b *cscWriteBarrier) hashNamespaced(nsKey string) uint64 {
	return maphash.String(b.seed, nsKey)
}

// hashKey hashes prefix + key without building the string.
func (b *cscWriteBarrier) hashKey(prefix, key string) uint64 {
	var h maphash.Hash
	h.SetSeed(b.seed)
	_, _ = h.WriteString(prefix)
	_, _ = h.WriteString(key)
	return h.Sum64()
}

func (b *cscWriteBarrier) stripe(h uint64) *cscBarrierStripe {
	return &b.stripes[h&(cscBarrierStripes-1)]
}

// dirty reports whether h has a pending write or a global write is pending.
func (b *cscWriteBarrier) dirty(h uint64) bool {
	if b.global.Load() > 0 {
		return true
	}
	st := b.stripe(h)
	if st.pending.Load() == 0 {
		return false
	}
	st.mu.Lock()
	_, ok := st.m[h]
	st.mu.Unlock()
	return ok
}

// dirtyAny reports whether any namespaced key is dirty.
func (b *cscWriteBarrier) dirtyAny(nsKeys []string) bool {
	if b.global.Load() > 0 {
		return true
	}
	for _, k := range nsKeys {
		if b.dirty(b.hashNamespaced(k)) {
			return true
		}
	}
	return false
}

// add registers one pending write for h. It returns false when the stripe is
// full and h is not in it yet.
func (b *cscWriteBarrier) add(h uint64) bool {
	st := b.stripe(h)
	st.mu.Lock()
	if st.m == nil {
		st.m = make(map[uint64]uint32)
	}
	n, ok := st.m[h]
	if !ok && len(st.m) >= cscBarrierStripeCap {
		st.mu.Unlock()
		return false
	}
	st.m[h] = n + 1
	st.regs++
	st.pending.Add(1)
	st.mu.Unlock()
	return true
}

func (b *cscWriteBarrier) remove(h uint64) {
	st := b.stripe(h)
	st.mu.Lock()
	if n, ok := st.m[h]; ok {
		if n <= 1 {
			delete(st.m, h)
		} else {
			st.m[h] = n - 1
		}
		st.pending.Add(-1)
	}
	st.mu.Unlock()
}

// addKey registers h on t. A full stripe spills the ticket to the global
// counter; the caller still deletes the key's entries.
func (t *cscWriteTicket) addKey(h uint64) {
	if cscBarrierForceGlobal || !t.b.add(h) {
		t.b.spills.Add(1)
		if !t.global {
			t.global = true
			t.b.global.Add(1)
		}
		return
	}
	if int(t.n) < len(t.inline) {
		t.inline[t.n] = h
		t.n++
		return
	}
	t.more = append(t.more, h)
}

// release drops the ticket's registrations. Idempotent.
func (t *cscWriteTicket) release() {
	if t == nil || !t.done.CompareAndSwap(false, true) {
		return
	}
	for i := 0; i < int(t.n); i++ {
		t.b.remove(t.inline[i])
	}
	for _, h := range t.more {
		t.b.remove(h)
	}
	if t.global {
		t.b.global.Add(-1)
	}
	if cscCountLiveTickets {
		cscLiveTickets.Add(-1)
	}
}

// cscBarrierForceGlobal sends every key registration down the spill path:
// any pending write blocks every key (keys are still deleted, nothing is
// flushed). Test-only coarse barrier (an experiment knob); set
// before any ticket exists.
var cscBarrierForceGlobal bool

// cscCountLiveTickets enables cscLiveTickets, the number of tickets not yet
// released across all caches. Set only by tests (leak check); written before
// any ticket exists.
var (
	cscCountLiveTickets bool
	cscLiveTickets      atomic.Int64
)

func newCSCWriteTicket(b *cscWriteBarrier, hold time.Duration, global bool) *cscWriteTicket {
	if cscCountLiveTickets {
		cscLiveTickets.Add(1)
	}
	return &cscWriteTicket{b: b, hold: hold, global: global}
}

// releaseAfter releases the ticket after d.
func (t *cscWriteTicket) releaseAfter(d time.Duration) {
	if d <= 0 {
		t.release()
		return
	}
	time.AfterFunc(d, t.release)
}

// settle releases the ticket at the write's final completion. A write that
// ended with a non-Redis error may still be applied by the server later, so
// its keys stay dirty for the hold. Errors that prove the write was not
// sent release at once.
func (t *cscWriteTicket) settle(err error) {
	if t == nil {
		return
	}
	if cscWriteOutcomeUnknown(err) {
		t.releaseAfter(t.hold)
		return
	}
	t.release()
}

// cscWriteOutcomeUnknown reports whether err leaves open that the server
// applied the write. Redis errors and nil are known outcomes; so are the
// rejections below, which are only ever set before the command is sent.
// Every other error is treated as unknown; holding is harmless. ErrClosed and
// pool errors are not in the list: a retry can end with them after an earlier
// attempt was sent. Submit-time rejections release through
// releaseUnsentCSCTicket instead.
func cscWriteOutcomeUnknown(err error) bool {
	if err == nil || isRedisError(err) {
		return false
	}
	return !errors.Is(err, ErrAutoPipelineQueueFull) &&
		!errors.Is(err, errDoNoArgs) &&
		!errors.Is(err, ErrSubmitBlockingFace) &&
		!errors.Is(err, ErrFDPipelineUnavailable) &&
		!errors.Is(err, ErrFDPipelineDiverts) &&
		!errors.Is(err, ErrFDPipelineSpansEngines) &&
		!errors.Is(err, ErrFDPipelineTooLarge)
}

// writeBegin registers a write to keys (raw Redis keys in the keyPrefix
// namespace): it marks every key dirty, then deletes their entries.
//
// The mark (stripe pending.Add) precedes the presence-filter load; Reserve
// counts its placeholder in the filter before it checks the mark. Both are
// sequentially consistent atomics, so a racing Reserve is either refused or
// seen here and deleted.
func (c *LocalCache) writeBegin(keyPrefix string, keys []string, hold time.Duration) *cscWriteTicket {
	b := &c.barrier
	t := newCSCWriteTicket(b, hold, false)
	// Invariant I is per key: each key is marked before its entries are
	// deleted.
	var buf [128]byte
	for _, k := range keys {
		ns := append(append(buf[:0], keyPrefix...), k...)
		h := maphash.Bytes(b.seed, ns)
		t.addKey(h)
		if b.presence(h).Load() != 0 {
			c.deleteRedisKeyForWrite(ns)
		}
	}
	return t
}

// writeBeginGlobal registers a write whose keys are unknown: every key is
// dirty until release, and the cache is flushed.
func (c *LocalCache) writeBeginGlobal(hold time.Duration) *cscWriteTicket {
	b := &c.barrier
	t := newCSCWriteTicket(b, hold, true)
	b.global.Add(1)
	b.flushes.Add(1)
	c.Flush()
	return t
}

// deleteRedisKeyForWrite removes every entry (valid or in progress) indexed
// under the namespaced key nsKey. It checks each shard under the read lock and
// takes the write lock only when the key is present. It does not count as an
// applied invalidation.
func (c *LocalCache) deleteRedisKeyForWrite(nsKey []byte) {
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.RLock()
		_, ok := s.byRedisKey[string(nsKey)]
		s.mu.RUnlock()
		if ok {
			s.deleteByRedisKey(string(nsKey))
		}
	}
}

// cscWriteClass is the barrier class of a command.
type cscWriteClass uint8

const (
	cscWriteNone   cscWriteClass = iota // not a write: no registration
	cscWriteByKey                       // keys appended to dst
	cscWriteGlobal                      // keys unknown: global barrier
)

// cscWriteKeys classifies cmd and appends every key it may modify to dst.
//
//   - no metadata record (unknown or module command, raw Do): every argument
//     is a key (superset)
//   - script runner that is not readonly (EVAL, EVALSHA, FCALL): global
//   - write flag with a complete, wire-renderable key plan: keys
//   - write flag with key specs but an incomplete plan (SORT ... STORE,
//     GEORADIUS ... STORE, MIGRATE ... KEYS): every argument is a key
//   - write flag with no key specs (FLUSHALL, FLUSHDB, SWAPDB, TRIMSLOTS):
//     global
//   - everything else: none
//
// The superset falls back to global when an argument has no known wire form
// or the command has no arguments after its name.
func cscWriteKeys(view *commandMetadataView, cmd Cmder, dst []string) ([]string, cscWriteClass) {
	meta, ok := cscLookupMeta(view, cmd)
	if !ok {
		if len(cmd.Args()) == 0 {
			return dst, cscWriteNone
		}
		return cscWriteArgKeys(cmd, dst)
	}
	if meta.bits&cscFlagScriptRunner != 0 && meta.bits&cscFlagReadonly == 0 {
		return dst, cscWriteGlobal
	}
	if !meta.write {
		return dst, cscWriteNone
	}
	rmeta, ok := routingLookupMeta(view, cmd)
	if !ok {
		return dst, cscWriteGlobal
	}
	// Fast path: one fixed-index, single-key spec (SET, INCR, HSET, ...).
	if rmeta.valid && rmeta.keyState == routingKeysKnown && rmeta.keyPlanComplete && len(rmeta.keySpecs) == 1 {
		if spec := rmeta.keySpecs[0]; spec.begin == routingBeginIndex && spec.find == routingFindRange &&
			spec.lastKey == 0 && spec.limit == 0 && spec.index > 0 {
			if spec.index >= len(cmd.Args()) {
				return dst, cscWriteGlobal
			}
			key, ok := routingArgText(cmd, spec.index)
			if !ok {
				return dst, cscWriteGlobal
			}
			return append(dst, key), cscWriteByKey
		}
	}
	if len(rmeta.keySpecs) == 1 && rmeta.keySpecs[0].begin == routingBeginStreams {
		// XREADGROUP: the STREAMS parser finds every stream key; the plan is
		// only marked incomplete because keys and IDs cannot be split.
		streams := *rmeta
		streams.keyPlanComplete = true
		rmeta = &streams
	}
	plan, ok := routingResolveKeyPlan(rmeta, cmd)
	if !ok || len(plan.positions) == 0 {
		if len(rmeta.keySpecs) > 0 {
			return cscWriteArgKeys(cmd, dst)
		}
		return dst, cscWriteGlobal
	}
	for _, pos := range plan.positions {
		key, ok := routingArgText(cmd, pos)
		if !ok {
			return dst, cscWriteGlobal
		}
		dst = append(dst, key)
	}
	return dst, cscWriteByKey
}

// cscWriteArgKeys appends every argument after the command name as a key.
// Global when there is none or one has no known wire form.
func cscWriteArgKeys(cmd Cmder, dst []string) ([]string, cscWriteClass) {
	args := cmd.Args()
	if len(args) < 2 {
		return dst, cscWriteGlobal
	}
	n := len(dst)
	for i := 1; i < len(args); i++ {
		key, ok := routingArgText(cmd, i)
		if !ok {
			return dst[:n], cscWriteGlobal
		}
		dst = append(dst, key)
	}
	return dst, cscWriteByKey
}

// cscWriteRegistrar registers own writes made through an autopipeliner on one
// client (standalone, cluster node or MultiDB member) with the built-in cache.
type cscWriteRegistrar struct {
	c     *baseClient
	cache *LocalCache
	hold  time.Duration
}

// newCSCWriteRegistrar returns nil when the client is out of scope.
func newCSCWriteRegistrar(c *Client) *cscWriteRegistrar {
	if c == nil || c.opt == nil {
		return nil
	}
	cache, ok := c.csc.(*LocalCache)
	if !ok || cache == nil {
		return nil
	}
	return &cscWriteRegistrar{c: c.baseClient, cache: cache, hold: cscWriteHold(c.opt)}
}

// cscWriteHold is the D4 hold: max(ReadTimeout, relaxed timeout, 1s).
func cscWriteHold(opt *Options) time.Duration {
	hold := cscWriteHoldMin
	if opt.ReadTimeout > hold {
		hold = opt.ReadTimeout
	}
	if mc := opt.MaintNotificationsConfig; mc != nil && mc.RelaxedTimeout > hold {
		hold = mc.RelaxedTimeout
	}
	return hold
}

// active reports whether writes must register now.
func (r *cscWriteRegistrar) active() bool {
	return r != nil && r.c.autopipelineCSCActive()
}

// register classifies cmd and returns its ticket, or nil when cmd is not a
// write.
func (r *cscWriteRegistrar) register(cmd Cmder) *cscWriteTicket {
	var buf [cscBarrierInline]string
	keys, class := cscWriteKeys(r.c.metadataView(), cmd, buf[:0])
	switch class {
	case cscWriteByKey:
		return r.cache.writeBegin(r.c.cscKeyPrefix, keys, r.hold)
	case cscWriteGlobal:
		return r.cache.writeBeginGlobal(r.hold)
	default:
		return nil
	}
}

// registerBatch returns one ticket for every write in cmds, or nil. A batch
// with any global member is global.
func (r *cscWriteRegistrar) registerBatch(cmds []Cmder) *cscWriteTicket {
	view := r.c.metadataView()
	var buf [cscBarrierInline]string
	keys := buf[:0]
	global := false
	for _, cmd := range cmds {
		// A nil member is left to the executor, which rejects the batch.
		if cmd == nil {
			continue
		}
		var class cscWriteClass
		keys, class = cscWriteKeys(view, cmd, keys)
		if class == cscWriteGlobal {
			global = true
			break
		}
	}
	switch {
	case global:
		return r.cache.writeBeginGlobal(r.hold)
	case len(keys) > 0:
		return r.cache.writeBegin(r.c.cscKeyPrefix, keys, r.hold)
	default:
		return nil
	}
}

// cscRegisterWrite registers cmd's write on the autopipeliner's cache.
func (ap *AutoPipeliner) cscRegisterWrite(cmd Cmder) {
	r := ap.cscWrites
	if !r.active() || cmd.hasCSCTicket() {
		return
	}
	if t := r.register(cmd); t != nil {
		cmd.setCSCTicket(t)
	}
}

// cscWrapExec registers one batch-level ticket around a pipeline execution
// and releases it when exec returns. Members never carry their own ticket:
// the FD pipeline settles per command and may re-run the whole batch.
func (ap *AutoPipeliner) cscWrapExec(exec pipelineExecer) pipelineExecer {
	if w := ap.cscOwn; w != nil {
		return func(ctx context.Context, cmds []Cmder) (err error) {
			defer func() { w.evict(err, cmds...) }()
			return exec(ctx, cmds)
		}
	}
	r := ap.cscWrites
	if r == nil {
		return exec
	}
	return func(ctx context.Context, cmds []Cmder) error {
		// A done context sends nothing: no registration to hold.
		if !r.active() || ctx.Err() != nil {
			return exec(ctx, cmds)
		}
		t := r.registerBatch(cmds)
		err := exec(ctx, cmds)
		if t != nil {
			t.settle(cscBatchOutcome(err, cmds))
		}
		return err
	}
}

// cscTxWriteHook registers the writes of a Tx opened by AutoPipeliner.Watch:
// one ticket per command, one per pipeline or MULTI/EXEC batch.
type cscTxWriteHook struct{ r *cscWriteRegistrar }

func (h cscTxWriteHook) DialHook(next DialHook) DialHook { return next }

func (h cscTxWriteHook) ProcessHook(next ProcessHook) ProcessHook {
	return func(ctx context.Context, cmd Cmder) error {
		if !h.r.active() || ctx.Err() != nil {
			return next(ctx, cmd)
		}
		t := h.r.register(cmd)
		err := next(ctx, cmd)
		// Settle against this execution: an unknown outcome (timeout, conn
		// error) wins over an error a reused cmd still carries from before.
		if e := cmd.rawErr(); e != nil && !cscWriteOutcomeUnknown(err) {
			t.settle(e)
		} else {
			t.settle(err)
		}
		return err
	}
}

func (h cscTxWriteHook) ProcessPipelineHook(next ProcessPipelineHook) ProcessPipelineHook {
	return func(ctx context.Context, cmds []Cmder) error {
		if !h.r.active() || ctx.Err() != nil {
			return next(ctx, cmds)
		}
		t := h.r.registerBatch(cmds)
		err := next(ctx, cmds)
		t.settle(cscBatchOutcome(err, cmds))
		return err
	}
}

// cscBatchOutcome returns the first error that leaves a write's outcome
// unknown, or nil.
func cscBatchOutcome(err error, cmds []Cmder) error {
	if cscWriteOutcomeUnknown(err) {
		return err
	}
	for _, cmd := range cmds {
		if cmd == nil {
			continue
		}
		if e := cmd.rawErr(); cscWriteOutcomeUnknown(e) {
			return e
		}
	}
	return nil
}

// settleCSCTicket releases cmd's ticket at its final completion.
func settleCSCTicket(cmd Cmder) {
	if t := cmd.takeCSCTicket(); t != nil {
		t.settle(cmd.rawErr())
	}
}

// releaseUnsentCSCTicket releases cmd's ticket at once: the command was
// rejected before it was sent.
func releaseUnsentCSCTicket(cmd Cmder) {
	if t := cmd.takeCSCTicket(); t != nil {
		t.release()
	}
}
