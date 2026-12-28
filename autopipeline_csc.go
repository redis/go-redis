package redis

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9/internal"
	"github.com/redis/go-redis/v9/internal/otel"
	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
	"github.com/redis/go-redis/v9/push"
)

// Client-side cache read path of the full-duplex autopipeliner (see
// .claude/specs/csc-autopipeline.md). It runs on the pipe of one client: a
// standalone *Client, a cluster node or a MultiDB member, with the built-in
// cache. Custom caches keep the mark-only handling (cscAdmitMarked).
//
// For a cacheable read, at submit on the caller's goroutine:
//
//	pending own write on a key   pipe, uncached (barrier probe)
//	hit                          completed from the cache (peek)
//	miss, in progress elsewhere  pipe, uncached (single flight)
//	miss                         reserved, bound to its pipe, rides the pipe
//
// The writer sends CLIENT CACHING YES before a reserved read when its
// session conn is tracked (OPTIN pipeline conn); the reader reads the ack, the
// raw reply, and publishes it owned by that conn under the init generation
// captured at session start. Everything else cancels the reservation.

type apCSCVerdict uint8

const (
	apCSCPass apCSCVerdict = iota // not a cache candidate: routing unchanged
	apCSCHit                      // raw reply returned: complete at submit
	apCSCPipe                     // rides the pipe (with or without a reservation)
)

// apCSCReadPathOff turns the read path off (test and benchmark baseline).
// Set before any autopipeliner is used.
var apCSCReadPathOff bool

// cscPipeExemption enables the stream-order exemption (test switch for the
// negative control). Set before any autopipeliner is used.
var cscPipeExemption = true

// cscFDIdleProbe is the idle push-drain period of a tracked full-duplex
// session: the held conn is out of the pool, so the background drainer never
// sees it.
var cscFDIdleProbe = 5 * time.Millisecond

// cscHitBatch completes async-face commands served from the cache. It is not
// completedBatch: processAsync reads completedBatch as a submit-time
// rejection and would return a cached redis.Nil from Process.
var cscHitBatch = func() *apBatch {
	b := newAPBatch()
	b.close()
	return b
}()

// cscPipeIDs numbers full-duplex engines for reservation binding (never 0).
var cscPipeIDs atomic.Uint64

type cscPipeCtxKey struct{}

// cscPushPipe returns the pipe id a push drain runs for (0 = not a pipe).
func cscPushPipe(ctx context.Context) uint64 {
	if ctx == nil {
		return 0
	}
	id, _ := ctx.Value(cscPipeCtxKey{}).(uint64)
	return id
}

// fdCSCMiss is the reservation of a pipelined cache miss. It lives on the
// command (baseCmd.cscMiss) from submit until the reader takes it or the
// command settles; whoever takes it fulfills or cancels it exactly once.
type fdCSCMiss struct {
	cache *LocalCache
	key   string
	token uint64
	view  *commandMetadataView
	// prefixed is set by the writer each time it writes the command: true
	// when CLIENT CACHING YES went before it on the current conn. Read by the
	// reader after the batch is published to the in-flight deque.
	prefixed bool
}

func (m *fdCSCMiss) cancel() { m.cache.Cancel(m.key, m.token) }

// cancelCSCMiss cancels a reservation the command still carries. Runs at
// every final completion (resetAutoPipelineCommand).
func cancelCSCMiss(cmd Cmder) {
	if b := cmd.base(); b != nil {
		if m := b.cscMiss.Swap(nil); m != nil {
			m.cancel()
		}
	}
}

// cscReadPath reports whether cscAdmit runs for this autopipeliner.
func (ap *AutoPipeliner) cscReadPath() bool {
	return ap.cscFD && !apCSCReadPathOff
}

// cscFDInScope reports whether the read path applies to an autopipeliner;
// fixed at construction.
func (ap *AutoPipeliner) cscFDInScope() bool {
	if ap.cscWrites == nil {
		return false
	}
	c, ok := ap.pipeliner.(*Client)
	return ok && c.loadPipelinePool() != nil
}

// cscAdmit classifies a read at submit. It never waits: an in-progress entry
// routes like a miss without a reservation. On apCSCHit the returned slice
// aliases the cache entry and must not be retained.
func (ap *AutoPipeliner) cscAdmit(ctx context.Context, cmd Cmder) (apCSCVerdict, []byte) {
	r := ap.cscWrites
	if !r.active() {
		return apCSCPass, nil
	}
	s := cmd.cacheState()
	if s.has(cscNoLookup) || s.has(cscAsk) {
		return apCSCPass, nil
	}
	c := r.c
	view := c.cscInvocationView(cmd)
	meta, use := c.cscDecide(ctx, cmd, view)
	if !use {
		return apCSCPass, nil
	}
	prefix := c.cscKeyPrefix
	if prefix == "" {
		return apCSCPipe, nil
	}
	// Barrier probe first: a key with a pending own write is read from the
	// server, in order on the pipe. Routing only; Reserve enforces safety.
	// The presence filter answers "certain miss" for free: an entry is
	// indexed under every Redis key it reads, so a key with no indexed entry
	// means no entry.
	b := &r.cache.barrier
	absent := false
	first, step, count := cscRedisKeyLayout(meta, cmd)
	for i, pos := 0, first; i < count; i, pos = i+1, pos+step {
		key, ok := keyArg(cmd, pos)
		if !ok {
			return apCSCPipe, nil
		}
		h := b.hashKey(prefix, key)
		if b.dirty(h) {
			b.bypasses.Add(1)
			return apCSCPipe, nil
		}
		absent = absent || b.presence(h).Load() == 0
	}
	// The cache key is rendered once: the peek reads the scratch bytes, a
	// miss turns them into the reservation key.
	sc, ok := renderCacheKeyNS(cmd, prefix, view.cscFingerprint, cscNamespaceSep)
	if !ok {
		return apCSCPipe, nil
	}
	var raw []byte
	res := cachePeekMiss
	if absent {
		r.cache.countMiss(sc.buf.Bytes())
	} else {
		raw, res = r.cache.peek(sc.buf.Bytes(), true)
	}
	switch res {
	case cachePeekHit:
		sc.put()
		if c.metadataView().cscFingerprint == view.cscFingerprint {
			return apCSCHit, raw
		}
		return apCSCPipe, nil // entry of a retired metadata generation
	case cachePeekInProgress:
		sc.put()
		return apCSCPipe, nil // single flight: another fetch holds it
	}
	key := sc.buf.String()
	sc.put()
	ns := cscMissKeys(cmd, prefix, first, step, count)
	if token, fetch := r.cache.reservePipe(key, ns, ap.fdFor(cmd).cscPipeID); fetch && token != 0 {
		cmd.base().cscMiss.Store(&fdCSCMiss{cache: r.cache, key: key, token: token, view: view})
	}
	return apCSCPipe, nil
}

// cscServeHit completes cmd from raw at submit, through the ProcessHook chain
// when hooks exist, and returns its completed future.
func (ap *AutoPipeliner) cscServeHit(ctx context.Context, cmd Cmder, raw []byte) AutoFuture {
	batch := completedBatch
	if ap.isClosed() {
		cmd.SetErr(ErrClosed)
	} else {
		c := ap.cscWrites.c
		var start time.Time
		rec := otel.Enabled(c.recorder())
		if rec {
			start = time.Now()
		}
		var err error
		if ap.pipeliner.hookCount() == 0 {
			err = ap.cscApplyHit(ctx, cmd, raw)
		} else {
			err = ap.pipeliner.withProcessHook(ctx, cmd, func(ctx context.Context, cmd Cmder) error {
				// Set the reply error before the hooks resume, as a miss does,
				// so a hook reading cmd.Err() after next sees it (redis.Nil on
				// a negative hit). The final SetErr below keeps a hook's
				// wrapped error.
				err := ap.cscApplyHit(ctx, cmd, raw)
				cmd.SetErr(err)
				return err
			})
		}
		cmd.SetErr(err)
		if rec {
			c.recordCommand(ctx, time.Since(start), cmd, 0, err, nil)
		}
		batch = cscHitBatch
	}
	resetAutoPipelineCommand(cmd)
	if ap.blocking {
		return AutoFuture{cmd: cmd, batch: completedBatch}
	}
	cmd.setReady(batch)
	return AutoFuture{cmd: cmd, batch: batch}
}

// cscApplyHit populates cmd from a cached reply. An entry that does not parse
// as a cacheable reply is dropped and the command is read through the client
// inline, as the plain hit path does.
func (ap *AutoPipeliner) cscApplyHit(ctx context.Context, cmd Cmder, raw []byte) error {
	// A canceled or expired context fails the hit, as processCached does.
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := applyCachedReply(cmd, raw); isCacheableReplyResult(err) {
		return err
	}
	c := ap.cscWrites.c
	if key, ok := cscRenderEntryKey(c.cscKeyPrefix, c.metadataView().cscFingerprint, cmd); ok {
		c.csc.DeleteByCacheKey(key)
	}
	if re := ap.config.clusterReprocess; re != nil {
		return re(ctx, cmd, 0, time.Time{}) // the node may no longer own the slot
	}
	return c.processCommand(ctx, cmd, nil, 0)
}

// fdCSCSession is the cache state of one full-duplex session, fixed when the
// session starts: the conn cannot change inside fd.session.
type fdCSCSession struct {
	tracked bool   // the conn tracks in OPTIN mode with a live init generation
	connID  uint64 // owner of the entries this session publishes
	initGen uint64
	pctx    context.Context // push-drain context carrying the pipe id
}

// cscSessionFor captures the session state for cn.
func (fd *fdEngine) cscSessionFor(bg context.Context, cn *pool.Conn) fdCSCSession {
	sess := fdCSCSession{pctx: bg}
	if !fd.cscOn {
		return sess
	}
	id := cn.GetID()
	gen := fd.client.cscConnInitGen(id)
	sess.tracked = cn.CscOptInOnly() && gen != 0
	sess.connID, sess.initGen = id, gen
	sess.pctx = context.WithValue(bg, cscPipeCtxKey{}, fd.cscPipeID)
	return sess
}

// cscWritePrefix writes CLIENT CACHING YES before a reserved read on a
// tracked session conn and records on the reservation whether it did.
func (fd *fdEngine) cscWritePrefix(wr *proto.Writer, cmd Cmder, tracked bool) error {
	b := cmd.base()
	if b == nil {
		return nil
	}
	m := b.cscMiss.Load()
	if m == nil {
		return nil
	}
	m.prefixed = tracked
	if !tracked {
		return nil
	}
	_, err := wr.Write(cscYesWire)
	return err
}

// cscReadReply reads cmd's reply. A command that carries a reservation is
// read raw (after its CLIENT CACHING ack when one was sent) and published;
// any other outcome cancels the reservation.
func (fd *fdEngine) cscReadReply(cmd Cmder, rd *proto.Reader, cn *pool.Conn, sess *fdCSCSession) error {
	b := cmd.base()
	if b == nil || b.cscMiss.Load() == nil {
		return fdReadReplySafe(cmd, rd)
	}
	m := b.cscMiss.Swap(nil)
	if m == nil {
		return fdReadReplySafe(cmd, rd)
	}
	store := m.prefixed
	if m.prefixed && rd.Buffered() >= len(cscAckOK) && isCSCAckOK(rd) {
		// Fast path: the ack is the next frame, whole in the buffer. A push
		// may follow it; drain as the slow path does.
		_, _ = rd.DiscardBytes(len(cscAckOK))
		if err := fd.fdPushDrainSafe(sess.pctx, cn, rd); err != nil {
			b.cscMiss.Store(m)
			return fmt.Errorf("%w: %w", errFDPushDrainFailed, err)
		}
	} else if m.prefixed {
		ok, err := fd.client.readCSCAck(sess.pctx, cn, rd)
		if err != nil {
			// Connection-fatal: the command is carried or failed. Keep the
			// reservation on it; a replay sends the prefix again and the
			// final settle cancels what is left.
			b.cscMiss.Store(m)
			return err
		}
		store = ok
		if err := fd.fdPushDrainSafe(sess.pctx, cn, rd); err != nil {
			b.cscMiss.Store(m)
			return fmt.Errorf("%w: %w", errFDPushDrainFailed, err)
		}
	}
	if !store {
		m.cancel()
		return fdReadReplySafe(cmd, rd)
	}
	raw, err := rd.ReadRawReplyBuf(fd.cscRaw[:0])
	if err != nil {
		b.cscMiss.Store(m) // connection-fatal, as above
		return err
	}
	fd.cscRaw = raw
	err = fdApplyCachedSafe(cmd, raw)
	if isCacheableReplyResult(err) && !isRawErrorReply(raw) {
		fc := cscFetchCapture{raw: raw, connID: sess.connID, initGen: sess.initGen}
		fd.client.fulfillCached(m.key, m.token, &fc, m.view)
	} else {
		m.cancel()
	}
	if fd.cscRaw != nil && cap(fd.cscRaw) > cscRawScratchMax {
		fd.cscRaw = nil
	}
	return err
}

// isRawErrorReply reports whether raw is a RESP error reply. A RawCmd reads
// one without an error, so the reply itself is checked before it is stored:
// an error such as NOPERM must not keep being served after it is fixed.
func isRawErrorReply(raw []byte) bool {
	return len(raw) > 0 && (raw[0] == '-' || raw[0] == '!')
}

// cscAckOK is the exact reply to CLIENT CACHING YES.
const cscAckOK = "+OK\r\n"

// isCSCAckOK reports whether the next buffered bytes are exactly cscAckOK.
// The caller checked that they are buffered, so Peek does not read.
func isCSCAckOK(rd *proto.Reader) bool {
	b, err := rd.Peek(len(cscAckOK))
	return err == nil && string(b) == cscAckOK
}

// cscRawScratchMax bounds the reader's raw-reply scratch kept between reads.
const cscRawScratchMax = 64 << 10

// fdApplyCachedSafe is applyCachedReply with fdReadReplySafe's panic guard.
func fdApplyCachedSafe(cmd Cmder, raw []byte) (err error) {
	defer func() {
		if r := recover(); r != nil {
			internal.Logger.Printf(context.Background(),
				"autopipeline: recovered full-duplex reply decoder panic: %v\n%s", r, debug.Stack())
			err = fmt.Errorf("%w: reply decoder: %v", errFDPanicRecovered, r)
		}
	}()
	return applyCachedReply(cmd, raw)
}

// cscIdleDrain drains pushes buffered on an idle tracked session conn. The
// caller is the writer, with nothing in flight: the reader does not touch the
// conn until the writer publishes the next batch.
func (fd *fdEngine) cscIdleDrain(sess *fdCSCSession, cn *pool.Conn) error {
	c := fd.client
	if err := c.peekAndProcessPushNotifications(sess.pctx, cn); err != nil {
		return err
	}
	// Opaque-transport fallback, built-in processor only (as the miss
	// coalescer's idle probe).
	if _, builtin := c.pushProcessor.(*push.Processor); builtin {
		if cn.TakeCscPeriodicReadPending(cscFallbackProbeInterval) {
			return c.timedPushDrain(sess.pctx, cn)
		}
	}
	return nil
}
