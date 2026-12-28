package redis

import (
	"context"
	"encoding"
	"errors"
	"fmt"
	"io"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9/internal"
	"github.com/redis/go-redis/v9/internal/otel"
	"github.com/redis/go-redis/v9/internal/pool"
)

// AutoPipelineOptions configures the autopipelining behavior.
//
// EXPERIMENTAL: this API is subject to change, use with caution.
type AutoPipelineOptions struct {
	// MaxBatchSize caps how many commands go into one write. A deeper backlog is
	// sent as several writes back to back.
	// Default: 200 (the blocking face's no-options preset,
	// DefaultBlockingAutoPipelineOptions, uses 300).
	MaxBatchSize int

	// MaxBatchBytes caps one write by APPROXIMATE payload volume, so many large values flush as several bounded writes instead of one
	// huge burst (300 x 64KiB is ~19MB written down one connection before any
	// reply is read — enough to stall a constrained link past its write
	// deadline). One command larger than the cap is still sent, on its own.
	// The estimate sizes string, []byte, *string and BinaryMarshaler arguments
	// by their encoded length (other argument kinds by a small fixed size) plus
	// a small per-argument overhead.
	//
	// Default: 128 KiB. Only 0 selects the default; a negative value is
	// rejected by Validate rather than silently coerced (the autopipeliner
	// getters return that error). There is no "unbounded" setting — pass a
	// deliberately large value instead. This is a
	// full-duplex safety guardrail, not a throughput knob: with FullDuplex,
	// the reader cannot start draining replies until the writer finishes
	// flushing the WHOLE batch (see autopipeline_fullduplex.go), so a batch
	// with ≥2 large-payload commands can deadlock both directions — Redis
	// blocks writing an early large reply while the client is still blocked
	// writing the rest of the batch, resolved only by WriteTimeout, and
	// recovery may then replay a command Redis already executed (cursor/codex
	// on #4002). The cap bounds this for large-REQUEST commands (big ECHO,
	// large SET values); it does NOT bound expected REPLY size, so a batch of
	// plain GETs against large values is still exposed regardless of this
	// setting — closing that gap needs the reader to drain incrementally, not
	// a byte cap. For ordinary small commands this default rarely binds:
	// MaxBatchSize's 200-command cap already keeps a typical batch under
	// ~15 KiB, far below this threshold.
	MaxBatchBytes int

	// MaxConcurrentBatches was the number of batches the half-duplex engine ran in
	// parallel.
	//
	// Deprecated: the half-duplex engine was removed. The value is ignored; use
	// FullDuplexPipes for more than one connection.
	MaxConcurrentBatches int

	// Unordered lets the async face run commands outside the pipe: a command that
	// fans out to several cluster shards, and a read marked with WithCache. Such a
	// command runs on a normal connection and is not ordered against the
	// commands around it. Without Unordered the async face rejects the fan-out
	// command and runs the marked read on the pipe. The blocking face waits per call
	// and does not need it.
	// Default: false.
	Unordered bool

	// FullDuplex has no effect: every autopipeliner is full duplex, and Config()
	// always reports true. It is only read with NumShards > 1 (see NumShards).
	//
	// How it works. A writer and a reader share one held pipeline-pool connection.
	// The writer sends commands without waiting for replies, and the reader
	// completes each command when its reply arrives, so a command takes about one
	// round trip and many callers overlap on one connection. FullDuplexPipes > 1
	// runs more than one such pipe; see it for the order that mode keeps. A
	// ClusterClient runs one pipe per node and sends each command to the node the
	// client routes it to (a replica for reads with ReadOnly, RouteByLatency or
	// RouteRandomly); MOVED/ASK redirects are followed. A MultiDBClient runs one
	// pipe on the active member. Every pipe needs the pipeline pool, so the
	// getters return an error when PipelinePoolSize is negative.
	//
	// A single caller that waits for each command gains nothing over a plain
	// client. The gain comes from many concurrent callers, or from a window of
	// commands on the async face.
	//
	// Client-side caching: with the built-in cache, cache hits complete at submit
	// and misses ride the pipe. A ClusterClient uses the cache of the node the
	// read is routed to, a MultiDBClient the cache of the active member. With a
	// custom Cache the pipe does not read the cache; there, use WithCache on the
	// blocking face (or with Unordered) to run a read on a normal, cached path.
	//
	// Ordering caveat: blocking and connection-hostile commands (BLPOP, WAIT,
	// XREAD BLOCK, SUBSCRIBE, MULTI, ...) and managed HIMPORT run on a separate
	// pooled connection, so they cannot stall the pipe. A reply that is a retryable
	// Redis error (LOADING/READONLY/...) is also re-run there. Per-caller order
	// therefore does NOT hold across such a command: it may finish AFTER a command
	// submitted later on the same goroutine. That matters only to a caller with
	// two dependent commands in flight on the async face; await the first result
	// before you issue the second. NoRetry commands are not re-run. A MOVED/ASK
	// reply on a standalone *Client is returned to the caller.
	//
	// Hooks: each command runs the ProcessHook chain on its own;
	// ProcessPipelineHook does not run for autopipelined commands. The hooks are
	// those of the client that owns the connection: on a ClusterClient, hooks of
	// the node clients (see OnNewNode), not ClusterClient.AddHook; on a
	// MultiDBClient, hooks of a standalone member (AddDatabaseHook), not
	// MultiDBClient.AddHook. A hook is seen by commands submitted after it was
	// added. With no hooks the chain is skipped.
	//
	// The command is already queued on the pipe when its hooks start, so:
	//   - A hook that returns without calling next does NOT stop the command. The
	//     server still runs it; only the hook's error reaches the caller. A hook
	//     that must block or answer a command (policy, ACL, mock, cache) needs a
	//     plain client.
	//   - A hook must not change the command, set its result, or read its result
	//     (cmd.Err(), cmd.Val(), cmd.String(), ...) before next returns. The reader
	//     may be completing the command at that moment.
	//   - A hook must not call Close (Client.Close or AutoPipeliner.Close)
	//     synchronously: Close waits for the hook's goroutine, so it blocks until the
	//     close backstop (~30s). Call it from another goroutine.
	//
	// Limiter: Options.Limiter is asked once per write (Allow), not per command,
	// and once for the handshake of a fresh connection. A deny fails every command
	// of that write with the Limiter's own error; the connection stays up and the
	// next write asks again. ReportResult runs once per allowed write. It reports
	// nil when every reply of the write has arrived, also when a reply is a Redis
	// error, and the transport error when the write or a later read failed. A denied
	// or panicking Allow reports nothing.
	FullDuplex bool

	// FullDuplexWindow is the maximum in-flight (written-but-unacknowledged)
	// commands before the writer applies backpressure — a hard memory bound AND the
	// cap on how deep the pipe can fill, so it must exceed the bandwidth-delay
	// product (RTT × target rate) or it throttles throughput. The deque holds only
	// ACTUAL in-flight (self-limited by throughput), so a generous window costs no
	// memory until a stalled peer makes in-flight grow. 0 means the default (65536, covering ~50ms links at ~1.3M ops/s) and a
	// negative value is rejected by Validate.
	//
	// The window is PER PIPE. With FullDuplexPipes > 1 each pipe gets its own
	// window and submit queue of this size, so the client-wide bound is
	// FullDuplexPipes × FullDuplexWindow in flight, plus as many queued. Size it
	// for one pipe; to cap the total, divide by FullDuplexPipes.
	FullDuplexWindow int

	// FullDuplexIdleTimeout is how long the held full-duplex connection may sit
	// with no queued work and a drained in-flight before it is returned to the pool
	// (so it is reusable and its per-conn hooks — streaming-creds re-auth,
	// maintnotifications — get a chance to run).
	// 0 means the default (1s); a negative value is rejected by Validate.
	FullDuplexIdleTimeout time.Duration

	// FullDuplexMaxHold forces the same clean return under continuous load, so the
	// per-conn hooks run at least this often even when the connection never goes
	// idle. 0 means the default (5s); a negative
	// value is rejected by Validate.
	FullDuplexMaxHold time.Duration

	// FullDuplexPipes is the number of full-duplex pipes on a standalone *Client.
	// Each pipe is one held pipeline-pool connection with its own writer, reader,
	// window (see FullDuplexWindow) and submit queue. 0 means 1. A
	// negative value is rejected by Validate.
	//
	// One pipe has a throughput ceiling; more pipes are the way past it, and they
	// pay off only with many concurrent callers: measured with 10-command
	// pipelines, 8 pipes were 30% slower than 1 at 8 callers, broke even at about
	// 128, and 2.2x faster at 1024. Raise it only when one pipe is saturated.
	//
	// Commands are routed to a pipe by a hash of their first key, so order
	// holds only between commands that share a first key.
	// The key is hashed in its string form (fmt for non-string arguments, as Ring
	// does), so pass a key as the same Go type everywhere: true and "1" are the
	// same Redis key but can land on different pipes. Commands that touch other
	// keys after the first one (COPY, RENAME, MSET, multi-key DEL, EVAL/FCALL with
	// several keys) and keyless commands (including FLUSHDB and SWAPDB) are not
	// ordered against the rest; await the first future before submitting a
	// dependent one, or keep FullDuplexPipes at 1, which keeps the whole submit
	// order. A Pipeline() rides a pipe only when all its keyed commands hash to
	// one pipe; otherwise it runs as an ordinary pipeline on a pooled connection,
	// not ordered against unawaited commands on the pipes.
	//
	// The pipeline pool must hold at least FullDuplexPipes connections for every
	// full-duplex autopipeliner in use (construction checks this one); raise
	// Options.PipelinePoolSize if needed. A ClusterClient runs one pipe per node and
	// a MultiDBClient one per member; both ignore FullDuplexPipes.
	FullDuplexPipes int

	// clusterReprocess is set internally by the cluster full-duplex router on each
	// per-node child config. When non-nil, the child's full-duplex engine re-runs a
	// command that came back with a retryable reply or a MOVED/ASK redirect through
	// this function instead of the node client's standalone process path, so the
	// redirect is followed on the redirect-aware ClusterClient (which routes to the
	// target node, sends ASKING, and reloads topology). Never set by users
	// (unexported). See clusterFDRouter and fdEngine.reprocess.
	clusterReprocess func(ctx context.Context, cmd Cmder, startAttempt int, writtenAt time.Time) error

	// clusterRetryBudget is set internally by the cluster full-duplex router to the
	// ClusterClient's MaxRedirects. The child's full-duplex engine uses it as its
	// connection-failure recovery budget (fdEngine.retryBudget) instead of the node
	// client's MaxRetries, which cluster node clients normalize to -1 (cluster
	// retries live in MaxRedirects). Never set by users (unexported).
	clusterRetryBudget int

	// fdReroute is set internally by an owner of full-duplex children (the
	// cluster full-duplex router). Commands the child's engine cannot complete on
	// its own connection run through it, in order, instead of being replayed on
	// that connection or failed: the replayable tail after a connection error,
	// and the carry plus the queue once lease retries are spent. A cluster child
	// reroutes through the ClusterClient, so a node that went away does not
	// strand its accepted commands. maxRetries bounds the owner's retry loop
	// (0 = one execution): the commands' remaining retry budget, so a command
	// already issued on the child's connection does not get a fresh one. Shutdown
	// flushes run through it too. Never set by users (unexported). See
	// fdEngine.reroute.
	fdReroute func(ctx context.Context, cmds []Cmder, maxRetries int) error

	// fdOutcome is set internally by an owner that accounts per command (the
	// MultiDB full-duplex router: breaker and failure detector). The engine
	// calls it with every command's final outcome it settles itself, and with
	// the failed attempt of every command it reroutes. Never set by users
	// (unexported). ctx is the command's submit context. grp, when non-nil,
	// groups the reports of one settle call that carry the same error, so the
	// owner can count per-event state (the breaker) once per settle call
	// (fdFailGroup.take); a drop is bounded to a few such calls. token is the
	// owner's admission handle carried from submit, so the owner can settle
	// the outcome in the episode the command was admitted to. See
	// fdEngine.finish.
	fdOutcome func(ctx context.Context, cmd Cmder, err error, grp *fdFailGroup, token fdOutcomeToken)

	// fdOwnerRetries and fdRetryBudget are set internally by an owner that has
	// its own retry policy (the MultiDB full-duplex router, from CommandRetries;
	// 0 means none). With fdOwnerRetries the child engine (1) uses fdRetryBudget
	// instead of the client's MaxRetries to bound how often a command is
	// re-issued, and (2) reroutes on the FIRST failed lease instead of retrying
	// the lease: the owner does the retrying, against whatever it selects.
	// Never set by users (unexported).
	fdOwnerRetries bool
	fdRetryBudget  int

	// fdOwnerLane is set internally by the MultiDB router for its fallback
	// lane: the engine leases no connection and runs its whole queue through
	// fdReroute, in order (see newFDOwnerLane).
	fdOwnerLane bool

	// NumShards is the 9.23.0 spelling of FullDuplexPipes. It is read only when
	// FullDuplex is set and FullDuplexPipes is 0; Validate rejects the two set to
	// different values. Without FullDuplex it was the shard count of the removed
	// half-duplex engine and is ignored.
	//
	// Deprecated: use FullDuplexPipes.
	NumShards int

	// MaxFlushDelay is the longest time the writer waits for more commands before
	// it writes a batch that is not full. It waits only when many commands are
	// already in flight (see fdAccumMinFor), so it does not slow down a few
	// callers. A small value (e.g. 250us) trades latency for fewer, larger writes
	// and less CPU under heavy load.
	// Default: 0 (never wait).
	MaxFlushDelay time.Duration

	// AdaptiveDelay scaled MaxFlushDelay by the queue fill level in the half-duplex
	// engine.
	//
	// Deprecated: the half-duplex engine was removed. The value is ignored; the
	// writer decides from the commands in flight (see MaxFlushDelay).
	AdaptiveDelay bool

	// MaxQueuedCommands, when > 0, is a hard limit on accepted, not yet completed
	// commands that run OUTSIDE the pipe: Do, blocking and connection-hostile
	// commands, and commands diverted for routing or caching. A command submitted
	// at the limit fails at once with ErrAutoPipelineQueueFull.
	//
	// Commands on the pipe are not counted. FullDuplexWindow bounds them, and a
	// full window blocks the submitter instead of rejecting the command.
	// Default: 0 (no limit).
	MaxQueuedCommands int
}

// autoPipelineCloseBackstop bounds Close's wait for in-flight commands.
//
// Why it is generous rather than snappy: the bound is only ever REACHED when a
// dispatch cannot end by itself — a blocking command with no timeout, or a
// stalled read with ReadTimeout disabled. In every other configuration the
// read timeout ends the dispatch and Close returns the moment it does, well
// under this value. A tighter bound would not speed up healthy shutdowns; it
// would instead make Close report failure while legitimate work is still
// finishing (a large final batch, or a maintnotifications relaxed window
// during a failover), turning a correct slow drain into a spurious error.
const autoPipelineCloseBackstop = 30 * time.Second

// DefaultAutoPipelineOptions returns the default autopipelining configuration:
// one pipe, which runs a goroutine's commands in submit order. See
// FullDuplexPipes for more than one connection.
//
// EXPERIMENTAL: this API is subject to change, use with caution.
func DefaultAutoPipelineOptions() *AutoPipelineOptions {
	return &AutoPipelineOptions{
		MaxBatchSize:  200,
		MaxBatchBytes: 128 * 1024, // see MaxBatchBytes: a guard against stalled large writes, not a throughput knob
	}
}

// DefaultBlockingAutoPipelineOptions returns the default config for the
// blocking face (Client.AutoPipeline). Each caller has one command in flight, so
// the pipe is as deep as the number of concurrent callers. For the highest
// throughput use the async face (AsyncAutoPipeline) with a window of commands.
//
// EXPERIMENTAL: this API is subject to change, use with caution.
func DefaultBlockingAutoPipelineOptions() *AutoPipelineOptions {
	return &AutoPipelineOptions{
		MaxBatchSize:  300,
		MaxBatchBytes: 128 * 1024, // see MaxBatchBytes doc: full-duplex deadlock guardrail, not a throughput knob
	}
}

// Validate reports whether the configuration is self-consistent: it rejects
// negative values, and a pipe count given two ways.
//
// Validate()==nil does not guarantee construction succeeds: rules that need
// the client (e.g. the pipeline pool must hold every pipe) are enforced by the
// AutoPipeline/AsyncAutoPipeline getters. Note also that
// Options.AutoPipelineOptions is validated lazily — on the first getter
// call, not in NewClient.
func (cfg *AutoPipelineOptions) Validate() error {
	// Reject obviously-wrong negatives so a typo surfaces at construction rather
	// than being silently coerced to a default. Zero is allowed and means "use
	// the default" (MaxBatchSize) or "no delay" (MaxFlushDelay).
	for _, f := range []struct {
		name string
		v    int
	}{
		{"MaxBatchSize", cfg.MaxBatchSize},
		{"MaxBatchBytes", cfg.MaxBatchBytes},
		{"MaxConcurrentBatches", cfg.MaxConcurrentBatches},
		{"NumShards", cfg.NumShards},
		{"MaxQueuedCommands", cfg.MaxQueuedCommands},
		{"FullDuplexWindow", cfg.FullDuplexWindow},
		{"FullDuplexPipes", cfg.FullDuplexPipes},
	} {
		if f.v < 0 {
			return fmt.Errorf("redis: AutoPipelineOptions.%s=%d must be >= 0", f.name, f.v)
		}
	}
	for _, f := range []struct {
		name string
		v    time.Duration
	}{
		{"MaxFlushDelay", cfg.MaxFlushDelay},
		{"FullDuplexIdleTimeout", cfg.FullDuplexIdleTimeout},
		{"FullDuplexMaxHold", cfg.FullDuplexMaxHold},
	} {
		if f.v < 0 {
			return fmt.Errorf("redis: AutoPipelineOptions.%s=%s must be >= 0", f.name, f.v)
		}
	}
	// NumShards>1 with FullDuplex is the 9.23.0 spelling of the pipe count (see
	// fdPipeCount). Two different counts are ambiguous; reject them.
	if cfg.FullDuplex && cfg.FullDuplexPipes > 1 && cfg.NumShards > 1 && cfg.FullDuplexPipes != cfg.NumShards {
		return fmt.Errorf("redis: AutoPipelineOptions.FullDuplexPipes=%d and NumShards=%d disagree; "+
			"set only FullDuplexPipes (NumShards is the older spelling of the full-duplex pipe count)",
			cfg.FullDuplexPipes, cfg.NumShards)
	}
	return nil
}

// errAutoPipelineNoPool is returned by the getters when the client has no
// pipeline pool: every pipe holds a connection of that pool.
var errAutoPipelineNoPool = errors.New("redis: autopipelining needs the pipeline pool; " +
	"set PipelinePoolSize to 0 (default) or a positive size")

// cmdableClient is an interface for clients that support pipelining.
// Both Client and ClusterClient implement this interface. It embeds
// UniversalClient (Cmdable + Process + Do + AddHook + Watch + Subscribe... +
// Close + PoolStats) so the AutoPipeliner can delegate the non-batched surface
// back to the underlying client and itself satisfy UniversalClient.
type cmdableClient interface {
	UniversalClient
	// processPipelineHook is the hook-wrapped []Cmder pipeline entry, the same
	// method Pipeline.Exec is wired to (see Client.Pipeline). Pipeline() uses it
	// when a pipeline cannot ride the pipe.
	processPipelineHook(ctx context.Context, cmds []Cmder) error
	hookCount() int
	withProcessHook(ctx context.Context, cmd Cmder, hook ProcessHook) error
	process(ctx context.Context, cmd Cmder) error
}

// apBatch is the completion signal shared by every command flushed together.
// Its done channel is closed exactly once, when the batch's pipeline has
// executed. Closing one channel wakes all waiters in a single operation,
// instead of doing one buffered-channel send per command — under high
// concurrency the per-command sends dominated CPU (channel-lock contention and
// one goroutine wake-up apiece).
type apBatch struct {
	done chan struct{}
	// fdAttempts is how many times the full-duplex engine issued a PIPELINED
	// command (1, plus one per connection-error replay), stamped by the reader
	// before it completes the command, so closing done publishes it. The
	// pipeline retry reads it to charge those executions against MaxRetries.
	// Zero on every other path.
	fdAttempts int
	// fdConn is the held connection that carried a PIPELINED command's reply,
	// stamped with fdAttempts, for the pipeline duration metric.
	fdConn *pool.Conn
	// fdGroup marks the commands of one FD pipeline batch: every batch of the
	// pipeline points at the batch of its first command. The Close-time flush
	// uses it to run the pipeline as one, with one whole-batch retry.
	fdGroup *apBatch
	// fdFlushed is set when the Close-time flush ran this pipelined command
	// through the pooled pipeline, which recorded the pipeline metric itself.
	fdFlushed bool
	// fdOutcomeOwed is set by the full-duplex engine, before it releases a
	// hooked command's host, when the owner's outcome report (fdOutcome) is
	// still owed: the host reports it after the hook chain returns, so the
	// owner sees the chain's final result. False for commands whose outcome
	// the owner's own path settled (a reroute).
	fdOutcomeOwed bool
	// fdOutcomeGroup is the owed report's failure group (see
	// AutoPipelineOptions.fdOutcome). Set and published with fdOutcomeOwed.
	fdOutcomeGroup *fdFailGroup
	// closed makes close() idempotent: a panic backstop can close a batch that
	// its normal path already closed. The first call wins.
	closed atomic.Bool
	// dispGid is the id of the goroutine that runs the command's hook chain, 0
	// when unset. await() checks it before it blocks: that goroutine is the one
	// that closes done, so a hook reading its own command must get the current
	// view instead of a self-deadlock.
	dispGid atomic.Int64
	// nodeGids registers cluster per-node executor goroutines: the cluster
	// pipeline fans a batch out to one goroutine per node, and each runs the
	// NODE client's own hook chain (OnNewNode hooks — redisotel's tracing
	// lives there), which the single dispGid slot cannot vouch for. A node
	// hook reading a result there would block on a batch that completes only
	// after its own return — reproduced as a permanent wedge with a
	// rediscmd-shaped Err() peek. Guarded by nodeMu; entered/left once per
	// node call, consulted only on the guards' slow path (done still open).
	nodeMu   sync.Mutex
	nodeGids []int64
	// nodeCount mirrors len(nodeGids) so isExecutorGoroutine's fast path can
	// skip the goroutine-id parse and the mutex entirely when nobody is
	// registered — which is every standalone batch, always, and a cluster
	// batch outside its node fan-out window.
	nodeCount atomic.Int32
	// pooled marks a batch drawn from fdBlockingBatchPool: its done channel is
	// buffered(1) and completion signals via a non-blocking SEND (see close) so
	// the channel is reusable, instead of the close()-once unbuffered channel
	// every other batch uses. Only the full-duplex BLOCKING face produces these
	// — the one path where the batch is a single-waiter completion signal that
	// is never installed on the command (no setReady) and is discarded after
	// Wait. Immutable for the batch's lifecycle; set at construction.
	pooled bool
}

// enterNodeDispatch registers the calling goroutine as an executor of this
// batch for the duration of a cluster node call; the returned func
// unregisters it. Registered goroutines get the same treatment as the
// dispGid goroutine in the accessor guards: result reads return the current view
// instead of self-deadlocking on the batch's own completion signal.
func (b *apBatch) enterNodeDispatch() func() {
	gid := curGoroutineID()
	b.addExecutor(gid)
	return func() { b.removeExecutor(gid) }
}

// addExecutor registers goroutine gid as an executor of this batch, like
// enterNodeDispatch, for a caller that already knows its goroutine id: the
// full-duplex reader resolves it once per session instead of once per reply.
// Pair with removeExecutor(gid).
func (b *apBatch) addExecutor(gid int64) {
	b.nodeMu.Lock()
	b.nodeGids = append(b.nodeGids, gid)
	b.nodeCount.Store(int32(len(b.nodeGids)))
	b.nodeMu.Unlock()
}

func (b *apBatch) removeExecutor(gid int64) {
	b.nodeMu.Lock()
	for i, g := range b.nodeGids {
		if g == gid {
			b.nodeGids[i] = b.nodeGids[len(b.nodeGids)-1]
			b.nodeGids = b.nodeGids[:len(b.nodeGids)-1]
			break
		}
	}
	b.nodeCount.Store(int32(len(b.nodeGids)))
	b.nodeMu.Unlock()
}

// isExecutorGoroutine reports whether the CALLING goroutine is currently
// executing this batch: the dispGid goroutine or a registered
// cluster node executor. The no-executor fast path (dispGid unset and no
// node executors) is two atomic loads — no goroutine-id parse, no lock. That
// laziness is load-bearing: every blocking-face command and every pre-done
// future passes here once per wait, and an earlier revision that parsed the
// goroutine id and took the mutex unconditionally cost the blocking face 6x
// of its throughput (measured 830k -> 138k ops/sec on a loopback bench).
func (b *apBatch) isExecutorGoroutine() bool {
	disp := b.dispGid.Load()
	if disp == 0 && b.nodeCount.Load() == 0 {
		return false
	}
	gid := curGoroutineID()
	if disp != 0 && disp == gid {
		return true
	}
	if b.nodeCount.Load() == 0 {
		return false
	}
	b.nodeMu.Lock()
	defer b.nodeMu.Unlock()
	for _, g := range b.nodeGids {
		if g == gid {
			return true
		}
	}
	return false
}

// noopUnregister is registerBatchExecutors' zero-batch result, shared so the
// plain-pipeline path stays allocation-free.
var noopUnregister = func() {}

// registerBatchExecutors marks the calling goroutine as an executor of every
// deferred-face batch among cmds (plain pipeline commands carry none) and
// returns the combined unregister. The cluster pipeline calls it around each
// node's hook chain.
func registerBatchExecutors(cmds []Cmder) func() {
	var undo []func()
	var seenFirst *apBatch
	var seenMore map[*apBatch]struct{}
	for _, cmd := range cmds {
		bc, ok := cmd.(interface{ readyBatch() *apBatch })
		if !ok {
			continue
		}
		b := bc.readyBatch()
		if b == nil || b == seenFirst {
			continue
		}
		if seenFirst == nil {
			seenFirst = b
		} else {
			if seenMore == nil {
				seenMore = make(map[*apBatch]struct{}, 2)
			}
			if _, dup := seenMore[b]; dup {
				continue
			}
			seenMore[b] = struct{}{}
		}
		undo = append(undo, b.enterNodeDispatch())
	}
	if len(undo) == 0 {
		return noopUnregister
	}
	return func() {
		for _, u := range undo {
			u()
		}
	}
}

func newAPBatch() *apBatch { return &apBatch{done: make(chan struct{})} }

// fdBlockingBatchPool recycles apBatch objects for the full-duplex BLOCKING
// face — the single path where a batch is a pure, single-waiter completion
// signal: that face never setReady()s the command (so the batch is invisible to
// await/readyBatch/resultReady — verified: those all read cmd.ready, set only by
// setReady) and discards the batch right after Wait returns. Pooled batches use
// a buffered(1) done channel signalled by a non-blocking SEND (see close), so
// the channel — the bulk of newAPBatch's ~190 B/op — is reused rather than
// closed and thrown away. Every other batch (async face, shared flush batches
// with many/repeat readers) keeps the unbuffered close()-once channel.
var fdBlockingBatchPool = sync.Pool{
	New: func() any { return &apBatch{done: make(chan struct{}, 1), pooled: true} },
}

// getFDBlockingBatch returns a reset pooled batch. Fields are cleared
// individually (go vet copylocks forbids *b = apBatch{} because of nodeMu); a
// stale closed=true would make the next completion signal a no-op and park the
// caller forever, so the reset is not optional.
func getFDBlockingBatch() *apBatch {
	b := fdBlockingBatchPool.Get().(*apBatch)
	b.closed.Store(false)
	b.dispGid.Store(0)
	b.nodeCount.Store(0)
	b.nodeGids = nil
	// Never set on a pooled batch today (pooled only on the hook-free path,
	// owed only on the hooked one); cleared so reuse cannot inherit it.
	b.fdOutcomeOwed = false
	b.fdOutcomeGroup = nil
	// Drain any stray signal so the reused channel starts empty. Insurance: the
	// blocking face always drains done in Wait, so this is normally a no-op.
	select {
	case <-b.done:
	default:
	}
	return b
}

// putFDBlockingBatch returns a pooled batch after its single waiter has woken.
// Safe only once the batch is complete and unreferenced (see processBlocking).
func putFDBlockingBatch(b *apBatch) {
	if b == nil || !b.pooled {
		return
	}
	fdBlockingBatchPool.Put(b)
}

// close completes the batch exactly once, waking its waiter(s).
func (b *apBatch) close() {
	if b.closed.CompareAndSwap(false, true) {
		if b.pooled {
			// Buffered(1) done: signal with a non-blocking send so the channel
			// stays reusable (a closed channel cannot be reused). The CAS makes
			// exactly one send and cap 1 makes it never block; the one blocking
			// waiter (AutoFuture.Wait) drains it. Every completer — reader,
			// failReqs, shutdownFlush, flushBacklogForClose — funnels through
			// here, so this single branch covers them all.
			select {
			case b.done <- struct{}{}:
			default:
			}
			return
		}
		close(b.done)
	}
}

// curGoroutineID parses the goroutine id from runtime.Stack's header
// ("goroutine 123 ["). Called only on paths already paying a dispatch or an
// about-to-block round-trip wait — never on await()'s fast path — so the
// microsecond-scale stack read is noise against the batch RTT.
func curGoroutineID() int64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	const skip = len("goroutine ")
	var id int64
	for _, c := range buf[skip:n] {
		if c < '0' || c > '9' {
			break
		}
		id = id*10 + int64(c-'0')
	}
	return id
}

// armSelfDeadlockGuard reports whether the goroutine that runs a command's hook
// chain should put its id on the batch (see apBatch.dispGid), so a hook that
// reads its own command does not wait for a batch only that goroutine closes.
// It is armed when the client has hooks, and always on a cluster, whose node
// clients can have hooks that hookCount cannot see.
//
// It covers result reads on that goroutine only. A goroutine started by a hook
// is not covered, and a hook that issues a command on the same AutoPipeliner and
// waits for it can block until the close backstop.
func (ap *AutoPipeliner) armSelfDeadlockGuard() bool {
	return ap.pipeliner.hookCount() > 0 || ap.clusterFD != nil
}

// AutoPipeliner automatically batches commands and executes them in pipelines.
// It's safe for concurrent use by multiple goroutines.
//
// Commands from all goroutines are streamed over one held connection without
// waiting for earlier replies (see AutoPipelineOptions.FullDuplex). Commands that
// arrive while a write is in progress go out together in the next write, so a
// lone command is sent at once and writes grow under load.
//
// This provides significant performance improvements for workloads with many
// concurrent small operations, as it reduces the number of network round-trips.
//
// AutoPipeliner implements the Cmdable interface, so you can use it like a
// regular client. Prefer the typed methods (Set, Get, ...); Do runs OUTSIDE
// the pipeline on a normal connection (see Do).
// AutoPipeline / AsyncAutoPipeline return an error for an invalid config, so check it once:
//
//	ap, err := client.AutoPipeline()
//	if err != nil {
//		return err
//	}
//	ap.Set(ctx, "key", "value", 0)
//	ap.Get(ctx, "key")
//	ap.Close()
//
// Per-command contexts: a command whose context is already done is not sent.
// Once queued, a command runs on the AutoPipeliner's own long-lived context, NOT
// the context passed to it, so a later deadline or cancellation is not honored.
// Use a plain client for commands that need their own deadline.
// The one exception is a blocking command (readTimeout() != nil, e.g. BLPOP):
// it is never batched and runs directly on the caller's context, which is
// honored as usual.
//
// Retries: when the connection fails, commands without a reply are sent again on
// a new one (up to Options.MaxRetries). If the connection drops after the
// server executed some of them, non-idempotent commands (INCR, LPUSH, ...)
// may execute twice. Run commands that must not be retransmitted on a plain
// client, or set MaxRetries: -1.
//
// Lifetime: AutoPipeline() returns a single, client-owned instance shared by all
// callers. Close()ing it stops the shared pipeliner for everyone; a later
// AutoPipeline() call on the client builds a fresh one. Closing the CLIENT also
// stops it, but permanently: the getters then return ErrClosed.
//
// Formatting: String()/%v on a command issued by the deferred face WAITS for
// execution, exactly like Err()/Val()/Result() — formatting reads the result
// fields, and reading them unsynchronized would race the reader that fills
// them. The one exception is a hook that formats its own command: it gets the
// current view instead of a self-deadlock. Use Name()/Args() if you need to log a submission without
// waiting for it.
//
// EXPERIMENTAL: this API is subject to change, use with caution.

type AutoPipeliner struct {
	cmdable // Embed cmdable to get all Redis command methods

	pipeliner cmdableClient
	config    *AutoPipelineOptions
	// fd is the ordered full-duplex engine of a standalone *Client (and of
	// MultiDB's fallback lane, see newFDOwnerLane): submit() streams on its held
	// connection. nil when clusterFD or mdbFD routes instead. See
	// autopipeline_fullduplex.go.
	fd *fdEngine
	// fds holds every full-duplex engine when FullDuplexPipes>1 puts several
	// held connections behind one autopipeliner (see autopipeline_fd_shards.go).
	// fds[0] is always fd.
	fds  []*fdEngine
	fdRR atomic.Uint32 // round-robin cursor, keyless commands only
	// clusterFD, when non-nil, runs ordered full-duplex natively on a
	// *ClusterClient by routing each command to a per-node FD child autopipeliner
	// (one held connection per master). Mutually exclusive with fd and mdbFD.
	// See autopipeline_cluster_fd.go.
	clusterFD *clusterFDRouter
	// mdbFD, when non-nil, runs ordered full-duplex on a *MultiDBClient by routing
	// each command to an FD child on the ACTIVE member. Mutually exclusive with
	// fd and clusterFD. See multidb_fd.go.
	mdbFD              *multidbFDRouter
	captureCacheIntent bool
	// cscWrites registers own writes with the cache's write barrier. Set on the
	// autopipeliner of one client with the built-in cache: a standalone *Client,
	// a cluster node or a MultiDB member.
	cscWrites *cscWriteRegistrar
	// cscOwn evicts the keys of own writes that leave the pipe. Set on a
	// ClusterClient or MultiDBClient, whose pipes each have their own cscWrites.
	cscOwn *cscOwnWrites
	// cscFD enables the full-duplex cache read path (see cscFDInScope).
	cscFD bool
	// blocking selects how the typed command surface (Set, Get, ...) behaves:
	// when true the command call itself blocks until the command has executed
	// (drop-in, synchronous shape); when false the call returns immediately and
	// the result accessors (Val/Result/Err) block. See AutoPipeline (blocking)
	// vs AsyncAutoPipeline (deferred).
	blocking bool

	// routeCommand validates cluster routing before dispatch and reports whether
	// the command must run outside the batch. Nil for standalone clients.
	routeCommand func(ctx context.Context, cmd Cmder) (divert bool, err error)

	// sharedClosed, when non-nil, is the owning client's pool-set closed flag
	// (shared across WithTimeout clones). The getters refuse to build a fresh
	// pipeliner once it is set; this reference makes an ALREADY-built
	// pipeliner refuse new work too — without it, a clone's Close would leave
	// a cached pipeliner accepting enqueues against closed pools, failing
	// them one dispatch at a time instead of with ErrClosed at submit.
	sharedClosed *atomic.Bool

	// maxQueued is config.MaxQueuedCommands (0 = no limit). queued counts the
	// accepted, not-yet-completed commands run outside the pipeline.
	maxQueued int64
	queued    atomic.Int64

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc
	// closeHooks / closeHookID: the shared baseClient onClose registry this engine
	// registered a cancel callback on, and the UNIQUE id it used. Any pool-sharing
	// wrapper's Close runs the registry and cancels this engine (so a clone closing
	// the shared pools reaps it); ap.Close unregisters so hooks stay bounded and a
	// closed engine's stale callback does not linger. The id is unique per engine —
	// a client and its clone can both cache the same face and must not collide on a
	// per-slot constant id (that would overwrite one hook and leak its engine).
	closeHooks  *onCloseHooks
	closeHookID string
	wg          sync.WaitGroup // Tracks engine goroutines
	// divertWg tracks the goroutines that execute DIVERTED commands (blocking
	// and connection-hostile ones, which never enter a batch). Close waits on
	// it exactly like wg so a diverted command's pooled connection is not
	// left in flight after Close returns — bounded, see Close.
	//
	// divertMu serializes "observe not-closed, then register" against Close's
	// "mark closed, then wait": without it a diverted command could pass the
	// closed check, Close could see a zero counter and return, and only then
	// would the goroutine register — leaving an accepted command holding a
	// pooled connection past Close (and racing WaitGroup Add against Wait).
	divertMu sync.Mutex
	divertWg sync.WaitGroup
	closed   atomic.Bool
	// closeDone is closed by the single Close that wins the closed CAS, once its
	// drain has completed; closeErr then holds that drain's result. A concurrent
	// Close that loses the CAS blocks on closeDone and returns closeErr, so no
	// caller observes the engine as closed — and starts tearing down the pools
	// underneath it — while accepted commands are still being flushed.
	closeDone chan struct{}
	closeErr  error
	// drainOnce memoizes cancelAndDrain's body: two closers can reach it for the
	// same engine (an explicit AutoPipeliner.Close racing a pool-sharing wrapper's
	// shared-pool close hook, which deliberately leaves ap.closed false). The body
	// runs exactly once and writes closeErr inside the Once (so closeErr has no
	// concurrent writer and WaitClosed reads it safely); both callers return that
	// one result.
	drainOnce sync.Once
	// drainRuns counts drain-body executions. The Once holds it at 1 however many
	// closers race, so a value > 1 means two closers double-drained the engine — the
	// invariant this counter guards (and a duplicate-close diagnostic).
	drainRuns atomic.Int64
}

// getOrCreateAutoPipeliner is the shared caching protocol behind the four
// AutoPipeline/AsyncAutoPipeline getters (Client and ClusterClient, each
// face): return the cached live instance, refuse on a closed client, or build
// and cache a new one. The caller supplies its cached-slot pointer, its
// closed flag (both guarded by the mutex), the explicit-config override, the
// fallback config, and a build closure (the cluster one wraps
// clusterAutoPipelineOptions and installs slot sharding).
func getOrCreateAutoPipeliner(
	mu *sync.Mutex,
	slot **AutoPipeliner,
	closed *bool,
	sharedClosed *atomic.Bool,
	onClose *onCloseHooks,
	closeHookBaseID string,
	override *AutoPipelineOptions,
	fallback func() *AutoPipelineOptions,
	build func(*AutoPipelineOptions) (*AutoPipeliner, error),
) (*AutoPipeliner, error) {
	mu.Lock()
	defer mu.Unlock()
	// closed covers THIS wrapper's Close; sharedClosed covers the shared
	// pools closing through ANY sharer (e.g. a WithTimeout clone falling
	// through to baseClient.Close) — a fresh pipeliner against closed pools
	// would leak goroutines that error forever.
	if *closed || (sharedClosed != nil && sharedClosed.Load()) {
		return nil, ErrClosed
	}
	if *slot != nil && !(*slot).closed.Load() {
		return *slot, nil
	}
	cfg := override
	if cfg == nil {
		cfg = fallback()
	}
	ap, err := build(cfg)
	if err != nil {
		return nil, err
	}
	// Thread the shared pool-set closed flag into the pipeliner so an
	// ALREADY-cached instance also refuses enqueues once any sharer closes
	// the pools (the check above only protects fresh builds).
	ap.sharedClosed = sharedClosed
	// Register the shared-pool close hook ONCE, here under mu on the FRESH build —
	// not per call outside the lock, which would race concurrent first-callers and
	// register a hook per caller. A UNIQUE id per engine: a client and its
	// WithTimeout clone share onClose, so a per-slot constant id would overwrite one
	// registration and leak its engine. ap.Close unregisters by this id. onClose is
	// nil for cluster/ring (they pass a nil shared flag and have no clone-close leak).
	registered := true
	if onClose != nil {
		id := fmt.Sprintf("%s#%d", closeHookBaseID, apCloseHookSeq.Add(1))
		ap.closeHooks = onClose
		ap.closeHookID = id
		registered = onClose.register(id, func() error {
			// cancelAndDrain, not bare cancel: a pool-sharing wrapper's Close must WAIT
			// for this engine's shutdown flush to finish before closeResources tears the
			// shared pools down — cancel-and-return would let the pools close mid-flush
			// and fail accepted work. It is bounded (the drainAll backstop) so a wedged
			// flush cannot hang the closing wrapper. It deliberately does NOT set
			// ap.closed (the engine is rejected via the shared-closed flag) nor detach
			// this hook, so a later owner Close still runs the full teardown.
			return ap.cancelAndDrain()
		})
	}
	// Re-check after registering: a concurrent sharer Close sets sharedClosed and
	// runs onClose (snapshotting its callbacks) without this slot's mutex, so it can
	// pass the entry check above, snapshot the hooks, and miss the registration just
	// made — leaving this freshly built engine's goroutines parked on already-closed
	// pools forever. Two signals catch it: register reports false once run has taken
	// its snapshot, and baseClient.Close sets sharedClosed BEFORE running onClose, so
	// a close that has started — snapshot taken or not yet — shows in the flag.
	//
	// Either way the engine must be fully stopped before this returns, not merely
	// cancelled and abandoned (cursor bugbot on #4002): closeResources is tearing the
	// shared pools down, or is about to having missed the hook that would make it
	// wait, so it cannot be relied on to wait for this engine. cancelAndDrain does
	// the waiting here instead — the engine accepted no work (never published), so
	// this is its goroutines observing the cancel, bounded by the drainAll backstop;
	// drainOnce makes it safe alongside a close that did snapshot the hook. Then
	// detach the hook and refuse rather than cache a doomed instance.
	if !registered || (sharedClosed != nil && sharedClosed.Load()) {
		_ = ap.cancelAndDrain()
		if onClose != nil {
			onClose.unregister(ap.closeHookID)
		}
		return nil, ErrClosed
	}
	*slot = ap
	return ap, nil
}

// newAutoPipeliner builds an autopipeliner in either blocking or deferred mode.
// It is unexported on purpose: the public entry points are
// Client/ClusterClient.AutoPipeline and AsyncAutoPipeline, which also install
// cluster slot-sharding. Constructing one directly would skip that wiring and
// give a *ClusterClient degraded (cross-node) batching.
func newAutoPipeliner(pipeliner cmdableClient, config *AutoPipelineOptions, blocking bool) (*AutoPipeliner, error) {
	if config == nil {
		config = DefaultAutoPipelineOptions()
	} else {
		// Copy so default-filling below doesn't mutate the caller's struct — the
		// same *AutoPipelineOptions may be shared across clients (e.g. a reused
		// Options.AutoPipelineOptions), and callers may inspect it afterward.
		cfgCopy := *config
		config = &cfgCopy
	}

	// Validate BEFORE default-filling: Validate treats zero as "use the
	// default" but rejects negatives, and coercing first would silently
	// swallow a negative typo the documented contract promises to error on.
	if err := config.Validate(); err != nil {
		return nil, err
	}

	// Pick what runs the commands. A *Client runs its own engines, one held
	// pipeline-pool connection each. A *ClusterClient and a *MultiDBClient have
	// no connection of their own: a router sends each command to an engine on
	// the node or member that serves it, one pipe per node or member.
	var (
		fdClient *Client
		cluster  *ClusterClient
		mdb      *MultiDBClient
	)
	pipes := 1
	switch c := pipeliner.(type) {
	case *Client:
		pp := c.getPipelinePool()
		if pp == nil {
			return nil, errAutoPipelineNoPool
		}
		pipes = fdPipeCount(config)
		// Every engine holds one connection leased from the pipeline pool for
		// as long as it runs, so more engines than that pool can hold would
		// leave the surplus permanently spilling to the main pool. The check is
		// per autopipeliner: the two faces and WithTimeout clones each run
		// their own engines on the SAME pool, so size it for their sum.
		if pipes > 1 && pipes > pp.Size() {
			field := "FullDuplexPipes"
			if config.FullDuplexPipes <= 0 {
				field = "NumShards"
			}
			return nil, fmt.Errorf(
				"redis: AutoPipelineOptions.%s=%d needs a pipeline pool of at "+
					"least %d connections (each full-duplex pipe holds one), but "+
					"PipelinePoolSize gives %d; raise Options.PipelinePoolSize or lower "+
					"%s", field, pipes, pipes, pp.Size(), field,
			)
		}
		fdClient = c
	case *ClusterClient:
		// Node clients get their pipeline pool from this option, so the check
		// needs no topology load under the getter's mutex.
		if c.opt.PipelinePoolSize < 0 {
			return nil, errAutoPipelineNoPool
		}
		cluster = c
	case *MultiDBClient:
		mdb = c
	default:
		return nil, fmt.Errorf("redis: AutoPipeline is not supported by %T", pipeliner)
	}

	// Publish the effective values: Config() reports what the engine runs.
	if config.MaxBatchSize <= 0 {
		config.MaxBatchSize = 200
	}
	if config.MaxBatchBytes <= 0 {
		config.MaxBatchBytes = 128 * 1024 // deadlock guardrail, see MaxBatchBytes
	}
	if config.FullDuplexWindow <= 0 {
		config.FullDuplexWindow = fdDefaultWindow
	}
	if config.FullDuplexIdleTimeout <= 0 {
		config.FullDuplexIdleTimeout = fdDefaultIdle
	}
	if config.FullDuplexMaxHold <= 0 {
		config.FullDuplexMaxHold = fdDefaultMaxHold
	}
	config.FullDuplexPipes = pipes
	config.FullDuplex = true
	config.NumShards = pipes
	config.MaxConcurrentBatches = 1
	config.AdaptiveDelay = false

	ctx, cancel := context.WithCancel(context.Background())

	ap := &AutoPipeliner{
		pipeliner: pipeliner,
		config:    config,
		blocking:  blocking,
		ctx:       ctx,
		cancel:    cancel,
		closeDone: make(chan struct{}),
		maxQueued: int64(config.MaxQueuedCommands),
	}
	// Unknown wrappers may delegate to a CSC client; built-in clients can skip
	// context lookup entirely when their construction cannot enable caching.
	ap.captureCacheIntent = true
	if cc, ok := pipeliner.(interface{ cscCapturesIntent() bool }); ok {
		ap.captureCacheIntent = cc.cscCapturesIntent()
	}

	// Route the typed command surface. Blocking: the command call blocks until
	// executed (synchronous drop-in shape). Deferred: the call returns at once
	// and the result accessors block until the batch executes.
	if blocking {
		ap.cmdable = ap.processBlocking
	} else {
		ap.cmdable = ap.processAsync
	}

	switch {
	case cluster != nil:
		ap.cscOwn = newClusterCSCOwnWrites(cluster)
		ap.clusterFD = newClusterFDRouter(ap, cluster, config, blocking)
	case mdb != nil && config.fdOwnerLane:
		// The lane's writes are evicted by its fdReroute (see newMultiDBFDRouter).
		ap.fds = []*fdEngine{newFDOwnerLane(ap)}
	case mdb != nil:
		ap.cscOwn = &cscOwnWrites{mdb: mdb.core}
		ap.mdbFD = newMultiDBFDRouter(ap, mdb, config, blocking)
	default:
		// Before the engines are built: they read cscFD.
		ap.cscWrites = newCSCWriteRegistrar(fdClient)
		ap.cscFD = ap.cscFDInScope()
		ap.fds = make([]*fdEngine, 0, pipes)
		for i := 0; i < pipes; i++ {
			ap.fds = append(ap.fds, newFDEngine(ap, fdClient))
		}
	}
	if len(ap.fds) > 0 {
		ap.fd = ap.fds[0]
		for _, e := range ap.fds {
			ap.wg.Add(1)
			go e.run()
		}
	}

	return ap, nil
}

// Do executes a raw command on a NORMAL connection, outside the pipeline.
// Arbitrary command names can carry connection state (SELECT, MULTI, SUBSCRIBE,
// CLIENT ...) or block the connection (BLPOP ...); batching those onto a shared
// pipeline connection would silently poison it for every later batch, or stall
// unrelated commands. (Submit enforces the same rule for raw Cmders: names in
// the connection-hostile set are diverted off the pipeline automatically.)
// The typed surface (ap.Set, ap.Get, ...) is safe by
// construction and IS batched — prefer it. Do carries the same caveats as
// Client.Do: a stateful command still affects the (normal, non-pipeline)
// pooled connection it runs on. Do keeps each face's call shape: on
// a blocking autopipeliner the call blocks until the command has executed; on a
// deferred (async) one it returns immediately and the command's result
// accessors (Err/Val/Result) block until it completes.
func (ap *AutoPipeliner) Do(ctx context.Context, args ...interface{}) *Cmd {
	cmd := NewCmd(ctx, args...)
	if len(args) == 0 {
		cmd.SetErr(errDoNoArgs)
		return cmd
	}
	if ap.isClosed() {
		cmd.SetErr(ErrClosed)
		return cmd
	}
	if err := ctx.Err(); err != nil {
		cmd.SetErr(err) // not sent, as Client.Do
		return cmd
	}

	// Both faces go through runOutsidePipeline: it applies the divert
	// registration gate, so Close cannot conclude "nothing in flight" while an
	// accepted raw command — a blocking one on the blocking face runs inline on
	// the caller's goroutine — is still holding a pooled connection.
	ap.cscRegisterWrite(cmd)
	_ = ap.runOutsidePipeline(ctx, cmd)
	return cmd
}

// runOutsidePipeline executes an escape-hatch command (Do, DoRaw,
// DoRawWriteTo) on a normal pooled connection, outside the batching engine,
// following the face's call shape. Blocking face: synchronous Process.
// Deferred face: returns-immediately — the command runs on a background
// goroutine and a ready batch makes its result accessors block until it
// completes. The batch completes at the innermost seam (under the user
// hooks) so a ProcessHook reading the result cannot self-deadlock; the
// deferred close is the panic backstop. Tracked by divertWg under divertMu,
// so Close waits for accepted diverted work (bounded — see Close) instead of
// returning while it still holds a pooled connection.
func (ap *AutoPipeliner) runOutsidePipeline(ctx context.Context, cmd Cmder) *apBatch {
	if ap.captureCacheIntent && cmd.cacheState().depth == 0 {
		cscBegin(ctx, cmd)
	}
	if ap.blocking {
		defer resetAutoPipelineCommand(cmd)
		// The blocking face runs it inline, so the caller's own goroutine holds
		// the connection; still take the gate so Close cannot decide "nothing
		// in flight" while this command is executing.
		ap.divertMu.Lock()
		if ap.isClosed() {
			ap.divertMu.Unlock()
			cmd.SetErr(ErrClosed)
			releaseUnsentCSCTicket(cmd)
			return completedBatch
		}
		// Counts against MaxQueuedCommands too: it holds a pooled connection
		// until it completes.
		if !ap.admitQueued() {
			ap.divertMu.Unlock()
			cmd.SetErr(ErrAutoPipelineQueueFull)
			releaseUnsentCSCTicket(cmd)
			return completedBatch
		}
		ap.divertWg.Add(1)
		ap.divertMu.Unlock()
		defer ap.divertWg.Done()
		defer ap.releaseQueued(1)
		err := ap.pipeliner.Process(ctx, cmd)
		ap.cscOwn.evict(err, cmd)
		return completedBatch
	}
	// Register under divertMu with a closed re-check, so registration and the
	// close transition cannot interleave (see the divertMu comment). A command
	// that loses the race is rejected here rather than running after Close.
	// The gate comes BEFORE setReady: publishing the fresh batch first and then
	// rejecting would leave the command gated on a batch nobody ever closes,
	// hanging every accessor.
	ap.divertMu.Lock()
	if ap.isClosed() {
		ap.divertMu.Unlock()
		cmd.SetErr(ErrClosed)
		cmd.setReady(completedBatch)
		resetAutoPipelineUnsent(cmd)
		return completedBatch
	}
	// Each diverted command holds a goroutine until it completes, so it counts
	// against MaxQueuedCommands like a queued one.
	if !ap.admitQueued() {
		ap.divertMu.Unlock()
		cmd.SetErr(ErrAutoPipelineQueueFull)
		cmd.setReady(completedBatch)
		resetAutoPipelineUnsent(cmd)
		return completedBatch
	}
	b := newAPBatch()
	cmd.setReady(b)
	ap.divertWg.Add(1)
	ap.divertMu.Unlock()
	go func() {
		defer ap.divertWg.Done()
		defer b.close()
		defer ap.cscOwn.evict(nil, cmd) // cmd carries the error
		defer resetAutoPipelineCommand(cmd)
		defer ap.releaseQueued(1)
		defer recoverDispatchPanic([]Cmder{cmd})
		if ap.armSelfDeadlockGuard() {
			b.dispGid.Store(curGoroutineID())
		}
		// A hook that returns nil WITHOUT calling next has short-circuited
		// SUCCESSFULLY (it served the command itself); plain Client hooks may do
		// that, so nothing here synthesizes an error for it.
		err := ap.pipeliner.withProcessHook(ctx, cmd, func(ctx context.Context, cmd Cmder) error {
			return ap.pipeliner.process(ctx, cmd)
		})
		// The chain's final verdict, exactly like Client.Process — recorded
		// before the deferred close wakes the reader, so short-circuits,
		// post-next rewrites and suppressions are all honored.
		cmd.SetErr(err)
	}()
	return b
}

// DoRaw mirrors Do for raw RESP access: AutoPipeliner embeds cmdable, so
// without this override DoRaw would ride the batching engine — but raw
// commands carry Do's caveats and DoRawWriteTo-style streaming must not run
// inside a shared batch's reply loop. Runs outside the pipeline, following
// the face's call shape (see Do).
func (ap *AutoPipeliner) DoRaw(ctx context.Context, args ...interface{}) *RawCmd {
	cmd := NewRawCmd(ctx, args...)
	if len(args) == 0 {
		cmd.SetErr(errDoNoArgs)
		return cmd
	}
	if ap.isClosed() {
		cmd.SetErr(ErrClosed)
		return cmd
	}
	if err := ctx.Err(); err != nil {
		cmd.SetErr(err) // not sent, as Client.Do
		return cmd
	}
	ap.cscRegisterWrite(cmd)
	_ = ap.runOutsidePipeline(ctx, cmd)
	return cmd
}

// DoRawWriteTo mirrors Do for streamed raw RESP access (see DoRaw). On the
// deferred face the write to w happens when the command executes; use the
// result accessors (Err/Written) to wait before reading w.
func (ap *AutoPipeliner) DoRawWriteTo(ctx context.Context, w io.Writer, args ...interface{}) *RawWriteToCmd {
	cmd := NewRawWriteToCmd(ctx, w, args...)
	if len(args) == 0 {
		cmd.SetErr(errDoNoArgs)
		return cmd
	}
	if ap.isClosed() {
		cmd.SetErr(ErrClosed)
		return cmd
	}
	if err := ctx.Err(); err != nil {
		cmd.SetErr(err) // not sent, as Client.Do
		return cmd
	}
	ap.cscRegisterWrite(cmd)
	_ = ap.runOutsidePipeline(ctx, cmd)
	return cmd
}

// Process queues a command for autopipelined execution, following the
// autopipeliner's mode like the typed methods and Do: on a blocking
// autopipeliner the call blocks until the command has executed; on a deferred
// (async) one it returns immediately and reading the command's result
// (Val/Result/Err) blocks until its batch is flushed.
func (ap *AutoPipeliner) Process(ctx context.Context, cmd Cmder) error {
	return ap.cmdable(ctx, cmd)
}

// The methods below complete the UniversalClient surface by delegating to the
// underlying client. They are NOT autopipelined — pub/sub, transactions (Watch),
// hooks, Do and pool stats cannot be batched — so an AutoPipeliner used as a
// UniversalClient batches only the typed data commands; everything here runs on
// the underlying client exactly as it would there.
//
// Note on lifecycle: Close() (defined elsewhere) closes the AUTOPIPELINER —
// completes accepted commands and stops its goroutines — but does NOT close the
// underlying client, whose lifecycle is owned by whoever created it.

// AddHook adds a hook to the underlying client. On a standalone client its
// ProcessHook runs for every autopipelined command. On a ClusterClient or
// MultiDBClient it runs only for commands outside the pipes: add the hook to the
// node clients (OnNewNode) or the member (AddDatabaseHook) instead.
//
// Hook contract:
//   - Returning without calling next does NOT stop the command: it is already
//     queued on the pipe when the hook runs.
//   - Do not call Close, or any other client control method, from inside a hook.
//     Close waits for the goroutine the hook runs on, so it blocks until the
//     close backstop. Call it from a separate goroutine.
//   - Do not panic. A panic is recovered so it cannot crash the process, but the
//     affected command fails.
//   - Do not mutate client or connection state.
func (ap *AutoPipeliner) AddHook(hook Hook) { ap.pipeliner.AddHook(hook) }

// The four commands below have CLUSTER-WIDE overrides on ClusterClient
// (DBSize sums every master, the Script commands fan out to every shard).
// The embedded generic cmdable would route them as ordinary keyless commands
// to one picked shard — partial results, scripts missing on other shards —
// so they delegate to the underlying client instead of batching. On a
// standalone client the delegation is semantically identical to the generic
// path; these are rare admin/script-management commands, not data-path.

// DBSize delegates to the underlying client (cluster-wide sum on ClusterClient).
func (ap *AutoPipeliner) DBSize(ctx context.Context) *IntCmd {
	return ap.pipeliner.DBSize(ctx)
}

// ScriptLoad delegates to the underlying client (loads every shard on ClusterClient).
func (ap *AutoPipeliner) ScriptLoad(ctx context.Context, script string) *StringCmd {
	return ap.pipeliner.ScriptLoad(ctx, script)
}

// ScriptFlush delegates to the underlying client (flushes every shard on ClusterClient).
func (ap *AutoPipeliner) ScriptFlush(ctx context.Context) *StatusCmd {
	return ap.pipeliner.ScriptFlush(ctx)
}

// ScriptExists delegates to the underlying client (ANDs results across shards
// on ClusterClient).
func (ap *AutoPipeliner) ScriptExists(ctx context.Context, hashes ...string) *BoolSliceCmd {
	return ap.pipeliner.ScriptExists(ctx, hashes...)
}

// ClusterSlotStats delegates to the underlying client (asks every master and
// merges on ClusterClient).
func (ap *AutoPipeliner) ClusterSlotStats(ctx context.Context, startSlot, endSlot int) *ClusterSlotStatsCmd {
	return ap.pipeliner.ClusterSlotStats(ctx, startSlot, endSlot)
}

// ClusterSlotStatsOrderBy delegates to the underlying client (asks every
// master and merges on ClusterClient).
func (ap *AutoPipeliner) ClusterSlotStatsOrderBy(ctx context.Context, a *ClusterSlotStatsOrderByArgs) *ClusterSlotStatsCmd {
	return ap.pipeliner.ClusterSlotStatsOrderBy(ctx, a)
}

// HImportPrepare, HImportDiscard and HImportDiscardAll are the remaining
// cluster-wide overrides (see the delegation note above): ClusterClient fans
// them out to every master and updates the shared fieldset registry, so
// running them on a single routed node would let a later HImportSet for a key
// on another master fail with "no such fieldset". TestAPDelegatesClusterWideOverrides
// fails if a future ClusterClient override is added without a delegate here.
func (ap *AutoPipeliner) HImportPrepare(ctx context.Context, fieldsetName string, fields ...string) *StatusCmd {
	return ap.pipeliner.HImportPrepare(ctx, fieldsetName, fields...)
}

func (ap *AutoPipeliner) HImportDiscard(ctx context.Context, fieldsetName string) *IntCmd {
	return ap.pipeliner.HImportDiscard(ctx, fieldsetName)
}

func (ap *AutoPipeliner) HImportDiscardAll(ctx context.Context) *IntCmd {
	return ap.pipeliner.HImportDiscardAll(ctx)
}

// Watch runs a transactional function on the underlying client (not batched).
func (ap *AutoPipeliner) Watch(ctx context.Context, fn func(*Tx) error, keys ...string) error {
	if r := ap.cscWrites; r != nil {
		inner := fn
		fn = func(tx *Tx) error {
			// The Tx has its own hook chain; this hook is the innermost.
			tx.AddHook(cscTxWriteHook{r: r})
			return inner(tx)
		}
	} else if w := ap.cscOwn; w != nil {
		inner := fn
		fn = func(tx *Tx) error {
			tx.AddHook(cscOwnWritesHook{w: w})
			return inner(tx)
		}
	}
	return ap.pipeliner.Watch(ctx, fn, keys...)
}

// Subscribe opens a pub/sub on the underlying client (not batched — pub/sub
// needs a dedicated connection).
func (ap *AutoPipeliner) Subscribe(ctx context.Context, channels ...string) *PubSub {
	return ap.pipeliner.Subscribe(ctx, channels...)
}

// PSubscribe opens a pattern pub/sub on the underlying client (not batched).
func (ap *AutoPipeliner) PSubscribe(ctx context.Context, channels ...string) *PubSub {
	return ap.pipeliner.PSubscribe(ctx, channels...)
}

// SSubscribe opens a sharded pub/sub on the underlying client (not batched).
func (ap *AutoPipeliner) SSubscribe(ctx context.Context, channels ...string) *PubSub {
	return ap.pipeliner.SSubscribe(ctx, channels...)
}

// PoolStats returns the underlying client's connection pool statistics.
func (ap *AutoPipeliner) PoolStats() *PoolStats { return ap.pipeliner.PoolStats() }

// AutoPipeline delegates to the underlying client, which returns its cached
// autopipeliner (typically this same instance). Present to satisfy the
// UniversalClient surface.
func (ap *AutoPipeliner) AutoPipeline() (*AutoPipeliner, error) {
	return ap.pipeliner.AutoPipeline()
}

// AutoPipelineWithOptions delegates to the underlying client.
func (ap *AutoPipeliner) AutoPipelineWithOptions(config *AutoPipelineOptions) (*AutoPipeliner, error) {
	return ap.pipeliner.AutoPipelineWithOptions(config)
}

// AsyncAutoPipeline delegates to the underlying client. Present to satisfy the
// UniversalClient surface.
func (ap *AutoPipeliner) AsyncAutoPipeline() (*AutoPipeliner, error) {
	return ap.pipeliner.AsyncAutoPipeline()
}

// AsyncAutoPipelineWithOptions delegates to the underlying client.
func (ap *AutoPipeliner) AsyncAutoPipelineWithOptions(config *AutoPipelineOptions) (*AutoPipeliner, error) {
	return ap.pipeliner.AsyncAutoPipelineWithOptions(config)
}

// AutoFuture is the handle returned by Submit. Call Wait (or Result on the
// command after Wait) once the result is needed; it blocks only until the
// command's batch has executed.
type AutoFuture struct {
	cmd   Cmder
	batch *apBatch
}

// Wait blocks until the submitted command has executed, then returns its error.
// The zero AutoFuture (no submitted command) returns an error rather than
// panicking.
func (f AutoFuture) Wait() error {
	if f.batch == nil {
		if f.cmd != nil {
			return f.cmd.Err()
		}
		return errZeroAutoFuture
	}
	select {
	case <-f.batch.done:
	default:
		// Same self-deadlock guard as baseCmd.await(): a hook on
		// the batch's own executor goroutine waiting a future pre-next()
		// would block a channel only its goroutine can close. Give it the
		// not-yet-executed view instead.
		if f.batch.isExecutorGoroutine() {
			return f.cmd.rawErr()
		}
		<-f.batch.done
	}
	return f.cmd.Err()
}

// WaitContext is like Wait but stops waiting when ctx is done. The command
// still executes and its result remains readable once its batch completes —
// ctx abandons only this wait, it does not cancel the command (per-command
// contexts are not honored after enqueue; see the AutoPipeliner doc).
//
// After a ctx error the result may simply not be there YET: the batch is
// still in flight and may populate the command at any moment, so do not read
// Cmd()'s value or error directly — that races the executing batch. Call Wait
// (or WaitContext with a fresh context) again; once it returns a non-context
// error, the command's result is complete and safe to read.
func (f AutoFuture) WaitContext(ctx context.Context) error {
	if f.batch == nil {
		if f.cmd != nil {
			return f.cmd.Err()
		}
		return errZeroAutoFuture
	}
	select {
	case <-f.batch.done:
		return f.cmd.Err()
	default:
		if f.batch.isExecutorGoroutine() {
			return f.cmd.rawErr() // see Wait: dispatch-goroutine self-deadlock guard
		}
	}
	select {
	case <-f.batch.done:
		return f.cmd.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Cmd returns the underlying command (call Wait first before reading results).
func (f AutoFuture) Cmd() Cmder { return f.cmd }

// outsidePipelineCommands lists commands that must never ride a SHARED
// pipeline connection. SHUTDOWN terminates the server before replying (its
// batchmates would all fail with EOF and the batch would retry against a
// dead server); MONITOR rebinds the connection into a monitor stream,
// desyncing every reply behind it; the rest change per-connection state
// (database, auth, protocol, transaction, subscription mode) that would
// leak to every unrelated caller sharing the pipeline conn afterwards. The
// typed surface cannot produce most of the stateful ones (they live on
// statefulCmdable) — but ReadOnly/ReadWrite ARE on cmdable, and raw
// Submit/Do accept any Cmder. Diverted commands execute directly on their
// own pooled connection — the same semantics (including the same footguns)
// as plain Client.Do.
var outsidePipelineCommands = map[string]struct{}{
	"shutdown": {}, "monitor": {},
	"select": {}, "auth": {}, "hello": {}, "reset": {}, "quit": {},
	"multi": {}, "exec": {}, "discard": {}, "watch": {}, "unwatch": {},
	"subscribe": {}, "unsubscribe": {}, "psubscribe": {}, "punsubscribe": {},
	"ssubscribe": {}, "sunsubscribe": {},
	"client": {},
	// Connection-scoped cluster state: queued onto a shared pipeline conn
	// they would leak replica-reads (or a pending redirect) to every later
	// batch on that conn.
	"readonly": {}, "readwrite": {}, "asking": {},
}

func runsOutsidePipeline(name string) bool {
	_, ok := outsidePipelineCommands[name]
	return ok
}

// blockingCommands are commands that park on the server until data arrives or
// their own timeout expires. The TYPED helpers set a per-command read timeout
// (see cmdable.BLPop), which submit already diverts on; a RAW Cmder built by
// hand — NewCmd(ctx, "blpop", key, 0) via Submit/Process/Do — carries no such
// marker, so without this set it would be queued onto a shared pipeline
// connection and hold the whole batch for the block duration.
// Derived from the typed helpers rather than guessed: every cmdable method that
// calls cmd.setReadTimeout parks the connection, so
//
//	grep -rn 'setReadTimeout' --include='*.go' . | grep -v _test
//
// enumerates exactly the wire names that belong here (the arg-driven ones are
// handled in isBlockingCmd instead). Re-run that grep when adding a blocking
// command.
var blockingCommands = map[string]struct{}{
	"blpop": {}, "brpop": {}, "brpoplpush": {},
	"blmove": {}, "blmovem": {}, "blmpop": {},
	"bzpopmin": {}, "bzpopmax": {}, "bzmpop": {}, "bzmove": {},
	"wait": {}, "waitaof": {},
	// MIGRATE blocks the source instance for up to its timeout.
	"migrate": {},
}

// isHImportCmd reports whether cmd is an HIMPORT command
// (PREPARE/SET/DISCARD/DISCARDALL): a managed one — the himportCmder marker, the
// same predicate himportInjectedCmds uses to spot HIMPORT in a batch — OR a raw
// one built with NewCmd/NewStatusCmd(ctx, "himport", ...), matched by name. The
// raw form carries no marker, but it rides the same connection-session state (a
// PREPARE registered on the physical connection) that the full-duplex writer
// never injects, so after a session recycle, handoff or reconnect a raw HIMPORT
// SET would land on a connection whose PREPARE never ran and fail with "no such
// fieldset" (codex on #4002). Divert it off the shared pipe like the managed
// form: Process runs it on a pooled connection, as a plain client would. Used
// only on the full-duplex path (see submit).
func isHImportCmd(cmd Cmder) bool {
	if _, ok := cmd.(himportCmder); ok {
		return true
	}
	return cmd.Name() == "himport"
}

// isBlockingCmd reports whether cmd parks the connection. XREAD/XREADGROUP are
// decided by ARGUMENTS, not by name: only the BLOCK form blocks, and
// blanket-diverting the (far more common) non-blocking form would drop it out
// of batching for nothing.
func isBlockingCmd(cmd Cmder) bool {
	name := cmd.Name()
	if _, ok := blockingCommands[name]; ok {
		return true
	}
	// Arg-driven: these block only in their BLOCK form, and blanket-diverting
	// the far more common non-blocking form would drop it out of batching for
	// nothing. TS.READ takes BLOCK the same way (see TSReadWithArgs).
	args := cmd.Args()
	switch name {
	case "xread":
		return blockOptionBeforeStreams(args, 1)
	case "xreadgroup":
		// args[1:4] are the mandatory GROUP keyword plus the group and
		// consumer names. Those names are arbitrary values — a consumer
		// literally named "streams" must not be mistaken for the STREAMS
		// terminator (which would hide a real, later BLOCK and let the
		// command ride the shared pipe — cursor bugbot on #4002) — so skip
		// them positionally rather than matching on value.
		return blockOptionBeforeStreams(args, 4)
	case "ts.read":
		// TS.READ has no STREAMS terminator, but it DOES have two fixed
		// positional args before the option section: args[1] is the key and
		// args[2] is the timestamp (see TSReadWithArgs), and either can be
		// arbitrary user data (e.g. a key literally named "block"). Scanning
		// from args[0] would mistake that key for the BLOCK option and divert
		// a non-blocking TS.READ off the ordered pipe (codex on #4002).
		if len(args) < 3 {
			return false
		}
		for _, arg := range args[3:] {
			if internal.ToLower(blockingArgString(arg)) == "block" {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// blockOptionBeforeStreams scans the option section of XREAD/XREADGROUP
// (COUNT/MAXCOUNT/MAXSIZE/BLOCK/NOACK/CLAIM, in any combination) for the
// BLOCK keyword, stopping at the STREAMS keyword that always terminates the
// option section. start must already be past any positional arguments
// (XREADGROUP's GROUP clause) that cannot be told apart from a keyword by
// value alone. Match the token the way the encoder does: a raw Cmder may
// carry RESP tokens as []byte or *string (see baseCmd.stringArg), and a type
// switch on string alone would let NewCmd(ctx, "xread", []byte("BLOCK"), 0,
// ...) be batched onto a shared connection.
func blockOptionBeforeStreams(args []interface{}, start int) bool {
	if start > len(args) {
		return false
	}
	for _, arg := range args[start:] {
		switch internal.ToLower(blockingArgString(arg)) {
		case "streams":
			return false
		case "block":
			return true
		}
	}
	return false
}

// blockingArgString renders a command argument as the string the encoder will
// write for the token comparisons above. Only the forms that can carry a RESP
// keyword are handled; anything else cannot be the BLOCK token.
func blockingArgString(arg interface{}) string {
	switch v := arg.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	case *string:
		if v == nil {
			return ""
		}
		return *v
	default:
		return ""
	}
}

// resetAutoPipelineCommand releases request state before completion is published.
// It runs once at every final completion, so it also settles the command's
// write-barrier ticket.
func resetAutoPipelineCommand(cmd Cmder) {
	cancelCSCMiss(cmd)
	settleCSCTicket(cmd)
	cmd.setClusterRoutingDecision(nil)
	resetCSCCommand(cmd)
}

// resetAutoPipelineUnsent is resetAutoPipelineCommand for a command rejected
// before it was sent: its ticket is released without the D4 hold.
func resetAutoPipelineUnsent(cmd Cmder) {
	releaseUnsentCSCTicket(cmd)
	resetAutoPipelineCommand(cmd)
}

// submit queues a command without blocking and returns its completion future.
func (ap *AutoPipeliner) submit(ctx context.Context, cmd Cmder) AutoFuture {
	return ap.submitToken(ctx, cmd, fdOutcomeToken{})
}

// submitToken is submit with an owner admission token. Only an owner that
// accounts full-duplex outcomes (the MultiDB router) supplies one; every other
// caller uses submit and passes the zero token.
func (ap *AutoPipeliner) submitToken(ctx context.Context, cmd Cmder, token fdOutcomeToken) AutoFuture {
	if ap.captureCacheIntent {
		cscBegin(ctx, cmd)
	}
	// Sequential command reuse must capture a fresh admission decision and slot:
	// the FD slot table trusts a cached slot as this admission's.
	cmd.setClusterRoutingDecision(nil)
	cmd.resetCachedSlot()
	// finish marks the command ready on the deferred face so its result
	// accessors (Val/Result/Err) self-gate through await() — whether the
	// caller goes through the typed surface or raw Submit. Reading a
	// Submit()-ed command before Wait() was previously a silent data race
	// with the reader. The blocking face deliberately never
	// carries a batch: its callers only regain control after execution, and
	// the dispGid deadlock guard relies on that.
	finish := func(f AutoFuture) AutoFuture {
		if !ap.blocking {
			cmd.setReady(f.batch)
		}
		return f
	}
	// A context that is already done fails the command before it is queued,
	// registered or sent, as Client.Process does.
	if err := ctx.Err(); err != nil {
		cmd.SetErr(err)
		resetAutoPipelineCommand(cmd)
		return finish(AutoFuture{cmd: cmd, batch: completedBatch})
	}
	// Validate routing even for commands that independently require diversion.
	// A blocking command must not bypass the cluster's fan-out ordering check.
	diverted := false
	if ap.routeCommand != nil {
		var err error
		diverted, err = ap.routeCommand(ctx, cmd)
		if err != nil {
			cmd.SetErr(err)
			resetAutoPipelineCommand(cmd)
			return finish(AutoFuture{cmd: cmd, batch: completedBatch})
		}
	}
	// Full-duplex cache read path (built-in cache): a read that rides the pipe
	// is served at submit on a hit or reserved on a miss. A cluster does this
	// on the node's pipe (clusterFDRouter.submitChild). A read that diverts
	// anyway keeps the mark-only handling below.
	pipeRead := (ap.cscReadPath() || ap.clusterFD != nil && ap.captureCacheIntent) &&
		!diverted && cmd.readTimeout() == nil &&
		!runsOutsidePipeline(cmd.Name()) && !isBlockingCmd(cmd) && !isHImportCmd(cmd)
	if pipeRead {
		if ap.clusterFD == nil {
			if v, raw := ap.cscAdmit(ctx, cmd); v == apCSCHit {
				return ap.cscServeHit(ctx, cmd, raw)
			}
		}
	} else if cmd.cacheState().mark() != cacheUnmarked {
		cacheDivert := ap.cscAdmitMarked(cmd)
		diverted = diverted || cacheDivert
	}
	diverted = diverted || cmd.readTimeout() != nil || runsOutsidePipeline(cmd.Name()) || isBlockingCmd(cmd) ||
		// HIMPORT — managed or raw (see isHImportCmd) — rides connection-session
		// state (the registered PREPARE) that the full-duplex writer never injects,
		// so an HIMPORT SET on the FD pipe can fail "no such fieldset". Divert it to
		// the normal Process path, which injects the PREPARE for the managed form
		// (and updates the registry) and runs a raw form on a pooled connection as a
		// plain client would.
		isHImportCmd(cmd)
	// Register an own write before it is queued or diverted. Every path below
	// that returns completedBatch rejected the command before sending it.
	ap.cscRegisterWrite(cmd)
	if diverted {
		// Blocking commands (and the conn-hostile ones above) are executed
		// directly, outside the pipeline — via runOutsidePipeline, which
		// keeps each face's call shape: the blocking face runs the command
		// synchronously, the deferred face runs it on its own goroutine so
		// this call returns immediately and the result accessors block (a
		// BLPOP submitted on the async face must not stall the submitter,
		// exactly like Do). They still must respect a closed AutoPipeliner,
		// as the engine does.
		if ap.isClosed() {
			cmd.SetErr(ErrClosed)
			resetAutoPipelineUnsent(cmd)
			return finish(AutoFuture{cmd: cmd, batch: completedBatch})
		}
		// runOutsidePipeline sets the command ready itself on the deferred
		// face; the returned batch completes when the command has executed.
		return AutoFuture{cmd: cmd, batch: ap.runOutsidePipeline(ctx, cmd)}
	}
	if ap.mdbFD != nil {
		// MultiDB full-duplex: route to the active member's FD child (or divert
		// to MultiDB's normal path); the router honors the face contract.
		f := ap.mdbFD.submit(ctx, cmd)
		if f.batch == completedBatch {
			resetAutoPipelineCommand(cmd)
		}
		return f
	}
	if ap.clusterFD != nil {
		// Cluster full-duplex: route to the per-node FD child that owns this
		// command's slot. The child is a standalone FD autopipeliner sharing this
		// face's blocking flag, so its submit honors the same setReady/blocking
		// contract — return its AutoFuture directly.
		f := ap.clusterFD.submitToken(ctx, cmd, token)
		if f.batch == completedBatch {
			resetAutoPipelineCommand(cmd)
		}
		return f
	}
	// Stream on the held connection. ctx is threaded so a per-command
	// process-hook host can parent its span correctly.
	b := ap.fdFor(cmd).submitToken(ctx, cmd, token)
	if b == completedBatch {
		resetAutoPipelineUnsent(cmd)
	}
	return finish(AutoFuture{cmd: cmd, batch: b})
}

// ErrSubmitBlockingFace rejects Submit on the blocking face. Submit does not
// wait, but on the blocking face every caller waits for its command. Use the
// deferred face (AsyncAutoPipeline) to submit without waiting.
//
// EXPERIMENTAL: this API is subject to change, use with caution.
var ErrSubmitBlockingFace = errors.New(
	"redis: Submit requires the deferred autopipeliner (AsyncAutoPipeline); on the blocking face use the typed methods or Do",
)

// errZeroAutoFuture is returned by Wait/WaitContext on a zero AutoFuture.
var errZeroAutoFuture = errors.New("redis: Wait on a zero AutoFuture")

// errDoNoArgs is returned by Do when called without a command.
var errDoNoArgs = errors.New("redis: AutoPipeliner.Do requires at least one argument")

// ErrAutoPipelineTimeout was set on commands that waited too long for a batch
// permit of the half-duplex engine.
//
// Deprecated: the half-duplex engine was removed, so no command returns it.
var ErrAutoPipelineTimeout = errors.New(
	"redis: autopipeline: no batch permit within the internal backstop (engine overloaded or a batch is wedged)",
)

// ErrAutoPipelineQueueFull is set on a command rejected because the
// autopipeliner already holds AutoPipelineOptions.MaxQueuedCommands accepted
// commands. The command was not sent. The caller may retry it later.
//
// EXPERIMENTAL: this API is subject to change, use with caution.
var ErrAutoPipelineQueueFull = errors.New(
	"redis: autopipeline: queue full (MaxQueuedCommands reached)",
)

// Submit queues a command without blocking and returns an AutoFuture; Wait on
// it when the result is needed. This is the explicit form for working with raw
// Cmders on the deferred (async) face, where the typed methods (Set, Get, ...)
// provide the same deferred behaviour returning the usual *XxxCmd. The
// command's own result accessors (Err/Val/Result) are safe to use instead of
// Wait — they block until the command has executed. Connection-hostile
// command names (SHUTDOWN, MONITOR, SELECT, AUTH, MULTI, SUBSCRIBE, CLIENT,
// ...) never ride a shared pipeline connection: they are diverted to a
// normal pooled connection with plain Client.Do semantics. On a BLOCKING
// autopipeliner Submit is rejected (the future's Wait returns an error): the
// blocking face's ordering relies on every caller waiting for each command
// before issuing the next, which Submit by design does not do.
func (ap *AutoPipeliner) Submit(ctx context.Context, cmd Cmder) AutoFuture {
	if ap.blocking {
		cmd.SetErr(ErrSubmitBlockingFace)
		return AutoFuture{cmd: cmd, batch: completedBatch}
	}
	return ap.submit(ctx, cmd)
}

// processAsync is the cmdable backing the typed command surface: it queues a
// command without blocking the caller and marks it ready so the command's
// result accessors (Val/Result/Err) block until the batch executes. This gives
// the autopipeliner the full typed surface (ap.Set, ap.Get, ...) with the exact
// same call shape as a normal client — only the wait is deferred to the point a
// result is read.
func (ap *AutoPipeliner) processAsync(ctx context.Context, cmd Cmder) error {
	// submit marks the command ready (see the finish closure there): a hook
	// that reads the command before that store lands sees a nil ready — the
	// non-blocking not-yet-executed view — while the caller always sees its
	// own store before any await.
	f := ap.submit(ctx, cmd)
	// Report SUBMIT-time rejections (a closed pipeliner, a cluster routing
	// refusal): those paths set the error on the command and hand back the
	// shared completed batch without queueing anything, so returning nil made
	// Process claim success for a command that will never run — and callers
	// reaching the engine through UniversalClient.Process see only this return
	// value (review finding by codex on #3942). Execution errors are NOT
	// reported here: the deferred face's contract is that this call does not
	// wait, so those stay on the command for its accessors. rawErr keeps the
	// check non-blocking.
	if f.batch == completedBatch {
		return cmd.rawErr()
	}
	return nil
}

// processBlocking is the cmdable backing the blocking face: it queues the
// command and blocks until its batch has executed, so the command call has the
// same synchronous shape as a normal client (the returned *XxxCmd already holds
// its result). The command still shares the pipe with other concurrent callers'
// commands, so throughput is far above a plain client
// even though each caller waits. Per-goroutine ordering holds: a caller cannot issue its next command until this one
// returns, so its commands execute in submit order.
func (ap *AutoPipeliner) processBlocking(ctx context.Context, cmd Cmder) error {
	f := ap.submit(ctx, cmd)
	err := f.Wait()
	// Recycle the pooled completion batch. After Wait the batch is complete and
	// unreferenced: the blocking face never installs it on the command (no
	// setReady), and the reader drops its fdReq — and with it the batch pointer —
	// as it advances past the just-completed command, so processBlocking is the
	// last holder. Gate on pooled (excludes completedBatch and every non-FD /
	// diverted / async path, all of which use newAPBatch) and dispGid==0
	// (insurance: a stamped dispGid would mean an executor-goroutine Wait
	// path that can return without draining done).
	if b := f.batch; b != nil && b.pooled && b.dispGid.Load() == 0 {
		putFDBlockingBatch(b)
	}
	return err
}

// completedBatch is a reusable already-completed batch: returned both for
// commands that already executed directly (blocking commands, Submit-time
// rejections) and for error cases like enqueue-after-Close, so Wait returns
// immediately and the command's own error tells the story.
var completedBatch = func() *apBatch {
	b := newAPBatch()
	b.close()
	return b
}()

// enqueue queues a command and returns the batch whose done channel completes
// when it has executed. On a closed autopipeliner it errors the command and
// returns the already-closed batch.
// isClosed reports whether this pipeliner (or the shared pool set it rides
// on) has been closed. Two atomic loads; no locks.
//
// EVERY closed check that gates accepting new work must go through this, not
// ap.closed directly: a WithTimeout clone's Close sets only the shared flag,
// so a guard reading ap.closed alone would accept commands against pools that
// are already gone and surface pool-closed errors instead of ErrClosed.
// (Close's own CompareAndSwap on ap.closed is the one deliberate direct use:
// it claims the shutdown for this instance.)
func (ap *AutoPipeliner) isClosed() bool {
	return ap.closed.Load() || (ap.sharedClosed != nil && ap.sharedClosed.Load())
}

// admitQueued takes one MaxQueuedCommands slot. It reports false when the
// pipeliner is at its limit; the caller then rejects the command. Always true
// when no limit is set.
func (ap *AutoPipeliner) admitQueued() bool {
	if ap.maxQueued <= 0 {
		return true
	}
	if ap.queued.Add(1) > ap.maxQueued {
		ap.queued.Add(-1)
		return false
	}
	return true
}

// releaseQueued frees n slots taken by admitQueued. Call it before the
// commands' batch closes, so a woken caller can submit again at once.
func (ap *AutoPipeliner) releaseQueued(n int) {
	if ap.maxQueued > 0 {
		ap.queued.Add(-int64(n))
	}
}

// IsBlocking reports which face this autopipeliner is: true for the blocking
// face (Client.AutoPipeline — calls wait for execution), false for the
// deferred face (AsyncAutoPipeline — calls return immediately and result
// accessors block). The two faces reject different usage (Submit is
// blocking-face-rejected), so code handed an *AutoPipeliner can branch on
// this instead of probing with errors.
func (ap *AutoPipeliner) IsBlocking() bool { return ap.blocking }

// Config returns a copy of the effective configuration (defaults filled in).
func (ap *AutoPipeliner) Config() AutoPipelineOptions {
	cfg := *ap.config
	// Strip internal-only fields.
	//
	// clusterReprocess holds a live ClusterClient.process
	// closure set by the cluster FD router. Round-tripping this config into a
	// STANDALONE *Client would carry that closure onto an unrelated client's FD
	// engine (flipping redirectAware on and routing its retries through the wrong
	// ClusterClient). Strip it.
	cfg.clusterReprocess = nil
	// clusterRetryBudget is internal cluster-FD wiring (the ClusterClient's
	// MaxRedirects, used as the child engine's recovery budget); it has no meaning
	// on a config a caller copies into a standalone client, so strip it too.
	cfg.clusterRetryBudget = 0
	// fdReroute holds the owner's closure, like clusterReprocess: strip it.
	cfg.fdReroute = nil
	cfg.fdOutcome = nil
	cfg.fdOwnerRetries = false
	cfg.fdRetryBudget = 0
	cfg.fdOwnerLane = false
	return cfg
}

// IsClosed reports whether the AutoPipeliner has been closed, either by an
// explicit Close or by closing the owning client. A closed AutoPipeliner
// rejects new commands with ErrClosed.
func (ap *AutoPipeliner) IsClosed() bool {
	return ap.isClosed()
}

// Close stops the autopipeliner and completes the commands it accepted. A healthy
// shutdown takes about one round trip. It waits at most ~30s for commands that
// cannot finish, e.g. with read timeouts disabled on a dead peer.
func (ap *AutoPipeliner) Close() error {
	if !ap.closed.CompareAndSwap(false, true) {
		// Another Close already claimed the shutdown. Return immediately and do
		// NOT wait for its drain: a re-entrant Close from an in-flight dispatch
		// (a batch's hook calling Close on its own executor goroutine) runs on a
		// goroutine the winner's drain is itself waiting for, so waiting here
		// would self-wait until the backstop. Callers that must observe the
		// drain complete before acting on "closed" — e.g. a wrapping client's
		// Close, before it tears down shared connection pools — call WaitClosed
		// after Close instead.
		return nil
	}
	// Winner: run the drain, publish its result, and release any WaitClosed
	// waiters exactly once (even if the drain panics).
	defer close(ap.closeDone)

	// Detach this engine's shared-pool close hook, but only AFTER the drain: a
	// pool-sharing wrapper that closes the shared pool concurrently with this Close
	// must still find the hook registered and block on this engine's shutdown flush
	// (via the hook's cancelAndDrain, serialized by drainOnce) before the pools are
	// torn down. Unregistering first would let the pool close race ahead of our
	// flush and tear the pools down mid-write. Detach via defer so a drain panic
	// does not leave the per-engine callback lingering in the shared onClose
	// registry (bounded registrations; no stale cancel on a later sharer close).
	// Only the full Close detaches — the hook's own cancelAndDrain path deliberately
	// leaves ap.closed false, so a later owner Close still reaches here.
	if ap.closeHooks != nil {
		defer ap.closeHooks.unregister(ap.closeHookID)
	}
	return ap.cancelAndDrain()
}

// cancelAndDrain cancels the engine and waits (bounded by the drainAll backstop)
// for its goroutines and shutdown flush — WITHOUT flipping ap.closed or detaching the close hook. The shared-pool close hook uses this: when
// a pool-sharing clone closes the shared pools, this engine's shutdown flush must
// finish BEFORE closeResources tears the pools down, yet ap.closed must stay false
// (the engine is then rejected via the shared-closed flag, and a later owner Close
// still runs the full teardown). Close layers the closed-CAS + hook detach on top.
func (ap *AutoPipeliner) cancelAndDrain() error {
	// Run the cancel+drain body exactly ONCE, even when two closers reach it for the
	// same engine — an explicit AutoPipeliner.Close racing a pool-sharing wrapper's
	// shared-pool close hook (the hook path deliberately leaves ap.closed false, so
	// the closed-CAS does not serialize the two). Once.Do blocks the loser until the
	// winner's drain has published closeErr, so both return the SAME error and
	// WaitClosed reads it race-free.
	ap.drainOnce.Do(func() { ap.closeErr = ap.drainBody() })
	return ap.closeErr
}

// drainBody is cancelAndDrain's actual cancel+drain work, invoked exactly once via
// drainOnce. Split out only so the once wrapper stays trivial.
func (ap *AutoPipeliner) drainBody() error {
	ap.drainRuns.Add(1)

	// Cancel the context to stop the engine goroutines
	ap.cancel()

	// Cluster full-duplex: close the per-node FD children before clusterNodes
	// closes the node clients, so each child flushes
	// its accepted commands on the still-open node connection. Idempotent if a
	// child was already reaped by its node client's close hook.
	var clusterFDErr error
	if ap.clusterFD != nil {
		// Capture the child-drain error: a stalled/failed per-node child means
		// accepted commands were not flushed, which the caller must be able to
		// detect. Joined into closeErr below.
		clusterFDErr = ap.clusterFD.close()
	}
	if ap.mdbFD != nil {
		// Same for the per-member children: flush them while the members are
		// still open (MultiDBClient.Close waits for this drain first).
		clusterFDErr = errors.Join(clusterFDErr, ap.mdbFD.close())
	}

	// Pass through the divert gate once: by the time this runs the engine is
	// already rejecting new work (Close set ap.closed before calling here; the
	// shared-pool hook path has sharedClosed set before onClose runs), so any
	// diverted registration either completed before this (the counter already sees
	// it) or observes closed/shared-closed and rejects. Without this handshake the
	// wait below could read a zero counter while a diverted command was between its
	// closed check and its Add.
	ap.divertMu.Lock()
	ap.divertMu.Unlock() //nolint:staticcheck // handshake, not a critical section

	// Drain everything that remains, BOUNDED AS ONE UNIT: the engines' exit
	// (their shutdown flush included) and the diverted dispatches.
	//
	// Neither can be cancelled: commands taken from a queue (or accepted for
	// diverted execution) were already ACCEPTED, and Close's contract is to
	// flush them, so ap.cancel() deliberately does not reach an in-flight
	// dispatch. With ReadTimeout disabled — a supported configuration — a
	// stalled read against a dead peer, or a diverted BLPOP with a zero
	// timeout, has nothing to end it. On expiry, report what is still outstanding
	// instead of blocking the caller: the engine is already closed to new work,
	// and the leaked goroutines end when the server or the OS breaks the
	// connection. See autoPipelineCloseBackstop for why the bound is generous.
	ap.closeErr = errors.Join(ap.drainAll(autoPipelineCloseBackstop), clusterFDErr)
	return ap.closeErr
}

// WaitClosed blocks until the Close that claimed the shutdown has finished its
// drain, then returns that drain's result. Close itself returns immediately for
// any caller that loses the shutdown CAS (so a re-entrant Close from an
// in-flight dispatch cannot self-wait); a caller that must not act on "closed"
// until accepted commands have been flushed calls Close and then WaitClosed.
// The canonical use is a wrapping client whose own Close tears down shared
// connection pools: Close, WaitClosed, then close the pools — so the pools are
// never torn down under the winning Close's in-flight drain. Call after Close;
// with no Close in progress it blocks until one happens.
func (ap *AutoPipeliner) WaitClosed() error {
	<-ap.closeDone
	return ap.closeErr
}

// drained reports whether the Close that claimed this autopipeliner's shutdown
// has already finished its drain, without blocking. A wrapping client that
// keeps closed instances around so it can wait for their drains uses this to
// drop the ones that are already finished.
func (ap *AutoPipeliner) drained() bool {
	select {
	case <-ap.closeDone:
		return true
	default:
		return false
	}
}

// drainAll waits for the engines and the diverted commands under a single
// bound and returns an error naming what was still outstanding when it
// expired. Split out of Close so the bound is testable without a real stalled
// connection.
func (ap *AutoPipeliner) drainAll(timeout time.Duration) error {
	engines := make(chan struct{})
	go func() { defer close(engines); ap.wg.Wait() }()
	diverted := make(chan struct{})
	go func() { defer close(diverted); ap.divertWg.Wait() }()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for engines != nil || diverted != nil {
		select {
		case <-engines:
			engines = nil // a closed channel is always ready; stop selecting it
		case <-diverted:
			diverted = nil
		case <-timer.C:
			var outstanding []string
			if engines != nil {
				outstanding = append(outstanding, "the engine drain")
			}
			if diverted != nil {
				outstanding = append(outstanding, "diverted (blocking) commands")
			}
			return fmt.Errorf(
				"redis: autopipeline: Close timed out after %s with %s still in flight; "+
					"they hold pooled connections until the server or the OS ends them "+
					"(most often a blocking command with no timeout, or ReadTimeout disabled)",
				timeout, strings.Join(outstanding, " and "),
			)
		}
	}
	return nil
}

// recoverDispatchPanic converts a panic on a diverted command's goroutine (a hook or
// command-encoder panic inside Process/Exec) into per-command errors instead
// of crashing the process. On a plain client the same panic unwinds into the
// CALLER, who can recover; these goroutines have no caller,
// so an unrecovered panic here would kill the whole program on behalf of one
// bad command. Deferred LAST so it runs FIRST on
// unwind (LIFO) — the errors are stamped before the deferred batch closes
// wake the waiters. setCmdsErr fills only commands without an error, so
// exec-recorded outcomes for commands that finished are preserved.
func recoverDispatchPanic(cmds ...[]Cmder) {
	r := recover()
	if r == nil {
		return
	}
	err := fmt.Errorf("redis: autopipeline: panic during dispatch: %v", r)
	for _, batch := range cmds {
		setCmdsErr(batch, err)
	}
	internal.Logger.Printf(context.Background(), "autopipeline: recovered dispatch panic: %v\n%s", r, debug.Stack())
}

// cmdApproxBytes estimates a command's wire payload for MaxBatchBytes
// accounting: string/[]byte argument lengths plus a small fixed overhead per
// argument (type marker, length line, CRLFs). Exactness doesn't matter — the
// cap bounds burst size, it is not a protocol calculation.
func cmdApproxBytes(cmd Cmder) int64 {
	const perArgOverhead = 16
	// unknownArgBytes stands in for an arg whose encoded size cannot be
	// determined here (a BinaryMarshaler that errored). Deliberately large so
	// such an arg isolates into its own chunk rather than silently
	// undercounting and letting several of them coalesce past MaxBatchBytes —
	// the same command would fail at write time anyway, so over-counting it
	// here is free (codex on #4002).
	const unknownArgBytes = 1 << 20
	n := int64(0)
	for _, a := range cmd.Args() {
		switch v := a.(type) {
		case string:
			n += int64(len(v))
		case []byte:
			n += int64(len(v))
		case *string:
			// proto.Writer dereferences and writes *v (empty string for nil),
			// same as the string case above — see Writer.WriteArg.
			if v != nil {
				n += int64(len(*v))
			}
		case encoding.BinaryMarshaler:
			// proto.Writer's default arm marshals any other type through this
			// interface (int/float/bool/time.Time/etc. all have their own,
			// small, fixed-size case above and never reach here). A large
			// custom Cmder argument marshaled through it must be sized by its
			// actual encoded length, not the untyped 8-byte fallback below —
			// that fallback previously let several large marshaled args
			// coalesce past MaxBatchBytes and reopen the large-payload
			// write/reply deadlock the cap exists to bound.
			if b, err := v.MarshalBinary(); err == nil {
				n += int64(len(b))
			} else {
				n += unknownArgBytes
			}
		default:
			n += 8
		}
		n += perArgOverhead
	}
	return n
}

// Len returns the current number of queued commands across all pipes.
func (ap *AutoPipeliner) Len() int {
	total := 0
	for _, e := range ap.fds {
		total += e.q.depth()
	}
	// Cluster full-duplex accepts commands onto per-node FD children.
	if ap.clusterFD != nil {
		total += ap.clusterFD.len()
	}
	if ap.mdbFD != nil {
		total += ap.mdbFD.len()
	}
	return total
}

// Pipeline returns a new pipeline that uses the underlying pipeliner.
// This allows you to create a traditional pipeline from an autopipeliner.
//
// On a FULL-DUPLEX autopipeliner the pipeline runs on the HELD connection
// rather than taking one of its own: see fdPipelineExec. Without that, a
// pipeline built from an autopipeliner would quietly leave the pipe, take a
// pooled connection per Exec, and lose the coalescing that is the whole point
// of the engine — measured at 150 active sockets and less than a third of the
// throughput of the same commands submitted through the engine.
func (ap *AutoPipeliner) Pipeline() Pipeliner {
	if ap.fd != nil {
		pipe := Pipeline{exec: ap.cscWrapExec(ap.fdPipelineHooked)}
		pipe.init()
		return &pipe
	}
	return ap.cscWrapPipeline(ap.pipeliner.Pipeline())
}

// cscWrapPipeline wraps pipe's exec with write-barrier registration when the
// autopipeliner registers writes.
func (ap *AutoPipeliner) cscWrapPipeline(pipe Pipeliner) Pipeliner {
	if ap.cscWrites == nil && ap.cscOwn == nil {
		return pipe
	}
	if p, ok := pipe.(*Pipeline); ok {
		p.exec = ap.cscWrapExec(p.exec)
	}
	return pipe
}

// fdPipelineExec runs a whole pipeline through the full-duplex engine as one
// contiguous batch, and falls back to a pooled pipeline when the batch cannot
// ride the held connection.
//
// Contiguity is what makes this safe: FDPipelined admits the batch all-or-
// nothing, so the commands occupy consecutive in-flight slots and their replies
// come back in submit order. A pipeline's internal ordering therefore holds
// exactly as it does on a dedicated connection.
//
// The fallback covers the cases the engine must divert — a blocking command, a
// command with its own read timeout, anything the divert predicate claims, or a
// batch larger than the whole submit queue. Those go to the ordinary pipeline
// path, which is where they would have gone before this existed.
//
// fdPipelineExec is the TERMINAL of the client's ProcessPipelineHook chain
// (see fdPipelineHooked), the place processPipeline takes in an ordinary
// pipeline. So hooks wrap the whole execution, fallback and retry included,
// exactly once, and the pooled paths below call the hookless processPipeline.
//
// On the FD path it records what an ordinary pipeline records: one pipeline
// duration and, on failure, one pipeline-level error, instead of the reader's
// per-command metrics.
//
// A Limiter is asked per WRITE CHUNK on the FD path, not once per batch: a
// chunk can mix this batch with other callers' commands, so a batch longer
// than MaxBatchSize (or MaxBatchBytes) can be partly admitted. An ordinary
// pipeline makes one decision per attempt.
//
// Also:
//
//   - A retryable reply (LOADING and the like) on the FIRST command: an
//     ordinary pipeline retries the whole batch, in order. FDPipelined settles
//     retryable replies inline, so the batch is re-run the ordinary way, unless
//     it holds a NoRetry command, which an ordinary pipeline does not retry
//     either. A retryable reply on a later command is returned, as an ordinary
//     pipeline does.
//
// fdPipelineHooked is Pipeline().Exec on a full-duplex autopipeliner: the
// client's pipeline hooks around fdPipelineExec.
//
// ContextTimeoutEnabled keeps the pooled path: an ordinary pipeline bounds its
// socket I/O by the caller's ctx, and the FD wait cannot abandon an admitted
// batch on a shared connection.
func (ap *AutoPipeliner) fdPipelineHooked(ctx context.Context, cmds []Cmder) error {
	c := ap.fd.client
	if c.opt.ContextTimeoutEnabled {
		return ap.pipeliner.processPipelineHook(ctx, cmds)
	}
	return c.wrapPipelineHooks(ap.fdPipelineExec)(ctx, cmds)
}

func (ap *AutoPipeliner) fdPipelineExec(ctx context.Context, cmds []Cmder) error {
	opt := ap.fd.client.opt
	var start time.Time
	if otel.Enabled(ap.fd.client.recorder()) {
		start = time.Now()
	}
	res, err := ap.fdPipelined(ctx, cmds)
	used, cn := res.attempts, res.cn
	// An ordinary pipeline allows MaxRetries+1 executions. The FD engine may
	// already have issued the batch more than once (a connection-error replay),
	// so the re-run gets what is left.
	remaining := opt.MaxRetries - used
	ineligible, retry := false, false
	switch {
	case errors.Is(err, ErrFDPipelineDiverts),
		errors.Is(err, ErrFDPipelineUnavailable),
		errors.Is(err, ErrFDPipelineTooLarge),
		errors.Is(err, ErrFDPipelineSpansEngines):
		// Not a command failure: the batch is simply not eligible.
		ineligible = true
	case len(cmds) > 0 && remaining >= 0 && !cmdsContainNoRetry(cmds):
		// Only a batch the engine issued exactly once. After a connection-error
		// replay, the replay already was this batch's retry: it re-ran the unread
		// tail, which an ordinary pipeline re-runs as its one whole-batch retry
		// after the same network error. A whole-batch re-run on top would run
		// that tail a third time (a mutation beyond what an ordinary pipeline
		// does), so the first command's stale retryable reply is returned instead.
		// The Close-time flush stamps fdAttempts the same way, so a flushed batch
		// is not re-run either.
		//
		// A transport or protocol failure anywhere in the batch rules the
		// re-run out too. The engine did not replay that command, since it may
		// already have run, and an ordinary pipeline returns that read error
		// instead of retrying.
		if e := cmds[0].rawErr(); used == 1 && isRedisError(e) && shouldRetry(e, false) &&
			fdPipelineTransportErr(cmds) == nil {
			retry = true
		}
	}
	if !ineligible && !retry {
		// Run on the FD path, or refused before admission. A batch the
		// Close-time flush ran in full was measured by that pooled pipeline.
		if res.measured() {
			ap.fdPipelineMetrics(ctx, start, cmds, max(used, 1), cn)
		}
		return err
	}
	// Clear the per-command errors FDPipelined may have stamped, then run the
	// batch the ordinary way so the caller sees one authoritative outcome.
	for _, cmd := range cmds {
		cmd.SetErr(nil)
	}
	// Hookless processPipeline: this is already the terminal of the hook
	// chain. The pooled run records its own pipeline metric.
	if ineligible {
		return ap.fd.client.processPipeline(ctx, cmds)
	}
	// The re-run runs remaining+1 times at most, so FD attempts plus re-runs
	// never exceed MaxRetries+1, after the backoff an ordinary pipeline sleeps
	// before its next retry. Inside the hook chain, like generalProcessPipeline's
	// own retries. It continues this operation's measurement (start and the FD
	// attempts), so one pipeline metric covers the whole operation.
	c := ap.fd.client
	if serr := internal.Sleep(ctx, c.retryBackoff(used)); serr != nil {
		setCmdsErr(cmds, serr)
		ap.fdPipelineMetrics(ctx, start, cmds, used, cn)
		return serr
	}
	return c.processPipelineRetriesAfter(ctx, cmds, remaining, start, used)
}

// Pipelined executes a function in a pipeline context.
// This is a convenience method that creates a pipeline, executes the function,
// and returns the results.
//
// Uses Pipeline, so on a full-duplex autopipeliner this also runs on the held
// connection rather than taking one of its own.
func (ap *AutoPipeliner) Pipelined(ctx context.Context, fn func(Pipeliner) error) ([]Cmder, error) {
	return ap.Pipeline().Pipelined(ctx, fn)
}

// TxPipelined executes a function in a transaction pipeline context.
// This is a convenience method that creates a transaction pipeline, executes the function,
// and returns the results. It delegates to the underlying client's TxPipeline.
func (ap *AutoPipeliner) TxPipelined(ctx context.Context, fn func(Pipeliner) error) ([]Cmder, error) {
	return ap.TxPipeline().Pipelined(ctx, fn)
}

// TxPipeline returns a new transaction pipeline that uses the underlying pipeliner.
// This allows you to create a traditional transaction pipeline from an autopipeliner.
// It delegates to the underlying client's TxPipeline.
func (ap *AutoPipeliner) TxPipeline() Pipeliner {
	return ap.cscWrapPipeline(ap.pipeliner.TxPipeline())
}

// validate AutoPipeliner implements Cmdable
var _ Cmdable = (*AutoPipeliner)(nil)
