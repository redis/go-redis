# Client-side retry budget

> **Status: Proposed design** (implementation in #4467).

Design for an optional, client-side retry budget (`RetryBudgetConfig`) that
caps the fraction of requests go-redis may retry under overload, preventing
retry storms while preserving fast retries for isolated tail errors.

## Motivation

1. **Even a single retry can trigger overload.** With `MaxRetries: 1`,
   retrying every failing request doubles traffic (2x QPS plus reconnect
   overhead on socket timeouts). For a Redis instance already running at
   moderate-to-high utilization, a brief hiccup can push load past saturation
   and lock the system into a metastable retry storm.
2. **Time-based backoff does not fit tight-latency workloads.** For online
   transaction services with ~30 ms end-to-end timeouts, exponential backoff
   (`MinRetryBackoff` / `MaxRetryBackoff`) consumes the timeout budget before
   a retry can even execute.
3. **Disabling retries is not an option.** Setting `MaxRetries: -1` protects
   against overload but exposes callers to avoidable tail errors caused by
   transient network jitters or brief single-node blips.
4. **First principles: an SDK that provides retries should provide the
   matching guardrail.** Because go-redis enables retries by default, a
   client-level brake against retry amplification belongs in the SDK itself.
   Implementing it inside the SDK is also architecturally necessary: only the
   SDK can accurately distinguish **internal protocol retries** (such as
   Cluster `MOVED`/`ASK` redirects or pre-write dead-connection replays) from
   **overload/failure retries**.

## Goals

1. **Zero overhead when disabled**: leaving `RetryBudget` unset adds no
   allocations and no atomic operations.
2. **No regression on the happy path**: successful steady-state requests incur
   no lock contention or cache-line bouncing.
3. **Bounded overhead on retry paths**: throttling decisions remain fast and
   predictable under high-concurrency failure bursts.

## Public API

A single optional configuration struct is exposed on `Options`,
`ClusterOptions`, `RingOptions`, `FailoverOptions`, and `UniversalOptions`:

```go
type RetryBudgetConfig struct {
	// Ratio is the maximum fraction of successful requests that may be retried,
	// e.g. 0.001 allows at most 1 retry per 1,000 successful requests (0.1%).
	Ratio float64

	// MaxTokens is the token bucket capacity, bounding the burst of
	// consecutive retries before steady-state ratio throttling takes effect.
	MaxTokens int
}
```

Usage:

```go
rdb := redis.NewClient(&redis.Options{
	Addr:            "localhost:6379",
	MaxRetries:      1,
	MinRetryBackoff: -1,
	RetryBudget: &redis.RetryBudgetConfig{
		Ratio:     0.001, // at most 0.1% of requests may retry
		MaxTokens: 10,    // burst allowance
	},
})
```

## Core design

### Token bucket and ownership

Each client owns one token bucket shared across its derived handles
(`WithTimeout`, `Conn`, `EphemeralConn`, `Watch`/`Tx`, and all node clients of
a `ClusterClient` or shards of a `Ring`):

- **Replenishment**: each successful command deposits `Ratio` tokens up to
  `MaxTokens`. Cache misses (`redis.Nil`) represent healthy server round-trips
  and count as successes. When the bucket is already full (the normal healthy
  state), replenishment exits via a read-only check without mutating shared
  state.
- **Consumption**: before issuing a non-exempt retry, the client attempts to
  withdraw 1 token (or `N` tokens for a batch). If insufficient tokens remain,
  the retry is suppressed and the original error is returned immediately
  without losing connection-health signals (e.g., bad connections are still
  removed from the pool).
- **No wasted tokens**: tokens are only withdrawn when another attempt will
  actually execute — never on the final attempt where the retry loop is
  already exiting.

### Exempt internal protocol retries

The retry budget only throttles **failure/overload retries** (such as socket
timeouts, `EOF`, `LOADING`, `TRYAGAIN`, `MaxClients`, or `pool.ErrPoolTimeout`).
Internal protocol and pre-send recoveries are always exempt so topology
changes and connection hygiene remain unaffected even when the bucket is empty:

- **Cluster redirects**: `MOVED` and `ASK` redirections (single command,
  pipeline, `TxPipeline`, and `Watch`).
- **Topology / failover recovery**: `READONLY` and `pool.ErrClosed` reloads
  across Cluster and Full-Duplex paths.
- **Pre-write / unsent work**: connections retired before a command reached
  the wire (pre-command push-drain / idle-closed connection replays),
  never-sent commands in a Full-Duplex `carry` tail, and CSC coalesced misses
  shed before reaching a session.
- **Session state recovery**: `HIMPORT` lazy re-prepare on a reset connection.

### Pipeline accounting

Pipelines (standalone, Cluster, `TxPipeline`, Ring, and Full-Duplex) use
**per-command symmetric accounting** so batching cannot bypass the configured
ratio:

- **Replenishment** credits each individual command in the batch that
  completed with `nil` or `redis.Nil` (excluding transaction `MULTI`/`EXEC`
  wrappers), rather than crediting a whole batch as 1 or dropping credit when
  the first reply is `redis.Nil`.
- **Charging** withdraws `N` tokens equal to the number of non-exempt commands
  being replayed (excluding commands already routed via `MOVED`/`ASK`).
- **Atomic batch reservation**: for batches or Full-Duplex pipeline groups
  that fail together as a unit, tokens are reserved atomically for the whole
  group — if a group cannot be fully funded, no tokens are deducted so
  unrelated requests are not starved.
- **Batches larger than `MaxTokens`**: if a batch has more non-exempt commands
  than `MaxTokens` (`N > MaxTokens`), the reservation is always denied and
  that batch is never retried. This is deliberate: retrying an oversized batch
  would violate the configured burst ceiling and risk overwhelming Redis.
  Callers that want large pipelines to remain retryable should set `MaxTokens`
  at least as large as the largest batch they expect to retry.

## Alternatives considered

### Why `Options.Limiter` and `ProcessHook` are not suitable

- **`Options.Limiter` operates at the wrong granularity.** `Limiter.Allow()`
  and `ReportResult(err)` gate *every* command entry regardless of whether it
  is an initial attempt or a retry. It can shed all traffic like a rate
  limiter or circuit breaker, but cannot selectively throttle *only retries*
  while letting normal traffic proceed.
- **`ProcessHook` loses internal protocol context.** Disabling built-in
  retries (`MaxRetries: -1`) and re-implementing retries in a `ProcessHook`
  cannot distinguish a pre-write dead-connection replay, a Cluster
  `MOVED`/`ASK`/`READONLY` topology redirect, or a Full-Duplex `carry` replay
  from an overload timeout. It also cannot govern internal retry loops that
  bypass or sit below the hook (such as Cluster `MaxRedirects` or Full-Duplex
  connection recovery).

### Reference to gRPC retry throttling (`gRFC A6`)

This design is directly inspired by gRPC's `retryThrottlingPolicy`
(`maxTokens` + `tokenRatio` token bucket), with two deliberate adaptations for
Redis workloads:

1. **Lock-free atomics with a read-only fast path vs. `float64` + `Mutex`.**
   `grpc-go`'s throttler guards `float64` tokens with a `sync.Mutex`, which is
   negligible compared to typical RPC latency. Redis clients routinely serve
   hundreds of thousands of sub-millisecond operations per second, so this
   design uses scaled integer atomics where a full bucket requires only a
   single atomic load — avoiding mutex and cache-line contention on the happy
   path.
2. **Retry-time deduction (`tokens >= 1`) vs. half-bucket hysteresis
   (`tokens <= maxTokens / 2`).** gRPC deducts on every failed RPC and halts
   retries once tokens fall to half capacity, requiring sustained successes
   before retries resume. Deducting only on actual retries and permitting
   retries while `tokens >= 1` makes `Ratio` directly express the steady-state
   retry budget (e.g., `0.001` = at most 1 retry per 1,000 successes) and
   avoids delaying tail-error recovery for low-latency services.
