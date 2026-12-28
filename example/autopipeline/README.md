# Automatic pipelining

> **EXPERIMENTAL:** the autopipelining API is subject to change in a future release.

A tour of go-redis **autopipelining** plus a runnable throughput comparison.

Autopipelining batches commands from many goroutines into Redis pipelines
automatically. It comes in two faces:

| Face | Call shape | Use when |
|---|---|---|
| `AutoPipeline()` (blocking) | each call blocks until executed — drop-in for a plain client | you want a speedup without changing code; ordering per goroutine |
| `AsyncAutoPipeline()` (deferred) | calls return immediately; result accessors block | you can submit a window of commands and read results later — highest throughput |

## Run

```bash
docker run --rm -p 6379:6379 redis
go run .
```

- `REDIS_ADDR` — point at a different server (default `localhost:6379`).
- `REDIS_CLUSTER_ADDRS` — comma-separated cluster seed addresses; enables the
  cluster part of the tour (slot sharding is automatic, per-key order holds).

## What it shows

**Act 1 — usage tour**

1. Blocking face as a drop-in: goroutines `Set`+`Get` with plain-client call
   shape; the engine batches them under the hood on a handful of connections.
2. Async face: submit a window of `Get`s, read the results afterwards — the
   throughput pattern.
3. `Submit` + `AutoFuture` for raw `Cmder`s (async face only — `Submit` is
   rejected on the blocking face by design). `Wait`/`WaitContext` to collect.
4. `Do` — the escape hatch. Runs on a **normal** connection outside the
   pipeline (plain `Client.Do` semantics); use it for raw commands the typed
   surface doesn't cover, never expect it to batch. (Typed blocking commands
   — `BLPop`, `XRead` with `Block`, ... — are diverted to a normal connection
   automatically.)
5. A bounded window: `FullDuplexWindow` caps the commands in flight on the
   connection. A submit over the cap blocks until a reply frees a slot. The tour
   fires 10,000 `SET`s at a window of 16.
6. Tuning notes: `FullDuplexPipes` for more than one connection; the instance is
   cached per client (first call's config wins); pipeline pool settings are
   `PipelineReadBufferSize`/`PipelineWriteBufferSize`/`PipelinePoolSize`.

**Act 2 — throughput comparison** (sample, 500 goroutines, 3s, loopback —
indicative, not a spec):

```
  approach                                      ops/sec  ordering  vs normal
  1. normal blocking                              98583  ordered   1.0x
  2. autopipeline ordered, blocking read        1127751  ordered   11.4x
  3. autopipeline ordered, read later           2062800  ordered   20.9x
  4. autopipeline 4 pipes, read later           2348933  per key   23.8x
```

## Caveats worth knowing

- `FullDuplexWindow` (default 65536) bounds the commands in flight. A full
  window blocks the submitter; its ctx bounds the wait. `MaxQueuedCommands`
  limits only the commands run outside the pipe (`Do`, blocking commands) and
  rejects with `ErrAutoPipelineQueueFull`.
- A command's context is not honored once queued; use a plain client for
  per-command deadlines (or `AutoFuture.WaitContext` to bound a wait).
- After a network error, commands without a reply are sent again (up to
  `MaxRetries`), so non-idempotent commands may execute twice on a dropped connection.
- On `ClusterClient`, ordering across nodes is per key.
- Process hooks run once per command and observe it; they cannot stop it,
  because the command is already queued. Pipeline hooks do not run.

## Full duplex

Every command streams over one held connection, with no request-response wait
between batches. Two examples go deeper:

- [`autopipeline-fullduplex`](../autopipeline-fullduplex): the blocking face,
  and pipelines on the full-duplex connection.
- [`autopipeline-fullduplex-async`](../autopipeline-fullduplex-async): the
  async face, `Submit` and submission windows, on one connection and on
  several (`FullDuplexPipes > 1`).
