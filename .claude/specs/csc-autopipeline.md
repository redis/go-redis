# Client-side caching on the full-duplex autopipeline

Design notes for client-side caching (CSC) on the ordered full-duplex (FD)
autopipeliner (`autopipeline_csc.go`, `csc_write_barrier.go`, `local_cache.go`,
the CSC parts of `autopipeline.go` and `autopipeline_fullduplex.go`). Read this
before changing that code; see also `full-duplex.md` and `push.md`.

## Scope

CSC serves reads on the FD autopipeliner only for a standalone `*Client` with
the built-in `LocalCache`, `FullDuplex: true`, ordered (blocking or async face).
Half-duplex autopipelining, `Unordered`, cluster, ring, MultiDB and custom
`Cache` implementations keep their old behavior. The write barrier (below)
also covers half-duplex autopipelined writes.

## Design

- **Tracked pipe, OPT-IN.** Pipeline-pool conns run `CLIENT TRACKING ON OPTIN`
  (whatever the client's tracking mode; `Conn.CscOptInOnly`). The server tracks
  only reads sent right after `CLIENT CACHING YES`, i.e. reads the client will
  store. No `CLIENT CACHING NO` prefix is ever sent on these conns.
- **Hit at submit.** A cached read completes on the caller's goroutine and never
  enters the queue (through the `ProcessHook` chain when hooks exist; zero
  allocations otherwise).
- **Miss: reserve at submit, store from the reader.** A miss reserves its entry
  at submit (`reservePipe`, bound to the pipe id) and rides the pipe in order
  behind `CLIENT CACHING YES`. The pipe's reader reads the ack and the raw
  reply and stores it, owned by that conn (`EvictByConn` drops it when the conn
  goes). Every cacheable miss is stored; there is no sampling.
- **Single flight.** A read of a key whose fetch is in flight is sent to the
  server uncached; it never waits on the other fetch.
- **Own writes: write barrier.** Every write through the autopipeliner
  registers its keys at submit: entries are deleted, and a read of a key with a
  pending write is not stored until the write settles. Commands without
  metadata register every argument (superset); scripts, `FLUSH*`, `SWAPDB` and
  transactions containing them flush the cache. `AutoPipeliner.Watch`
  transactions register too.
- **Invalidations in stream order.** The reader applies pushes before the next
  reply on the conn. An idle session probes every 5 ms (`cscFDIdleProbe`); idle
  pool conns are drained by the background drainer (`DrainInterval`).

## Invariants

- A reservation is published only by the reader of the conn that carried its
  `CLIENT CACHING YES`, and only if the ack was `+OK`. An error ack cancels it
  and the read completes uncached; a broken ack is a conn error (replay).
- Pipe exemption (`cscPipeExemption`): a push read by a pipe does not cancel an
  in-progress reservation bound to that same pipe. The server answered the
  read after the write the push reports, so the reply is newer than the push.
  A push read on any other conn cancels it.
- After the ack the reader drains buffered pushes before reading the reply, on
  the fast path (`+OK\r\n` already buffered) as on the slow path. A push must
  never be read as the reply.
- The barrier marks a key before it reads the presence filter; reserve inserts
  the placeholder before it checks the barrier. With sequentially consistent
  atomics one side always sees the other.
- Every reservation is settled exactly once: stored by the reader, or
  cancelled at the command's final settle (error, replay exhausted, close).
  A replay on a new conn keeps the reservation and sends the prefix again.
- A command whose context is already done is not queued, registered or
  sent; it returns the context error, as `Client.Process` does.
- Error replies are never stored, also when read raw (`RawCmd`).
- Hooks must not call `Close` or client control methods (see AGENTS.md).

## LocalCache capacity

- Entry cap counts stored (Valid) entries. Reserve does not evict; the victim is
  evicted when the value is stored, on the reader. Memory-capped shards still
  evict at reserve, since a placeholder's estimated size is charged.
- In-flight placeholders are capped at `MaxEntries/8` (at least
  `min(64, MaxEntries)`, at most 65,536), split across shards. Over it the read
  is fetched uncached (token 0) and counted in `CSCStats.PendingLimitBypasses`.
  So stored + pending stays within 1.125x `MaxEntries` from 512 entries.
- Eviction is O(1): lists of unread Valid, read Valid (one second chance) and
  pending entries. Placeholders are never evicted.
- Shards: 128 for entry-capped caches with `MaxEntries >= 16384`, 16 below and
  for memory-capped caches, 1 below 64 entries. 128 shards cut shard-lock wait
  about 3x against 64 under 128 callers with no hit-rate loss in offline
  simulation; each shard costs about 350 B.

## Windows that remain

Never stale after an own write through the autopipeliner. For foreign writes
the cache is stale only until the push is read:

| Window | Bound |
|---|---|
| Pipe busy | until the reader reaches the push (before the next reply) |
| Pipe idle | idle probe, about 5 ms |
| Pipeline conn idle in the pool | background drainer, `DrainInterval` (5 ms default) |
| Writes through the plain `Client`, cluster, MultiDB | not registered with the barrier; server push only |
| `MaxStaleness` | backstop when configured |

## User-visible behavior

- The blocking face wins from about 10% hits at 0.5 ms RTT; the async face only
  above about 68% hits (it already hides the RTT, and every stored miss costs
  client CPU). At 0% hits CSC is always slower.
- **Tracking table.** Every stored miss is tracked by the server until the key
  is modified, so the table grows with the distinct keys read, not with the
  client cache size. At `tracking-table-max-keys` Redis evicts tracked keys
  with one invalidation push each, which costs throughput. Size
  `tracking-table-max-keys` (default 1,000,000) to the distinct keys read, or
  keep low-hit-rate reads off the cache (`WithoutCache`).
- Plain `Pipeline()` on a CSC client: pipeline conns send one extra init
  command (`CLIENT TRACKING ON OPTIN`), show flag `t` in `CLIENT LIST`, track no
  keys, get a null push on `FLUSHDB`/`FLUSHALL`, and are drained when idle.
- Writes through the autopipeliner delete local entries at submit.

## Rejected designs

- Half-duplex CSC reads (divert on miss): far slower than plain AP at low hit
  rates.
- Storing only some misses at low hit rates: every miss must be stored.
- OPT-OUT tracking on the pipe: small gain, needs a per-conn mode switch that
  can drop invalidations.
- Cache work on worker goroutines: slower than plain AP below 99% hits.
