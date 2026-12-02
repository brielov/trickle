# Performance log

## Guard: milestone 1
Machine: Linux, 24 threads. M1 defines no workloads (architecture plan: "Workloads: none") and there is no
earlier milestone to compare against, so guard mode ran only the regression gate, which has nothing to
compare yet. Notes for M2/M3: every frame is encoded once into a Uint8Array and enqueued by reference; the
shared opener constant is reused for the opener and for empty comments.

Kept: none. Deferred: none.

## Milestone 2: churn (2026-12-02)
In process, inert ServerLike, 10,000 cycles per round, RSS after `Bun.gc(true)`:

| Path | RSS MB after rounds 1–6 | JS heap |
|------|-------------------------|---------|
| bare `ReadableStream`, no trickle | 43.1 45.7 46.8 47.5 44.0 46.7 | 0.2 MB |
| `close()` | 45.6 49.9 49.3 48.8 48.6 48.5 | 0.3 MB |
| `"slow"` | 49.9 47.0 51.3 49.0 47.0 47.3 | 0.3 MB |

RSS levels off and swings ±4 MB without trickle, so the gate is JS heap growth ≤ 1 MB over 10,000 cycles
(amendment A2). A 200 B leak per stream, and a missing `clearInterval` (+9.7 MB), both fail it.

## Milestone 2: idle clients (2026-12-02)
`bun bench/fanout.ts idle N`: server RSS per idle stream, 4 client processes, after one heartbeat tick.

| Variant | 1k KB/client | 10k KB/client |
|---------|--------------|---------------|
| bare `ReadableStream`, no trickle, mark 0 | 8.6–9.2 | 4.2 |
| bare, `highWaterMark` 64 KiB / 1 MiB | 12.9 / 15.1 | |
| bare + `request.signal` listener / + four headers | 9.6 / 8.9 | |
| trickle, mark = `maxBuffered` (1 MiB), heartbeat 5 s | 18.3–19.2 | 13.0 |
| trickle, same, heartbeat 0 | 17.4–18.0 | 12.7 |
| **trickle, mark 0 (A4)** | **12.3** | **6.4** |

JS heap per stream: 2.0 KB (6 functions, 3 scopes, 2 signals, the stream objects, one timer). The heartbeat
timer costs ~1 KB at 1k, so D5's shared timer is not needed. Target ≤ 16 KB: met at both sizes.

## Milestone 2: guard (2026-12-02)
- Workload idle (1k, 10k): the first measurement missed 16 KB at 1k (19 KB). Cause: Bun reserves native memory
  in proportion to `highWaterMark`. Fixed by a mark of 0 (A4); 12.3 / 6.4 KB. D5 (shared timer) not needed.
- Hot path per write: one comparison (`-desiredSize > maxBuffered`) before the enqueue; no allocation beyond the
  encoded frame. Heartbeat writes the shared `opener` by reference.
- Churn: JS heap flat over 10,000 cycles (A2).
- Deferred: none. Kept: one `setInterval` per stream (D5), ~1 KB per client at 1k.
