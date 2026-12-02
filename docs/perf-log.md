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
