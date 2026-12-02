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

## Milestone 3: channels (2026-12-02)
`bun bench/fanout.ts <mode> N`: raw-socket clients in 4 processes; each event carries its send time, and
children report latency summaries on exit (delivery p50 is the median of the four children's medians).

| Mode | N | `send` p50 / max | Delivery p50 / max | Received | Target |
|------|---|------------------|--------------------|----------|--------|
| broadcast | 1k | 0.17 / 0.90 ms | 4 / 12 ms | 100,000 / 100,000 | |
| broadcast | 10k | 1.09 / 2.20 ms | 31 / 97 ms | 1,000,000 / 1,000,000 | ≤ 5 ms; ≤ 500 ms: met |
| burst (1,000 events, one loop) | 1k | 0.09 / 2.30 ms | 1,345 / 2,520 ms | 1,000,000; none cut off | none cut off: met |
| adversarial | 1k | 0.14 / 0.48 ms | 4 / 11 ms | 99,900 / 99,900 | released ≤ 10 s; p50 ≤ 2× broadcast: met |
| adversarial | 10k | 1.12 / 2.02 ms | 33 / 100 ms | 999,900 / 999,900 | met |
| idle | 1k / 10k | | | | 13.0 / 6.7 KB per client (M2: 12.3 / 6.4): ≤ 16 KB, met |

Adversarial: the stalled stream (`maxBuffered` 64 KiB) takes 2.7 MiB at either size before it is cut off
(socket buffers first, F4). A first version fed it from a 1 ms `setInterval`, which at 10k fired ~25 times a
second (174 ticks in 7 s; the same 2.7 MiB at 1k took 173 ticks in 0.24 s), so the cut-off came after the
broadcast. The feed now sends 16 KiB per elapsed ms, at most 3 chunks a tick, and pre-feeds 2 MiB before the
first event (A1). Cut-off / release (cut-off plus the printed release delay), ms into the 5 s broadcast: 1k 32 / 2,819; 10k 1,025 / 2,292. Burst
delivery time is the clients draining 1 M frames, not the server.

## Milestone 3: guard (2026-12-02)
Machine: 24 cores, 57 GB available, idle load ~1.4; `/tmp` is tmpfs, so profiles go to `.prof/` (ignored).
Runs under `systemd-run --user --scope -p MemoryMax=20G -p MemorySwapMax=0`. Bun 1.4.5, source as shipped
(Bun runs the TypeScript directly; there is no build).
- Scaling, `broadcast N` send p50: 1k 0.12–0.17, 2.5k 0.32, 5k 0.62, 10k 1.09–1.16 ms; delivery p50 4 / 9 / 18 /
  31–35 ms. Linear: ~0.12 µs per client per send. No superlinear path.
- CPU (`bun --cpu-prof-md bench/fanout.ts broadcast 10000`), read by sample count: the markdown report weights
  each sample by wall time, so the 50 ms sleeps land on the first sample after each wakeup and inflate `send`.
  Of 247 samples: Bun's native drain `onReadStreamIntoSinkChunk` 97 (39%), which is delivery, one queued chunk
  handed to a socket per client per event; `channel.send` ~114 (46%), of which `write`'s `signal.aborted` check
  63 and its `desiredSize` read 13; the rest `connect` setup. Burst 1k: the drain is 2,778 of 2,882 samples
  (96%), ~1.4 µs of kernel time per 150 B frame, so one socket send per queued chunk.
- Allocation: `--heap-prof-md` is a snapshot at exit (1.0 MB retained after `close`, none per client), not an
  allocation profile. One encoded frame per send, enqueued by reference, is from reading the code.
- Burst scaling (after fixing a `Math.max(...)` spread that overflowed at 4k): send p50 0.10 / 0.20 / 0.38 /
  0.75 ms at 1k / 2k / 4k / 8k, delivery p50 1.4 / 3.7 / 7.2 / 15.0 s, none cut off. Linear.
- Regression gate: idle 1k 13.0 KB (M2 12.3–12.7), 10k 6.7 KB (M2 6.3–6.4), inside the recorded RSS noise
  (±4 MB per run). Every M3 workload meets its target (table above).
- Fixed: nothing; guard found no mistakes.
- Audit (perf-auditor, GUARD): timings confirmed; B1 (profile misread) and O1 (burst overflow) fixed above.
- Deferred to full pass:
  - `write`'s `signal.aborted` getter: 63 of ~114 `send` samples at broadcast 10k. A local closed flag, set in
    `close`, could cut up to ~0.6 ms of 1.1 ms; the target is met with ~4x headroom.
  - Per-chunk drain (`onReadStreamIntoSinkChunk`, 96% of burst samples): try a stream that writes several
    queued frames per socket write (e.g. `type: "direct"`), only if it keeps the `maxBuffered`/credit
    semantics. Changes the stream substrate; high risk.
  - Benchmarks: an idle variant through `channel.connect`; min–max of 2+ runs and the load per row.
