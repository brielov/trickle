# Milestone 2: streams that survive the real world

## Goal
A stream made with default options stays open wherever Bun runs it: TCP, a `unix:` listener, or behind a router
that passes `new Request(req)`. A client that stops reading is cut off and its socket released. A graceful close
never strands a stalled client. Every close path leaves nothing behind. Idle memory per client is measured.

## Scope
Builds: the `heartbeat` and `maxBuffered` options, the `"slow"` close reason, the slow-client check on every
write, leak and churn tests, slow end-to-end tests, and the idle benchmark (`bench/fanout.ts idle`).
Not in M2: channels, replay and the replay credit (M3). The write path stays one function, so M3 can add the
credit and an unchecked replay write beside it.

## Current state
`src/stream.ts` (125 lines, tag `milestone-1`):
- `createStream` validates its arguments, builds the opening frame, calls `server.timeout(request, 0)` and
  creates a `ReadableStream` with `ByteLengthQueuingStrategy({ highWaterMark: 1 MiB })` (constant `queueBytes`).
- `close(reason)` handles `"client" | "closed"`. For `"closed"` it calls `server.timeout(request, 5)`, then
  `controller.close()` in a `finally`.
- `write(chunk)` returns false when closed and otherwise enqueues.

Tests are in `src/stream.test.ts`. Its 15 s idle test uses default options on both streams; once the default
heartbeat ships, heartbeats would keep the control alive and change the bytes. Checkpoint 1 therefore passes
`heartbeat: 0` to both streams, so the test keeps isolating `server.timeout` (F1). Conventions: `docs/conventions.md`. Lessons:
`docs/review-log.md`.

## Design

### Public surface added
```ts
export type CloseReason = "client" | "slow" | "closed";
export interface StreamOptions {
  retry?: number;
  /** ms between keep-alive comments; 0 disables. Default 5000. */
  heartbeat?: number;
  /** Bytes queued for this client before it is cut off. Default 1 MiB. */
  maxBuffered?: number;
  headers?: Bun.HeadersInit;
}
```

### Validation
Both options are validated before `server.timeout` is called, with the same rules as `retry`:
- `TypeError` if the value is not a number;
- `RangeError` if it is not a non-negative safe integer;
- for `heartbeat`, also `RangeError` above 2^31−1 ms. A `setInterval` delay above that fires almost at once.

`undefined` counts as absent. The number check is shared with encode's `retry` check: three callers, one
rule. Where the check lives is the implementer's call. Constraint: encode stays free of stream vocabulary.

### Heartbeat
If `heartbeat > 0` and the stream is still open after the pre-abort check, `setInterval(() => write(opener),
heartbeat)` starts. A pre-aborted stream never starts one. It is `unref`'d, so it never keeps the process
alive. It writes on every tick (D4) through the same checked `write` as events, so there is one write path for
M3 to extend. That is the reason for M2-D2. At 3 B per tick a heartbeat alone takes months to fill the buffers,
so the README does not promise stall detection on quiet streams. `close` clears it, on every path.

### Slow-client check
The `highWaterMark` is `maxBuffered`. In `write`, before enqueueing: if `controller.desiredSize < 0` (more
than `maxBuffered` bytes already queued), `close("slow")` and return `false`. One chunk of any size is
therefore always accepted while the queue is at or under the limit (I5). The opening frame counts against the
limit until Bun pulls it, so a `maxBuffered` smaller than the opener cuts off a stream whose first `send` comes
before the response is returned. The README says so; `maxBuffered: 0` stays valid. `desiredSize` is a number while the
stream is open; after any close, `write` returns early, so `null` never reaches the comparison.

### Close
Still one idempotent `close(reason)`. In order:
1. Clear the heartbeat.
2. Remove the abort listener.
3. Abort `signal` with `reason`.
4. Re-arm the idle timeout: `"slow"` → `server.timeout(request, 1)`; `"closed"` → `server.timeout(request, 5)`;
   `"client"` → none.
5. In a `finally`: `"slow"` → `controller.error(new Error("client too slow"))`; otherwise
   `controller.close()`. Either may throw if the stream is already gone; that is ignored.

`error()` discards the queue, and Bun then drops the socket once the re-armed timeout fires (F9). It is
silent: probed on Bun 1.4.5, it prints nothing and does not call the server's `error` handler. `close()`
after `error()` would throw, and `error()` after `close()` is rejected, which is why the branch exists.

### Files
`src/stream.ts` (changed), `src/stream.test.ts` (extended), `src/survive.test.ts` (new: slow end-to-end and
leak tests), `src/support.ts` (new, test-only: raw socket client, unix and clone servers), `bench/fanout.ts`
(new). The benchmark has an `idle` mode now; M3 adds the channel modes to the same script.
Test-only files stay out of `files`.

## Data layout
Per stream it adds one interval handle and the `maxBuffered` number captured in the closure. No shared
structure.

## Invariants & verification
- **I2, exact pairing** (spy test, run with no heap census in the same test, because spies retain their
  arguments):
  - `setInterval`/`clearInterval` spies record live handles in a `Set`. `clearInterval(undefined)` is ignored.
  - `EventTarget.prototype.add/removeEventListener` spies pair calls by (target, listener), counting only
    calls whose target is a request signal created by the cycle.
  - After 1,000 cycles over every close path, both sets are empty.
- **I2, request finished** (a real `Bun.serve`, fetch clients, one server for the whole run):
  - The paths that need a socket each run 200 times: `close()`, `using`, a client abort through fetch's
    `AbortController`, and `"slow"` with a reading fetch client plus `maxBuffered: 64` plus a synchronous burst
    (F8).
  - Afterwards `server.pendingRequests` reaches 0 within 7 s; `"closed"` re-arms a 5 s drain.
- **I2, in-process paths**: a pre-aborted stream's `text()` resolves to the opener; on the `response.body.cancel()`
  path the `cancel()` promise resolves and `signal.reason === "client"`.
- **Heap census** (its own test, no spies, in process with an inert ServerLike, over every in-process close
  path; the real-server cycles above cover what Bun keeps per served request): warm up with 100 cycles and a GC, then run 1,000 cycles. The
  `heapStats().objectTypeCounts` values for `ReadableStream` and `AbortSignal` must be within ±5 of the
  baseline. A probe on Bun 1.4.5 showed both counts tracking live streams: 300 open gave +300, and after close
  and GC they returned to baseline. Over 10,000 cycles RSS grows at most 2 MB; that churn runs with the slow
  tests.
- **I5**:
  - Each scenario runs on its own server. The stalled socket and one reading fetch client share it.
  - A raw `node:net` socket that never reads uses `maxBuffered: 65536` and gets 16 KiB every 1 ms, filling
    within about 2 s, well before Bun's ~10 s idle reset on `unix:` and behind clones.
  - It must close with `signal.reason === "slow"`. Its request must finish within 10 s on TCP and within 16 s
    on `unix:` and behind `new Request(req)`: `pendingRequests` drops from 2 to 1 while the reader is still
    open.
  - The reader, with default `maxBuffered`, gets one small event every 100 ms and receives every one, then
    is closed.
  - An event of `maxBuffered + 1` bytes reaches a reading client.
  - Control: `maxBuffered: Number.MAX_SAFE_INTEGER`; the reason is not `"slow"` within the window.
- **G2**: on all three listeners, a stream with default options stays open for 30 s. On `unix:` it gets one
  event 100 ms after each heartbeat tick; elsewhere no events. Control: a `unix:` stream with `heartbeat: 0`
  and no events must be reset by 15 s.
- **G6, graceful**:
  - `close()` on a stalled client below its limit (`maxBuffered` 8 MiB) releases it within 10 s on TCP. The test
    writes 7 MiB in 16 KiB chunks 1 ms apart, and every `send` returns true. F4 caps loopback absorption at
    about 4 MB, so at least 3 MiB stays in the stream's queue; nothing in `stream.ts` is exposed for this.
    Control: a ServerLike wrapper that passes `timeout(req, 0)` through and drops other values; the request is
    still pending at 10 s.
  - `close()` on a reading client with `maxBuffered: 8 MiB` delivers 6 MB of events written in one tick,
    byte-exact.
- Controls are committed tests that use only the public surface, like the M1 idle test's `inert` ServerLike.
- Slow tests (each over 10 s) run when `TRICKLE_SLOW=1` and at milestone close. Scenarios run concurrently,
  each on its own server, so the slow suite takes about 30 s.
- Checkpoint 1's heartbeat test uses `heartbeat: 50` and requires at least one `:\n\n` after the opener
  within 500 ms.

## Performance workloads
`bench/fanout.ts idle N` runs a server process and four client processes holding N idle streams (default options), as
in F5. It prints KB of RSS per client after `Bun.gc(true)`.

| Workload | Target |
|----------|--------|
| idle, 1k and 10k | ≤ 16 KB per client (D5's fallback, one shared timer, if missed) |
| churn, 10,000 cycles | JS heap growth ≤ 1 MB (A2); object counts back to baseline |
| 1 stalled + readers | stalled released within the G6 bounds; readers unaffected |

Results go to `docs/perf-log.md`.

## Decision Log
| # | Choice | Alternatives | Why | Status |
|---|--------|--------------|-----|--------|
| M2-D1 | Slow tests behind `TRICKLE_SLOW=1`, always run at milestone close | always on | keeps `bun test` near 15 s; the M1 idle test, with `heartbeat: 0`, stays on by default as the guard for `server.timeout` | OPEN |
| M2-D2 | The heartbeat writes through the checked `write` | an unchecked write | one write path for M3 to extend; costs one comparison per tick | OPEN |
| M2-D3 | Test helpers in `src/support.ts` | inline in each test file | the raw socket and unix server are needed by two test files | OPEN |
| M2-D4 | `signal` still aborts before the controller step | abort last | `abort()` reports listener exceptions instead of throwing, so a listener cannot block socket release; the order also keeps the idempotency check on `signal.aborted` | OPEN |

## Risks & mitigations
- **`heapStats` counts are noisy**: compare against a baseline taken after a warm-up of 100 cycles and a GC. If
  the counts still drift without a leak, widen to ±1%, record why, and keep the spy-based I2 check, which is
  exact.
- **unix sockets on macOS**: path length limits. Use a short path in the scratch directory, falling back to
  `os.tmpdir()`.

## Checkpoints
1. **Options and close reasons.** `heartbeat`, `maxBuffered`, `"slow"` and the close sequence above. The M1
   idle test gets `heartbeat: 0`. Comments are updated: the module header (slow cut-off, heartbeat),
   `CloseReason`, and `send`/`comment` ("or this write cut it off"); the `queueBytes` constant goes. Fast tests:
   - validation of the new options;
   - the in-process `"slow"` path, with the reason, `send` returning false afterwards, and the body erroring;
   - an event of `maxBuffered + 1` bytes delivered;
   - a heartbeat seen after the opener within 500 ms (`heartbeat: 50`, with a raw fetch client);
   - `heartbeat: 0` writes none.

   Acceptance: these pass, and each fails when its clause is broken.
2. **Leak and churn.** The I2 pairing spies, request-finished cycles, in-process settle checks, heap census and
   RSS churn above. Acceptance: pass. The spy test turns red when `clearInterval` or `removeEventListener` is
   removed from `close`, or a pre-aborted stream starts an interval; the request-finished cycles turn red
   when a close path skips the controller step (the `"client"` path's controller step is guarded by the
   in-process cycles: on a real server Bun cancels the body itself).
3. **Slow end-to-end.** `src/support.ts`, plus the G2, I5 and G6 tests above, on all three listeners, behind
   `TRICKLE_SLOW=1`. Acceptance: pass; each control fails when expected.
4. **Idle benchmark and docs.** `bench/fanout.ts idle`, results in `docs/perf-log.md`, and README sections for
   `heartbeat`, `maxBuffered` (the opener counts against it), `"slow"`, and the `idleTimeout: 0` hazard on unix
   listeners. Existing README lines for `send`'s return value, `signal.reason` and the `RangeError` list are
   updated, as are the `TypeError` list (`heartbeat`, `maxBuffered`) and the `createStream` line, which on
   `unix:` and behind clones relies on the heartbeat. Acceptance: the 1k and 10k numbers are recorded and meet the target, or D5's fallback is applied and re-measured.

## Amendments
- A1 (checkpoint 2): the `"slow"` close calls `controller.error()` with no reason, as the architecture
  says, not `error(new Error("client too slow"))`. Probed on Bun 1.4.5: a body errored before Bun's first
  read (a cut-off inside the handler) prints its reason to stderr once per client, about 11 lines, even with
  an `error` handler. `undefined` prints nothing, and the connection is still reset. A test in a child process
  requires an empty stderr. The real-server cycles match each stream to its own handler call, because fetch
  retries a request whose reused connection was reset.
- A2 (checkpoint 2): the churn oracle is JS heap growth of at most 1 MB over 10,000 cycles, not RSS of at most
  2 MB. Measured over 60,000 cycles: RSS levels off at 47–50 MB but swings ±4 MB between rounds, and a bare
  `ReadableStream` without trickle swings the same; the JS heap stays at 0.3 MB.
- A3 (checkpoint 3): on `unix:` the G2 event comes 100 ms after every third heartbeat tick, not every tick.
  Events every 5 s keep the connection alive on their own, so the test passed with the heartbeat turned off.
- A4 (checkpoint 4): `highWaterMark` is 0 and the check is `-desiredSize > maxBuffered`: the same rule,
  since queued bytes are `highWaterMark − desiredSize`. Bun reserves native memory in proportion to the mark:
  a bare stream costs 9.2 KB per idle client at mark 0, 12.9 KB at 64 KiB and 15.1 KB at 1 MiB. With the
  change, idle clients cost 12.3 KB (1k) and 6.4 KB (10k), down from 19 and 13; D5's fallback is not needed.

## Review history
- Round 1 (DRY-RUN, VERIFIER, FAILURE-MODES): 26 findings. 18 fixed, 6 duplicates, 2 rejected. Two spikes run.
  - Fixed: the default heartbeat broke the M1 idle test (now `heartbeat: 0`); I2's request-finished clause
    had no oracle (real-server cycles with `pendingRequests`); the spies counted without pairing; the slow
    tests shared servers; G6's 6 MB setup contradicted F8; no interval for pre-aborted streams; the I5 fill
    rate and the controls on `unix:`/clone; the opener counts against `maxBuffered`; the benchmark is renamed
    `bench/fanout.ts`; stale docs named.
  - Spikes: the heap census works without spies (spies retain their arguments, so they run in separate
    tests); `controller.error()` is silent.
  - Rejected: aborting `signal` last (M2-D4); requiring `maxBuffered >= 1` (documented instead).
- Round 2: all round-1 blockers confirmed fixed. One new blocker fixed: G6's stalled close could be absorbed
  by kernel buffers, so it now writes until 1 MiB is queued in the stream and has a control. Also fixed: the
  settle check on the cancel path, listener pairing scoped to request signals, the reader on the I5 server.
- Closing check (DRY-RUN): 1 blocker, 5 non-blocking, all fixed. G6's queue check needed a hook into the
  stream; it now writes 7 MiB, which F4 shows the kernel cannot absorb. Controls are committed public-surface
  tests; the reader's rate, stale comments and README lines, and which test guards which mutation are named.
blueprint final
