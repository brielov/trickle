# Milestone 3: channels, replay, and scale

## Goal
`createChannel` broadcasts typed events to many clients, encoding each event once. With `replay` on, a client
that reconnects with `Last-Event-ID` gets exactly the events it missed. `onEmpty` lets an app drop a channel
nobody listens to. Brief scenarios 2–5 pass end to end, the benchmark meets G4 at 10k clients, the README is
complete, and the release is tagged `v0.1.0`.

## Scope
Builds: `src/channel.ts`; the internal hook in `src/stream.ts` (the delegated decision); the replay credit;
end-to-end tests with `eventsource@5` and a reconnect relay; channel leak checks; the `broadcast`, `burst` and
`adversarial` benchmark modes; the remaining README sections.
Not in M3: anything the architecture lists as a non-goal (multi-instance, persistent replay, gap signalling,
per-client filters).

## Current state
- `src/stream.ts` (163 lines, tag `milestone-2`): `createStream` validates its arguments and options, builds
  the opening frame, and keeps everything else in one closure: `write` (slow check, then enqueue), `close`
  (one sequence that branches by reason), heartbeat. Nothing in it is reachable from outside except the public handle.
- `src/encode.ts`: `encodeEvent`, `encodeComment`, `encodeRetry`, `checkCount`, `opener`.
- Tests: `src/stream.test.ts`, `src/survive.test.ts` (leak table, slow suite), `src/support.ts`
  (`serve(listener, handler)` returning `{ server, get, stall }`, and `within`). Bench: `bench/fanout.ts idle`.
- Read first: `docs/conventions.md`, the M1 and M2 Lessons in `docs/review-log.md`, `docs/perf-log.md`.

## Design

### The hook (delegated decision, settled here)
`stream.ts` is split along the line the channel needs, without changing `createStream`'s behaviour:
- An internal function that validates stream options once and returns plain settings: the opening frame,
  `heartbeat`, `maxBuffered`. `createChannel` calls it at creation, so `connect` never throws for an option.
- An internal function that opens a stream from a request, a server, those settings, headers, and an optional
  `onClose` callback. It returns a handle with `response`, `signal`, `closed`, `write(chunk)` (the slow check,
  as now), `replay(chunk)` (no slow check; adds the bytes to the credit; like `write`, does nothing once closed) and `close(reason)`.
- `createStream` is that function plus encoding: `send` and `comment` encode, then `write`.
- Neither internal function is exported from `index.ts`. Names are the implementer's.

The credit, per the architecture: before each checked write, `credit = min(credit, queued)` where
`queued = −desiredSize`; the stream is cut off when `queued − credit > maxBuffered`. With no replay the
credit stays 0 and the rule is M2's.

`onClose(handle)` receives the handle and runs once, synchronously, in `close`'s `finally` after the controller
step, so it runs even if `server.timeout` throws. It can run inside `open` (a pre-aborted request), which is
why it gets the handle as an argument. It is the channel's removal callback; user code never sees it. The
heartbeat goes through the same credited check as `write`. If a custom `ServerLike.timeout` throws, the
exception propagates out of `close` and so out of `channel.send` or `channel.close`; accepted, since a real
`Bun.Server` does not throw there.

With a reader that drains as fast as events arrive, the queue can turn over from replayed to live bytes
without ever emptying; the credit then stays at the smallest queue seen since the replay. That bounds a
stream's queue at `maxBuffered` plus that credit, which the ring bounds. Accepted: it is what the
architecture's rule gives, and the bytes are shared.

### Channel
State: the settings, `headers` per connect, a `Set` of open handles, `epoch`, `nextSeq`, the ring, `closed`,
`onEmpty` and one "empty check pending" flag.
- `createChannel(options)`: validates `replay` (`checkCount`), `onEmpty` (a function or undefined, else
  `TypeError`) and the stream options. `epoch` is 8 base-36 characters, one per random byte
  (`byte % 36`) from `crypto.getRandomValues`, so it is always 8 long.
- `send(event, data, { retry })`: validate and encode first (`encodeEvent` with `id: epoch-seq`), then
  `if (closed) throw new Error("channel is closed")`, then store in the ring, then write the same `Uint8Array`
  to every handle. A handle cut off during the loop removes itself through `onClose`.
- `connect(request, server, { headers })`: validate `request`, `server` and `headers` first; if closed,
  `new Response(null, { status: 204 })`. Otherwise open a handle with `onClose`, replay synchronously, and add
  it to the set only if it is still open. Return its `response`.
- `onClose` (per handle): delete from the set, schedule the empty check.
- Empty check: `queueMicrotask`, at most one pending. When it runs it clears the flag and calls `onEmpty` only
  if the channel is open and the set is empty. A pre-aborted connect closes inside `open`, so its `onClose`
  schedules the check, as the architecture requires.
- `close()`: idempotent. Sets `closed`, empties the ring, closes every handle with `"closed"` (each removes
  itself), so `clients` is 0 afterwards.
- `clients` is the set's size; `[Symbol.dispose]` is `close`.

### Replay ring
No ring when `replay` is 0. Otherwise an array that grows as events arrive up to `replay` entries, then wraps:
event `seq` lives in slot `seq % replay`, so memory follows the events held, not the option, and any safe
integer is a valid `replay`. The ring holds
`[nextSeq − count, nextSeq)` with `count = min(nextSeq, replay)`. On connect, with `Last-Event-ID`:
- it must match `^([0-9a-z]{8})-(0|[1-9][0-9]*)$`, or nothing is replayed;
- same epoch: replay seqs from `max(seq + 1, nextSeq − count)` up to `nextSeq`. A seq at or past `nextSeq`
  replays nothing;
- other epoch: replay the whole ring.

Only the header is read; the query string is not.

### Files
`src/stream.ts` (split), `src/channel.ts` (new), `src/index.ts` (exports `createChannel`, `Channel`,
`ChannelOptions`), `package.json` (`files` adds `src/channel.ts`; dev dependency `eventsource@5`),
`src/channel.test.ts` (new, in process and e2e), `src/support.ts` (adds the relay), `src/survive.test.ts`
(channel cycles), `bench/fanout.ts` (modes), `README.md`.

## Data layout
As the architecture: a `Set` of handles in insertion order, a lazily filled ring (at most `replay`) of shared `Uint8Array`s, one encoded
frame per event shared by every client. Per stream the split adds the credit and, for `createStream`, a
second small object (the public handle around the internal one). Baseline: M2's 12.3 KB (1k) and 6.4 KB
(10k) per idle client, which varies about ±1 KB between runs; the gate is the 16 KB target, and a rise of
more than 2 KB over the baseline is profiled before the milestone closes. A channel with replay
costs memory only for the events it holds.

## Invariants & verification
- **I1** (channel frames): ids are `epoch-seq` with contiguous seqs; the bytes every client gets are the
  reference parser's round-trip of what was sent.
- **I3**: `clients` equals the open handles after churn, after pre-aborted connects (including one with a
  valid `Last-Event-ID` on a replay channel, which must not throw), and after a stream is cut
  off during fan-out. Drive the cut-off in process: two connected streams, no reader, the older already holding
  one event over `maxBuffered`; the next send cuts off the older only, and the newer receives that event.
- **I4**: e2e with `eventsource@5` through the relay. Cut one client off, send 5 events, let it reconnect
  (`retry: 100`), and require exactly those 5, once, in order. The cut happens only after the client has
  received the last event sent before it. Unit tests for every replay rule above, including a gap (the
  client's last id older than the ring: it gets the ring, nothing earlier), `replay: 0`, and
  `replay: Number.MAX_SAFE_INTEGER`. Epoch format checked over 1,000 channels.
- **I5 with credit**, through `channel.connect` (so a channel that replays with the checked write fails):
  - A replay of 10× `maxBuffered`, then a live `send` in the same tick, then heartbeats (`heartbeat: 10`,
    nothing read for 50 ms): not cut off, and a reader gets the replay, the live event and the heartbeats.
  - After the reader drains the replay, a non-reading phase is cut off once more than `maxBuffered` bytes are
    queued. Mutation checks: a credit that never shrinks, and a heartbeat that skips the credit, each fail one
    of these.
- **I2 membership**: the M2 leak table gains channel paths (connect then client abort, `close()`, cut-off,
  pre-aborted). After the cycles: `clients` is 0, the spies are empty, the heap census is back to baseline, and
  on a real server `pendingRequests` is 0.
- **onEmpty**: runs in a microtask, not synchronously; at most once per burst of leaves; never while
  `clients > 0`; never after `close()`; once for a pre-aborted connect. An error it throws is not caught.
- **Errors**: validation before state for `send` and `connect` (a bad event name on a closed channel throws
  `TypeError`, not `"channel is closed"`); a closed channel's `connect` returns 204.
- **Scenarios** (e2e, real `Bun.serve`):
  - 2: three `eventsource` clients each receive every `update`.
  - 2, idle (slow suite): a channel with default options holds one `eventsource` client for 2 minutes on each
    of TCP, `unix:` and cloned requests. `eventsource` reconnects on its own (after an `error` event), so the oracle is that the handler's
    `connect` ran exactly once, no `error` event fired, and `clients` was 1 at every check. Control: on `unix:`
    with `heartbeat: 0` and `retry: 100`, a second `connect` happens within 15 s.
  - 3: the README per-user recipe verbatim (adapted as in M1), with a short grace period: a send reaches only
    that user; after the grace with no clients, the Map is empty; a reconnect within the grace keeps it; leave,
    reconnect, leave again gives a full grace from the second leave; a send to a user with no channel leaves
    the Map empty. The recipe sends with `map.get(id)?.send(...)`, never creating a channel; it keeps one
    timer per id, cleared on connect, and the timer deletes only if `clients` is still 0.
  - 4: as I4, plus a recreated channel: a stale `Last-Event-ID` gets the whole new ring.
  - 5 (slow suite), on one TCP server:
    - Channel A (default `maxBuffered`, 1 MiB) has a reader and a stalled raw socket; 16 KiB events every
      1 ms until the stalled one is cut off as `"slow"`, then no more. Channel streams are not exposed, so the
      oracle is a recording `ServerLike` around the real server: `timeout(req, 1)` for the stalled request. It is released (`pendingRequests` drops)
      within 10 s, and the reader gets every event sent.
    - Channel B (`maxBuffered` 8 MiB) holds a second stalled socket with 7 MiB sent (F4: at least 3 MiB stays
      queued).
    - The README shutdown order (`server.stop()`, close both channels, await the stop) completes within 10 s.
      Control: channel B behind M2's no-drain `ServerLike` (drops every timeout but 0) is still held at 10 s.
- Controls are committed public-surface tests, as in M2.

## Performance workloads
`bench/fanout.ts` gains modes. Clients are raw sockets in 4 processes that parse ids from the stream and report
per-event arrival times (`Date.now()`) as JSON, then exit once they have seen the last id.

| Mode | Workload | Target |
|------|----------|--------|
| `broadcast N` | 100 × ~150 B events to N channel clients, 50 ms apart | `send` p50 and max ≤ 5 ms at 10k; every client receives every event within 500 ms |
| `burst N` | 1,000 × 150 B in one synchronous loop, 1k readers | none cut off |
| `adversarial N` | N−1 channel readers, plus one stalled raw socket on its own `createStream` (`maxBuffered` 64 KiB) fed 16 KiB every 1 ms on the same server, starting with the broadcast events so its fill, cut-off and release happen during them (the cut-off inside a channel's fan-out is covered by scenario 5 and I3) | stalled cut off and released (`pendingRequests` drops) ≤ 10 s after the cut-off; reader delivery p50 ≤ 2× `broadcast`'s p50 |
| `idle N` | as M2 | ≤ 16 KB per client, no regression |

Results go to `docs/perf-log.md`. If `broadcast` misses at 10k, profile before changing an interface.

## Decision Log
| # | Choice | Alternatives | Why | Status |
|---|--------|--------------|-----|--------|
| M3-D1 | Hook = an internal open function returning a handle with `write`/`replay`/`close`, plus a settings function; `createStream` is built on it | a class; a symbol-keyed method on `SSEStream` | one implementation of every close path; the public handle stays unchanged | OPEN |
| M3-D2 | Channel options are validated once in `createChannel` | at each connect | a bad option is a programmer error and should fail at startup | OPEN |
| M3-D3 | `onClose` runs synchronously in `close`'s `finally` | microtask | the set is correct the moment a stream closes, so `clients` never counts a closed stream (I3) | OPEN |
| M3-D4 | Benchmark clients report arrival times on exit | live IPC | no measurement traffic during the run | OPEN |

## Risks & mitigations
- **`eventsource@5` reconnect timing**: it honours `retry`. Set `retry: 100` in tests; bound waits at 5 s.
- **Benchmark clock**: server and clients share a machine; `Date.now()` is enough for a 500 ms bound.
- **Scenario 2's 2-minute idle makes the slow suite about 2 minutes**: run its scenarios concurrently; it runs
  only with `TRICKLE_SLOW=1` and at milestone close.
- **Tag `v0.1.0` is local**: pushing it to GitHub publishes the release, so the user does that.

## Checkpoints
1. **Hook and credit.** Split `stream.ts` as above. `createStream` behaviour unchanged: every existing test
   passes untouched. New in-process tests through the internal functions: `onClose` called once per path,
   with its handle, including pre-aborted and a throwing `ServerLike.timeout`.
2. **Channel.** `src/channel.ts`, exports, `files`. In-process tests: fan-out sharing one frame, ids, every
   replay rule, the credit cases (with their mutation checks), I3, onEmpty, errors, 204, `using`, typing (a
   `@ts-expect-error` case).
3. **End to end.** `eventsource@5`, the relay in `support.ts`, scenarios 2–5, channel leak cycles, shutdown order.
   Slow parts behind `TRICKLE_SLOW=1`. The README's per-user recipe and shutdown-order snippet are written here,
   so the tests copy them.
4. **Scale and docs.** Benchmark modes, results at 1k and 10k in `docs/perf-log.md`. README: the channel API
   and errors, replay sizing and the gap, `maxBuffered` sizing (D10's two worst cases, plus a mass reconnect: C
   clients replaying R events cost R × C queue records of ~40 B each, which the credit does not bound),
   proxies (nginx, Caddy, Cloudflare). `package.json` `version` becomes `0.1.0`. G5: source ≤ 600 lines
   excluding comments.

## Amendments
- **A1** (checkpoint 4): at 10k the adversarial stall is cut off after the broadcast, not during it: its 1 ms
  feed timer is starved while each `send` writes to 10k sockets. The cut-off and release still meet their
  bounds and reader delivery is unaffected (p50 33 vs 31 ms), so the workload stands; the benchmark prints
  when the cut-off came. Cut-off during fan-out is covered by I3 and scenario 5.

## Review history
- Round 1 (DRY-RUN, VERIFIER, FAILURE-MODES, DATA-LAYOUT): 7 blockers, 21 non-blocking; all real, none rejected
  (several duplicates).
  - Fixed: the credit is tested through `channel.connect` with a live event and heartbeats; the 2-minute idle
    test runs on all listeners with a connect-count oracle and a `heartbeat: 0` control; the ring grows lazily
    and is absent at `replay: 0`; scenario 5 and `adversarial` got byte budgets the kernel cannot absorb.
  - Also: `onClose` gets its handle and runs in the `finally`; epoch built per character; the relay cut waits
    for delivery; the recipe never creates on send; README pieces written before their tests; version bump;
    idle baseline named; credit bound stated.
- Round 2: all round-1 blockers confirmed fixed; no new blockers. Applied: `retry: 100` on the idle control;
  channel A of scenario 5 uses the default limit and stops sending at the cut-off; `adversarial` overlaps the
  stall with the broadcast; the idle gate is the 16 KB cap with a 2 KB profiling trigger; stale wording.
- Closing check (DRY-RUN): no blockers; 5 non-blocking applied: the grace timer is per id and cleared on
  connect; `replay` is a no-op once closed (pre-aborted reconnects); a throwing custom `timeout` propagates,
  accepted; scenario 5's slow oracle is a recording `ServerLike`; benchmark clients exit after the last id.
blueprint final
