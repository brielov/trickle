# trickle: architecture

Source: `docs/brief.md`. Everything the brief states is LOCKED here.

## Problem & goals
Bun-first Server-Sent Events. It is installed from GitHub and never published.
- G1: a per-request stream that pushes events to one client, and a broadcast channel built on it.
- G2: streams stay open on Bun with default settings: on TCP, on `unix:` listeners, and when a router passes a
  cloned `Request`.
- G3: every byte written conforms to the WHATWG event-stream format.
- G4: ~10,000 concurrent clients per process. Measured: idle RSS per client ≤ 16 KB. Server time to fan out one
  ~150 B event to 10k clients ≤ 5 ms. All 10k receive it within 500 ms on localhost.
- G5: zero runtime dependencies, small enough to read in one sitting (source ≤ 600 lines excluding comments).
- G6: a client that stops reading is cut off, or dropped if still stalled at close. Its socket is released
  within 10 s on TCP with the original request. Elsewhere Bun's `idleTimeout` releases it: ~12 s by default
  (F10), never if the app sets `idleTimeout: 0`.

## Non-goals
No client or parser. No multi-instance broadcast or pub/sub. No Node or Deno. No npm publishing. No persistent
replay. No per-client filters inside a channel. No change to `@suckless/sse`. No signal to the client that
replay history had a gap (see Risks).

## Constraints
- Bun ≥ 1.4 (`engines.bun ">=1.4.0"`). Tested on 1.4.x, Linux and macOS.
- Repo layout like ratchet and rivet: TypeScript source shipped as-is (`exports` → `./src/index.ts`), `files`
  allowlist, oxlint, oxfmt, `bun test`. MIT. Installed as `bun add github:brielov/trickle#vX.Y.Z`. Type
  checking is `bun check` with peer `typescript ^7`, as this repo's CLAUDE.md and `bun init` set it up. This
  differs from ratchet's `tsc --noEmit`.
- Dev-only dependencies are allowed for tests: `eventsource@5` (spec EventSource over fetch) and
  `eventsource-parser@4`.
- Prior code: `@suckless/sse` 0.7.0 (`brielov/suckless/packages/sse/src/index.ts`, 241 lines). What carries
  over: encode once and fan out bytes, `Symbol.dispose`, and the queuing strategy (`highWaterMark` in bytes,
  `size = byteLength`). Its slow-client close, its plain integer ids and its push/shift replay array are
  replaced. The repo here is a fresh `bun init`; `index.ts` and README are placeholders to replace.

## Facts established by experiment (Bun 1.4.5)
- F1: a stream that writes nothing for 10 s is reset at ~12 s (default `idleTimeout`). `server.timeout(req, 0)`
  keeps it open on TCP. A comment every 5 s also keeps it open.
- F2: `server.timeout(req, 0)` silently does nothing on a `unix:` listener (Bun #43816). It also does nothing
  for a `Request` other than the one Bun passed to `fetch` (`new Request(req)`, `req.clone()`). In both cases
  the stream is reset at ~12 s.
- F3: when the client disconnects, the stream's `cancel()` is called. `req.signal` aborts when Bun ends the
  request (client gone, or a timeout), and the abort reaches clones of the request too.
- F4: with a client that stops reading, the controller's `desiredSize` goes negative once the kernel socket
  buffers are full (~2–4 MB on loopback), then keeps falling.
- F5: 10k raw-socket clients, one `ReadableStream` each, with one pre-encoded chunk enqueued to each: ~9 KB
  RSS per client, 0.6–1.6 ms fan-out per event, 50k/50k delivered within 109 ms.
- F6: Bun has no global `EventSource` at runtime, although bun-types declares one. `getActiveResourcesInfo()`
  returns `[]`. `eventsource@5` reconnects under Bun, sends `Last-Event-ID` and honours `retry`.
- F7 (Bun #48449, reported): response headers are sent with the first body write.
- F8: nothing drains a stream's queue within one tick. 1,000 × 150 B enqueued in a loop (with or without
  microtask yields) drives `desiredSize` to −84 KB against a 64 KiB `highWaterMark`. A macrotask yield every
  100 enqueues keeps the queue drained.
- F9: for a client that stopped reading, neither `controller.close()` nor `controller.error()` releases the
  connection: `server.pendingRequests` stays 1 and `server.stop()` hangs. Calling `server.timeout(req, 1)`
  and then `controller.error()` releases it within ~4 s; `req.signal` aborts and `stop()` resolves.
- F10: `server.timeout(req, 5)` then `controller.close()` releases a stalled client after ~7.6 s, and a reading
  client still receives all 6.5 MB queued before the close. On a `unix:` listener and behind `new Request(req)`,
  `server.timeout` is a no-op; after `controller.error()` Bun's default idle timeout releases the stalled client
  at ~11.7 s. Graceful `close()` of a stalled client is released at ~11.1 s there too, and at ~7.1 s on TCP when
  `server.stop()` was called first; the stop then resolves.

## Components
One package, three modules. They are module boundaries, not packages.

1. **encode** (`src/encode.ts`): turns fields into wire bytes. It is pure: no I/O, no state. It validates its
   input and throws. It must not know about streams or clients.
2. **stream** (`src/stream.ts`): one SSE response to one client. It owns the `ReadableStream`, keep-alive
   (server timeout and heartbeat), the slow-client limit and every close path. It must not know about channels
   or replay.
3. **channel** (`src/channel.ts`): a broadcast set of streams. It assigns event ids, keeps the optional replay
   ring and encodes each event once for all clients. It must not touch a `ReadableStream`; it writes only
   through the stream's internal hook.

`src/index.ts` re-exports the public API only. The internal hook is not exported.

## Public interface (exact)
```ts
/** Data that can be sent. A string is sent as-is; anything else goes through JSON.stringify. */
export type JsonValue = string | number | boolean | null | { toJSON(): unknown }
  | JsonValue[] | { [key: string]: JsonValue }
/** Event name → payload type. Map and payloads may be `interface`s; payloads are checked by JSON.stringify at runtime. */
export type EventMap<E> = { [K in keyof E]: unknown }
/** The parts of a Bun server trickle uses. A real `Bun.Server` satisfies it. */
export interface ServerLike { timeout(request: Request, seconds: number): void }
export type CloseReason = "client" | "slow" | "closed"   // client went away | slow-client limit | close()/dispose

export interface StreamOptions {
  heartbeat?: number        // ms between keep-alive comments; 0 disables. Default 5000 (D4)
  retry?: number            // ms; if set, sent once as the opening frame
  maxBuffered?: number      // bytes queued for this client before it is cut off. Default 1 MiB (D10)
  headers?: Bun.HeadersInit     // added to the response; trickle's four headers are set after them and win
}
export interface SendOptions { id?: string; retry?: number }

export interface SSEStream<E extends EventMap<E> = Record<string, unknown>> extends Disposable {
  readonly response: Response
  readonly closed: boolean
  /** Aborts once, when the stream closes for any reason; `signal.reason` is a CloseReason. */
  readonly signal: AbortSignal
  /** Returns false (and writes nothing) if the stream is closed or this write cut it off. */
  send<K extends keyof E & string>(event: K, data: E[K], options?: SendOptions): boolean
  comment(text?: string): boolean
  close(): void                       // idempotent; ends the response gracefully
}
export function createStream<E extends EventMap<E> = Record<string, unknown>>(
  request: Request, server: ServerLike, options?: StreamOptions): SSEStream<E>

export interface ChannelOptions extends Omit<StreamOptions, "headers"> {
  replay?: number                     // events kept for Last-Event-ID; 0 (default) disables
  onEmpty?: () => void                // see Behaviour
}
export interface Channel<E extends EventMap<E> = Record<string, unknown>> extends Disposable {
  readonly clients: number
  readonly closed: boolean
  connect(request: Request, server: ServerLike, options?: { headers?: Bun.HeadersInit }): Response
  send<K extends keyof E & string>(event: K, data: E[K], options?: { retry?: number }): void
  close(): void                       // idempotent; closes every stream, clears replay
}
export function createChannel<E extends EventMap<E> = Record<string, unknown>>(
  options?: ChannelOptions): Channel<E>
```

### Behaviour
- `createStream`:
  - Calls `server.timeout(request, 0)`.
  - Returns a 200 response with the headers `Content-Type: text/event-stream; charset=utf-8`,
    `Cache-Control: no-cache, no-transform`, `X-Accel-Buffering: no` and `Connection: keep-alive`.
  - The stream's queuing strategy is `highWaterMark = 0`, `size = byteLength`, so `-desiredSize` is the bytes
    queued. Bun reserves native memory in proportion to the mark (M2 A4).
  - Before returning, it enqueues one opening frame: `retry: N\n\n` if `retry` is set, otherwise `:\n\n` (F7).
  - If `request.signal` is already aborted, the stream is created closed with reason `"client"`.
  - The README states that the returned `response` must be returned from the handler. A stream whose response is
    never returned stays open until `close()`.
- Heartbeat: `:\n\n` on every tick of an `unref`'d interval, whether or not anything else was written. The
  longest silence is therefore one interval.
- Slow client: before each enqueue, if `-desiredSize > maxBuffered` (more than `maxBuffered` bytes queued), the
  stream is cut off instead of enqueueing. So the queue never exceeds `maxBuffered` + one chunk, and a single
  event of any size reaches a reading client. Replay writes skip this check and add their bytes to a credit, so
  later writes (live events and heartbeats alike) cut the stream off only when `queued − credit > maxBuffered`,
  where `queued = −desiredSize`. The ring bounds the credit. Before each check, `credit = min(credit, queued)`,
  so the credit shrinks as the replayed bytes at the front of the queue drain, and I5 holds.
- Closing: one idempotent close with a reason. It clears the interval, removes the abort listener, aborts
  `signal` with the reason and notifies the owner (the channel), if any. The reasons:
  - `"closed"` (from `close()` or dispose): `server.timeout(request, 5)` then `controller.close()`. A reading
    client gets a graceful end after the queue drains, and a stalled one is dropped (F10).
  - `"slow"`: `server.timeout(request, 1)` then `controller.error()`, so Bun drops the socket (F9).
  - `"client"` (from `cancel()` or `request.signal` aborting): `controller.close()`, so a stream closed before
    any client read it (a pre-aborted request) still ends.
  - Errors thrown by the controller are ignored.
- `channel.send`:
  - Validates, encodes once, assigns the next id, stores the bytes in the replay ring if enabled, then writes the
    same `Uint8Array` to every stream.
  - A stream that hits its limit is cut off and removed; it never delays the others.
- `channel.connect`:
  - On a closed channel it returns `204 No Content`.
  - Otherwise it creates a stream, replays synchronously (see Data formats), and registers the stream only if it
    is still open. No live event can interleave with the replay.
- `onEmpty`:
  - Scheduled with `queueMicrotask` whenever a stream leaves the channel or a `connect` ends with no stream
    registered. At most one call is pending per channel.
  - When it runs, it is called only if the channel is open and `clients === 0`. It is never called from inside
    `send`, `connect` or `close`.
  - An error it throws propagates as an uncaught exception.
- Errors:
  - Arguments are validated before any state is checked, and nothing is written when validation fails.
  - `TypeError`: an empty event name; CR, LF or NUL in an event name or id; a payload `JSON.stringify` turns into
    `undefined`; an option of the wrong type.
  - `RangeError`: a numeric option that is not a non-negative safe integer, or a `heartbeat` above 2^31−1 ms.
  - After validation, `channel.send` on a closed channel throws `Error("channel is closed")`, and `stream.send`
    on a closed stream returns `false`.
- Typing: with no type argument, any event name and any `JsonValue` are accepted. With one,
  `send("update", x)` is checked against `E["update"]`.

## Data formats (wire, exact)
- Encoding is UTF-8 via `TextEncoder`, so lone surrogates become U+FFFD (documented, not an error). Line ends
  written are `\n` only. A frame ends with one blank line.
- An event frame is written in field order `id`, `event`, `retry`, `data`, and each field appears only if
  present:
  `id: <id>\n` `event: <name>\n` `retry: <int>\n` then one `data: <line>\n` per line of the payload, then `\n`.
- Payload: a string is used as-is; otherwise `JSON.stringify(data)`. The payload is split on `\r\n|\r|\n`;
  every piece, including empty ones, becomes its own `data:` line. A client therefore receives the payload with
  line ends normalised to `\n`, which is documented. An empty string gives one `data: \n` line, so the event is
  still dispatched.
- Event names are non-empty and contain no CR, LF or NUL. `message` is allowed.
- `id` contains no CR, LF or NUL. Channel ids are `<epoch>-<seq>`. `epoch` is 8 base-36 characters, random per
  channel instance. `seq` is a decimal integer that starts at 0 and increases by 1 per `send`.
- Comment: `: <line>\n` per line of the text (split as for data), then `\n`. A comment with no text, or with `""`, is `:\n\n`.
- `retry` is a non-negative safe integer, written in decimal.
- Replay on connect, when the channel has replay enabled and `Last-Event-ID` is present:
  - If the epoch matches and the seq parses: send every buffered event with a greater seq, in order.
  - If the epoch differs (another process lifetime or another channel instance): send the whole buffer, since the
    client has seen none of it.
  - If the header does not match the `<epoch>-<seq>` shape: send nothing.

## Data layout
- Channel: a `Set` of live streams (insertion order = fan-out order). The hot loop is `send`: one encode, then
  one `for…of` over the set, a size check and an enqueue each. An event costs each client one shared reference;
  bytes are never copied per client (F5). The opener and heartbeat comment are shared module-level constants.
- Replay ring: a fixed-capacity ring of the encoded `Uint8Array`s. It holds seqs `[nextSeq − count, nextSeq)`
  contiguously, so replay finds its start index arithmetically, with no search. Its memory is bounded by
  `replay × event size`, shared by every client.
- Stream: one closure per client. Target ≤ 16 KB RSS per idle client, including Bun's socket (F5: ~9 KB bare).
- Heartbeat timers: one `setInterval` per stream (D5).

## Concurrency model
A single JS thread; all state is touched only in synchronous code. Close can be triggered re-entrantly: an
enqueue during fan-out cuts a stream off, which removes it from the set being iterated. Deleting the current
element of a `Set` during `for…of` is safe. `onEmpty` is deferred to a microtask, so no user callback runs
inside fan-out, `connect` or `close`. Channel streams are not exposed, so no user code runs during fan-out.

## Invariants
| # | Invariant | Runtime check | Test |
|---|-----------|---------------|------|
| I1 | Every frame parses back by the WHATWG algorithm to the same event/id/retry and the payload with line ends normalised | validation in encode | property test against the reference parser; differential test against `eventsource-parser` |
| I2 | A closed stream has no interval, no abort listener and no channel membership, and its request is finished | close is the only exit and is idempotent | spies on timer and listener add/remove over every close path (M2); membership (M3); `server.pendingRequests` returns to 0 |
| I3 | `channel.clients` equals the number of open streams it owns | register only open streams | asserted after churn, including pre-aborted requests and streams cut off during fan-out |
| I4 | A client never receives an event twice or out of order, including across replay | seqs are contiguous | e2e with `eventsource` and forced reconnects |
| I5 | Queued bytes per stream (excluding replay) never exceed `maxBuffered` + one chunk | `-desiredSize > maxBuffered` before enqueue | stalled raw-socket test; an event of `maxBuffered + 1` bytes reaches a reading client |
| I6 | Validation errors write nothing | validate first | tests check the stream is unchanged after a throw |

## Verification strategy
- **Reference parser** (`src/spec.ts`, M1; test helpers live in `src/` beside the tests and stay out of `files`): the WHATWG event-stream algorithm transcribed directly
  (BOM, CR/LF/CRLF, field parsing, the NUL rule for ids, digit-only retry). It is the oracle for I1.
  - Its own tests are known-answer cases quoted from the spec.
  - `eventsource-parser` is a second, independent oracle; the two must agree on every generated stream.
- **Property test** (M1): generated names, ids and payloads from an alphabet weighted towards `\r`, `\n`, `:`,
  a leading space, NUL, astral characters and empty strings. Valid inputs must round-trip and invalid ones must
  throw. The seed is printed so failures reproduce. Budgets: 2,000 cases per `bun test`; 200,000 at milestone
  close and in /harden (`TRICKLE_PROPS=long`).
- **End-to-end** (M1–M3): real `Bun.serve` on port 0, with four kinds of client:
  - `fetch` with the raw body, for byte-exact checks;
  - `eventsource@5`, imported explicitly (F6), for reconnect, `Last-Event-ID` and `retry`;
  - a raw `node:net` socket that never reads, for the slow client;
  - a small TCP relay in a test helper under `src/` that can cut one client's connection, for forced reconnects.

  Listeners: TCP, `unix:`, and a handler that passes `new Request(req)` (F2).
- **Leak checks** (M2): after 1,000 connect/disconnect cycles over every close path (the `"slow"` path driven by a
  reading client with a small `maxBuffered` and a synchronous burst, F8; real stalled sockets only in the
  release-time tests) and a `Bun.gc(true)`,
  `heapStats().objectTypeCounts` from `bun:jsc` for `ReadableStream` and `AbortSignal` must return to the
  baseline (±5), and `server.pendingRequests` must be 0.
- **Benchmark** (`bench/fanout.ts`): a server process and 4 client processes, as in F5. It reports KB per idle
  client, fan-out ms per event (p50 and max over 100 events) and delivery time to all clients.
  - M2: idle `createStream` clients only.
  - M3: adds the channel workloads.
  - Short budget: 1,000 clients. Long budget: 10,000 (milestone close and /optimize).

## Performance workloads & targets
| Workload | Size | Target |
|----------|------|--------|
| Idle clients | 1k / 10k | ≤ 16 KB RSS per client |
| Broadcast of a ~150 B event | 10k clients | ≤ 5 ms server time; all delivered ≤ 500 ms (localhost) |
| Burst: 1,000 × 150 B sent in one synchronous loop | 1k reading clients | none cut off (150 KB < 1 MiB, F8) |
| Adversarial: 1 stalled client + 999 readers | 1k | stalled client released ≤ 10 s; reader delivery within 2× the baseline |
| Churn: connect/disconnect | 10k cycles | object counts back to baseline; JS heap growth ≤ 1 MB (M2 amendment A2: RSS is allocator noise) |

## Decision Log
| # | Choice | Alternatives | Why | Status |
|---|--------|--------------|-----|--------|
| D1 | Two shapes: stream and channel | either one alone | user | LOCKED |
| D2 | Server only, single process, cut off slow clients, replay opt-in, one channel per topic | client, pub/sub, drop events, default replay | user | LOCKED |
| D3 | The API takes the `server` and calls `server.timeout(req, 0)` | heartbeat only | user | LOCKED |
| D4 | Default heartbeat 5,000 ms everywhere, written on every tick | 15 s (brief); 15 s with a 5 s unix branch; skip ticks after writes | F2: `server.timeout` silently fails on unix and on cloned requests, so only a heartbeat under 10 s guarantees G2. Skipping ticks doubles the worst gap. Cost: 3 B per 5 s per client. User approved overriding the brief's 15 s | LOCKED |
| D5 | One `setInterval` per stream | one shared timer per interval walking a set | simpler. Switch if the M2 idle benchmark misses 16 KB per client | OPEN |
| D6 | Handle-style `createStream` returning `{response, send, …}` | callback or async-generator style (Hono, Elysia) | the channel needs a push handle; a callback adds error-handling surface | OPEN |
| D7 | Channel ids `<epoch>-<seq>`, random epoch per instance | plain integers (old package) | plain integers replay the wrong events after a restart or a recreated channel. Multi-instance seam (brief): a future adapter supplies a shared epoch and seq source, so the id format does not change | OPEN |
| D8 | A closed channel's `connect` returns 204. README shutdown order: `server.stop()` (stop accepting), then `channel.close()`, then await the stop | 503; 200 and end immediately (client retries forever) | 204 is the spec's "stop"; the shutdown order keeps reconnects off the closing process | OPEN |
| D9 | `onEmpty` hook; no keyed registry. The README recipe deletes after a grace period (`setTimeout` in `onEmpty`, cancelled on the next connect), so replay survives short outages | built-in registry; built-in grace option | smallest API that serves scenarios 3 and 4 together | OPEN |
| D10 | `maxBuffered` default 1 MiB | 64 KiB (old package) | F8: a synchronous burst fills the queue before any drain; 64 KiB cuts off healthy readers at ~430 events per tick. Bytes are shared across channel clients; the per-chunk queue records (~40 B each) are not. The README sizing notes give both worst cases | OPEN |
| D11 | Slow-client cut-off: `server.timeout(req, 1)` + `controller.error()`. Graceful close: `server.timeout(req, 5)` + `controller.close()` | `controller.close()` alone (old package) | F9/F10: close and error alone never release a stalled socket; the re-armed timeout only fires when the client makes no progress | OPEN |
| D12 | `stream.send` returns a boolean; `channel.send` throws when closed | throw in both or neither | a disconnect is a client race; sending on a closed channel is a programmer error | OPEN |
| D13 | Test oracles: own WHATWG parser, `eventsource-parser`, `eventsource@5` (dev only) | spec-only tests | independent implementations catch misreadings our own parser would share | OPEN |

## Delegated decisions
- Error message wording. M1, M3. Constraint: the error classes are as in Behaviour.
- The internal hook between channel and stream. M3. Constraints: not exported from `index.ts`; it offers a
  write with the limit check, a replay write that skips it and adds to the credit, and an owner-removal callback;
  no byte copies.
- The property-test generator. M1. Constraint: failures reproduce from the printed seed.

## Risks & mitigations
- **Bun changes idle-timeout behaviour**: the F1/F2/F9 tests run in CI and fail loudly if it does. D4 and D11
  are revisited then.
- **A reconnecting client whose last id is older than the ring** silently misses events (a non-goal). The
  README says to size `replay` to the longest expected outage, or to refetch state on `open`.
- **Proxies buffering, or gzip**: a README section with nginx, Caddy and Cloudflare notes, plus the
  `X-Accel-Buffering` header.
- **`server.stop()` waits for open streams**: README shutdown order (D8). Standalone streams are the app's to
  close, or the app uses `server.stop(true)`. With `idleTimeout: 0` on a unix listener, stalled sockets are
  never released; the README warns about it. A test confirms the shutdown order completes with one stalled
  client present.
- **Benchmark misses targets**: apply D5's rule first, then profile with /optimize before changing interfaces.

## Milestones
### M1: one stream, end to end
Goal: `createStream` and `encode` complete; brief scenario 1 works.
Builds: encode, stream (without heartbeat or the slow-client limit), `index.ts`, the reference parser, the
property test, package metadata, README skeleton with Install.
Acceptance:
- A handler that sends 10 `progress` events and closes: the raw fetch client gets exactly those 10 frames,
  byte-exact, after the `:\n\n` opener, then end-of-stream.
- The property test passes at both budgets, and the parser differential test agrees.
- A 15 s quiet stream on TCP stays open (F1).
- A client disconnect closes the stream with `signal.reason === "client"`.
Workloads: none.
Status: done (milestone-1)

### M2: streams that survive the real world
Goal: heartbeat (D4), slow-client cut-off (D11) and leak-free close paths.
Acceptance:
- Default options keep a stream open for 30 s on TCP, on a unix listener and behind `new Request(req)`. On the
  unix listener, one event is sent 100 ms after every third heartbeat tick (M2 A3: events every 5 s would keep
  it open on their own).
- A stalled raw-socket client is released (`server.pendingRequests` back to 0) within 10 s on TCP, and within
  16 s on a unix listener and behind `new Request(req)`, while a reading client keeps receiving (G6, I5).
- `close()` on a stalled client below its limit releases it within 10 s on TCP. `close()` on a reading client
  delivers everything queued.
- An event of `maxBuffered + 1` bytes reaches a reading client.
- I2 holds after 1,000 cycles over every close path. The leak and churn checks pass.
- The idle benchmark at 1k and 10k is ≤ 16 KB per client, or D5's fallback is applied.
Workloads: idle, churn, stalled-client.
Status: done (milestone-2)

### M3: channels, replay, and scale
Goal: `createChannel` with typed events, replay, `onEmpty` and `using`. Brief scenarios 2–5 pass. Benchmark at
10k. README complete. Tag `v0.1.0`.
Acceptance:
- Scenario 2: 3 `eventsource` clients each receive every `update`; an idle 2-minute connection stays open.
- Scenario 3: the README per-user recipe. A send reaches only that user, and after the grace period with no
  clients the Map is empty. Pre-aborted connects leave `clients` at 0 and still trigger `onEmpty`.
- Scenario 4:
  - the relay cuts an `eventsource` client off, 5 events are sent, and it reconnects and receives exactly those
    5 once, in order (I4);
  - a replay larger than `maxBuffered` arrives in full, even with a live event and a heartbeat in the same tick;
  - after a channel is recreated, a stale `Last-Event-ID` gets the whole new buffer.
- Scenario 5: a stalled client is cut off without delaying the others. With a second stalled client still below
  its limit, the README shutdown order completes with
  both clients present.
- The benchmark meets G4 at 10k clients. `bun check`, `oxlint` and `oxfmt --check` are clean.
Workloads: all rows of the table.
Status: done (milestone-3)

## Review history
- Round 1 (5 critics): 41 findings. 19 fixed, 5 cut to intent or left to milestone plans, 3 rejected, 0 asked.
  - Fixed: the slow-client cut-off released no sockets (spike F9: `timeout(req, 1)` + `error()`); the size rule
    killed big events and replays; the heartbeat skip doubled gaps; `server.timeout` fails on cloned requests
    (F2 spike, so the heartbeat is now 5 s everywhere); a synchronous burst overflowed 64 KiB (F8, default now
    1 MiB); closed streams were registered on connect; `onEmpty` timing; replay lost by the per-user recipe;
    the shutdown order; `interface` event maps; `signal.reason`; heap-count leak oracle; idle benchmark moved to M2.
  - Rejected: making the closed-channel 204 a user question (the shutdown order resolves it); per-request
    stream tracking for `server.stop()` (documented instead); and a spike on idle-timeout granularity
    (unnecessary once heartbeats never skip).
- Round 2: 14 findings. 9 fixed, 2 rejected, 3 duplicates.
  - Fixed: graceful close stranded stalled clients (spike F10: `timeout(req, 5)` + `close()`); G6 scoped to
    what F10 measured on unix and cloned requests; a replay credit, so a large replay is not cut off by the next
    live write; one pending `onEmpty`; payload types unconstrained (interfaces failed); the D10 rationale.
  - Rejected: capping replay bytes at `maxBuffered` (the credit is simpler for users); tracking stream bytes for
    the `createStream` worst case (README sizing notes instead).
- Closing check: 1 blocker (replay credit never shrank) fixed. Applied: credit shrink rule, the multi-instance seam
  in D7, `ServerLike.url` cut, the dead re-entrancy text cut, safe-integer options, header precedence, unconstrained
  default payloads, leak-test driving. Spike: graceful close releases stalled clients on unix and cloned requests
  (~11 s) and after `server.stop()` (F10). The user approved the 5 s heartbeat (D4 LOCKED).
- M1 amendment A2: the `"client"` close also calls `controller.close()`. Without it a pre-aborted stream's body
  never ended (found by the M1 critics, confirmed on Bun 1.4.5).
- M1 amendment A1: tests and test helpers live in `src/`, as in ratchet. `HeadersInit` is written `Bun.HeadersInit`,
  because the tsconfig has no DOM lib.
- M2 amendment: the churn target is JS heap growth ≤ 1 MB, not RSS ≤ 2 MB; measured RSS swings ±4 MB with no
  trickle code involved (perf-log, M2 churn).
- M2 amendment A3: the unix G2 event comes after every third heartbeat, so the test fails without the heartbeat.
- M2 amendment A4: the stream's `highWaterMark` is 0 and the slow check compares `-desiredSize` with
  `maxBuffered`. A 1 MiB mark made Bun reserve ~6 KB per idle client; 1k clients went from 19 to 12.3 KB each.
- blueprint final
