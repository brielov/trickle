# trickle: brief

Tags: **[U]** stated by the user, **[P]** proposed by Claude and accepted with the brief.

## Problem
- [U] The SSE code lives in the `@suckless/sse` monorepo package, which is runtime-agnostic and published to npm. The user wants a standalone, Bun-first library like ratchet and rivet, installed from GitHub.
- [P] `@suckless/sse` silently loses clients on Bun. `Bun.serve` closes any stream that is quiet for 10s, and the package's default 15s keepalive comes too late (tested: reset at ~12s). Nothing in the ecosystem is Bun-first. Hono, h3 and Elysia stream to one client only and had abort bugs on Bun. better-sse has no replay. @fastify/sse is tied to Fastify and pre-1.0.

## Goals
- [U] Two shapes: a per-request stream that pushes events to one client, and a broadcast channel built on it.
- [P] Streams stay open on Bun with default settings: no silent drops at 10s.
- [P] Every byte written conforms to the WHATWG event-stream format, including multi-line data, CR/LF in input and ids.
- [U] Handles ~10,000 concurrent clients per process. [P] Proven by a benchmark before v1.
- [P] Small: one entry point, zero runtime dependencies, readable in one sitting.

## Non-goals
- [U] No client or parser. Browsers use `EventSource`; POST or custom-header clients bring their own parser.
- [U] No multi-instance broadcast in v1 (no Redis or pub/sub). [P] The design leaves a seam for it.
- [U] No Node or Deno support, and no npm publishing.
- [P] No persistent replay. History is in memory and lost on restart.
- [U] `@suckless/sse` is left unchanged; trickle does not migrate or deprecate it.

## Scenarios
1. [P] **Progress stream.** A handler calls the per-request API with `(req, server)`, pushes ten `progress` events and ends. The client gets all ten in order, then the stream closes cleanly.
2. [P] **Live dashboard.** One channel and 3 browser tabs. `channel.send("update", {count})` reaches all three. A tab stays idle for 2 minutes with no events and is still connected, because the heartbeat and server timeout are handled.
3. [P] **Per-user notifications.** One channel per user id. A send reaches only that user's tabs. When the last tab closes, the channel can be dropped, so memory does not grow with past users.
4. [P] **Reconnect with replay.** Replay is set on a channel, the client's network drops, and 5 events are sent meanwhile. `EventSource` reconnects with `Last-Event-ID` and receives exactly those 5, once each, in order.
5. [P] **Slow client.** One client stops reading. After its buffer limit it is disconnected, other clients see no delay, and server memory stays bounded.

## Quality bar
- [U] ~10k concurrent clients per process. [P] A broadcast encodes once and fans out the same bytes. Memory per idle client is measured and reported.
- [P] Correctness over features. Encoder tests cover every field rule of the spec. Disconnects are detected through `cancel()`/abort, with no leaked timers or listeners (verified by a test).
- [U] Bun >= 1.4 (like ratchet), tested on current 1.4.x. Linux and macOS.

## Constraints and outside commitments
- [U] Name: **trickle**. Installed with `bun add github:brielov/trickle#vX.Y.Z`, never published to a registry.
- [U] Bun-only, like ratchet and rivet. [P] Matches their repo layout: TypeScript source shipped as-is, oxlint, oxfmt, `bun test`, and a README with an Install section.
- [P] License: MIT, like the user's other libraries.
- [U] Data is a string, sent as-is and split across `data:` lines, or a value, JSON-encoded. Event names and payloads are optionally typed through an event map.
- [U] Keep-alive: the API takes the Bun `server` and calls `server.timeout(req, 0)`. [P] Heartbeat comment every 15s by default (spec recommendation, under the 60–125s proxy timeouts). A comment is written as soon as the stream opens, so headers flush (Bun #48449).
- [U] Slow clients are disconnected, not buffered and not dropped from.
- [U] Targeting is one channel per topic. No per-client filters inside a channel.
- [U] Replay is opt-in, with a per-channel buffer size.
- [P] Headers: `text/event-stream`, `Cache-Control: no-cache, no-transform` and `X-Accel-Buffering: no`. The README warns about gzip middleware and proxy buffering.

## Prior art
- `@suckless/sse` 0.7.0 (MIT). Take: one-time encoding, backpressure disconnect, `using` disposal, replay ring. Avoid: 15s heartbeat with no `server.timeout`, JSON-only data.
- Bun SSE guide (`bun-types/docs/guides/http/sse.mdx`): async-generator `Response`, `server.timeout(req, 0)`, cancel on disconnect.
- better-sse 0.16.1 (MIT, last release Dec 2025): sessions plus channels, keep-alive. No replay history (issue #16).
- Hono `streamSSE`: abort bugs on Bun (#2049, #3032, #3064) and `\r` handling (#4028). Shows what to test.
- h3 `createEventStream`: `onClosed` didn't fire outside Node (#1478), and overlapping flushes duplicated or lost events (#1554).
- @fastify/sse 0.6.2: a write that never drains hangs (#54), and there is no graceful shutdown (#57). Disconnect is the safer policy.
- WHATWG HTML §9.2 server-sent events: field rules, ids with NUL are ignored, `retry` takes digits only, and a comment every ~15s is recommended.

## Riskiest assumptions
- **Bun closes quiet streams at 10s, and `server.timeout(req, 0)` or a heartbeat prevents it.** Tested on Bun 1.4.5: reset at 12s with defaults; held open 22s with either fix; `cancel()` fired on client abort.
- **A stalled client can be detected.** Tested: with a non-reading socket, `desiredSize` went negative after ~2–4 MB of kernel buffering, then kept falling. Disconnect-on-full is workable.
- **10k concurrent streams per process at acceptable memory and broadcast latency.** Not tested. Spike for /write-plan: 10k local clients (fd limit here is 524288), per-client RSS, and time to fan out one event.
- **`server.timeout` has no effect on unix-socket listeners (Bun #43816).** Not tested. Spike for /write-plan: confirm, and document that the heartbeat interval must stay under `idleTimeout` there.

## First version
[P] The per-request stream (send with event, data, id and retry, a comment, close), and a channel built on it (send, client count, close, `using` disposal). Optional replay buffer, heartbeat, slow-client disconnect, typed event map. README, encoder conformance tests, disconnect and leak tests, and a 10k-client benchmark. Nothing else.
