# Milestone 1: one stream, end to end

## Goal
`createStream(req, server)` serves one client with spec-exact frames. A handler can push events, comments and
an opening `retry`, close gracefully, and learn when the client leaves. Brief scenario 1 passes.

## Scope
Builds: `src/encode.ts`, `src/stream.ts`, `src/index.ts`, the reference parser and its oracle tests, package
metadata and tooling, a README with Install and a first usage section.

Not in M1 (from the architecture plan): heartbeat and `heartbeat` option (M2), the slow-client limit, the
`maxBuffered` option and the `"slow"` reason (M2), channels and replay (M3). `ServerLike`, `CloseReason`,
`StreamOptions` and `SSEStream` ship with only the members M1 implements; M2 and M3 extend them.

## Current state
At plan time, a fresh `bun init` (Bun 1.4.5): `index.ts` (a hello-world placeholder), `README.md`, `package.json`
(`"name": "sse"`, peer `typescript ^7`), `tsconfig.json` (strict, `noUncheckedIndexedAccess`), `CLAUDE.md`,
`.gitignore`. Nothing is committed except `docs/`. Conventions come from ratchet: `src/*.test.ts` next to the
source, `.oxlintrc.json` (correctness = error, type-aware), `.oxfmtrc.json` with defaults, MIT `LICENSE`,
`files` allowlist.

## Design

### Files
```
src/index.ts          public exports only
src/encode.ts         pure: fields → Uint8Array; validation
src/stream.ts         createStream
src/spec.ts           test-only: WHATWG event-stream parser (reference oracle); excluded from `files`
src/encode.test.ts    known answers, property test, differential test against eventsource-parser
src/spec.test.ts      known-answer tests for the reference parser itself
src/stream.test.ts    end-to-end against real Bun.serve
```
`index.ts` at the root is deleted; `package.json` points `exports`, `module` and `types` at `./src/index.ts`.
Tests sit beside the source, following ratchet, rather than under the `tests/` folder the architecture plan
names (amendment A1).

### Public surface after M1
```ts
export type JsonValue = string | number | boolean | null | { toJSON(): unknown }
  | JsonValue[] | { [key: string]: JsonValue }
export type EventMap<E> = { [K in keyof E]: unknown }
export interface ServerLike { timeout(request: Request, seconds: number): void }
export type CloseReason = "client" | "closed"
export interface StreamOptions { retry?: number; headers?: Bun.HeadersInit }
export interface SendOptions { id?: string; retry?: number }
export interface SSEStream<E extends EventMap<E> = Record<string, unknown>> extends Disposable {
  readonly response: Response
  readonly closed: boolean
  readonly signal: AbortSignal
  send<K extends keyof E & string>(event: K, data: E[K], options?: SendOptions): boolean
  comment(text?: string): boolean
  close(): void
}
export function createStream<E extends EventMap<E> = Record<string, unknown>>(
  request: Request, server: ServerLike, options?: StreamOptions): SSEStream<E>
```
`JsonValue` is exported for users who want to type their own payloads; trickle's signatures do not use it.

### encode
Three functions, each returning one complete frame (ending in a blank line):
- `encodeEvent(event, data, options?)`: the fields in the order `id`, `event`, `retry`, `data`.
- `encodeComment(text?)`.
- `encodeRetry(ms)`: the opening frame when `retry` is set.

The opener `:\n\n` is a module-level constant. Every rule in the architecture plan's Data formats section
applies exactly:
- `data` is split on `/\r\n|\r|\n/`; a string is used as-is and anything else is `JSON.stringify`'d.
- An empty string gives `data: \n`.
- A comment is `: <line>` per line; with no text, or with `""`, it is `:\n\n` (the opener constant).
- Validation runs first and throws:
  - `TypeError`: an empty event name; CR, LF or NUL in an event name or id; `JSON.stringify` returning
    `undefined`; an id or event that is not a string; a comment text that is not a string.
  - `TypeError`: a `retry` that is not a number. `RangeError`: a number that is not a non-negative safe
    integer.

  `JSON.stringify`'s own errors propagate unchanged (a cycle or a BigInt gives `TypeError`; a throwing
  `toJSON` gives its own error). An option field set to `undefined` counts as absent.

### stream
`createStream(request, server, options)`:
1. Validates the options (`retry` as above; `headers` is passed to `new Headers`, which throws `TypeError` on
   bad input).
2. Calls `server.timeout(request, 0)`.
3. Builds a `ReadableStream<Uint8Array>` whose `start` keeps the controller and enqueues the opener (`encodeRetry`
   if `retry` is set, otherwise `:\n\n`). Queuing strategy: `ByteLengthQueuingStrategy` with a 1 MiB `highWaterMark` (A3; M2 makes it
   `maxBuffered`). `cancel` → close `"client"`.
4. Adds a `{ once: true }` abort listener on `request.signal` → close `"client"`. If the signal is already
   aborted, it closes `"client"` straight away (the response body is then the opener and end-of-stream).
5. Returns the handle. `response` is a 200 response. The user's headers are applied first; then the four
   trickle headers are `set`, so they win (Headers compares names case-insensitively).

Close is one function, `close(reason)`. If the stream is already closed it does nothing. Otherwise it marks the
stream closed, removes the abort listener, aborts `signal` with the reason, and then:
- for `"closed"`: first calls `server.timeout(request, 5)`;
- for both reasons: `controller.close()`, so a pre-aborted stream's body ends after the opener.

Controller errors are caught and ignored only around `controller.close()`. The stream may already be cancelled
there, and a stream that is gone is the outcome close wants.

`send` and `comment` validate by encoding first, so invalid arguments throw even on a closed stream. If the
stream is closed they return `false`. Otherwise they enqueue and return `true`. An enqueue that throws means the
stream was cancelled concurrently, so it closes `"client"` and returns `false`.

`[Symbol.dispose]` is `close()`.

## Data layout
One closure per stream: the controller, the closed flag, the `AbortController`, the abort listener, the request
and the server. Nothing is hot in M1.

## Invariants & verification
- I1: the reference parser `src/spec.ts` transcribes WHATWG HTML §9.2.6 ("Interpreting an event stream") and
  the dispatch steps. It handles BOM stripping, CR/LF/CRLF line ends, comments, field/value splitting with one
  leading space removed, `data` buffering with the trailing LF removed, `event`, `id` (ignored if it contains
  NUL), `retry` (digits only), and dispatch on a blank line, skipping events with empty data. It returns
  `{ events: {type, data, lastEventId}[], retries: number[] }`: every accepted retry, in order, so a mangled
  retry followed by a correct one is still caught.
  - `spec.test.ts`: known answers from the spec's examples, plus one case for each rule above, so the oracle
    itself is checked.
- Property test (`encode.test.ts`):
  - A seeded PRNG (mulberry32; the seed is printed on failure) generates event names, ids, payloads and
    comment text. Characters are drawn from a weighted alphabet: `\r`, `\n`, `:`, space, NUL, `é`, `😀`,
    `a`–`z`, and empty strings.
  - Valid inputs (concatenated frames, after the opener) must parse back to the same type and lastEventId,
    with data equal to the input with `\r\n|\r` mapped to `\n`. Payloads include non-strings (objects, arrays,
    numbers, `null`), which must equal `JSON.stringify(x)`.
  - Invalid inputs must throw the class named above.
  - Generated strings are made well-formed (`toWellFormed()`), because lone surrogates become U+FFFD by
    design.
  - Budgets: 2,000 cases by default, 200,000 with `TRICKLE_PROPS=long`.
- Differential: the same generated byte streams also go through `eventsource-parser`, chunked at random byte
  boundaries and decoded with one streaming `TextDecoder`. The last id is carried through `onId` and the type
  is `event ?? "message"`; then its events must equal the reference parser's.
- I6: after each validation throw, `closed` is false. One valid sentinel event and `close()` follow, and the
  whole body must equal the opener plus the sentinel frame.
- End-to-end (`stream.test.ts`, real `Bun.serve({ port: 0 })`, raw `fetch` reader):
  1. Scenario 1: 10 `progress` events, then `close()`. The bytes are exactly `:\n\n` followed by the 10 frames,
     then end-of-stream. `signal.reason === "closed"`, and `server.pendingRequests` is 0.
  2. With `retry: 3000`, the first bytes are `retry: 3000\n\n`.
  3. Headers: user headers present; a user `Content-Type: text/plain` is overridden.
  4. Client abort: `signal` aborts with `"client"`; later `send` returns `false`.
  5. Pre-aborted request (a `Request` built with an already-aborted signal): `closed` is true right away, and
     the body is just the opener.
  6. Idle: a stream that sends nothing stays open for 15 s on TCP (F1), and an event sent at 15 s arrives. A
     control stream in the same test, made with a no-op `ServerLike`, must be reset before then, which proves the
     test can fail.
     This test is long and is marked as such; it runs in the default suite.
  7. `using`: disposing at the end of a block closes the stream.

## Performance workloads
None (per the architecture plan).

## Decision Log
| # | Choice | Alternatives | Why | Status |
|---|--------|--------------|-----|--------|
| M1-D1 | Tests beside source (`src/*.test.ts`); the oracle is `src/spec.ts`, excluded from `files` | `tests/` (architecture plan) | ratchet's convention; the user's codebase style wins | OPEN |
| M1-D2 | encode exposes three frame functions, not a generic field writer | one `frame({...})` | three call sites, each with a fixed shape; no option bag to validate | OPEN |
| M1-D3 | A pre-aborted request still gets a 200 response with only the opener | throw, or return 499 | createStream never fails on client state; matches "created closed" in the architecture plan | OPEN |

## Risks & mitigations
- The idle test takes 15 s: accepted, since it guards the core promise. If the suite exceeds 30 s overall,
  move it behind `TRICKLE_SLOW=1` and run it at milestone close.
- `eventsource-parser`'s line-ending and BOM handling may differ from the spec. If the differential test
  disagrees, settle it against the spec text and record the result. If the dependency is wrong, keep it only
  for the cases where it is right.

## Checkpoints
1. **Tooling and package.**
   - `package.json`: name `trickle`, version `0.0.0`, MIT, `exports`/`module`/`types` → `./src/index.ts`,
     `files` as an explicit allowlist (each milestone adds its module), `engines.bun >=1.4.0`, scripts `test`/`check`/`lint`/`format`. Dev deps: `@types/bun`,
     `oxlint`, `oxlint-tsgolint`, `oxfmt`, `eventsource-parser@4` (`eventsource@5` arrives with M3's tests).
   - `.oxlintrc.json` and `.oxfmtrc.json` as in ratchet, `LICENSE`. Delete `index.ts`.
   - Acceptance: `bun install`, `bun check`, `bunx oxlint` and `bunx oxfmt --check` all succeed on an empty
     `src/index.ts`.
2. **Reference parser.** `src/spec.ts` and `src/spec.test.ts`. Acceptance: every known-answer test passes.
3. **encode.** `src/encode.ts` and `src/encode.test.ts`. Acceptance: the known-answer frames are byte-exact;
   the property test and the differential test pass at both budgets.
4. **stream.** `src/stream.ts`, `src/index.ts` and `src/stream.test.ts`. Acceptance: e2e cases 1–7 and I6 pass.
5. **README.** Install (`bun add github:brielov/trickle#v0.1.0` once tagged), a scenario-1 usage example, the
   wire-format notes (line ends normalised, U+FFFD for lone surrogates, the response must be returned).
   Acceptance: the example is copied into a test and runs.

## Amendments
- A1: tests live in `src/*.test.ts`, not `tests/` (M1-D1).
- A2: both `"client"` and `"closed"` call `controller.close()` inside an ignore-errors guard (M2's `"slow"` keeps
  `controller.error()` alone, because `error()` throws after a close and F9 needs it). This clarifies
  the architecture's "client: nothing more to do". Evidence: without it a pre-aborted stream's body never ends
  (all three critics, confirmed in Bun 1.4.5). `controller.close()` runs in a `finally` after
  `server.timeout`, so a throwing `ServerLike` cannot leave the response open.
- A3: the queuing strategy is `ByteLengthQueuingStrategy` with a fixed 1 MiB `highWaterMark`, which M2 turns
  into `maxBuffered`. A hand-written `size` function failed `bun check` under bun-types.
- A4: `eventsource@5` was dropped from M1's dev dependencies; M3 adds it with the tests that use it.

## Review history
- Round 1 (DRY-RUN, VERIFIER, FAILURE-MODES): 21 findings. 13 fixed, 3 duplicates, 1 cut, 4 rejected.
  - Fixed: the pre-aborted body never ended (A2); retry type errors; the 15 s idle test with a control; the
    comment rule `:\n\n`; the differential test's normalisation and streaming decoder; per-event retries in the
    oracle; the I6 sentinel; `finally` around close; `undefined` options count as absent; stale Current state.
  - Rejected: fixing the error check order (each invalid case breaks one field); N5 (the BOM risk is moot, the
    risk line stays as a note); `pendingRequests` after every case (asserted once, in scenario 1); moving
    `eventsource` (done instead).
- Round 2: all blockers confirmed fixed. 3 non-blocking fixes: step 3 aligned with A3, A2 scoped away from
  `"slow"`, and A2 carried into the architecture plan.
- Closing check: no blockers. Applied: `Bun.HeadersInit`, the comment-text TypeError, the pendingRequests
  assertion in case 1, and the form of the `files` allowlist. A1 and `Bun.HeadersInit` carried into the
  architecture plan.
- blueprint final
