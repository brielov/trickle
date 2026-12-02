# Conventions

Read before every checkpoint. Only what the code already follows.

## Layout
- One module per component in `src/`, named for its domain: `encode.ts`, `stream.ts`, `channel.ts`.
- `src/index.ts` re-exports the public surface only; internals (`opener`, `openPipe`) are not exported.
  A module shares internals with another below a comment that says so (`src/stream.ts`, "What follows").
- Tests sit beside their module as `src/<module>.test.ts`; test-only helpers live in `src/` too
  (`src/spec.ts`, `src/support.ts`) and stay out of the `package.json` `files` allowlist, which names each
  shipped file. Benchmarks live in `bench/`, one script with a mode per workload (`bench/fanout.ts idle`).

## Code
- Each module opens with a short comment: what it is and its core idea (`src/stream.ts`).
- Plain functions and closures over plain data; no classes (`createStream` returns an object literal).
- Validate at the boundary, once, before any state changes; encoding a frame is the validation
  (`createStream` builds its opening frame before calling `server.timeout`). Options objects go through
  `checkObject` and headers through `toHeaders`, so their errors name the argument.
- Error classes: `TypeError` for wrong types and malformed strings, `RangeError` for numbers out of
  range (`src/encode.ts`). Messages are plain sentences naming the argument.
- Never swallow an error silently: an empty `catch` carries a comment saying why the failure is the
  desired outcome (`close` in `src/stream.ts`).
- Shared byte constants (`opener`) are never mutated; they are enqueued by reference.
- Module-level constants are camelCase with a comment explaining the number (`drainSeconds`).
- Public types and members get a one-line doc comment; internals get comments only for "why".

## Tests
- Byte-exact expectations come from fixed strings or the reference parser, never from the encoder.
- Property tests use the seeded `rng` in `src/encode.test.ts`; budgets 2,000 by default and 200,000
  with `TRICKLE_PROPS=long`; failures print the seed (`TRICKLE_SEED` reproduces).
- End-to-end tests use real `Bun.serve({ port: 0 })`, stopped in `afterEach`; slow tests set an
  explicit timeout and include a control that proves they can fail (the idle test).
- Controls are committed tests through the public surface (an `inert` or filtering `ServerLike`, an
  unlimited `maxBuffered`), never a manual edit of the source.
- Tests that take seconds on real sockets run with `TRICKLE_SLOW=1`, concurrently, each on its own server
  from `src/support.ts`, which serves TCP, `unix:` and cloned requests alike.
- In-process streams use `inert` from `src/support.ts`. End-to-end clients are `eventsource@5`; `relay` in
  `src/support.ts` drops connections to force a reconnect. Each `within(...)` wait is asserted.
- A test file's shared `afterEach` cleanup serves only its sequential tests; concurrent slow tests clean up
  after themselves (`src/scenario.test.ts`).
- Leak checks pair each resource (interval handle, listener) instead of counting calls, and measure the JS
  heap, not RSS (`src/survive.test.ts`).

## Tooling
- `bun test`, `bun check`, `bunx oxlint`, `bunx oxfmt` (docs/ excluded). All clean before a commit.
