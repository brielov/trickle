# AGENTS.md

Guidance for agents working in this repository.

## Project

`trickle` is a small Server-Sent Events library for `Bun.serve`, installed from GitHub tags and never
published to a registry. Two entry points:

- `createStream(request, server, options?)`: one SSE response to one client.
- `createChannel(options?)`: a broadcast set of streams with typed events, optional replay by
  `Last-Event-ID`, and `onEmpty`.

The design is deliberately narrow: server only, single process, Bun >= 1.4, no runtime dependencies, no
Node fallback. A client that stops reading is cut off (`maxBuffered`), never waited for.

## Layout

- `src/encode.ts`: event-stream encoding and argument checks.
- `src/stream.ts`: the stream, and the internal pipe that channels open streams through.
- `src/channel.ts`: channels, ids (`<epoch>-<seq>`) and the replay ring.
- `src/index.ts`: the public surface; nothing internal is exported.
- Tests beside each module (`*.test.ts`); `src/spec.ts` and `src/support.ts` are test-only helpers.
- `bench/fanout.ts`: the memory and fan-out benchmarks.
- `docs/`: the architecture plan, milestone plans, and logs. `docs/architecture.md` records the Bun
  behaviours the design relies on (F1–F10); read it before changing how streams close or time out.

## Rules

- Use `bun` commands only. No runtime dependencies.
- Probe Bun's real behaviour before relying on it; several behaviours here were found by probing, not
  documented.
- Every public argument is validated at the boundary, before any state changes, with an error naming it.
- Follow `docs/conventions.md`.

## Checks

```sh
bun test                 # fast suite
TRICKLE_SLOW=1 bun test  # plus the real-socket scenarios (~3 minutes)
bun check
bunx oxlint
bunx oxfmt --check
```
