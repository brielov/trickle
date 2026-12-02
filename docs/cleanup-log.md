# Cleanup log

## milestone 1
Baseline: commit 1677f9f. Lines (source): encode.ts 73, stream.ts 129, index.ts 10. Runtime dependencies: 0; dev: 5. bun check: 0 errors; oxlint: 0 warnings. No benchmarks (M1 has no workloads).
- delete: tsconfig lost `jsx`/`allowJs` (no JSX or JS here) and now sets noUnusedLocals/Parameters, so `bun check` catches dead locals.
- dedupe: `createStream` builds its opening frame before `server.timeout`, which validates `retry` once; `checkRetry` is now private to encode. Covered by "invalid options throw before anything is set up".
- dedupe: encode tests share one seed and one list of bad retries (the property test and `test.each` must agree).
- flatten: `SendOptions` is declared once in encode.ts and re-exported; the `SendOptions = EventOptions` alias is gone.
- polish: the enqueue catch comment says what it guards (Bun teardown without cancel); README error list now complete.
- simplify: nothing to do.
- Full gate after review: 56 tests pass at TRICKLE_PROPS=long; bun check, oxlint, oxfmt clean. Lines (source): encode.ts 74, stream.ts 120, index.ts 9 (212 → 203).

## Milestone 2 (2026-12-02)
Baseline: 3d10a21 (checkpoint 4 review fixes). Behaviour and performance frozen.
- polish: every option is validated before the opening frame is built; conventions.md records the slow suite,
  public-surface controls, and paired leak checks.
- dedupe (auditor O1–O4): the real-server leak test uses `serve`/`get`/`within` from support.ts and one
  table of [path, reason, run] instead of two parallel records; the local listener set no longer shadows
  support's `listeners`. Mutation (closed skips the controller step) still turns it red.
- Kept: `until` in bench/fanout.ts beside `within` in support.ts (bench must not import test helpers; it
  throws with a message instead of returning false).
- Shipped source: src/stream.ts 125 → 163 lines, src/encode.ts 77; nothing removable found there.
- Full gate: 77 tests pass with TRICKLE_PROPS=long and TRICKLE_SLOW=1 (49 s); check, lint, fmt clean; idle 12.7 / 6.3 KB per client.

## Milestone 3 (2026-12-02)
Baseline: 0788e72 (checkpoint 4 approved). Behaviour and performance frozen.
Lines in scope: index.ts 10, encode.ts 83, stream.ts 237, channel.ts 129, support.ts 93, bench/fanout.ts 224;
tests channel 255, scenario 329, stream 392, survive 420. Runtime deps 0, dev deps 4 (eventsource new);
oxlint 0 warnings, bun check 0 errors.
- delete: nothing to do. bun check (noUnusedLocals/Parameters) and oxlint are clean; the auditor found every
  internal of stream.ts used by channel.ts or tests.
- dedupe: `inert` (a no-op ServerLike) was copied into three test files; one copy in support.ts now.
- flatten: nothing to do.
- simplify: the real-server leak test's `/channel` row left the [path, reason, run] table, whose reason it was
  never checked against; it is now a separate run, checked by `clients` and `pendingRequests`. Scenario tests:
  a dead `heartbeat !== 0` condition and a made-up "/a"/"/b" string replaced by a boolean.
- polish: nothing beyond the above.
- Review: CLEAN. Full gate: 103 tests pass with TRICKLE_PROPS=long and TRICKLE_SLOW=1 (171 s); check, lint,
  fmt clean. Shipped source unchanged by cleanup (326 lines without comments). Deferred to full pass: none.
