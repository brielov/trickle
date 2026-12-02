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
