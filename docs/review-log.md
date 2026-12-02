# Review log

## Milestone 1

All checkpoint reviews approved in round 1; every non-blocking finding was fixed in review fixes (no open items).

Acceptance (milestone 1): ACCEPT, no failures. Fixed: bad request/server/options now throw a TypeError
naming the argument; README states close()'s effect on `signal` and what `"client"` covers. Not tested by
the tester: installing from GitHub (no tag pushed yet).

## Lessons (milestone 1)
- Finish the plan review (rounds, closing check, "blueprint final") before writing code; M1 code was started
  during round 1 and had to be reconciled with the plan afterwards.
- Every close path must end the ReadableStream (`controller.close()` or, for `"slow"`, `controller.error()`);
  a stream that is only marked closed never ends its body.
- Probe Bun before trusting a stream behaviour: idle timeout, `server.timeout` on clones, and graceful vs.
  error close all differed from what the docs suggest (architecture F1–F10).
- Give every slow or timing test a control that must fail (the idle test's no-op ServerLike).
- Oracles record every observation (all retries, carried ids), not just the final value; a last-value check
  hid mangled intermediates.
- Validate every public argument at the boundary with a message naming it; raw runtime errors confused the
  acceptance tester.
- bun-types has no DOM lib: write `Bun.HeadersInit`, and use `ByteLengthQueuingStrategy` rather than a
  hand-typed `size` function.

Acceptance (milestone 2): ACCEPT, no failures. Fixed: README says `heartbeat: 0` lets Bun's idle timeout drop
quiet unix/clone streams with reason "client", and that Bun's "timed out a request" warning on those
listeners is expected. Left: that warning cannot be silenced without `idleTimeout: 0`, which strands stalled
sockets; Bun offers no per-request release on unix or cloned requests (F2).

## Lessons (milestone 2)
- Probe Bun at the boundary you will ship, not a nearby one: `controller.error(reason)` is silent after the
  first read but prints the reason when the body fails before it; `highWaterMark` reserves native memory.
- Measure memory against a bare baseline before tuning: the 1k miss was Bun's mark-sized reservation, not
  the timer D5 suspected. Split the cost per component before applying a planned fallback.
- Gate leaks on the JS heap and on paired resources; RSS swings ±4 MB with no library code involved.
- Every slow test needs a control that fails without the protection; check it by mutation. Two of mine could
  not fail (unix events every 5 s kept the stream alive; a fixed byte count the kernel could absorb).
- `.then(ok, err)` does not catch a failure inside `ok`; use `.then(ok).catch(err)` for body reads.
- Run lint after the last edit, not before it; one commit failed the gate that way.

## Milestone 3

Checkpoints 1–3 approved in round 1 and checkpoint 4 in round 2; every non-blocking finding was fixed.

Acceptance (milestone 3): ACCEPT, no failures. Fixed in the README: `channel.send` returns nothing and sets
the ids itself; an error thrown by `onEmpty` is not caught; unknown options, `id` in `send` and `headers` in
`createChannel` are ignored (TypeScript flags them). Left for a later decision: rejecting unknown option keys
and an `id` passed to a channel's `send` at runtime would change the public API (plain-JS users silently lose a
misspelt `replay`). Not tested: installing `github:brielov/trickle#v0.1.0`, which exists once the user pushes
the tag.

## Lessons (milestone 3)
- Read a profile by sample count: Bun's `--cpu-prof-md` weights samples by wall time, so sleeps inflate the
  function that wakes up. `--heap-prof-md` is an exit snapshot, not an allocation profile.
- When a workload misses its plan, measure the cause before amending the plan; A1 first blamed starvation
  without counting ticks or bytes, and a reviewer had to ask.
- Benchmark harnesses need the same care as tests: three hangs (an open socket, a never-cancelled deadline, no
  deadline at all) and a stack overflow (`Math.max(...1M)`) were found only by running at other sizes.
- A shared `afterEach` cleanup closed resources of concurrent slow tests; concurrent tests own their cleanup.
- Assert every wait (`expect(await within(...)).toBe(true)`); an unchecked timeout lets a test run on a false
  premise. Make an e2e oracle prove its path (scenario 4 now records each connect's Last-Event-ID).
- Check a commit message with a trailer variable for the blank line; `$'\n\n'`, not "\n".
