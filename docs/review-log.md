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
