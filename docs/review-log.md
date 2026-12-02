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
