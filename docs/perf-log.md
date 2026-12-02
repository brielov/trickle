# Performance log

## Guard: milestone 1
Machine: Linux, 24 threads. M1 defines no workloads (architecture plan: "Workloads: none") and there is no
earlier milestone to compare against, so guard mode ran only the regression gate, which has nothing to
compare yet. Notes for M2/M3: every frame is encoded once into a Uint8Array and enqueued by reference; the
shared opener constant is reused for the opener and for empty comments.

Kept: none. Deferred: none.
