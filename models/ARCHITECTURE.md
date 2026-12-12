# glidefs-models

Stateright models of GlideFS storage protocols. The arbiter for the storage layout: a property here is checked against the code
production runs, not a copy of it.

## What is protocol-free (the harness)

* `src/store.rs`: the object store as the documented S3 Standard contract (`glidefs/tests/store_contract/spec.rs`, C1-C16). Per-key
  linearizable PUT/GET/DELETE with create-only and If-Match; one etag per version, kept across a delete. A LIST is not atomic: it begins
  (first page issued), then answers; a key present for the whole LIST is in every answer, a key written, rewritten or deleted since
  the LIST began may or may not be. Pages are in ascending key order. A multipart upload appears at its completion, a separate step.
* `src/harness.rs`: the world (store, requests in flight, actors, recorder) as a Stateright `Model`. **An actor reaches the store only
  through `Move::Call(Op)`: one key, or one LIST page.** There is no call that reads a class of objects, so a model cannot assume the
  atomic multi-root read that made Theorem G false (V4-REVIEW s2). Each call has its own life: it lands (the linearization point),
  its reply may be lost, its caller may give up and it may still land later or never; an actor can be killed at any step with its
  calls still in flight, and restarted.
* `src/recorder.rs`: P1..P5 and the liveness hook L1, read from the store's truth and the acks actors report.

| property | meaning |
|---|---|
| P1 | no pack a committed root (manifest, snapshot, a fork child past its recheck) names is missing |
| P2 | no acked write is lost |
| P3 | at most one live writer per fence token |
| P4 | a pack nothing names, holds, or marks is never named again |
| P5 | etags per key and the store's version count only grow |
| L1 | (`Bounds::liveness`) a run that ends leaves no pack nothing names, holds or marks |

## What is a protocol (`src/gc.rs`)

Today's pack GC and the processes racing it: writer (marker, pack, claims check, manifest commit, drop), forker, cutter, purger and N
collectors. Every decision is a call into `glidefs_kernels::gc_liveness` (`scan_after`, `gc_action`, `delete_decision`,
`marker_reclaimable`, `upload_verdict`, `fork_verdict`, `claim_removable`). A mutant of a kernel (`--features
glidefs-kernels/mut_x`) is a mutant of the model: `tests/gc_mutants.rs` shows three go red.

`CORRESPONDENCE.md` is the table from each step to the production line it stands for. `tests/correspondence.rs` fails when an anchor
moves or the file is stale (`UPDATE_CORRESPONDENCE=1` rewrites it).

## Abstractions (each over-approximates production)

* A pipelined caller (16 GETs in flight) is a caller that issues them one at a time in every order.
* A decision an actor makes from what it has read is folded into the step before its next call: it touches nothing but the actor.
* A reply handed over at landing is the same as one handed over at the actor's next turn.
* The collector's lease is a unique pass token; its expiry only skips steps.
* A cut copies the stored head, not the node's in-memory manifest. A writer's fence is its manifest's `fence` field.

## Running

`~/.cache/tmp/model-run-aws.sh --worktree <wt> --name <n> -- -p glidefs-models -- --nocapture`. `bug_repro_*` tests PASS while the
bug exists (they assert the counterexample is found and print it); the day today's collector stops losing the pack, they go red and
are deleted. State counts print with each run.
