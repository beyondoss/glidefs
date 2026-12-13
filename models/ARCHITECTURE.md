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
* `src/recorder.rs`: P1..P14 and the liveness hook L1 (P9 is a state predicate over the wake reader, P11 over the store), read from the store's truth and the acks actors report.

| property | meaning |
|---|---|
| P1 | no pack a committed root (manifest, snapshot, a fork child past its recheck) names is missing |
| P2 | no acked write is lost |
| P3 | at most one live writer per fence token |
| P4 | a pack nothing names, holds, or marks is never named again |
| P5 | etags per key and the store's version count only grow |
| P6 | a `Creating` head inside the reap margin is never reaped |
| P7 | (v5.1) no two cuts of one volume name the same snapshot seq; the seq is `head_kernel::cut_slot` of the W-cut's published and the node's WAL counter |
| P8 | (v5.1) a cut's seq is above every earlier cut's of its volume, across a relocation (a fresh WAL counter) and a crashed cut that is cut again |
| P9 | (v5.1, DynamoDB) a wake read answers LineageLost for a spilled manifest only when the head read after the `m/` answered 404 still names that `m/` (`ddb_meta::after_404`; a lost re-read is unavailable, never lost) |
| P10 | (v5.1, DynamoDB) no head holds a manifest over `ddb_meta::INLINE_MAX` (8 KB) inline (`manifest_form`) |
| P11 | (v5.1, DynamoDB) no head names an `m/` that is missing: the `m/` is PUT before the head CAS and the collector never deletes one a head names |
| P12 | (v5.1) an image-index entry never changes kind: a tag never replaces a base's entry, nothing turns a tag into a base (`promote_plan::index_plan`, called by the model's `Tagger` and `Promoter`) |
| P13 | (v5.1) a promoted base's trailer names the snapshot it was copied from: its source incarnation is the source volume's (`promote_plan::trailer_source`, called by `Promoter`); the model's bases are no GC roots, so P10 checks the trailer only |
| P14 | (v5.1) a head of another fmt is never claimed or deleted by a purge that read it: `head_kernel::decode` refuses its fmt (T0.2 b), and the model's `Purger` decodes as production does |
| L1 | (`Bounds::liveness`) a run that ends leaves no pack nothing names, holds or marks |

## What is a protocol (`src/gc.rs`)

The pack GC and the processes racing it: writer (marker, pack, claims check, HEAD, flush lock, manifest commit, drop), forker, cutter
(flush lock, snapshot, epoch bump, take-back), purger and N collectors. Every decision is a call into `glidefs_kernels::gc_liveness`
(`scan_after`, `gc_action`, `delete_decision`, `marker_reclaimable`, `upload_verdict`, `head_verdict`, `copy_verdict`, `claim_removable`)
or `glidefs_kernels::gc_hop` (Theorem H: `epoch_stable`, `epoch_token`, `relist_next`, `needs_reread`). A mutant of a kernel (`--features
glidefs-kernels/mut_x`) is a mutant of the model: `tests/gc_mutants.rs` shows `mut_hop_no_relist` (fork chains), `mut_hop_today` (a cut
of a fresh clone) and `mut_g3_no_recheck` go red.

* **The flush lock** is the one thing an actor cannot see in the store: a writer's manifest commit and a cut hold their volume's lock
  (`Actor::holds_lock`, `wants_lock`); a step that takes it waits while another live actor holds it. It is why CE-C (a cut in flight while
  the volume drops the pack) is not reachable, and why `CutOrder::Unlocked` is red.
* **The collector's second scan** reads the copy epoch, scans, LISTs the manifests again and reads what it has not read at the listed
  version (a LIST shows each key's ETag: a key rewritten while it runs shows the version it had or has), and reads the epoch again.
* **Orders production does not have** (`CutOrder::BumpBeforeLand`, `Unlocked`, `Collector::epoch_late`) are red: `tests/gc_hop_chain.rs`
  `order_*` tests PASS when they find the loss. The ordering is not a kernel decision; `CORRESPONDENCE.md` ties each step to its production
  line, and the router/flush tests in `glidefs` pin the same order on the code.

Against `origin/main`'s collector (the `gfs-stateright` branch, which has no `gc_hop`) the hop chain, the two evacuations and the cut of a
fresh clone are red (`bug_repro_*`, 48, 53 and 46 steps); on this tree they are green.

`CORRESPONDENCE.md` is the table from each step to the production line it stands for. `tests/correspondence.rs` fails when an anchor
moves or the file is stale (`UPDATE_CORRESPONDENCE=1` rewrites it).

## Abstractions (each over-approximates production)

* A pipelined caller (16 GETs in flight) is a caller that issues them one at a time in every order.
* A decision an actor makes from what it has read is folded into the step before its next call: it touches nothing but the actor.
* A reply handed over at landing is the same as one handed over at the actor's next turn.
* The collector's lease is a unique pass token; its expiry only skips steps.
* A cut copies the stored head, not the node's in-memory manifest.
* A cut whose snapshot PUT is ambiguous is not acknowledged and not retried (production retries under the lock; fewer behaviours). A writer's fence is its manifest's `fence` field.

## Running

`~/.cache/tmp/model-run-aws.sh --worktree <wt> --name <n> -- -p glidefs-models -- --nocapture`. `bug_repro_*` tests PASS while the
bug exists (they assert the counterexample is found and print it); the day today's collector stops losing the pack, they go red and
are deleted. State counts print with each run.
