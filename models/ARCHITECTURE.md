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
| P6 | a `Creating` head inside the reap margin is never reaped (the margin is the axiom `create_within_margin`: a live create finishes or abandons within `CREATING_REAP_MS` of the collector's first sight, collector clocks within `REAP_MARGIN_MS`; safety does not rest on it: a reaped create fails at its conditional `Live` write, `v51::slow_fork_reaped`) |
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
(flush lock, snapshot) and the self-tag (a manifest overwritten under the lock), purger and N collectors. Every decision is a call into `glidefs_kernels::gc_liveness`
(`scan_after`, `gc_action`, `delete_decision`, `marker_reclaimable`, `upload_verdict`, `head_verdict`, `copy_verdict`, `claim_removable`)
`glidefs_kernels::gc_scan` (`scan_after`, `record_begins`, `record_stands`). A mutant of a kernel (`--features
glidefs-kernels/mut_x`) is a mutant of the model: `tests/gc_mutants.rs` shows `mut_scan_heads_last` (the hop chain, an evacuation chain, a cut
of a fresh clone) and `mut_g3_no_recheck` go red.

* **The flush lock** is the one thing an actor cannot see in the store: a writer's manifest commit and a cut hold their volume's lock
  (`Actor::holds_lock`, `wants_lock`); a step that takes it waits while another live actor holds it. It is why CE-C (a cut in flight while
  the volume drops the pack) is not reachable, and why `CutOrder::Unlocked` is red.
* **The collector's second scan** PUTs its pass record, reads the heads, the snapshots and the manifests in `gc_scan::scan_after`'s order,
  reads the record back, decides, deletes, and deletes the record. A record that did not begin the pass, or is gone, keeps every pack.
  The model has no snapshot removal (the `p/` pass owns it, deferred by the record; `gc_pass`'s own model is `v51.rs`).
* **Orders production does not have** (`CutOrder::Unlocked`) are red: `tests/gc_scan_chain.rs` `order_*` tests PASS when they find the
  loss. The ordering is not a kernel decision; `CORRESPONDENCE.md` ties each step to its production line, and the router/flush tests in
  `glidefs` pin the same order on the code.

`CORRESPONDENCE.md` is the table from each step to the production line it stands for. `tests/correspondence.rs` fails when an anchor
moves or the file is stale (`UPDATE_CORRESPONDENCE=1` rewrites it).

## The live handoff (`src/handoff.rs`, `tests/handoff.rs`)

A predecessor, its successor(s), the guest, the disk, the store's head, the kernel's two flock slots, the ublk device and the faults
(a process killed at any step, a power loss, a supervisor restart), as one Stateright model. It does not use the store harness: the
handoff reads the store at one point (the takeover's manifest read) and the head is a number. Every decision is a call into
`handoff_phase` (`enter`, `exit`, `freeze`, `cut`, `unfreeze`, `flush_enter`, `takeover_verdict`, `abort_verdict`, `abort_quiet`,
`gate_after`, `revival_complete`, `revival_ended`, `recover_verdict`, `finish_not_served`, `end_reopens`), `durability::freeze_verdict` and `wal_lock` (`observe`, `claim`); the steps are the
`Ho*` rows of `CORRESPONDENCE.md` (`src/handoff_sites.rs`).

| property | meaning |
|---|---|
| H1 | at most one live daemon is reachable by the guest and admits a write or a store PUT, across handoff, abort, crash, restart and two handoffs in a row |
| H1b | a live successor past PREDS_DEAD (replaying, recovered, waiting for COMMIT) is the only daemon admitting a write or a PUT (its replay writes the shared files; since FINDING-1 the successor itself admits none before COMMIT, so H1 alone no longer sees a predecessor reopened beside an unreaped successor) |
| H2a | no append is made from a view that lacks an earlier append, and every writer has applied every acknowledged write; a power loss owes only what a FLUSH covered |
| H2b | a writer holds the store's head: the manifest it serves is current |
| H5 | the writer mark (bug 22): a writer's directory owns the head's mark. An attach decides through `cache_loss::attach_verdict` and sets the mark in `head_kernel::step_fresh` (Seize), a drain that published everything clears it (Clear), a lost directory (`DiskLoss`: every process and byte not published) makes the cold open refused and loud, never served empty (H2a sees `mut_cache_loss_today`, which is main: no mark, red); a handoff successor shares the directory, so its attach is `Replay` and the mark stays. The first daemon's head is born with its mark (`birth`, `head_kernel::create`, bug 23; `mut_create_births_no_mark` red). The liveness partner is the kernel's `cache_loss::lemma_a_delivered_drain_clears_the_mark_in_rank_steps` (and `lemma_a_delivered_drain_lets_a_fresh_attach_proceed`): the ranking `drain_rank`, the bound `k >= drain_rank`, under the fairness axiom DRAIN-DELIVERED (`drain_delivered`, a `requires` on the write sequence); the model's `Drain` step is that delivery. The end-state corollary `lemma_a_delivered_drain_ranks_the_head_down_and_a_fresh_attach_proceeds` is NOT a strictly-falling-rank proof: `mark_rank` can rise before the clear (a foreign attach's `Seize` sets a mark, allowed by DRAIN-DELIVERED), so its induction runs on the remaining sequence length (`decreases evs.len()`: a `Seq` is always finite, so the measure is well-founded by itself; the axiom's part is that the clear is IN the sequence, so the induction reaches the clear's case), with the clear lowering the rank to `0` and no marking write raising it after. Steps `DiskLoss`, `Drain` |
| H3 | where nothing can move, every live daemon's gates are open and the device is served, or the failure was raised (`NotServed`), or the daemons and restarts are spent |
| H3b | a gate reopens after the cutover only with the device back |
| H4 | the predecessor resumes (Idle, alive) with no successor beside it that holds a WAL slot and was not COMMITted (`finish_not_served`) |

H3 is a terminal-state check on an acyclic model (every loop of production is a budget: writes, packs, kills, power losses, restarts,
attempts), under the named fairness axiom that every wait ends: a timeout may fire at any step of a waiting actor, a failed reap is
reported, a daemon's every `Err` return is `SExit`. While the predecessor reaps, the successor takes no protocol step (the kill is on its
way); a reap that fails lets it run on.

Not covered: exports other than one volume; the guest's request queueing; ublk's kernel state machine beyond owned/quiesced; the export-set
fence (creates, deletes and resizes: `detach_handoff` has its own model); listener fd inheritance; the WAL's contents beyond a numbered
prefix (`flushing_file` is modelled in Verus); a replay that returns a short view (the `replayed_seq < snapshot_seq` refusal of
`takeover_verdict` is unreachable here: the successor warms after the snapshot, so its replay is never behind it; `mut_n10_ignores_replay_seq`
stays green); `freeze_verdict`'s FLUSH (`mut_h4_today`: its promise is durability across a power loss for writes the guest never
FLUSHed, which the contract does not owe).

Two named environment axioms back the successor's hold. **E-seqpacket-atomic**: a `send` on a connected `SOCK_SEQPACKET` queues the whole datagram or nothing (`Ok` or `Err` with nothing queued), so no acknowledgement by the successor lands in the window between a delivered COMMIT and the predecessor's kill; the model's `commit_err_after_delivery` takes the impossible send-error-after-delivery step and shows H1 and H2 hold, and does NOT cover that window. **FA-commit-delivered**: while the successor waits, it lives and the predecessor does not revive (`steady`), and the COMMIT, once ALIVE arrived, is sent, delivered and received (`fair_commit`); it is a `requires` of the Verus liveness partner `handoff_phase::lemma_a_fair_commit_then_release_reaches_a_write` (a run over the environment's events, `decreases succ_rank, evs.len()`; the gate alone: `lemma_a_fair_commit_opens_the_held_gate` over `commit_delivered`), and the model's `Commit`/`SRelease`/`SWrite` steps are those events (H3 states the other branch: a wait that ends without COMMIT fails loudly).

The handoff tests run depth-first (`spawn_dfs`, 8 threads). H3 is a real `eventually` under the named fairness axiom **FA-wait-ends**: every wait
ends (a timeout or an EOF is always enabled for a waiting actor, a failed reap is reported, a daemon's every `Err` return is `SExit`). Every
maximal run reaches a state where nothing can move and every live gate is open with the device served, or the failure was raised; a run that
stops anywhere else, or cycles without arriving, is the counterexample. Stateright's `eventually` is checked per run, and under DFS a reported
path is rebuilt from action indices (the writepath section's note), so a counterexample here is a finding to re-run breadth-first for its trace.
`order_h3_a_wait_without_a_timeout_is_stuck`, with `no_alive_timeout`, removes the axiom's timeout and shows the property is not vacuous. Observations are choices, not constants: the lockfile checks of `wal_lock::observe`
(`lock_faults`), the device recovery (`recover_faults`: all, some or none; `recover_verdict`), a send to a live successor that fails, a
cut loop that times out, which daemon the operator hands off from. Decisions that stay model glue, and why production has none to call: the head CAS (`PackEnd`: the version it is conditioned on is the kernel's
`Checked::cond` from `head_kernel::attach` and `step_owned` (`commit_cond`); that the store applies it only while that is the stored version
is the store's If-Match, `head.rs` `put_if`, the environment); the device drop of the cutover (`PCutoverStep`: `dev == ap` is who holds the
ublk device, an effect of `take_ublk_server`, and the drop is unconditional in production; there is no verdict); the operator's reach
(`can_hand_off`: production's guard is the `handoff_in_progress` lock and the serve loop, `pp == Idle` and a daemon in `Cold | Serving`; open gates
are not a guard, so they are no longer one here and H3 checks them). The end of a handoff passes `end_reopens` itself as the flush gate's
`successor_quiet` (`reopen_caches(reopen)`), the value production passes: a choice there would be a step production cannot take. Bounds: the two-handoff test combines one kill, one power loss, one restart, fetch and
recovery faults; foreign lockfiles are checked in their own test (`lock_faults` multiplies the branching of every open, 9x) and not combined with
a second kill. `every_step_is_a_correspondence_row_and_every_row_is_a_step` ties each step to its `Ho*` row.
FINDING-2 (a successor that recovered fewer devices than the snapshot lists sent ALIVE and was served; the rest stayed QUIESCED) is fixed by
`handoff_phase::recover_verdict`; `mut_h_partial_recovery_serves` is red in `h3_a_partial_device_recovery_is_never_served`.
FINDING-1 (a successor acknowledged guest writes between recovering the devices and ALIVE, then failed, and the predecessor revived without
them) is fixed in production, not assumed away: the successor holds its write gate from the recovery until the predecessor's COMMIT
(`handoff_phase::succ_hold`/`succ_release`, steps `SRecover`, `SRecvCommit`, `SNoCommit`), a write reaches it at any step, and a timeout may
fire at any wait (also with ALIVE latched). `mut_h_succ_serves_today` (the code before the fix) is red in `h2_an_alive_timeout_never_revives_over_a_write_the_successor_acknowledged`. `mut_h_succ_commit_never_opens` (a COMMIT never opens the held gate) is red in `a_handoff_keeps_one_writer_and_loses_no_acked_write` (H3 "never stuck": the successor waits forever at a held gate). Of the 19 handoff tests, 3 stay green under both this and `mut_h_succ_serves_today` (`every_step_is_a_correspondence_row_and_every_row_is_a_step`, `h2_a_lost_cache_is_refused_never_served_empty`, `order_h3_a_wait_without_a_timeout_is_stuck`); none is a registered red leg of either.
A kill's latency (the successor stepping after the predecessor's timeout fired but before the kill lands) is still not modelled as extra successor
steps: every such step is held by the gate and acknowledges nothing.
## The write path (`src/writepath.rs`, `tests/writepath.rs`)

The guest-facing durability contract, checked end to end: a write acknowledged after a completed FLUSH, and an acknowledged FUA write, are
read back after any crash and recovery. It is its own `Model` (not the harness's actor world): the local disk is one shared structure
the guest, the flush, the checkpoint and recovery all touch, and the harness's actors share nothing but the store. It reuses `store.rs`
for the object store (a landed or lost PUT, an ambiguous reply, an orphan that lands later).

**Every decision is a kernel call**: `decode_io`, `write_admit`, `promote::{read_verdict, recheck_verdict, copy_verdict}`,
`write_order::{append_needed, obligation_after}`, `flush_kernel::step`, `GroupState`, `flush_plan`, `flush_marker`, `owed_ack`,
`manifest_cover::{needs_put, covered}`, `checkpoint_data_plan`, `checkpoint_verdict`, `unlink_verdict`, `replay_floor`, `wal_record_verdict`,
`replay_action`, `recover_plan`, `recopy_verdict`, `recovered_phase`, `trim_kernel::{whole_blocks, trim_runs}`, `flush_kernel::already_stored`,
`read_locate::{walk_step, cold_location}`, `compaction_kernel::{trigger, dead_entries, plan, swap_packs}`. The model owns only glue: which step runs next, the disk, the store. The
production line each step stands for is in `CORRESPONDENCE.md` (rows `Wp*`). Verus models these decisions one at a time
(`durability::Vol`, `flushing_file::Fl`); this model composes them with concrete values, a real store and a crash at every point.

* **D1** an acknowledged FLUSH's writes, and an acknowledged FUA write, are read back after any crash and recovery (`readable(b) >= floor[b]` in every state
  the daemon is up). The floor is the newest value whose write was acknowledged after a FLUSH that completed (or whose FUA write was acknowledged).
* **D2** a read returns 0 or a value some write to that block carried (no bytes never written), and never one older than a write acknowledged in
  this incarnation. The contract is per block: a block is the unit, so a read cannot be torn within one (writes of one block land whole).
* **D3** recovery ends and every guest operation is answered: `eventually(daemon up, script done, nothing waiting)`, under the fairness axioms
  FA-restart (a down daemon restarts), E-sync-returns (a sync returns), FA-store (a store call is answered or times out). A refusal to
  start is not a stuck state only when the facts say it must be (a corrupt WAL, a lost rotation boundary with a flushing file).
* **T1** a trim leaves a block alone only when it is empty as of every write acknowledged before the trim.
* **S1** a snapshot's manifest holds, for ever, every write and trim acknowledged before it was asked for.
* **C1** a compaction's pack has no entry of an empty block, and a chunk with no data gets no pack. That a compaction changes no read needs no
  property of its own: D1, D2 and S1 judge what a reader finds through the packs the lists name.

Trims, zeroes, compactions, snapshots and process deaths are in `tests/freed.rs`: each scenario also names the dangerous interleavings it must
reach (`Reach`, `sometimes` properties), and fails if the bounds no longer reach them.

Environment axioms (what the disk does; stated in `kernels/src/durability.rs`): E-fsync (a synced file survives), E-powerloss (what an fsync did
not cover is lost or kept, per block, any value written since), E-sync-returns, E-dir-order (a crash keeps a prefix of the pending directory changes, in order),
the WAL's unsynced tail is kept as any subset (a hole, then intact records: the torn-tail case `wal_record_verdict` judges), a recovery's WAL rewrite
and the WAL truncate are atomic and durable.

State bounds (one volume, `NB`=2 blocks, at most 4 writes, 2 flushes, 7 packs, 4 packs in a list; crashes, flush cycles, failures and lost replies are budgets set
per test): the state counts print with each run. Depth-first reconstruction of a counterexample path is unreliable under 8 threads with an
`eventually` property (the checker rebuilds it from action indices); the tests run breadth-first.

**Not modelled on day one**: the handoff and the WAL lock (PR #367; they plug in where a cache opens (`start_recovery`/`Up::Rcv`: the WAL lock is taken
before replay, a passive successor defers recovery), at the flush gate (`Wp::flush_actions` and `Bg::Idle`: a freeze closes it; `freeze_verdict` is the kernel
they would call) and at the cutover); fencing and the degraded mode; the full disk; V1 WALs; fills from the store and sub-block writes, zeroes and trims
(each covers its block); the collector; a compaction's upload as a store call (it lands, or the compaction gives up); more than one volume or incarnation; head slots, DynamoDB and `SlotLost`; the checkpoint timer (a checkpoint runs only as a step
of a flush cycle); stranded blocks (a copy back that fails); a lost WAL truncate; a failing read of the disk. A crash during recovery's own steps is modelled.

**Mutants** (each red under the test named, clean green; counts print with `--nocapture`): D1 `mut_f17_today` (`an_acknowledged_flush_survives_a_crash`),
`mut_f16_today` (`a_lost_store_reply_loses_no_write`), `mut_f18_today`/`mut_f19_today` (`a_write_survives_an_upload_and_a_crash`); D2 `mut_write_keeps_syncing`
(`a_write_survives_an_upload_and_a_crash`). These have `models:` legs in `scripts/gates/mutants.tsv`. Red the same way but `kernels` rows, so
unregistered (a `+` joins `kernels`, `glidefs:` and `models:` legs): D1 `mut_d2_today` (FUA dropped on the zero-copy path), `mut_d_gc_running_covers`,
`mut_d_ack_ignores_sync`, `mut_h2_today`, `mut_d9_today`, `mut_d7b_today`, `mut_d1_today`; D2 `mut_d1_today`, `mut_h2_today`; D3 `mut_d_gc_end_keeps_running` (`two_fua_writes_survive_a_crash`), `mut_d5b_today` (`an_acknowledged_flush_survives_a_crash`; every test goes red): these two are `kernels+models:` rows.

**Finding F1** (fixed; `mut_f1_today` is the old behaviour, red in `a_failed_flush_cycle_loses_no_write`): the directory fsync after retiring the flushing file
could fail and production went on; the next flush cycle found no flushing file, rotated, and overwrote the rotation marker with the new boundary. A crash that
lost the unlink and the new rename left the old, empty flushing file beside the new marker: recovery copied its zeros over an acknowledged write. Now
`flushing_file::rotate_verdict` refuses to rotate (`SyncDirFirst`) while a directory change is unsynced; the model's `RotA`/`RotSync` steps call it, and the
clean tests run with `unlink_sync_fails(true)`.

**Finding F2** (fixed; `mut_recovery_leaves_the_rotated_file_unsynced` is the old behaviour, red in `a_power_loss_in_the_recovery_from_a_death`): after the
daemon died in the middle of a flush, the recovery synced the active file and rewrote the WAL with a marker that says every kept record has durable data. The
data of a block being flushed was in the rotated file, which nobody had synced. A power loss before that recovery ended lost it, and the next recovery
copied its zeros over what an answered FLUSH had put in the store. `recover_plan` now has the rotated file synced before the rewrite.

**Freed space** (`tests/freed.rs`), each mutant red under the test its row in `scripts/gates/mutants.tsv` names: `mut_compaction_zero_anywhere_drops`,
`mut_compaction_drops_newest`, `mut_compaction_keeps_zero_entries`, `mut_compaction_empty_chunk_uploads`, `mut_compaction_swap_keeps_an_old_pack`,
`mut_compaction_swap_drops_tail`, `mut_trim_skips_an_unknown_index`, `mut_trim_skips_a_local_block`, `mut_flush_leaves_an_emptied_block_out`, `mut_new4_today`.
`mut_compaction_swap_ignores_the_head` cannot go red here: the model has one compactor, as an export has, so the list it read is always the head.

## Abstractions (each over-approximates production)

* A pipelined caller (16 GETs in flight) is a caller that issues them one at a time in every order.
* A decision an actor makes from what it has read is folded into the step before its next call: it touches nothing but the actor.
* A reply handed over at landing is the same as one handed over at the actor's next turn.
* The collector's lease is a unique pass token; its expiry only skips steps.
* A cut copies the stored head, not the node's in-memory manifest.
* A cut whose snapshot PUT is ambiguous is not acknowledged and not retried (production retries under the lock; fewer behaviours). A writer's fence is its manifest's `fence` field.

## Liveness of the local-file refusals (kernels, Verus; no Stateright model)

Four decisions refuse to touch a file or directory unless the shell observed it safe. Each has a liveness lemma over a run of the environment's events (`Seq`), under a NAMED axiom that is a `requires`, with a ranking (the file still to remove: 1, gone: 0; no step raises it); the goal is that the file or directory is eventually removed (or the probe runs). The progress mutant of each fails the lemma's exec fn in Verus:

| Refusal | Lemma | Axiom | Progress mutant |
|---|---|---|---|
| `tmp_sweeps` (a temporary a live write or another live process holds) | `device_map_kernel::lemma_a_fair_release_then_sweep_removes_the_tmp` | **FA-tmp-released**: some sweep finds it with no write of this process holding it and its owner this process or gone (`fair_tmp_released`) | `mut_tmp_own_pid_is_live` |
| `map_removal` (a device may still be up) | `device_map_kernel::lemma_a_fair_devices_down_then_shutdown_removes_the_map` | **FA-devices-confirmed-down**: some shutdown attempt confirms every device down (`fair_devices_down`) | `mut_nbd_map_never_removed` |
| `retired_licensed` (not retired, or not found) | `local_files::lemma_a_fair_retired_stat_then_open_removes_the_dir` | **FA-stat-answers**: some stat of the retired path answers `Present` (`fair_stat_present`) | `mut_retired_dir_never_removed` |
| `probe_licensed` (something is at the name) | `local_files::lemma_a_fair_absent_stat_then_probe_runs` | **FA-probe-name-free**: some attempt finds nothing at the probe's name (`fair_probe_name_free`) | `mut_probe_never_licensed` |

A device that never disconnects, or an owner that stays alive, keeps its file by design and is not covered by the axiom. The one-step `X ==> spec(X)` lines in the `thm_a_*` lemmas remain as the decision's completeness, no longer called the liveness proof.

## Running

`~/.cache/tmp/model-run-aws.sh --worktree <wt> --name <n> -- -p glidefs-models -- --nocapture`. A `bug_repro_*` test PASSES while its
bug exists (it asserts the counterexample is found and prints it); the day the bug is fixed it goes red and is replaced by a `mut_*_today` mutant. State counts print with each run.
