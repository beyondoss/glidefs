# The exam: would the simulator have found the bugs we had?

`sim/lab.py exam` puts one past bug back (a `mut_*` feature, off by default; the list is `sim/bugs.tsv`), builds the simulator with it, and runs
random stories until the bug's `(rule, kind)` shows or 1000 stories have run. The simulator may block a release only once every row it can reach
is found.

## Running it

    sim/lab.py exam                    # all of them, on 8 machines
    sim/lab.py exam bug22 bug23 362    # some

A bug counts as found at a story that breaks a promise of the bug's `(rule, kind)`, and whose plan the build without the bug does not break that
way, neither as it was run nor under 20 other schedules: a mutant reorders a story, so one seed alone can land on a bug both builds have. A
failure under another key is not a find. The answers, and what each find looked like, go to `~/.cache/glidefs-sim/exams/<date>/`.

Never in a release build: every `mut_*` is off by default (`default = []` in both crates), no workflow or script that builds a release names
one, and `scripts/gates/gate-mutants.py` requires each to have a row and a Rust test that fails under it. That last rule is a gate on the tree;
nothing in the compiler stops a person passing `--features glidefs/mut_x` to a release build.

## Scoreboard

12-23, the 16 misses again, each against the story aimed at it (`exam <bug> --aim <Shape>`, 200 to 400 stories): 6 found (403, 438, 292e7ac, 240-fork, 379, bug26). The rate
is that of the aimed story, not of the random mix, where a shape is a small part of the stories. Missed: 82 and 213. Not reachable as things are: 240-scan (its row), bug30,
bug31, bug31b and 239 (container images), 406-wal (child processes). Not aimed at yet: 201 and 252.

12-23, 1000 stories each, stopped for its cost after 23 of the 45 (the rows below are of 12-22): found bug22, bug23, 362, 436, 136, 195 and rollback-mark, each within 11 stories.
Missed: 438, 82, bug26, 292e7ac, 213, 379, bug31, bug30, bug31b, 403, 240-fork, 252, 239, 201, 406-wal, 240-scan. More stories find no more: a miss needs a story aimed at it.

12-22, 1000 stories each: 18 of 41 scored bugs found (before the untidy caller: 16 of 36). Each of the 23 missed has a test of its own that is red with it. Scoring, corrected (not an improvement of the simulator):

* rollback-mark is found under `data/` too: the refused new node never takes the head, and the old one serves its cache over the rollback.
* bug29 is out: its code is dead, as production passes a constant.
* bug28 is unscored until a story can bless and abandon.

The control, the build with no bug put back, fails 20 of 1000 seeds (129 s on 4 cores):
1 copies/copy_missed_write 7 data/future_or_foreign_write 4
data/lost_flushed_write 1 data/unsettled 4 storage/leak_pack 3 storage/missing_snapshot

With the operator who blesses (`world/bless.rs`), only bug28, bug30, bug31, bug31b, 201, 239, 240-scan and 252 were run again, 1,000 stories each:
all missed. That tree's control fails 37 of 1000: 35 `storage/leak_pack-marker`, the GlideFS behaviour below, and 2 `ownership/served_a_lost_cache`, the known rot of GlideFS's own small files (seeds 139, 606).

A finding of the control, not fixed: a `glidefs bless --image` run again after it succeeded leaves its pack markers for ever
(`ContentStore::publish_base_as` returns `AlreadyThere` before `end_publish`, and the newer token is never superseded).

| bug | what was wrong | what a customer saw | put back by | found by random stories | covering test |
|---|---|---|---|---|---|
| 436 | #436: the attach fence judged the head read before the create's own write | a slept sandbox refused at wake (MarkHeld) | `mut_fence_decides_on_stale_read` | **Found**: `progress/wrong_refusal`, 2 seeds | `a_reattach_at_a_higher_lease_is_not_refused_its_own_mark` |
| 438 | #438: a seize that lost its CAS kept the cache-loss verdict of the first read | a volume served over a lost cache: acknowledged writes missing | `mut_attach_verdict_on_first_read` | **Found** by `RacedAttach` at story 3: `progress/unexplained_error`, the attach answers 500 `MarkHeld` (a later check stops the loss itself) | `an_attach_that_loses_its_cas_decides_the_verdict_again_on_the_fresh_read` |
| bug22 | bug 22: an empty cache was attached over another writer's undrained mark | silent loss of acknowledged writes | `mut_cache_loss_today` | **Found**: `ownership/served_a_lost_cache`, 3 seeds | `a_create_retry_over_a_foreign_mark_is_refused` |
| bug23 | bug 23: a blank create wrote no writer mark | a later cache loss goes unseen | `mut_create_births_no_mark` | **Found**: `ownership/served_a_lost_cache`, 3 seeds | `a_blank_create_births_a_head_with_the_writer_mark` |
| bug26 | bug 26 (#406): a retried fork over a foreign mark was not judged | a fork retry serves a volume missing acknowledged writes | `mut_fork_retry_unjudged` | **Found** by `ForkAgain` at story 298: `progress/unexplained_error`, the repeated create answers 500 `BadLife` (a later check stops the loss itself) | `a_fork_retry_over_a_foreign_mark_is_refused` |
| 82 | #82: the fence admitted an older token | split brain: two nodes write one volume | `mut_fence_admits_older_tok + mut_seize_admits_lower` | Missed by `RacedAttach` in 400: a newer check refuses the old token's attach over the holder's mark | kernels tests |
| 136 | #136: a fork into a new name kept the source's token | the new volume refuses its attach | `mut_fork_keeps_stamp` | **Found**: `progress/wrong_refusal`, 2 seeds | `test_fork_into_a_new_name_starts_unfenced` |
| 292e7ac | 292e7ac: a snapshot or drain published though blocks were skipped | a snapshot missing acknowledged writes | `mut_flush_publishes_past_skips` | **Found** by `WriteInCut` at story 5: `copies/copy_missed_write` | `publish_flush_fails_on_unexplained_crc_skip` |
| 362 | #362: GC could not read a promoted base's manifest | GC fails on the pool; storage is never reclaimed | `mut_gc_manifest_unsplit` | **Found**: `storage/gc_failed`, 4 seeds | `test_gc_collects_with_a_promoted_base_present` |
| 379 | #379: a rotation did not sync the directory first | power loss drops flushed writes | `mut_f1_today` | **Found** by `CutInRotation` at story 2: `data/lost_flushed_write` | `test_a_rotation_waits_for_an_unsynced_directory_change` |
| 213 | #213: a GC pass took a lease on every prefix | a deleted volume's prefix comes back and stays | `mut_lease_always` | Missed. A purge during a pass happens (221 per 1,000); between the listing and the lease is not counted, and nothing aims there | `test_a_prefix_with_nothing_to_claim_gets_no_lease` |
| bug28 | bug 28 (#408): a corrupt GC lease read as free | GC deletes under a live pass | `mut_corrupt_lease_reads_free` | Missed with the operator's blesses. Needs a GC lease object that reads damaged while its holder still runs, then a second pass or an abandon; no plan aims a fault at that object | `bug_repro_abandon_refuses_a_corrupt_lease` |
| bug30 | bug 30: abandon skipped the blob and layer leases | an operator abandon deletes under a running collector | `mut_abandon_skips_blob_and_layer_leases` | Missed. Not reachable: the lease it skips guards layers and blobs, and no story has any (`bless --layered`/`--oci` need a registry) | `bug_repro_abandon_refuses_while_a_layer_or_blob_collector_lease_stands` |
| bug31 | bug 31 (#425): layer and blob passes deleted past their lease | blobs another pass needs are deleted | `mut_layer_blob_unfenced` | Missed. Not reachable: no story has OCI layers or blobs | `bug_repro_layer_and_blob_passes_stop_at_their_lease_expiry` |
| bug31b | bug 31b (#425): abandon did not read the bless lease | an abandon deletes under a running bless | `mut_abandon_skips_bless_lease` | Missed. Not reachable: abandon does run now, but only as `gc --help` allows it, never beside a bless of that base, and after a bless died the mutant removes only what the operator is removing anyway | `bug_repro_abandon_refuses_while_the_bless_lease_stands` |
| 406-wal | #406: a WAL lock closed while a spawned child still held it | a restart is refused: the volume is down | `mut_wal_release_ungated` | Missed. `restart`, and only if the simulator spawns children; else none (test below) | `a_lock_released_during_a_spawn_is_free_when_the_release_returns` |
| 403 | #403: the reaper of Creating heads never fired in a one-shot GC | failed creates leak storage forever | `mut_creating_seen_forgotten` | **Found** by `CreateCut` at story 113 of the random mix | `a_creating_head_first_seen_by_one_run_is_reaped_by_a_later_one` |
| 252 | #252: a pack was deleted between its upload and its claims listing | acknowledged data gone from the store | `mut_skip_post_claim_head` | Missed with the operator's blesses. Needs a collector to claim a dead pack between an upload of the same content and its claims listing; a killed bless's pack is dead only once abandoned, 20 min later, and nothing then re-blesses it beside a pass | `a_pack_deleted_between_its_upload_and_its_claims_listing_is_uploaded_again` |
| 240-scan | #240: GC scanned heads after the manifests they name | a fork made during the scan loses its data | `mut_scan_heads_last` | Not reachable: only base packs go through this scan, and nothing deletes a base | kernels tests |
| 240-fork | #240: a fork did not re-check its source before commit | the fork names packs GC deleted | `mut_g3_no_recheck` | **Found** by `ForkInSweep` at story 218: `storage/missing_pack` | `test_g3_a_fork_commits_only_if_its_source_is_unchanged` |
| 239 | #239: a bless scratch's marker could be reclaimed | a base's packs are deleted | `mut_scratch_marker_reclaimable` | Missed. Not reachable: only an OCI bless has a scratch, and it needs a registry | `test_a_bless_scratchs_marker_blocks_the_delete_of_a_pack_marked_dead_before_it` |
| 201 | #201: a failed definition HEAD read as "volume gone" | GC deletes a live volume's data | `mut_gc_head_error_reads_absent` | Not reachable: only blesses and image imports write markers since layout v5.1 (`put_pack`), and no marker names a volume any more, so nothing reads a volume's head for one | `test_a_marker_that_cannot_be_judged_keeps_the_pack_and_shows_in_the_count` |
| 195 | #195: a restarted writer forgot its token | after `kill -9` every export is fenced | `mut_restart_forgets_token` | **Found**: `progress/wrong_refusal`, 4 seeds | `test_a_restarted_writer_recovers_its_token_and_flushes` |
| 141 | #141: a closed snapshot tag still took a late cut | a deleted owner's snapshot comes back | `mut_closed_tag_still_cuts` | **Found**: `copies/cut_under_closed_tag`, 98 seeds | `test_a_closed_owner_refuses_a_late_cut` |
| 77 | #77: a zero-copy sub-block write kept an evicted block's gap | the rest of the block is corrupted | `mut_zc_partial_ignores_eviction` | Missed. `guest` (zero-copy path) | `zc_promote_rejects_subblock_write_to_evicted_block` |
| 61 | #61: a claimed (CLEAN) block was taken as present | a write merged into data not there yet: corruption | `mut_clean_taken_as_present` | **Found**: `data/lost_flushed_write`, 182 seeds | `a_write_behind_a_hung_clean_claim_fails_eio` |
| bug29 | bug 29 (#417): a drain alone cleared the writer mark | a later cache loss goes unseen | `mut_drain_alone_clears_mark` | Not in the exam: dead code, production passes a constant | kernels tests |
| rollback-mark | #393: a rollback must clear the writer mark | the volume stays refused after the operator's rollback | `mut_rollback_keeps_mark` | **Found**: `progress/wrong_refusal`, 3 seeds | kernels tests |
| c2-detach | #184: a detach owed during a handoff was reported done | writes lost with the dropped cache | `mut_c2_today` | Missed. The caller now retries; needs a detach that owes during a handoff, retried on the same daemon, then a read elsewhere | kernels tests |
| ddb-head-bound | #442 (found by this simulator): a DynamoDB head write had no bound | an operation hangs forever | `mut_head_write_unbounded` | Missed. None on DynamoDB: the fake replaces the HTTP client and states the bound itself. S3 heads: `cloud` with `look` | `a_head_write_is_bounded_at_ten_seconds` |
| handoff-early | #392: the successor served before the predecessor's COMMIT | acknowledged writes lost at an upgrade | `mut_h_succ_serves_today` | Missed. Not reached: a guest request gets to the successor only once the predecessor has exited, not from its recovery of the device | `h2_an_alive_timeout_never_revives_over_a_write_the_successor_acknowledged` |
| landed-put | #203: a PUT that errored after landing was not owned | orphan objects, or a create that fails for good | `mut_ambiguous_not_landed` | Missed. `cloud` (lost replies) with `progress.rs` registered | `a_create_only_put_that_landed_and_errored_is_owned` |
| write-syncing | #146: a write to a SYNCING block left it SYNCING | an acknowledged write never uploaded | `mut_write_keeps_syncing` | Missed. `guest`: a write while that block's flush is in flight | `a_write_to_a_syncing_block_makes_it_dirty` |
| d1 | #164 D1: FLUSH did not sync the rotated file | power loss drops flushed writes | `mut_d1_today` | Missed. `restart`/`guest`: power loss inside a flush cycle | `test_flush_after_a_rotation_syncs_the_rotated_file_and_the_directory` |
| d2-fua | #164 D2: the zero-copy path never saw FUA | a FUA write lost on power loss | `mut_d2_today` | **Found**: `data/lost_flushed_write`, 976 seeds | kernels tests |
| d5b | #164 D5b: a bad record no sync covered was taken for corruption | later records dropped or the volume fails to open | `mut_d5b_today` | Missed. `restart`/`rot`: a torn WAL record with good ones after it | `an_acknowledged_flush_survives_a_crash` |
| d7b | #164 D7b: FLUSH did not sync the directory | power loss drops flushed writes | `mut_d7b_today` | Missed. `restart`/`guest` | `test_flush_after_a_rotation_syncs_the_rotated_file_and_the_directory` |
| d9 | #164 D9: a checkpoint named data it had not synced | zeros after power loss | `mut_d9_today` | Missed. `restart`/`guest` | `test_a_checkpoint_syncs_the_data_it_names` |
| h2-marker | #164 H2: records no marker covers marked blocks after power loss | zeros served as data | `mut_h2_today` | **Found**: `data/garbage`, 515 seeds | `test_a_record_no_marker_covers_marks_no_block_after_a_power_loss` |
| f16 | #170 F16: a flushing file was unlinked before copies were synced | power loss drops flushed writes | `mut_f16_today` | Missed. `restart` | `the_unlink_verdict_asks_for_every_block_every_eviction_and_every_copy` |
| f17 | #170 F17: recovery ignored the WAL's marks | acknowledged writes lost after a crash | `mut_f17_today` | **Found**: `data/lost_flushed_write`, 4 seeds | `recovery_flushes_a_block_the_wal_names_after_the_meta` |
| f18 | #170 F18: recovery copied flushing data over newer writes | newer data replaced by older | `mut_f18_today` | **Found**: `data/lost_flushed_write`, 4 seeds | `test_a_crash_after_a_rotation_and_before_a_checkpoint_recovers_both_sides_of_it` |
| f19 | #170 F19: recovery read zeros for a block written before a rotation | acknowledged writes lost after a crash | `mut_f19_today` | **Found**: `data/lost_flushed_write`, 71 seeds | `test_a_crash_after_a_rotation_and_before_a_checkpoint_recovers_both_sides_of_it` |
| failed-sync | #444: after a failed fsync the next FLUSH succeeded | flushed writes lost on power loss | `mut_failed_sync_forgotten` | **Found**: `data/lost_flushed_write`, 9 seeds | `a_failed_sync_is_never_forgotten` |
| shared-link | #506: each part of an upload was given the time one part alone needs | on a slow uplink a volume's first snapshot never succeeds, and no sandbox starts | `mut_request_bound_ignores_the_link` | **Found**: `progress/unexplained_error`, 4 seeds of 200 (410011, 410014, 410029, 410102) | `parts_that_share_a_slow_link_are_all_waited_for` |
| wal-cut | #502: a checkpoint cut the WAL to its header, inside a page | after a power loss the node withholds the volume, though nothing was lost | `mut_wal_reset_keeps_the_header` | **Found**: `progress/wrong_refusal`, 2 seeds of 200 (410030, 410191) | `simos` disk test `production_wal_cut` |

"kernels tests" are `glidefs-kernels`'s own, run with the feature.
Rows that ask for `progress.rs` to be registered come from one gap: `check::rules()` holds `Data` and `Storage` only, so no `progress/*` key can show.

## Listed bugs the simulator does not put back

| bug | what a customer saw | why it is not the simulator's, or what is missing | covering test |
|---|---|---|---|
| #80: a claim waiter bypassed promote; zero-copy write races | zeros in place of data | Missed in 1000 seeds on 1f078ec6 (`guest`: the zero-copy races). The mutant was then dropped: no GlideFS test fails under it, and the gate refuses such a one | none that fails under it (model work named in #80) |
| #91: a zero token attached a fenced volume | split brain | No honest caller sends `(0, 0)`: needs `stale`. Missed in 1000 seeds on 1f078ec6, then dropped: no test fails under it | `test_attach_without_generation_is_fenced` passes with the bug in: it is refused earlier, by the writer mark |
| #66: unbounded multipart part uploads | the daemon runs out of memory | No rule judges memory | `stream_pack_bounds_global_inflight_part_uploads` |
| #380: nbd and ublk effect failures ignored | devices lost or leaked at restart | The NBD wire and the ublk driver | `an_nbd_shutdown_whose_device_map_cannot_be_removed_fails`, `a_corrupt_nbd_map_is_set_aside_not_ignored` |
| #369: OCI profile sandbox | a wrong image profile | No part simulates image profiling | `a_damaged_runspec_fails_the_profile`, `readiness_probes_are_distinct_files` |
| #194: a failed `ADD_DEV` deleted the device at its id | another volume's device destroyed | The ublk driver | `test_ublk_device_stable_after_crash` |
| stale-resident-export (found by this simulator) | a node attached again serves its old cache: acknowledged writes gone | Not fixed yet, so there is nothing to put back: it is among the control's `data/*` failures. Add its mutant with the fix | none yet |
| GLIDE-010 (outside report): `owed_blocks` judged power loss as `open` does not | writes of a directory counted 0, then removed | No story can break a promise with it: it is asked only when a create finds no head, which here is only after a purge, and a purge discards those writes anyway | `owed_blocks_counts_what_an_open_in_the_same_boot_would_recover` |
| GLIDE-012, first half (outside report): the sweep retires the owed purge of an export still served | a purge that failed on the device is never finished by the daemon | A full disk during a purge reaches it (the device map is not written), but no rule judges it: the caller was told the purge failed. Not fixed (#475 did not change it), so there is nothing to put back | none |

The code of the dropped `mut_claim_bypasses_promote` and `mut_zero_token_attaches` is in `~/.cache/tmp/sim/findings/exam-mutants-80-91.md`.

## Other fixes in the history, not put back

Each has a test that was written with its fix. The part named would be the one to reach it.

| PR | what was wrong | part | test |
|---|---|---|---|
| #31 | blocks stuck SYNCING stopped later flushes | guest | `test_flush_failure_does_not_block_subsequent_flush` |
| #88 | zero-copy WRITE_ZEROES acknowledged without zeroing | guest | `write_zeroes_must_run_the_handler` |
| #90 | a bad WAL record dropped later dirty marks | rot | `test_wal_crc_corruption_keeps_suffix` |
| #93 | a materialization claim had no identity | guest | `write_materialized_aborts_when_block_was_reclaimed` |
| #99 | a superseded writer's drain was not refused | stale | `test_drain_of_superseded_export_is_409_and_delete_releases_without_writing` |
| #105 | a fork smaller than its base lost its size on restart | restart | `test_fork_smaller_than_base_records_effective_size_and_recovers` |
| #106 | a tag equal to the volume's name broke the next drain | gen | `snapshot_tagged_with_own_name_does_not_break_the_next_drain` |
| #109 | a checkpoint dropped the WAL entry of a write it had not seen | guest | `test_write_acked_during_checkpoint_survives_crash` |
| #112 | a handoff did not wait for a running checkpoint | restart | `test_set_handoff_phase_waits_for_inflight_checkpoint` |
| #113 | a late promote overwrote a sibling's write | guest | `promote_claimed_late_does_not_clobber_sibling_write` |
| #118 | a create or remove during a handoff aborted it or lost a device | restart | `adopt_snapshot_matches_the_listed_set` |
| #135 | a create whose client went away was left half done | cloud | `a_put_whose_client_goes_away_still_completes` |
| #178 | a lock order with a wait cycle (hang) | guest | `a_writer_waiting_on_its_lowest_shard_holds_no_higher_one` |
| #182 | a purge did not fence a holder still writing | stale | `a_maximal_purge_fences_a_zombie_holder_and_nothing_recreates_the_volume` |
| #193 | a failed handoff send left the gates frozen (hang) | restart | `successor_gone_after_ready_reopens_the_gates` |
| #199 | a failed create left its manifest | cloud | `a_failed_unwind_purge_is_counted_and_left_to_the_purge_of_the_name` |
| #200 | a failed fork left its child manifest | cloud | `a_marker_whose_delete_failed_is_deleted_by_the_next_publish` |
| #204 | a multipart upload was neither completed nor aborted | cloud | `a_failed_part_aborts_the_upload` |
| #207 | a failed cleanup was swallowed | cloud | `a_marker_that_cannot_be_removed_is_counted_and_retried` |
| #217 | an owed cleanup was forgotten | cloud | `a_failed_unwind_is_owed_and_a_later_pass_finishes_it` |
| #222 | an export left while its device stayed | none: ublk driver | `an_export_whose_device_cannot_be_removed_stays_and_the_retry_removes_it` |
| #223 | a purge raced a create of the same name | stale | `a_purge_of_a_name_being_created_is_refused_and_the_create_goes_live` |
| #226 | a write waited 300 s behind a hung fetch (hang) | cloud with progress | `a_write_behind_a_hung_clean_claim_fails_eio` |
| #262 | a delete that won against a publish was retried | gc | `a_delete_that_won_a_publish_abandons_the_writer_and_is_never_retried` |
| #273 | stale pack claims were reaped too early or never | gc | `a_stale_claim_goes_only_when_its_pack_is_gone_and_its_pass_is_over` |
| #357 | a refused zero-copy write spun until its deadline | guest | `an_evicted_zc_write_pauses_between_refusals` |
| #367 | a stale PID blocked WAL recovery | restart | `wal_ownership_absent_router_cannot_purge_live_volume` |
| #374 | a rotation renamed over a flushing file | restart | `test_a_rotation_refuses_to_overwrite_a_flushing_file` |
| #390 | an unreadable pid read as dead | none: a failing `/proc` stat | `a_pid_whose_proc_entry_cannot_be_statted_reads_alive` |
| #392 | a held gate admitted writes | restart | `a_held_gate_admits_no_write` |
| #396 | a rollback did not fence a writer live on another node | stale | `a_rollback_fences_a_writer_live_on_another_node` |
| #433 | a worker whose ring setup failed never served again | none: ublk driver | `a_worker_whose_ring_setup_failed_once_serves_the_next_add` |
