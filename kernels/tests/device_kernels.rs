//! The device-I/O kernels called as production calls them: each test is red under the mutant its name says
//! (`cargo test -p glidefs-kernels --features mut_x --test device_kernels`).

use glidefs_kernels::backfill_kernel::{Probe, SlotWait, ZC_SLOT_WAIT_DEADLINE_MS as D, clean_wait, needs_backfill};
use glidefs_kernels::completion_kernel::{Exit, NEG_EIO, Stop, copy_result, exit_result, finish, on_chunk, read_reply, session_stop, start};
use glidefs_kernels::device_map_kernel::{Load, covered, load_verdict, needs_write, written_after};
use glidefs_kernels::ublk_ctrl_kernel::{OWNER_MARK, reclaim_verdict, Add, AddId, Ctrl, Scan, Undo, add_id_after, add_verdict, after_failed_build, ctrl_verdict, legacy_retry, scan_verdict};

const QUIESCED: u32 = 2;
const G: u64 = OWNER_MARK;

#[test]
fn dv1_a_short_chunk_is_not_success() {
    // A 128 KiB read in two chunks; the second CQE moved 4 KiB of 64 KiB.
    let io = on_chunk(start(131072), 65536, 65536);
    let io = on_chunk(io, 65536, 4096);
    assert_eq!(finish(io), NEG_EIO);
}

#[test]
fn dv1_a_failed_chunk_keeps_its_error_and_a_full_io_completes() {
    let io = on_chunk(start(8192), 4096, -28);
    let io = on_chunk(io, 4096, 4096);
    assert_eq!(finish(io), -28);
    let io = on_chunk(on_chunk(start(8192), 4096, 4096), 4096, 4096);
    assert_eq!(finish(io), 8192);
    // Chunks that do not cover the request are a failed I/O.
    assert_eq!(finish(on_chunk(start(8192), 4096, 4096)), NEG_EIO);
}

#[test]
fn dv3_a_short_user_copy_is_not_success() {
    assert_eq!(copy_result(4096, 512), NEG_EIO);
    assert_eq!(copy_result(4096, 4096), 4096);
    assert_eq!(copy_result(4096, -5), -5);
}

#[test]
fn dv7_an_error_read_reply_carries_no_payload() {
    let r = read_reply(5, 4096, 0);
    assert_eq!((r.error, r.payload), (5, 0));
    let r = read_reply(0, 4096, 4096);
    assert_eq!((r.error, r.payload), (0, 4096));
    let r = read_reply(0, 4096, 100);
    assert_eq!((r.error, r.payload), (5, 0));
}

#[test]
fn dv6_a_worker_that_did_not_shut_down_reports_failure() {
    assert_eq!(exit_result(Exit::Shutdown), 0);
    assert!(exit_result(Exit::RingError) < 0);
    assert!(exit_result(Exit::Panicked) < 0);
}

#[test]
fn dv4_a_device_recorded_for_another_export_is_not_recovered() {
    assert_eq!(add_verdict(G, QUIESCED, Some(b"vol-a"), b"vol-a"), Add::Recover);
    assert_eq!(add_verdict(G, QUIESCED, Some(b"vol-b"), b"vol-a"), Add::Register);
    assert_eq!(add_verdict(G, QUIESCED, None, b"vol-a"), Add::Hold, "nothing is added beside a parked device that cannot be read");
    assert_eq!(add_verdict(0, QUIESCED, Some(b"vol-a"), b"vol-a"), Add::Register);
    assert_eq!(add_verdict(G, 1, Some(b"vol-a"), b"vol-a"), Add::Register);
}

#[test]
fn the_scan_never_touches_a_foreign_or_serving_device() {
    assert_eq!(scan_verdict(0xdead, QUIESCED, false, false, true, false), Scan::Foreign);
    assert_eq!(scan_verdict(G, 1, true, false, true, false), Scan::Skip);
    assert_eq!(scan_verdict(0xdead, 0, false, false, true, false), Scan::Foreign);
    assert_eq!(scan_verdict(G, QUIESCED, false, false, true, false), Scan::Kill);
    assert_eq!(scan_verdict(G, QUIESCED, true, true, true, false), Scan::Skip);
    assert_eq!(scan_verdict(G, QUIESCED, true, false, true, false), Scan::Recover);
}

#[test]
fn the_scan_never_touches_a_device_without_glidefss_mark() {
    // A control handle opened by id has no name, so every device reads `none`: only the mark in `ublksrv_flags` tells glidefs's device.
    for state in [0, 1, QUIESCED, 3] {
        for (placed, registered) in [(false, false), (true, false), (false, true), (true, true)] {
            assert_eq!(scan_verdict(0, state, placed, registered, true, false), Scan::Foreign, "a DEAD or QUIESCED device with no mark is never reclaimed");
            assert_eq!(scan_verdict(OWNER_MARK ^ 1, state, placed, registered, true, false), Scan::Foreign);
        }
    }
    assert_eq!(add_verdict(0, QUIESCED, Some(b"vol-a"), b"vol-a"), Add::Register);
}

#[test]
fn the_owner_mark_spells_glidefs() {
    assert_eq!(OWNER_MARK.to_le_bytes(), *b"glidefs\0");
}

#[test]
fn the_sweep_rechecks_the_device_before_it_deletes_it() {
    assert!(reclaim_verdict(G, 0, false), "a marked DEAD device another process left");
    assert!(reclaim_verdict(G, QUIESCED, false));
    assert!(!reclaim_verdict(0, 0, false), "the id was reused by a foreign device");
    assert!(!reclaim_verdict(0, QUIESCED, false));
    assert!(!reclaim_verdict(G, 1, false), "the id now has a serving device");
    assert!(!reclaim_verdict(G, 0, true), "this process's own add is building a device at the id");
    assert!(!reclaim_verdict(G, QUIESCED, true), "a device this process is recovering is never deleted");
}

/// `mut_scan_reclaims_unnamed` (today): a parked device whose run file cannot be read is nobody's.
#[test]
fn a_parked_device_that_cannot_be_read_is_left_alone() {
    assert_eq!(scan_verdict(G, QUIESCED, false, false, false, false), Scan::Unknown);
    assert_eq!(scan_verdict(G, QUIESCED, false, false, false, true), Scan::Unknown);
    assert_eq!(scan_verdict(G, QUIESCED, false, false, true, false), Scan::Kill, "purged or detached: it goes");
    assert_eq!(scan_verdict(G, 0, false, false, false, false), Scan::Kill, "a DEAD device has no disk");
}

/// `mut_failed_recover_deletes` (today): a failed recovery deletes the parked device.
#[test]
fn a_failed_recovery_keeps_the_device_and_a_failed_add_removes_its_own() {
    assert_eq!(after_failed_build(true), Undo::Keep);
    assert_eq!(after_failed_build(false), Undo::Delete);
}

#[test]
fn the_scan_reclaims_a_dead_device() {
    // A reservation dropped at shutdown leaves a DEAD device (added, never started or already stopped): nothing can recover it, so it is deleted.
    assert_eq!(scan_verdict(G, 0, false, false, true, false), Scan::Kill);
    assert_eq!(scan_verdict(G, 0, true, false, true, false), Scan::Kill, "a DEAD device cannot be recovered, placed or not");
    assert_eq!(scan_verdict(G, 0, true, true, true, false), Scan::Skip, "an export that already has a device keeps it");
    // A withheld export's parked device waits for the retry that places it; a dead one is no use to anyone (`mut_scan_reclaims_owed`).
    assert_eq!(scan_verdict(G, QUIESCED, false, false, true, true), Scan::Skip);
    assert_eq!(scan_verdict(G, QUIESCED, true, false, true, true), Scan::Recover);
    assert_eq!(scan_verdict(G, 0, false, false, true, true), Scan::Kill);
    assert_eq!(scan_verdict(G, 3, false, false, true, false), Scan::Skip, "a state the kernel does not define is left alone");
}

#[test]
fn dv10_busy_is_never_success() {
    assert_eq!(ctrl_verdict(0, 0, 0), Ctrl::Done);
    assert_eq!(ctrl_verdict(-16, 0, 0), Ctrl::Failed);
    assert_eq!(ctrl_verdict(-16, 100, 30_000), Ctrl::Retry);
    assert_eq!(ctrl_verdict(-16, 30_000, 30_000), Ctrl::Failed);
}

#[test]
fn dv12_a_pack_that_names_the_block_is_backfilled() {
    assert!(needs_backfill(&[Probe::Lacks, Probe::Names]));
    assert!(needs_backfill(&[Probe::Names, Probe::Lacks]));
    assert!(needs_backfill(&[Probe::Uncached]));
    assert!(!needs_backfill(&[Probe::Lacks, Probe::Lacks]));
    assert!(!needs_backfill(&[]));
}

#[test]
fn a_write_never_proceeds_past_a_clean_block_and_fails_at_the_deadline() {
    assert_eq!(clean_wait(true, 0, D), SlotWait::Again);
    assert_eq!(clean_wait(true, D - 1, D), SlotWait::Again);
    assert_eq!(clean_wait(true, D, D), SlotWait::TimedOut, "a hung claimant holds the write for ever");
    assert_eq!(clean_wait(true, D * 30, D), SlotWait::TimedOut);
    assert_eq!(clean_wait(false, 0, D), SlotWait::Go);
    assert_eq!(clean_wait(false, D * 30, D), SlotWait::Go);
}

#[test]
fn dv13_a_session_is_not_aborted_while_its_drain_has_budget() {
    assert_eq!(session_stop(false, 0, 60_000), Stop::Again);
    assert_eq!(session_stop(true, 10, 60_000), Stop::Joined);
    assert_eq!(session_stop(false, 60_000, 60_000), Stop::Abort);
    // A disconnect that never reached the session has no drain to wait for.
    assert_eq!(session_stop(false, 0, 0), Stop::Abort);
}

#[test]
fn dv14_a_failed_zc_write_gives_its_claims_back() {
    use glidefs_kernels::claim_kernel::{Fate, zc_write_fate};
    assert_eq!(zc_write_fate(-5), Fate::Release);
    assert_eq!(zc_write_fate(-28), Fate::Release);
    assert_eq!(zc_write_fate(4096), Fate::Keep);
}

#[test]
fn dv15_a_failed_cache_write_gives_its_claims_back() {
    use glidefs_kernels::claim_kernel::{Fate, cache_write_fate};
    assert_eq!(cache_write_fate(0, 4096), Fate::Release);
    assert_eq!(cache_write_fate(512, 4096), Fate::Release);
    assert_eq!(cache_write_fate(4096, 4096), Fate::Keep);
}

#[test]
fn a_release_gives_back_only_its_own_claim() {
    use glidefs_kernels::claim_kernel::{GiveBack, release_verdict};
    assert_eq!(release_verdict(Some(7), 7), GiveBack::Yes);
    assert_eq!(release_verdict(Some(8), 7), GiveBack::No);
    assert_eq!(release_verdict(None, 7), GiveBack::No);
}

#[test]
fn dm1_a_change_is_covered_only_by_a_write_at_least_as_new() {
    assert!(!covered(0, 1), "nothing written yet");
    assert!(!covered(3, 4), "an older write does not cover a newer change");
    assert!(covered(4, 4));
    assert!(covered(9, 4), "a newer write holds every older change");
}

#[test]
fn dm2_the_writer_writes_while_the_newest_change_is_past_the_last_write() {
    assert!(needs_write(1, 0));
    assert!(needs_write(7, 3), "a change that arrived during write 3 is written");
    assert!(!needs_write(3, 3));
    assert!(!needs_write(0, 0));
}

#[test]
fn ua1_a_device_is_admitted_only_when_all_its_queues_fit() {
    use glidefs_kernels::ublk_admit_kernel::admit;
    assert!(admit(0, 4, 8192));
    assert!(admit(8188, 4, 8192), "the last device fits exactly");
    assert!(!admit(8189, 4, 8192), "one slot free is not four");
    assert!(!admit(8192, 4, 8192));
    assert!(!admit(0, 4, 3), "a device larger than the pool never fits");
    assert!(!admit(u64::MAX, 4, 8192));
}

#[test]
fn ua2_a_delete_waits_for_every_dispatched_queue() {
    use glidefs_kernels::ublk_admit_kernel::del_may_run;
    assert!(!del_may_run(4, 0));
    assert!(!del_may_run(4, 1), "one of four removed: the kernel would wait for the other three");
    assert!(!del_may_run(4, 3));
    assert!(del_may_run(4, 4));
    assert!(del_may_run(0, 0), "nothing dispatched, nothing to wait for");
}

#[test]
fn ua3_a_background_delete_runs_only_after_the_stop_and_every_queue_removal() {
    use glidefs_kernels::ublk_admit_kernel::{teardown_step, TeardownStep};
    assert_eq!(teardown_step(false, 4, 0), TeardownStep::Stop);
    assert_eq!(teardown_step(false, 4, 4), TeardownStep::Stop, "queues removed but the stop failed: stop again, never delete");
    assert_eq!(teardown_step(false, 0, 0), TeardownStep::Stop);
    assert_eq!(teardown_step(true, 4, 3), TeardownStep::Wait);
    assert_eq!(teardown_step(true, 4, 4), TeardownStep::Delete);
    assert_eq!(teardown_step(true, 0, 0), TeardownStep::Delete);
}

#[test]
fn ua4_a_device_in_teardown_holds_its_slots_until_it_is_deleted() {
    use glidefs_kernels::ublk_admit_kernel::teardown_holds_slots;
    assert!(teardown_holds_slots(false), "the delete has not happened: the slots stay counted");
    assert!(!teardown_holds_slots(true));
}

#[test]
fn ua5_the_teardown_wait_is_bounded_and_grows() {
    use glidefs_kernels::ublk_admit_kernel::{backoff_ms, BACKOFF_BASE_MS, BACKOFF_CAP_MS};
    let mut w = 0;
    let mut seen_cap = false;
    for _ in 0..64 {
        let next = backoff_ms(w);
        assert!((BACKOFF_BASE_MS..=BACKOFF_CAP_MS).contains(&next), "{w} -> {next}");
        if w < BACKOFF_CAP_MS {
            assert!(next > w, "it grows while below the cap");
        }
        seen_cap |= next == BACKOFF_CAP_MS;
        w = next;
    }
    assert!(seen_cap && w == BACKOFF_CAP_MS);
    assert_eq!(backoff_ms(u64::MAX), BACKOFF_CAP_MS);
}

#[test]
fn ua6_only_a_missing_device_counts_as_deleted() {
    use glidefs_kernels::ublk_admit_kernel::gone_errno;
    assert!(gone_errno(-2));
    assert!(gone_errno(-19));
    assert!(!gone_errno(-16), "-EBUSY is not a deleted device");
    assert!(!gone_errno(-5));
    assert!(!gone_errno(0));
}

#[test]
fn ua8_the_delete_mode_follows_the_kernel_and_the_handle_outlives_only_an_async_delete() {
    use glidefs_kernels::ublk_admit_kernel::{close_before_delete, del_mode, DelMode};
    assert_eq!(del_mode(true), DelMode::Async);
    assert_eq!(del_mode(false), DelMode::Sync, "a kernel without DEL_DEV_ASYNC is asked with DEL_DEV, never the opcode it does not know");
    assert!(!close_before_delete(DelMode::Async), "the handle stays open across the asynchronous delete: the release runs in our close, outside ublk_ctl_mutex");
    assert!(close_before_delete(DelMode::Sync), "the synchronous delete waits for the last handle");
}

#[test]
fn ua9_only_an_unknown_opcode_falls_back_to_the_synchronous_delete() {
    use glidefs_kernels::ublk_admit_kernel::{del_verdict, DelMode, DelVerdict};
    assert_eq!(del_verdict(DelMode::Async, -95), DelVerdict::Unsupported);
    assert_eq!(del_verdict(DelMode::Sync, -95), DelVerdict::Failed, "the synchronous delete has no fallback");
    for res in [-16, -5, -22, -1, -12] {
        assert_eq!(del_verdict(DelMode::Async, res), DelVerdict::Failed, "{res} is the command's own failure, retried, not a fallback");
        assert_eq!(del_verdict(DelMode::Sync, res), DelVerdict::Failed);
    }
    for mode in [DelMode::Async, DelMode::Sync] {
        assert_eq!(del_verdict(mode, 0), DelVerdict::Issued);
        assert_eq!(del_verdict(mode, -19), DelVerdict::Issued, "-ENODEV: the device does not exist, the delete is done");
        assert_eq!(del_verdict(mode, -2), DelVerdict::Issued);
    }
}

#[test]
fn ua10_an_async_delete_is_done_only_once_the_kernel_released_the_device() {
    use glidefs_kernels::ublk_admit_kernel::{deleted, DelMode};
    assert!(!deleted(DelMode::Async, false), "issued is not deleted: the slots and the number stay held");
    assert!(deleted(DelMode::Async, true));
    assert!(deleted(DelMode::Sync, false), "the synchronous delete returns after the release");
    assert!(deleted(DelMode::Sync, true));
}

#[test]
fn ua11_a_delete_the_kernel_took_is_never_issued_again() {
    use glidefs_kernels::ublk_admit_kernel::{del_verdict, issue_delete, DelMode, DelVerdict};
    assert!(issue_delete(false), "no delete taken yet: send it");
    assert!(!issue_delete(true), "taken: a retry only polls for the release (the number may already be another device's)");
    for mode in [DelMode::Async, DelMode::Sync] {
        assert_eq!(del_verdict(mode, -4), DelVerdict::Interrupted, "-EINTR: the kernel may have removed the device");
    }
}

#[test]
fn ua7_a_ublk_queues_request_is_valid_from_one_to_the_cap() {
    use glidefs_kernels::ublk_admit_kernel::{queues_request_ok, MAX_DEVICE_QUEUES};
    assert_eq!(MAX_DEVICE_QUEUES, 4);
    assert!(!queues_request_ok(0));
    for q in 1..=4 {
        assert!(queues_request_ok(q), "{q} queues");
    }
    assert!(!queues_request_ok(5), "one above the cap");
    assert!(!queues_request_ok(u16::MAX));
}

/// Red under `mut_legacy_retries_any_error`: a kernel without the legacy opcodes answers the retry `-EOPNOTSUPP` (-95) and the retry's answer
/// replaced the first attempt's real one. Only the answer to an unknown opcode (`-EOPNOTSUPP`) is asked again.
#[test]
fn dv11_only_an_unknown_opcode_is_retried_with_the_legacy_one() {
    assert!(legacy_retry(-95));
    for res in [0, 3, -1, -12, -16, -17, -22] {
        assert!(!legacy_retry(res), "{res} is the command's own answer");
    }
}

/// Red under `mut_a_taken_id_is_fatal` (the add fails at a taken hint) and `mut_any_id_failure_asks_again` (every failure asks again).
#[test]
fn dv12_a_taken_id_is_replaced_by_any_id_once() {
    assert_eq!(add_id_after(0, 5), AddId::Done);
    assert_eq!(add_id_after(-17, 5), AddId::AnyId);
    assert_eq!(add_id_after(-17, -1), AddId::Failed, "the second ask is not asked again");
    assert_eq!(add_id_after(-12, 5), AddId::Failed, "another id does not change a lack of memory");
    assert_eq!(add_id_after(-95, 5), AddId::Failed);
}

/// Red under `mut_failed_write_marked_written`: a write that failed leaves the last-written change where it was, so the change is still to write.
#[test]
fn dm3_a_failed_write_marks_nothing_written() {
    assert_eq!(written_after(4, 9, false), 4);
    assert!(needs_write(9, written_after(4, 9, false)));
    assert!(!covered(written_after(4, 9, false), 9));
    assert_eq!(written_after(4, 9, true), 9);
    assert!(!needs_write(9, written_after(4, 9, true)));
}

/// Red under `mut_corrupt_is_fresh`: a file that exists and does not parse is refused, not taken for no file.
#[test]
fn dm4_a_file_that_does_not_parse_is_refused() {
    assert_eq!(load_verdict(true, false), Load::Fresh);
    assert_eq!(load_verdict(false, true), Load::Use);
    assert_eq!(load_verdict(false, false), Load::Refuse);
}

/// The go-ahead types are built only by the kernel's decision: `del_command` carries the
/// mode `del_mode` picks. Red under `mut_corrupt_is_fresh`  and `mut_del_mode_ignores_support`.
#[test]
fn the_go_ahead_types_follow_the_kernels_verdict() {
    use glidefs_kernels::ublk_admit_kernel::{del_command, DelMode};
    assert_eq!(load_verdict(false, false), Load::Refuse, "an unusable file refuses the boot");
    assert_ne!(load_verdict(true, false), Load::Refuse);
    assert_ne!(load_verdict(false, true), Load::Refuse);
    assert_eq!(del_command(true).mode(), DelMode::Async);
    assert_eq!(del_command(false).mode(), DelMode::Sync);
}

/// Red under `mut_stray_ignores_in_flight` and `mut_stray_ignores_other_process`: a temporary file of the map's shape is stray only when neither a
/// write of this process nor a live other process holds it; other files never are.
#[test]
fn dm5_a_sweep_removes_only_the_files_no_live_process_holds() {
    use glidefs_kernels::device_map_kernel::is_stray;
    assert!(is_stray(true, false, false));
    assert!(!is_stray(true, false, true), "a write of this process in flight keeps its file");
    assert!(!is_stray(true, true, false), "a live other process (a handoff predecessor) keeps its file");
    assert!(!is_stray(false, false, false), "not the map's temporary name (the map itself, another map, a .corrupt file)");
}

/// Red under `mut_nbd_shutdown_forgives_map_removal`: a map that could not be removed (neither removed nor absent) is a failure.
#[test]
fn dm6_the_map_is_removed_by_a_shutdown_and_a_failed_removal_fails_it() {
    use glidefs_kernels::device_map_kernel::{map_removal, removal_verdict};
    use glidefs_kernels::local_files::Seen;
    assert!(removal_verdict(false, false).is_some());
    assert!(removal_verdict(true, false).is_none());
    assert!(removal_verdict(false, true).is_none());
    assert!(map_removal(Seen::Present, 0).is_some());
}

/// Red under `mut_nbd_map_removed_unseen`: a map a stat found absent is not removed (nothing to remove); one that is there, or that could not be
/// examined (the removal then names its failure), is, with every device confirmed down.
#[test]
fn dm8_a_map_is_removed_only_when_a_stat_did_not_find_it_absent() {
    use glidefs_kernels::device_map_kernel::map_removal;
    use glidefs_kernels::local_files::Seen;
    assert!(map_removal(Seen::Absent, 0).is_none(), "no map, nothing to remove");
    assert!(map_removal(Seen::Present, 0).is_some());
    assert!(map_removal(Seen::Unknown, 0).is_some(), "a map that could not be examined is attempted, and a failure is named");
    assert!(map_removal(Seen::Absent, 3).is_none());
}

/// Red under `mut_nbd_tuning_set_drops_scheduler`: the tuning set is the throttle and the scheduler, once each.
#[test]
fn nq1_the_tuning_set_is_the_throttle_and_the_scheduler() {
    use glidefs_kernels::nbd_queue::{param_file, queue_tuning};
    let files: Vec<_> = queue_tuning().iter().map(param_file).collect();
    assert_eq!(files, vec![("wbt_lat_usec", "0"), ("scheduler", "none")]);
}

/// Red under `mut_run_file_always_removed`: only the process that added a device removes its run file when it stops; a deleted device's file goes, a
/// failed delete keeps it.
#[test]
fn dv14_the_run_file_is_removed_by_its_adder_and_a_deleted_device_only() {
    use glidefs_kernels::ublk_ctrl_kernel::{run_file_removal, RunEnd};
    assert!(run_file_removal(RunEnd::Stopped { for_add_dev: true }).is_some());
    assert!(run_file_removal(RunEnd::Stopped { for_add_dev: false }).is_none(), "a handle that did not add the device never removes the adder's file");
    assert!(run_file_removal(RunEnd::Deleted { res: 0 }).is_some());
    assert!(run_file_removal(RunEnd::Deleted { res: -16 }).is_none(), "a failed delete keeps the file");
}

/// Red under `mut_nbd_map_removed_with_devices_up`: the map of a device that may still be connected is kept (a restart reclaims it by the map).
/// Liveness partner: with every device confirmed down the map is removed.
#[test]
fn dm5_a_map_is_kept_while_a_device_may_be_up() {
    use glidefs_kernels::device_map_kernel::map_removal;
    use glidefs_kernels::local_files::Seen;
    for seen in [Seen::Present, Seen::Unknown] {
        assert!(map_removal(seen, 1).is_none());
        assert!(map_removal(seen, 7).is_none());
        assert!(map_removal(seen, 0).is_some());
    }
}

/// Red under `mut_tmp_name_unswept`: the temporary file a write creates is named in the one shape the startup sweep reads, with the writer's pid, so a
/// crash leaves a file the sweep recognizes (and a live other process's file is told apart by that pid). Distinct writes get distinct files.
#[test]
fn dm6_a_writes_tmp_is_one_the_sweep_reads() {
    use glidefs_kernels::device_map_kernel::{tmp_class, tmp_name, TmpClass};
    for (pid, n) in [(1u32, 0u64), (4242, 7), (u32::MAX, u64::MAX)] {
        assert_eq!(tmp_class(&tmp_name("ublk_devices.json.", pid, n), "ublk_devices.json."), TmpClass::Owned { pid });
    }
    assert_ne!(tmp_name("m.", 1, 0), tmp_name("m.", 1, 1));
    assert_ne!(tmp_name("m.", 1, 0), tmp_name("m.", 2, 0));
    assert_eq!(tmp_class("other.7.3.tmp", "m."), TmpClass::Foreign, "another file's temporary is not the map's");
}

/// Red under `mut_tmp_owner_probe_ignored` (a live other process's temporary is removed under its writer) and `mut_tmp_own_pid_is_live` (this process's
/// own leftover is kept forever): the sweep's decision over a class, the sweeping pid, the owner's probe answer and the in-flight fact.
#[test]
fn dm7_a_sweep_keeps_a_live_owners_tmp_and_removes_every_other_stray() {
    use glidefs_kernels::device_map_kernel::{tmp_sweeps, TmpClass};
    let (me, other) = (100u32, 4242u32);
    assert!(!tmp_sweeps(TmpClass::Owned { pid: other }, me, true, false), "another live process keeps its file");
    assert!(tmp_sweeps(TmpClass::Owned { pid: other }, me, false, false), "a gone process's file is stray");
    assert!(tmp_sweeps(TmpClass::Owned { pid: me }, me, true, false), "this process's earlier leftover is stray whatever the probe says of its own pid");
    assert!(!tmp_sweeps(TmpClass::Owned { pid: me }, me, true, true), "a write of this process holds its file");
    assert!(!tmp_sweeps(TmpClass::Owned { pid: other }, me, false, true));
    for alive in [false, true] {
        for in_flight in [false, true] {
            assert!(!tmp_sweeps(TmpClass::Foreign, me, alive, in_flight), "a name that is not the map's temporary is never removed");
        }
    }
}
