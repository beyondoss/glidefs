//! `glidefs_kernels::attempts` as every bounded retry loop in `glidefs` calls it. Red under `mut_attempts_off_by_one`,
//! `mut_attempts_unbounded`, `mut_attempts_retries_permanent` and `mut_backoff_uncapped`
//! (`cargo test -p glidefs-kernels --features mut_x --test attempts`).

use glidefs_kernels::attempts::{
    BACKOFF_CAP_MS, BACKOFF_START_MS, Next, Site, backoff_after, bound, next_try,
    status_is_transient, zc_refused_next,
};

const SITES: [Site; 14] = [
    Site::ManifestRebase,
    Site::AttachSeize,
    Site::AdmitClaim,
    Site::DrainPass,
    Site::ZcBackfill,
    Site::HoldBlob,
    Site::NbdConnect,
    Site::DeviceMapWrite,
    Site::ClaimRelease,
    Site::PackCreate,
    Site::PackReupload,
    Site::ProbeReread,
    Site::ConditionalDelete,
    Site::CutSnapshotPut,
];

/// The loop every site runs: try, on a retryable failure ask the kernel, stop on `GiveUp`. A loop whose every try fails makes exactly `bound`
/// tries (the liveness lemma, run). Capped at `bound + 2` so a mutant that never gives up fails the test instead of hanging it.
fn tries_until_give_up(s: Site) -> u32 {
    let mut failed = 0;
    while failed < bound(s) + 2 {
        failed += 1;
        if next_try(s, failed, true) == Next::GiveUp {
            return failed;
        }
    }
    failed
}

#[test]
fn a_failing_loop_gives_up_after_exactly_its_bound() {
    for s in SITES {
        assert_eq!(tries_until_give_up(s), bound(s), "{s:?}");
    }
}

/// The bounds the sites had as literals: a change is a decision, not a drive-by.
#[test]
fn the_bounds_are_the_ones_the_loops_had() {
    let got: Vec<u32> = SITES.iter().map(|s| bound(*s)).collect();
    assert_eq!(got, [3, 3, 5, 100, 16, 5, 10, 8, 3, 3, 3, 3, 6, 3]);
}

/// A failure no retry cures costs no second try, at any count.
#[test]
fn a_permanent_failure_gives_up_at_once() {
    for s in SITES {
        for failed in 0..=bound(s) + 1 {
            assert_eq!(
                next_try(s, failed, false),
                Next::GiveUp,
                "{s:?} after {failed}"
            );
        }
    }
}

/// The last permitted failure is the one that ends the loop; the one before it retries.
#[test]
fn the_last_try_is_the_bound_th() {
    for s in SITES {
        assert_eq!(next_try(s, bound(s) - 1, true), Next::Again, "{s:?}");
        assert_eq!(next_try(s, bound(s), true), Next::GiveUp, "{s:?}");
        assert_eq!(next_try(s, bound(s) + 1, true), Next::GiveUp, "{s:?}");
    }
}

/// The drain's wait doubles from its start, stops at the cap and never exceeds it; the whole drain waits under 510 s.
#[test]
fn the_drain_backoff_doubles_to_its_cap_and_stays() {
    let mut w = BACKOFF_START_MS;
    let mut seen = vec![w];
    let mut total = 0u64;
    for _ in 0..bound(Site::DrainPass) {
        total += w;
        w = backoff_after(w);
        assert!(w <= BACKOFF_CAP_MS, "{w} over the cap");
        seen.push(w);
    }
    assert_eq!(&seen[..8], &[100, 200, 400, 800, 1600, 3200, 5000, 5000]);
    assert!(total <= 510_000, "{total} ms");
    assert_eq!(backoff_after(BACKOFF_CAP_MS), BACKOFF_CAP_MS);
}

/// A zero-copy write over `blocks` blocks refused at most once per block, of either kind (held slot or eviction), is never given up on, and one that
/// keeps being refused is given up on at `blocks + 1` refusals. Red under `mut_zc2_evict_retry_off_by_one` (it gives up with a block still winnable).
#[test]
fn a_zero_copy_write_is_refused_at_most_once_per_block_and_never_given_up_on_for_it() {
    for blocks in 1..=100u32 {
        for held in 0..=blocks {
            for evicted in 0..=(blocks - held) {
                assert_eq!(
                    zc_refused_next(held, evicted, blocks),
                    Next::Again,
                    "held {held} evicted {evicted} of {blocks}"
                );
            }
            assert_eq!(
                zc_refused_next(held, blocks - held + 1, blocks),
                Next::GiveUp,
                "{blocks} blocks, {held} held"
            );
        }
        assert_eq!(zc_refused_next(blocks + 1, 0, blocks), Next::GiveUp);
    }
}

/// Only a throttle or a server fault is a failure a repeat can cure: a 412 (a newer writer) and a 409 (a racing conditional write) are answers
/// about the object and are never repeated. Red under `mut_attempts_retries_permanent` only for the loop; this pins the classification.
#[test]
fn only_a_server_fault_or_throttle_is_transient() {
    for status in 100..=599u16 {
        assert_eq!(
            status_is_transient(status),
            matches!(status, 500 | 502 | 503 | 504),
            "{status}"
        );
    }
}
