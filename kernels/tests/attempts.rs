//! `glidefs_kernels::attempts` as every bounded retry loop in `glidefs` calls it. Red under `mut_attempts_off_by_one`,
//! `mut_attempts_unbounded`, `mut_attempts_retries_permanent` and `mut_backoff_uncapped`
//! (`cargo test -p glidefs-kernels --features mut_x --test attempts`).

use glidefs_kernels::attempts::{status_is_transient, backoff_after, bound, next_try, zc_refused_next, Next, Site, BACKOFF_CAP_MS, BACKOFF_START_MS};

const SITES: [Site; 17] =
    [Site::ManifestRebase, Site::AttachSeize, Site::AdmitClaim, Site::DrainPass, Site::ZcBackfill, Site::HoldBlob, Site::NbdConnect, Site::DeviceMapWrite, Site::ClaimRelease, Site::PackCreate, Site::PackReupload, Site::ProbeReread, Site::ConditionalDelete, Site::CutSnapshotPut, Site::SymlinkChain, Site::PackId, Site::HeadThrottled];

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
    assert_eq!(got, [3, 3, 5, 100, 16, 5, 10, 8, 3, 3, 3, 3, 6, 3, 40, 8, 6]);
}

/// A failure no retry cures costs no second try, at any count.
#[test]
fn a_permanent_failure_gives_up_at_once() {
    for s in SITES {
        for failed in 0..=bound(s) + 1 {
            assert_eq!(next_try(s, failed, false), Next::GiveUp, "{s:?} after {failed}");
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

/// A zero-copy write refused with its deadline unspent is never given up on, however many refusals it took; at the deadline it is. Red under
/// `mut_zc2_refusal_gives_up_at_once` (a write refused once, by a sibling, gives up with its whole deadline left).
#[test]
fn a_zero_copy_write_is_given_up_on_only_at_its_deadline() {
    for deadline in [1u64, 100, 10_000] {
        for waited in [0, deadline / 2, deadline - 1] {
            assert_eq!(zc_refused_next(waited, deadline), Next::Again, "waited {waited} of {deadline}");
        }
        for waited in [deadline, deadline + 1, u64::MAX] {
            assert_eq!(zc_refused_next(waited, deadline), Next::GiveUp, "waited {waited} of {deadline}");
        }
    }
}

/// Only a throttle or a server fault is a failure a repeat can cure: a 412 (a newer writer) and a 409 (a racing conditional write) are answers
/// about the object and are never repeated. Red under `mut_attempts_retries_permanent` only for the loop; this pins the classification.
#[test]
fn only_a_server_fault_or_throttle_is_transient() {
    for status in 100..=599u16 {
        assert_eq!(status_is_transient(status), matches!(status, 429 | 500 | 502 | 503 | 504), "{status}");
    }
}

/// A zero-copy write refused with no slot held pauses: a positive ramp up to the cap while its deadline lasts, never past what remains of it.
/// Red under `mut_zc7_evict_refusal_spins` (no pause).
#[test]
fn an_evicted_zero_copy_write_pauses_within_its_deadline() {
    use glidefs_kernels::attempts::{zc_evict_pause_ms, ZC_EVICT_PAUSE_CAP_MS};
    for deadline in [1u64, 10, 10_000] {
        for evicted in [1u32, 2, 15, 16, 1000, u32::MAX] {
            for waited in [0, deadline / 2, deadline - 1] {
                let p = zc_evict_pause_ms(evicted, waited, deadline);
                assert!(p > 0 && p <= ZC_EVICT_PAUSE_CAP_MS && p <= deadline - waited, "{evicted} {waited}/{deadline}: {p}");
            }
            assert_eq!(zc_evict_pause_ms(evicted, deadline, deadline), 0);
        }
    }
    assert_eq!(zc_evict_pause_ms(1, 0, 10_000), 4);
    assert_eq!(zc_evict_pause_ms(100, 0, 10_000), ZC_EVICT_PAUSE_CAP_MS);
}
