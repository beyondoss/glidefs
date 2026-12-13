//! `glidefs_kernels::promote` as `CacheInner::promote_syncing_blocks` and `evict_synced` call it. Red under `mut_x10_stale_zero_copied`,
//! `mut_x11_waiter_skips_recheck`, `mut_x12_claim_without_recheck`, `mut_x13_copy_ignores_token`, `mut_x14_evict_without_drain`,
//! `mut_x15_reread_clean_proceeds`.

use glidefs_kernels::flush_kernel::Phase;
use glidefs_kernels::preimage::Slot;
use glidefs_kernels::promote::{
    CopyV, ReadV, WaitV, after_wait, claim_attempt, copy_verdict, evict_admitted, read_verdict,
    recheck_verdict,
};

/// What a promoter does with the state it read: a present block needs nothing, a SYNCING or NOT_PRESENT one with a flushing file is claimed, a
/// CLEAN one is another writer's.
#[test]
fn a_promoter_claims_only_a_syncing_or_not_present_block_with_a_flushing_file() {
    for st in [
        Phase::Dirty,
        Phase::Clean,
        Phase::Syncing,
        Phase::NotPresent,
    ] {
        for ffp in [false, true] {
            for require in [false, true] {
                let v = read_verdict(ffp, st, false, require, false);
                let claims = ffp && matches!(st, Phase::Syncing | Phase::NotPresent);
                assert_eq!(
                    v == ReadV::Claim,
                    claims,
                    "{st:?} ffp={ffp} require={require}"
                );
            }
        }
    }
    // Without a flushing file a sub-block write cannot recover a SYNCING or NOT_PRESENT block; a full-block one does not need to.
    assert_eq!(
        read_verdict(false, Phase::NotPresent, false, true, false),
        ReadV::Bail
    );
    assert_eq!(
        read_verdict(false, Phase::Syncing, false, false, false),
        ReadV::Done
    );
}

/// X15: a CLEAN block whose slot is held is a materialization in flight; one met on a re-read is a bypassing writer's. A sub-block write refuses
/// both; a CLEAN block met on the first read with the slot free is the writer's own zero-prior claim or a full-block write that covers it.
#[test]
fn a_promote_reread_of_a_clean_block_bails() {
    assert_eq!(
        read_verdict(true, Phase::Clean, true, true, false),
        ReadV::Bail,
        "a materialization in flight"
    );
    assert_eq!(
        read_verdict(true, Phase::Clean, false, true, true),
        ReadV::Bail,
        "a CLEAN block met on a re-read"
    );
    assert_eq!(
        read_verdict(true, Phase::Clean, false, true, false),
        ReadV::Done,
        "its own zero-prior claim"
    );
    assert_eq!(
        read_verdict(true, Phase::Clean, false, false, true),
        ReadV::Done,
        "a full-block write covers every byte"
    );
}

/// The claim: a free slot is granted, a materialization's is taken over (its landing needs a CLEAN block), another promoter's is not.
#[test]
fn a_promoter_takes_a_free_slot_or_a_materializations_never_a_promoters() {
    let live = |m| {
        Some(Slot {
            token: 7,
            valid: true,
            materializing: m,
        })
    };
    let mine = Some(Slot {
        token: 9,
        valid: true,
        materializing: false,
    });
    assert_eq!(claim_attempt(None, 9), (mine, true));
    assert_eq!(
        claim_attempt(live(true), 9),
        (mine, true),
        "a materialization's slot is taken over"
    );
    assert_eq!(
        claim_attempt(live(false), 9),
        (live(false), false),
        "a promoter's is not"
    );
    let stale = Some(Slot {
        token: 7,
        valid: false,
        materializing: false,
    });
    assert_eq!(
        claim_attempt(stale, 9),
        (stale, false),
        "an invalidated promoter's slot is still its holder's"
    );
}

/// X11: a parked promoter whose wait ended re-reads; one whose wait timed out refuses if it needs the block's other bytes.
#[test]
fn a_parked_promoter_rechecks_and_never_goes_on_unpromoted() {
    assert_eq!(after_wait(true, true), WaitV::Recheck);
    assert_eq!(after_wait(true, false), WaitV::Recheck);
    assert_eq!(after_wait(false, true), WaitV::Bail);
    assert_eq!(after_wait(false, false), WaitV::Recheck);
}

/// X12: the state is read again under the claim; a block that moved since the read is not copied over.
#[test]
fn a_claim_on_a_state_that_moved_does_not_go_on() {
    for a in [
        Phase::Dirty,
        Phase::Clean,
        Phase::Syncing,
        Phase::NotPresent,
    ] {
        for b in [
            Phase::Dirty,
            Phase::Clean,
            Phase::Syncing,
            Phase::NotPresent,
        ] {
            assert_eq!(recheck_verdict(a, b), a == b, "{a:?} then {b:?}");
        }
    }
}

/// X10, X13: a NOT_PRESENT block's zero flushing bytes are never copied (an earlier flush evicted it); a NOT_PRESENT copy lands only under a live
/// claim; a SYNCING block's copy needs neither (it cannot be bypassed).
#[test]
fn a_copy_lands_only_what_the_flushing_file_really_holds_under_a_live_claim() {
    assert_eq!(
        copy_verdict(Phase::NotPresent, true, true, true),
        CopyV::Bail,
        "stale zeros, a sub-block write"
    );
    assert_eq!(
        copy_verdict(Phase::NotPresent, true, false, true),
        CopyV::Skip,
        "stale zeros, a full-block write"
    );
    assert_eq!(
        copy_verdict(Phase::NotPresent, false, true, false),
        CopyV::Retry,
        "the claim was invalidated"
    );
    assert_eq!(
        copy_verdict(Phase::NotPresent, false, true, true),
        CopyV::CopyLocked
    );
    assert_eq!(copy_verdict(Phase::Syncing, true, true, false), CopyV::Copy);
    assert_eq!(
        copy_verdict(Phase::Syncing, false, false, true),
        CopyV::Copy
    );
}

/// X14: an eviction needs the data-file write lock and the manifest that names the upload.
#[test]
fn an_eviction_needs_the_write_lock_and_the_manifest() {
    assert!(evict_admitted(true, true, false));
    assert!(
        !evict_admitted(false, true, false),
        "a writer is inside the gate"
    );
    assert!(
        !evict_admitted(true, false, false),
        "the manifest does not name the upload"
    );
}

/// ZC1: a block a zero-copy write is preparing is never evicted, whatever else admits it. Red under `mut_zc1_evict_ignores_pin`.
#[test]
fn a_pinned_block_is_never_evicted() {
    assert!(
        !evict_admitted(true, true, true),
        "the flusher took a block a write is preparing"
    );
    assert!(!evict_admitted(false, false, true));
}
