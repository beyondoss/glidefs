//! `glidefs_kernels::preimage` as the claim map, the materialization and the model take it. Red under `mut_x9_fetch_before_claim`.

use glidefs_kernels::preimage::{Aph, CEv, MEv, Slot, claim_step, mat_step, slot_live};

/// X9: a materialization is claim, then fetch under the claim, then land; no other order is admitted.
#[test]
fn a_materialization_is_claim_then_fetch_then_land() {
    assert_eq!(mat_step(Aph::Idle, MEv::Claim), Some(Aph::Claimed));
    assert_eq!(mat_step(Aph::Claimed, MEv::Fetch), Some(Aph::Fetched));
    assert_eq!(mat_step(Aph::Fetched, MEv::Land), Some(Aph::Ready));
    // A fetch before the claim: the pre-image could go stale (a sibling's newer write uploaded and evicted) before the block is pinned.
    assert_eq!(
        mat_step(Aph::Idle, MEv::Fetch),
        None,
        "a fetch needs the claim"
    );
    assert_eq!(
        mat_step(Aph::Fetched, MEv::Claim),
        None,
        "a claim after the fetch pins a stale pre-image"
    );
    assert_eq!(mat_step(Aph::Idle, MEv::Land), None);
    assert_eq!(
        mat_step(Aph::Claimed, MEv::Land),
        None,
        "a landing needs the fetch"
    );
}

/// The claim map's slot: one holder, a token only its holder's release removes, an invalidation that keeps the slot held, a steal that replaces
/// a materialization's token.
#[test]
fn a_claim_slot_has_one_holder_and_an_identity() {
    let claimed = |t| {
        Some(Slot {
            token: t,
            valid: true,
            materializing: true,
        })
    };
    // Granted to a free slot only.
    assert_eq!(
        claim_step(
            None,
            CEv::Claim {
                token: 1,
                materializing: true
            }
        ),
        (claimed(1), true)
    );
    assert_eq!(
        claim_step(
            claimed(1),
            CEv::Claim {
                token: 2,
                materializing: false
            }
        ),
        (claimed(1), false)
    );
    // Invalidated: still held, no longer live.
    let (inv, took) = claim_step(claimed(1), CEv::Invalidate);
    assert!(
        took && inv
            == Some(Slot {
                token: 1,
                valid: false,
                materializing: true
            })
    );
    assert!(
        slot_live(claimed(1), 1)
            && !slot_live(inv, 1)
            && !slot_live(claimed(1), 2)
            && !slot_live(None, 1)
    );
    assert_eq!(
        claim_step(
            inv,
            CEv::Claim {
                token: 3,
                materializing: true
            }
        ),
        (inv, false),
        "an invalidated slot is still held"
    );
    // A release by another token leaves it.
    assert_eq!(
        claim_step(claimed(1), CEv::Release { token: 2 }),
        (claimed(1), false)
    );
    assert_eq!(
        claim_step(claimed(1), CEv::Release { token: 1 }),
        (None, true)
    );
    // A steal replaces a materialization's token; a promote's slot is not stolen.
    assert_eq!(
        claim_step(claimed(1), CEv::Steal { token: 5 }),
        (
            Some(Slot {
                token: 5,
                valid: true,
                materializing: false
            }),
            true
        )
    );
    let promote = Some(Slot {
        token: 1,
        valid: true,
        materializing: false,
    });
    assert_eq!(
        claim_step(promote, CEv::Steal { token: 5 }),
        (promote, false)
    );
    assert_eq!(claim_step(None, CEv::Steal { token: 5 }), (None, false));
}
