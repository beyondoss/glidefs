//! K3 `pack_window` against the real kernel (plain data in, decision out). Each mutant of the kernel fails at least one test here.
use glidefs_kernels::key_grammar::Fam;
use glidefs_kernels::pack_window::{HeadX, PackX, dead_exec, may_name_exec, pending_exec};

const V: &[u8] = b"vol";
const W: &[u8] = b"other";

fn pack(inc: u128, tok: u128, seq: u64) -> PackX<'static> {
    PackX {
        fam: Fam::Pack,
        vol: V,
        inc,
        tok,
        seq,
    }
}
fn head(inc: u128, tok: u128, published: u64) -> HeadX<'static> {
    HeadX {
        vol: V,
        inc,
        tok,
        published,
    }
}

#[test]
fn a_key_above_the_heads_token_is_pending() {
    let h = head(1, 5, 10);
    assert!(pending_exec(pack(1, 6, 1), Some(h)));
    assert!(!dead_exec(pack(1, 6, 1), false, Some(h)));
    assert!(pending_exec(pack(1, 5, 10), Some(h)));
    assert!(pending_exec(pack(1, 5, 11), Some(h)));
}

#[test]
fn a_key_at_or_below_the_head_is_dead_when_unnamed() {
    let h = head(1, 5, 10);
    assert!(dead_exec(pack(1, 5, 9), false, Some(h)));
    assert!(dead_exec(pack(1, 4, 99), false, Some(h)));
    assert!(
        !dead_exec(pack(1, 4, 99), true, Some(h)),
        "a named key is never dead"
    );
}

#[test]
fn a_key_of_another_incarnation_is_dead() {
    let h = head(2, 1, 1);
    assert!(!pending_exec(pack(1, 9, 9), Some(h)));
    assert!(dead_exec(pack(1, 9, 9), false, Some(h)));
}

#[test]
fn a_head_of_another_volume_holds_every_key() {
    let h = HeadX {
        vol: W,
        inc: 1,
        tok: 9,
        published: 9,
    };
    assert!(pending_exec(pack(1, 1, 1), Some(h)));
    assert!(!dead_exec(pack(1, 1, 1), false, Some(h)));
}

#[test]
fn no_head_releases_every_unnamed_key() {
    assert!(!pending_exec(pack(1, 9, 9), None));
    assert!(dead_exec(pack(1, 9, 9), false, None));
}

#[test]
fn only_packs_and_spills_are_ever_dead() {
    for fam in [Fam::Snap, Fam::Tomb, Fam::IncTomb, Fam::Head, Fam::Foreign] {
        let k = PackX {
            fam,
            ..pack(1, 1, 1)
        };
        assert!(!dead_exec(k, false, None), "{fam:?}");
    }
    let spill = PackX {
        fam: Fam::Spill,
        ..pack(1, 1, 1)
    };
    assert!(dead_exec(spill, false, None));
}

#[test]
fn a_commit_names_the_next_slot_of_its_own_token_only() {
    let pred = head(1, 5, 10);
    assert!(may_name_exec(pred, 5, pack(1, 5, 11)));
    assert!(!may_name_exec(pred, 5, pack(1, 5, 12)));
    assert!(!may_name_exec(pred, 5, pack(1, 5, 10)));
    assert!(!may_name_exec(pred, 4, pack(1, 4, 11)));
    assert!(
        !may_name_exec(pred, 6, pack(1, 6, 11)),
        "a holder above the head's token names nothing"
    );
    assert!(!may_name_exec(pred, 5, pack(2, 5, 11)));
    assert!(!may_name_exec(pred, 5, pack(1, 6, 11)));
    assert!(!may_name_exec(
        pred,
        5,
        PackX {
            vol: W,
            ..pack(1, 5, 11)
        }
    ));
    let top = head(1, 5, u64::MAX);
    assert!(!may_name_exec(top, 5, pack(1, 5, 0)));
    // what a commit names is pending: never dead at the head it was named against
    assert!(pending_exec(pack(1, 5, 11), Some(pred)));
}

#[test]
fn the_slot_at_published_is_pending_and_the_one_below_is_not() {
    let h = head(1, 5, 10);
    assert!(pending_exec(pack(1, 5, 10), Some(h)));
    assert!(!pending_exec(pack(1, 5, 9), Some(h)));
}
