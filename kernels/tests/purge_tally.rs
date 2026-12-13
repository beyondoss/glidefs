//! `purge_tally`: a purge is `Done` only when no item failed or was refused (a failed delete or listing is never swallowed, a clean purge is
//! never refused), and a purge deletes only keys under its disk's own prefix. Red under `mut_s4_purge_swallows`, `mut_purge_refuses_clean`,
//! `mut_purge_prefix_unchecked` and `mut_purge_prefix_refuses_all`.
use glidefs_kernels::purge_tally::{
    Item, Tally, Verdict, purge_prefix, purge_verdict, tally_empty, tally_step,
};

fn run(items: &[Item]) -> Verdict {
    purge_verdict(items.iter().fold(tally_empty(), |t, i| tally_step(t, *i)))
}

#[test]
fn an_empty_or_gone_only_purge_is_done() {
    assert_eq!(run(&[]), Verdict::Done);
    assert_eq!(
        run(&[Item::Gone, Item::Gone]),
        Verdict::Done,
        "a clean purge is not refused"
    );
    assert_eq!(
        purge_verdict(Tally {
            list_failed: false,
            delete_failed: false,
            refused: false
        }),
        Verdict::Done
    );
}

#[test]
fn every_failure_is_kept_and_named() {
    assert_eq!(
        run(&[Item::Gone, Item::ListFailed]),
        Verdict::ListFailed,
        "a failed listing is not swallowed"
    );
    assert_eq!(
        run(&[Item::DeleteFailed, Item::Gone]),
        Verdict::DeleteFailed,
        "a failed delete is not swallowed"
    );
    assert_eq!(run(&[Item::Refused, Item::Gone]), Verdict::Refused);
    assert_eq!(
        run(&[Item::Refused, Item::DeleteFailed]),
        Verdict::DeleteFailed,
        "a failed delete outranks a refusal"
    );
    assert_eq!(
        run(&[Item::DeleteFailed, Item::ListFailed]),
        Verdict::ListFailed,
        "a failed listing outranks a failed delete"
    );
}

#[test]
fn the_tally_records_what_the_step_saw() {
    let t = tally_step(tally_empty(), Item::DeleteFailed);
    assert_eq!(
        t,
        Tally {
            list_failed: false,
            delete_failed: true,
            refused: false
        }
    );
    assert_eq!(tally_step(t, Item::Gone), t, "a gone item changes nothing");
}

#[test]
fn the_prefix_is_the_disks_own() {
    assert_eq!(
        purge_prefix(b"db", b"db/exports/pool", b"vol", false).unwrap(),
        b"db/exports/pool/snapshots/vol/"
    );
    assert_eq!(
        purge_prefix(b"db", b"db/exports/pool", b"vol", true).unwrap(),
        b"db/exports/pool/snapshot-owners/vol/"
    );
}

#[test]
fn a_prefix_that_could_reach_another_disk_or_a_pack_is_refused() {
    assert_eq!(
        purge_prefix(b"db", b"other/exports/pool", b"vol", false),
        None,
        "not under this database"
    );
    assert_eq!(
        purge_prefix(b"db", b"db/pool", b"vol", false),
        None,
        "not an exports base"
    );
    assert_eq!(
        purge_prefix(b"db", b"db/exports/a/b", b"vol", false),
        None,
        "a pool with a slash names a deeper tree"
    );
    assert_eq!(
        purge_prefix(b"db", b"db/exports/pool", b"a/b", false),
        None,
        "a name with a slash reaches another disk"
    );
    assert_eq!(purge_prefix(b"db", b"db/exports/pool", b"a/b", true), None);
}
