//! `ddb_meta`: the DynamoDB backend's decisions. Each mutant (`mut_ddb_*`, `mut_pair_*`, `mut_gate_*`, `mut_m404_*`) is red here and in Verus.
use glidefs_kernels::ddb_meta::*;
use glidefs_kernels::metastore_reply::{Answer, Call, Verdict, verdict};

const ID: u128 = 0xabcd;
const OTHER: u128 = 0x1234;
fn pair(table_id: u128, backend: Backend) -> Pair {
    Pair {
        e: 7,
        table_id,
        backend,
    }
}

#[test]
fn a_conditional_write_names_the_incarnation() {
    for c in [Call::PutIf, Call::DeleteIf] {
        let w = cond(c);
        assert!(w.ver && w.inc && !w.absent, "{c:?}: {w:?}");
    }
    let w = cond(Call::Create);
    assert!(w.absent && !w.ver && !w.inc);
}

#[test]
fn a_missing_table_is_ambiguous() {
    for c in [Call::Create, Call::PutIf, Call::DeleteIf] {
        assert_eq!(
            verdict(c, answer(c, Resp::TableMissing)),
            Verdict::Ambiguous,
            "{c:?}"
        );
        assert_eq!(verdict(c, answer(c, Resp::Other)), Verdict::Ambiguous);
        assert_eq!(verdict(c, answer(c, Resp::Ok)), Verdict::Applied);
    }
    // a refused condition that returned the old item is a refusal; with no item a conditional delete is "gone" and a conditional put is refused
    assert_eq!(
        answer(Call::PutIf, Resp::CondFailed { old_present: true }),
        Answer::ConditionFailed
    );
    assert_eq!(
        verdict(
            Call::DeleteIf,
            answer(Call::DeleteIf, Resp::CondFailed { old_present: false })
        ),
        Verdict::Applied
    );
    assert_eq!(
        verdict(
            Call::PutIf,
            answer(Call::PutIf, Resp::CondFailed { old_present: false })
        ),
        Verdict::Rejected
    );
    assert_eq!(
        verdict(
            Call::Create,
            answer(Call::Create, Resp::CondFailed { old_present: true })
        ),
        Verdict::Rejected
    );
}

#[test]
fn the_limit_counts_the_key() {
    assert!(fits(MAX_KEY, MAX_VALUE));
    assert!(!fits(MAX_KEY, MAX_VALUE + 1));
    // a longer key leaves less for the value
    assert!(fits(10, MAX_VALUE + 100));
    assert!(!fits(MAX_KEY, MAX_VALUE + 100));
    assert!(!fits(u64::MAX, 1) && !fits(1, u64::MAX));
}

#[test]
fn a_restored_table_is_unpaired() {
    let p = pair(ID, Backend::Ddb);
    assert_eq!(
        pair_verdict(Rec::Is(p), Rec::Is(p), Live::Id(ID)),
        PairVerdict::Paired
    );
    assert_eq!(
        pair_verdict(Rec::Is(p), Rec::Is(p), Live::Id(OTHER)),
        PairVerdict::Unpaired,
        "a restore is a new table with a new TableId"
    );
    assert_eq!(
        pair_verdict(Rec::Is(p), Rec::Is(pair(OTHER, Backend::Ddb)), Live::Id(ID)),
        PairVerdict::Unpaired,
        "one copy names another table"
    );
    assert_eq!(
        pair_verdict(Rec::Is(p), Rec::Is(Pair { e: 8, ..p }), Live::Id(ID)),
        PairVerdict::Unpaired,
        "different E"
    );
}

#[test]
fn an_s3_sentinel_is_unpaired() {
    let d = pair(ID, Backend::Ddb);
    let s = pair(ID, Backend::S3);
    assert_eq!(
        pair_verdict(Rec::Is(s), Rec::Is(d), Live::Id(ID)),
        PairVerdict::Unpaired
    );
    assert_eq!(
        pair_verdict(Rec::Is(d), Rec::Is(s), Live::Id(ID)),
        PairVerdict::Unpaired
    );
    assert_eq!(
        pair_verdict(Rec::Absent, Rec::Absent, Live::Id(ID)),
        PairVerdict::Unpaired
    );
    assert_eq!(
        pair_verdict(Rec::Is(d), Rec::Absent, Live::Id(ID)),
        PairVerdict::Unpaired
    );
}

#[test]
fn an_unreadable_check_is_waited_out() {
    let p = pair(ID, Backend::Ddb);
    for (a, b, l) in [
        (Rec::Unreadable, Rec::Is(p), Live::Id(ID)),
        (Rec::Is(p), Rec::Unreadable, Live::Id(ID)),
        (Rec::Is(p), Rec::Is(p), Live::Err),
        (Rec::Is(p), Rec::Is(p), Live::NotFound),
    ] {
        assert_eq!(pair_verdict(a, b, l), PairVerdict::Unknown);
    }
}

#[test]
fn the_first_pairing_needs_an_empty_head_store() {
    assert_eq!(
        pair_plan(Rec::Absent, Rec::Absent, ID, true),
        PairAct::PutS3
    );
    assert_eq!(
        pair_plan(Rec::Absent, Rec::Absent, ID, false),
        PairAct::Refuse
    );
}

#[test]
fn a_half_pairing_is_completed_only_for_the_live_table() {
    let ours = Rec::Is(pair(ID, Backend::Ddb));
    // a crash between the two writes: the present copy names the live table, the other is absent, heads are empty
    assert_eq!(pair_plan(ours, Rec::Absent, ID, true), PairAct::PutItem);
    // the item alone is a table paired to ANOTHER S3 store as far as this store can tell: refused, never completed
    assert_eq!(pair_plan(Rec::Absent, ours, ID, true), PairAct::Refuse);
    // ... never over heads
    assert_eq!(pair_plan(ours, Rec::Absent, ID, false), PairAct::Refuse);
    // another table's sentinel (a restore) or another backend's is never completed
    let other = Rec::Is(pair(ID + 1, Backend::Ddb));
    let s3 = Rec::Is(pair(ID, Backend::S3));
    for r in [other, s3, Rec::Unreadable] {
        assert_eq!(pair_plan(Rec::Absent, r, ID, true), PairAct::Refuse);
        assert_eq!(pair_plan(r, Rec::Absent, ID, true), PairAct::Refuse);
    }
    // both present (matching or not) or an unreadable partner: the check decides, this refuses
    assert_eq!(pair_plan(ours, ours, ID, true), PairAct::Refuse);
    assert_eq!(pair_plan(Rec::Unreadable, ours, ID, true), PairAct::Refuse);
}

#[test]
fn a_grant_needs_a_validation_begun_after_the_ask() {
    let g = gate_new();
    // a validation that began and matched BEFORE the grant was asked for does not serve it
    let (g, n1) = begin(g);
    let g = finish(g, n1, Fresh::Match);
    let ticket = ask(&g);
    assert!(
        !may_grant(&g, ticket),
        "a stale validation granted a later ask"
    );
    let (g, n2) = begin(g);
    assert!(
        !may_grant(&g, ticket),
        "a validation in flight is not a verdict"
    );
    let g = finish(g, n2, Fresh::Match);
    assert!(may_grant(&g, ticket));
    // a mismatch latches: every ticket is refused, including ones a matching validation had served
    let t3 = ask(&g);
    let (g, n3) = begin(g);
    let g = finish(g, n3, Fresh::Mismatch);
    assert!(g.latched && !may_grant(&g, t3) && !may_grant(&g, ticket));
    // a failed validation grants nothing and latches nothing
    let g = gate_new();
    let t = ask(&g);
    let (g, n) = begin(g);
    let g = finish(g, n, Fresh::Failed);
    assert!(!g.latched && !may_grant(&g, t));
}

#[test]
fn a_table_with_ttl_is_refused() {
    let t = Table {
        active: true,
        ttl: Ttl::Enabled,
        protected: true,
    };
    assert_eq!(table_verdict(t), TableVerdict::RefuseTtl);
    assert_eq!(
        table_verdict(Table {
            ttl: Ttl::Disabled,
            ..t
        }),
        TableVerdict::Pass
    );
    assert_eq!(
        table_verdict(Table {
            ttl: Ttl::Unknown,
            ..t
        }),
        TableVerdict::Wait
    );
    assert_eq!(
        table_verdict(Table { active: false, ..t }),
        TableVerdict::Wait
    );
}

#[test]
fn an_unprotected_table_is_refused() {
    let t = Table {
        active: true,
        ttl: Ttl::Disabled,
        protected: false,
    };
    assert_eq!(table_verdict(t), TableVerdict::RefuseUnprotected);
}

#[test]
fn a_moving_head_is_not_lineage_lost() {
    assert_eq!(after_404(HeadNow::NamesSame, 0), Spill::Lost);
    assert_eq!(after_404(HeadNow::NamesOther, 0), Spill::Reread);
    assert_eq!(after_404(HeadNow::Inline, 0), Spill::Reread);
    assert_eq!(
        after_404(HeadNow::NamesOther, K_M),
        Spill::Retry,
        "re-reads exhausted: unavailable, never lost"
    );
    assert_eq!(after_404(HeadNow::Err, 0), Spill::Retry);
    assert_eq!(after_404(HeadNow::Absent, 0), Spill::Purged);
}

#[test]
fn the_item_is_never_written_before_the_s3_copy() {
    let ours = Rec::Is(pair(ID, Backend::Ddb));
    for item in [
        Rec::Absent,
        ours,
        Rec::Unreadable,
        Rec::Is(pair(ID + 1, Backend::Ddb)),
    ] {
        for h in [true, false] {
            if pair_plan(Rec::Absent, item, ID, h) == PairAct::PutItem {
                panic!("the item write was planned with no S3 copy");
            }
        }
    }
    assert_eq!(
        pair_plan(Rec::Absent, Rec::Absent, ID, true),
        PairAct::PutS3
    );
}

#[test]
fn a_repair_never_converts_an_s3_pool() {
    let ours = Rec::Is(pair(ID, Backend::Ddb));
    let old = Rec::Is(pair(ID + 1, Backend::Ddb));
    // heads on the S3 side: refused whatever the sentinels
    for (s3, item) in [(ours, Rec::Absent), (old, old), (Rec::Absent, ours)] {
        assert_eq!(repair_plan(s3, item, ID, false), RepairAct::Refuse);
    }
    // the exits: a restored table (old TableId), the item with no S3 copy, the S3 copy with no item
    assert_eq!(repair_plan(old, old, ID, true), RepairAct::Rewrite);
    assert_eq!(repair_plan(Rec::Absent, ours, ID, true), RepairAct::Rewrite);
    assert_eq!(repair_plan(ours, Rec::Absent, ID, true), RepairAct::Rewrite);
    // matching pair: nothing to do
    assert_eq!(repair_plan(ours, ours, ID, true), RepairAct::Noop);
    // never: no sentinel (that is the first pairing), an unreadable copy, another backend's sentinel
    assert_eq!(
        repair_plan(Rec::Absent, Rec::Absent, ID, true),
        RepairAct::Refuse
    );
    assert_eq!(
        repair_plan(Rec::Unreadable, ours, ID, true),
        RepairAct::Refuse
    );
    assert_eq!(
        repair_plan(Rec::Is(pair(ID, Backend::S3)), ours, ID, true),
        RepairAct::Refuse
    );
}

#[test]
fn a_start_over_s3_heads_is_refused() {
    assert_eq!(
        start_verdict(PairVerdict::Paired, false),
        PairVerdict::Paired
    );
    assert_eq!(
        start_verdict(PairVerdict::Paired, true),
        PairVerdict::Unpaired
    );
    assert_eq!(
        start_verdict(PairVerdict::Unpaired, false),
        PairVerdict::Unpaired
    );
    assert_eq!(
        start_verdict(PairVerdict::Unknown, true),
        PairVerdict::Unknown
    );
}
