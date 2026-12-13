//! Whether a copy of a source may commit, as a pure kernel proven with Verus (metastore design v5.1, s6.2, K6). It generalizes `gc_liveness::fork_verdict`
//! (found, same version) to the whole source read: a fork of a snapshot, a fork from a tag (a tag resolves to its snapshot first), a promote of a
//! snapshot to a base, and the cut's own recheck. Every one of them copies something that GC may remove, so each commits only after a recheck of
//! the source against FRESH store reads.
//!
//! [`SourceRead`] is the fresh read: the snapshot `S` (absent, or present with its version compared to the one first read), the tomb of `S`
//! (present or not), and the source volume's head (present with its incarnation and whether it is Purging, or absent with the volume's inc tomb present or
//! not). Its fields are built from the replies of THIS call (a HEAD of S's object, a HEAD of its tomb, a GET of the head, a HEAD of the inc tomb when
//! the head is absent); the snapshot's BYTES may come from a cache, their presence and version never do (today `router.rs` serves the recheck through
//! `cached_source_serves`). The inc tomb is read only when the head is absent: a head present with S's inc and not Purging proves it absent.
//!
//! * [`copy_verdict`]: `Commit` iff S is present (on the recheck: at the version first read), its tomb is absent, and NOT [`tombed`]: the head is present with S's
//!   incarnation and not Purging, or the head is absent and the inc tomb is absent (D24: an absent head is not a tomb; a wiped volume's snapshots stay forkable).
//!   Any other head (another incarnation, Purging), a tomb or an inc tomb refuses, each with its own [`Why`].
//! * [`cut_recheck`]: a cut's own recheck of the head it committed (s7.1): `Commit` iff the head is present with the cut's incarnation, not Purging, and its
//!   published count AND manifest are the cut commit's. Not the head's version (D22): a promote's flag or a resize by the same process moves it.
//! * [`sameness`]: the version comparison. Both versions known and equal is `Same`; a source with no ETag on either side is `Unknown` and never matches.
//!
//! Theorems (no bound on anything): [`thm_a_copy_commits_only_if_its_source_still_names`] (a commit needs S present at the version read, its tomb absent, and
//! not [`tombed`]), [`thm_a_copy_commits_if_its_source_still_names`] (the converse), [`thm_a_first_read_needs_no_version`],
//! [`thm_cut_recheck_iff_published_and_manifest_unchanged`], [`thm_sameness_is_equality_of_known_versions`].
//! Liveness partners (a validator's completeness): [`lemma_a_wiped_volumes_snapshot_is_forkable`] (CE-9), [`lemma_a_live_source_commits`],
//! [`lemma_a_changed_source_commits_on_a_new_read`], [`lemma_a_fork_source_without_an_etag_is_refused_and_an_etag_cures_it`] (terminal and visible; an ETag from the store cures it), [`lemma_a_cut_whose_head_moved_only_in_version_commits`] (a promote flag does not fail the holder's cut),
//! and one per refusal: `lemma_a_source_gone_*` (`SourceGone`), `lemma_a_source_tombed_*` (`SourceTombed`), `lemma_a_head_of_another_inc_*` (`HeadOfAnotherInc`),
//! `lemma_a_head_purging_*` (`HeadPurging`), `lemma_a_inc_tombed_*` (`IncTombed`), [`lemma_a_cut_refusal_is_exactly_its_cause`] (`CutHeadGone`): the refusal is
//! exactly its cause and the read with that cause cured commits. The cut's own recheck has no production caller yet (`kernels/AHEAD.toml`).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` red in Verus, and `kernels/tests/copy_verdict.rs` red): `mut_g3_no_recheck` (the recheck
//! commits whatever it found), `mut_promote_no_recheck`, `mut_tag_fork_skips_recheck`, `mut_fork_ignores_tomb`, `mut_fork_ignores_inc_tomb`,
//! `mut_fork_recheck_ignores_source_head`, `mut_absent_head_refuses_fork` (liveness), `mut_unknown_version_is_same` (a missing ETag compares Same), `mut_cut_reports_without_recheck`, `mut_cut_recheck_on_ver` (liveness).

use vstd::prelude::*;

verus! {

/// What the copy is of: a snapshot named by a fork, a tag (resolved to its snapshot first), or a promote of a snapshot to a base.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Via {
    Snapshot,
    Tag,
    Promote,
}

/// The first source read, or the recheck after the copy's object is in the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
    First,
    Recheck,
}

/// Whether S's version now is the version first read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Sameness {
    Same,
    Differs,
    /// A version missing on either side: never a match, the copy fails closed.
    Unknown,
}

/// The snapshot object as the fresh read found it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SObs {
    Absent,
    Present { sameness: Sameness },
}

/// The source volume's head as the fresh read found it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Head {
    Present { inc: u128, purging: bool },
    /// No head; `inc_tomb`: the volume's incarnation tomb is present (read only here).
    Absent { inc_tomb: bool },
}

/// One fresh read of a copy's source: built from this call's store replies, never from a cache (the bytes of S may be cached; its presence not).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SourceRead {
    /// The incarnation S's id names.
    pub s_inc: u128,
    pub s: SObs,
    /// S's tomb object is present.
    pub tomb: bool,
    pub head: Head,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Why {
    /// S is not there.
    SourceGone,
    /// S is there at another version than the one first read, or with none to compare.
    SourceChanged,
    /// S's tomb is present.
    SourceTombed,
    /// The head belongs to another incarnation.
    HeadOfAnotherInc,
    /// The head is Purging.
    HeadPurging,
    /// No head, and the volume's incarnation tomb is present.
    IncTombed,
    /// (mutation only) no head.
    HeadAbsent,
    /// A cut's head is gone.
    CutHeadGone,
    /// A cut's head moved past the cut commit.
    CutHeadMoved,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Verdict {
    Commit,
    Refuse(Why),
}

/// S is tombed by the head state (s9.4, spec): the head is another incarnation's or Purging, or there is no head and the inc tomb is present.
/// The collector (K9) and the copy call this one definition.
pub open spec fn tombed_spec(s_inc: u128, head: Head) -> bool {
    match head {
        Head::Present { inc, purging } => inc != s_inc || purging,
        Head::Absent { inc_tomb } => inc_tomb,
    }
}

pub fn tombed(s_inc: u128, head: Head) -> (r: bool)
    ensures
        r == tombed_spec(s_inc, head),
{
    match head {
        Head::Present { inc, purging } => inc != s_inc || purging,
        Head::Absent { inc_tomb } => inc_tomb,
    }
}

/// Whether the recheck is skipped for this use (mutations only; always false in the shipped build).
pub open spec fn recheck_skipped(via: Via, phase: Phase) -> bool {
    phase == Phase::Recheck && (cfg!(feature = "mut_g3_no_recheck") || (via == Via::Promote && cfg!(feature = "mut_promote_no_recheck")) || (via
        == Via::Tag && cfg!(feature = "mut_tag_fork_skips_recheck")))
}

pub open spec fn head_checked(phase: Phase) -> bool {
    !(phase == Phase::Recheck && cfg!(feature = "mut_fork_recheck_ignores_source_head"))
}

pub open spec fn copy_spec(via: Via, phase: Phase, r: SourceRead) -> Verdict {
    if recheck_skipped(via, phase) {
        Verdict::Commit
    } else {
        match r.s {
            SObs::Absent => Verdict::Refuse(Why::SourceGone),
            SObs::Present { sameness } => if phase == Phase::Recheck && sameness != Sameness::Same {
                Verdict::Refuse(Why::SourceChanged)
            } else if r.tomb && !cfg!(feature = "mut_fork_ignores_tomb") {
                Verdict::Refuse(Why::SourceTombed)
            } else if !head_checked(phase) {
                Verdict::Commit
            } else {
                match r.head {
                    Head::Present { inc, purging } => if inc != r.s_inc {
                        Verdict::Refuse(Why::HeadOfAnotherInc)
                    } else if purging {
                        Verdict::Refuse(Why::HeadPurging)
                    } else {
                        Verdict::Commit
                    },
                    Head::Absent { inc_tomb } => if cfg!(feature = "mut_absent_head_refuses_fork") {
                        Verdict::Refuse(Why::HeadAbsent)
                    } else if inc_tomb && !cfg!(feature = "mut_fork_ignores_inc_tomb") {
                        Verdict::Refuse(Why::IncTombed)
                    } else {
                        Verdict::Commit
                    },
                }
            },
        }
    }
}

pub fn copy_verdict(via: Via, phase: Phase, r: SourceRead) -> (v: Verdict)
    ensures
        v == copy_spec(via, phase, r),
{
    if matches!(phase, Phase::Recheck) && (cfg!(feature = "mut_g3_no_recheck") || (matches!(via, Via::Promote) && cfg!(feature = "mut_promote_no_recheck"))
        || (matches!(via, Via::Tag) && cfg!(feature = "mut_tag_fork_skips_recheck")))
    {
        return Verdict::Commit;
    }
    match r.s {
        SObs::Absent => Verdict::Refuse(Why::SourceGone),
        SObs::Present { sameness } => {
            if matches!(phase, Phase::Recheck) && !matches!(sameness, Sameness::Same) {
                return Verdict::Refuse(Why::SourceChanged);
            }
            if r.tomb && !cfg!(feature = "mut_fork_ignores_tomb") {
                return Verdict::Refuse(Why::SourceTombed);
            }
            if matches!(phase, Phase::Recheck) && cfg!(feature = "mut_fork_recheck_ignores_source_head") {
                return Verdict::Commit;
            }
            match r.head {
                Head::Present { inc, purging } => {
                    if inc != r.s_inc {
                        Verdict::Refuse(Why::HeadOfAnotherInc)
                    } else if purging {
                        Verdict::Refuse(Why::HeadPurging)
                    } else {
                        Verdict::Commit
                    }
                },
                Head::Absent { inc_tomb } => {
                    if cfg!(feature = "mut_absent_head_refuses_fork") {
                        Verdict::Refuse(Why::HeadAbsent)
                    } else if inc_tomb && !cfg!(feature = "mut_fork_ignores_inc_tomb") {
                        Verdict::Refuse(Why::IncTombed)
                    } else {
                        Verdict::Commit
                    }
                },
            }
        },
    }
}

// ---- The version comparison ----

pub open spec fn sameness_spec(first: Option<Seq<u8>>, now: Option<Seq<u8>>) -> Sameness {
    match (first, now) {
        (Some(a), Some(b)) => if a == b { Sameness::Same } else { Sameness::Differs },
        _ => if cfg!(feature = "mut_unknown_version_is_same") { Sameness::Same } else { Sameness::Unknown },
    }
}

fn bytes_equal(a: &[u8], b: &[u8]) -> (r: bool)
    ensures
        r == (a@ == b@),
{
    if a.len() != b.len() {
        return false;
    }
    let mut i: usize = 0;
    while i < a.len()
        invariant
            a@.len() == b@.len(),
            0 <= i <= a.len(),
            forall|j: int| 0 <= j < i ==> a@[j] == b@[j],
        decreases a.len() - i,
    {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    proof {
        assert(a@ =~= b@);
    }
    true
}

/// The ETag first read against the one the recheck read. `None` is "the store gave no ETag".
pub fn sameness(first: Option<&[u8]>, now: Option<&[u8]>) -> (s: Sameness)
    ensures
        s == sameness_spec(
            match first { Some(a) => Some(a@), None => None },
            match now { Some(b) => Some(b@), None => None },
        ),
{
    match (first, now) {
        (Some(a), Some(b)) => if bytes_equal(a, b) { Sameness::Same } else { Sameness::Differs },
        _ => if cfg!(feature = "mut_unknown_version_is_same") { Sameness::Same } else { Sameness::Unknown },
    }
}

// ---- The cut's recheck ----

/// What the cut committed (W-cut): its incarnation, the published count and manifest after it, and the head's version it produced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CutCommit {
    pub inc: u128,
    pub published: u64,
    pub man: u128,
    pub ver: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CutHead {
    Absent,
    Present { inc: u128, purging: bool, published: u64, man: u128, ver: u64 },
}

pub open spec fn cut_spec(c: CutCommit, h: CutHead) -> Verdict {
    if cfg!(feature = "mut_cut_reports_without_recheck") {
        Verdict::Commit
    } else {
        match h {
            CutHead::Absent => Verdict::Refuse(Why::CutHeadGone),
            CutHead::Present { inc, purging, published, man, ver } => if inc != c.inc {
                Verdict::Refuse(Why::HeadOfAnotherInc)
            } else if purging {
                Verdict::Refuse(Why::HeadPurging)
            } else if cfg!(feature = "mut_cut_recheck_on_ver") {
                if ver == c.ver { Verdict::Commit } else { Verdict::Refuse(Why::CutHeadMoved) }
            } else if published == c.published && man == c.man {
                Verdict::Commit
            } else {
                Verdict::Refuse(Why::CutHeadMoved)
            },
        }
    }
}

pub fn cut_recheck(c: CutCommit, h: CutHead) -> (v: Verdict)
    ensures
        v == cut_spec(c, h),
{
    if cfg!(feature = "mut_cut_reports_without_recheck") {
        return Verdict::Commit;
    }
    match h {
        CutHead::Absent => Verdict::Refuse(Why::CutHeadGone),
        CutHead::Present { inc, purging, published, man, ver } => {
            if inc != c.inc {
                Verdict::Refuse(Why::HeadOfAnotherInc)
            } else if purging {
                Verdict::Refuse(Why::HeadPurging)
            } else if cfg!(feature = "mut_cut_recheck_on_ver") {
                if ver == c.ver { Verdict::Commit } else { Verdict::Refuse(Why::CutHeadMoved) }
            } else if published == c.published && man == c.man {
                Verdict::Commit
            } else {
                Verdict::Refuse(Why::CutHeadMoved)
            }
        },
    }
}

// ---- Theorems ----

/// A copy commits only if its source still names what the copy copied: S present (on the recheck, at the version first read), its tomb absent, and
/// not tombed by the head state.
pub proof fn thm_a_copy_commits_only_if_its_source_still_names(via: Via, phase: Phase, r: SourceRead)
    requires
        copy_spec(via, phase, r) == Verdict::Commit,
    ensures
        r.s is Present,
        phase == Phase::Recheck ==> r.s == (SObs::Present { sameness: Sameness::Same }),
        !r.tomb,
        !tombed_spec(r.s_inc, r.head),
{
}

/// The converse (completeness): a source that still names it commits.
pub proof fn thm_a_copy_commits_if_its_source_still_names(via: Via, phase: Phase, r: SourceRead)
    requires
        r.s is Present,
        phase == Phase::Recheck ==> r.s == (SObs::Present { sameness: Sameness::Same }),
        !r.tomb,
        !tombed_spec(r.s_inc, r.head),
    ensures
        copy_spec(via, phase, r) == Verdict::Commit,
{
}

/// The first read compares no version: S present is enough for that clause (there is nothing yet to compare with).
pub proof fn thm_a_first_read_needs_no_version(via: Via, r: SourceRead, sameness: Sameness)
    requires
        r.s == (SObs::Present { sameness }),
        !r.tomb,
        !tombed_spec(r.s_inc, r.head),
    ensures
        copy_spec(via, Phase::First, r) == Verdict::Commit,
{
}

/// A cut commits iff the head is the cut's incarnation, not Purging, and published and manifest are the cut commit's.
pub proof fn thm_cut_recheck_iff_published_and_manifest_unchanged(c: CutCommit, h: CutHead)
    ensures
        (cut_spec(c, h) == Verdict::Commit) == (h is Present && h->Present_inc == c.inc && !h->Present_purging && h->Present_published
            == c.published && h->Present_man == c.man),
{
}

pub proof fn thm_sameness_is_equality_of_known_versions(first: Option<Seq<u8>>, now: Option<Seq<u8>>)
    ensures
        (sameness_spec(first, now) == Sameness::Same) == (first is Some && now is Some && first == now),
{
}

// ---- Liveness partners ----

/// CE-9 (D24): a wiped volume's snapshot (no head, no inc tomb) is forkable.
pub proof fn lemma_a_wiped_volumes_snapshot_is_forkable(via: Via, phase: Phase, s_inc: u128)
    ensures
        copy_spec(via, phase, SourceRead { s_inc, s: SObs::Present { sameness: Sameness::Same }, tomb: false, head: Head::Absent { inc_tomb: false } })
            == Verdict::Commit,
{
}

/// A snapshot of a live volume, untombed and unchanged, commits.
pub proof fn lemma_a_live_source_commits(via: Via, phase: Phase, s_inc: u128)
    ensures
        copy_spec(
            via,
            phase,
            SourceRead { s_inc, s: SObs::Present { sameness: Sameness::Same }, tomb: false, head: Head::Present { inc: s_inc, purging: false } },
        ) == Verdict::Commit,
{
}

/// A recheck that found S changed is cured by a new attempt: its first read, of a source that still names, commits.
pub proof fn lemma_a_changed_source_commits_on_a_new_read(via: Via, s_inc: u128)
    ensures
        copy_spec(
            via,
            Phase::First,
            SourceRead { s_inc, s: SObs::Present { sameness: Sameness::Differs }, tomb: false, head: Head::Present { inc: s_inc, purging: false } },
        ) == Verdict::Commit,
{
}

/// A fork whose source read carries no ETag (on the first read or the recheck's HEAD) is refused, and that refusal is TERMINAL and VISIBLE, not a wait:
/// whatever the tomb and the head say, the recheck refuses `SourceChanged` (`router.rs` returns it as `RouterError::ForkSourceChanged` after rolling the
/// child back; a retry reads the same ETag-less store, so nothing waits on it). It is cured only by the store giving an ETag: under the axiom "a HEAD of an
/// existing object returns its ETag (S3 Standard always does)", the first read and the recheck both carry `e`, the versions are `Same`, and a live
/// source commits. The axiom is an assumption about the store, not proven here.
pub proof fn lemma_a_fork_source_without_an_etag_is_refused_and_an_etag_cures_it(
    via: Via,
    s_inc: u128,
    first: Option<Seq<u8>>,
    now: Option<Seq<u8>>,
    tomb: bool,
    head: Head,
    e: Seq<u8>,
)
    requires
        first is None || now is None,
    ensures
        copy_spec(via, Phase::Recheck, SourceRead { s_inc, s: SObs::Present { sameness: sameness_spec(first, now) }, tomb, head })
            == Verdict::Refuse(Why::SourceChanged),
        copy_spec(
            via,
            Phase::Recheck,
            SourceRead {
                s_inc,
                s: SObs::Present { sameness: sameness_spec(Some(e), Some(e)) },
                tomb: false,
                head: Head::Present { inc: s_inc, purging: false },
            },
        ) == Verdict::Commit,
{
}

/// A head that moved only in version (a promote's flag, a resize by the same process) does not fail the holder's cut.
pub proof fn lemma_a_cut_whose_head_moved_only_in_version_commits(c: CutCommit, ver: u64)
    ensures
        cut_spec(c, CutHead::Present { inc: c.inc, purging: false, published: c.published, man: c.man, ver }) == Verdict::Commit,
{
}

/// Every refusal of a copy has a cure that is a state of the store, not a retry of the same read: S absent is cured by S present again, S tombed by its
/// tomb gone, a head of another incarnation or Purging by the head of S's incarnation, a tombed absent head by the inc tomb gone. Each refuses with
/// exactly its own reason when it is the only fault (no other reason shadows it), and the read with that fault cured commits. A refusal that no new read
/// can cure (a tomb, a purge) is final and the caller fails visibly (`ForkSourceChanged`, `BaseConflict`...); one that a new read cures (a changed version)
/// is `lemma_a_changed_source_commits_on_a_new_read`.
pub proof fn lemma_a_source_gone_is_exactly_an_absent_s_and_commits_when_it_is_back(via: Via, phase: Phase, r: SourceRead)
    requires
        r.s is Absent,
        !r.tomb,
        !tombed_spec(r.s_inc, r.head),
    ensures
        copy_spec(via, phase, r) == Verdict::Refuse(Why::SourceGone),
        copy_spec(via, phase, SourceRead { s_inc: r.s_inc, s: SObs::Present { sameness: Sameness::Same }, tomb: r.tomb, head: r.head }) == Verdict::Commit,
{
}

pub proof fn lemma_a_source_tombed_is_exactly_a_present_tomb_and_commits_when_it_is_gone(via: Via, phase: Phase, r: SourceRead)
    requires
        r.s == (SObs::Present { sameness: Sameness::Same }),
        r.tomb,
        !tombed_spec(r.s_inc, r.head),
    ensures
        copy_spec(via, phase, r) == Verdict::Refuse(Why::SourceTombed),
        copy_spec(via, phase, SourceRead { s_inc: r.s_inc, s: r.s, tomb: false, head: r.head }) == Verdict::Commit,
{
}

pub proof fn lemma_a_head_of_another_inc_is_exactly_that_head_and_commits_with_the_sources_head(via: Via, phase: Phase, s_inc: u128, inc: u128, purging: bool)
    requires
        inc != s_inc,
    ensures
        copy_spec(
            via,
            phase,
            SourceRead { s_inc, s: SObs::Present { sameness: Sameness::Same }, tomb: false, head: Head::Present { inc, purging } },
        ) == Verdict::Refuse(Why::HeadOfAnotherInc),
        copy_spec(
            via,
            phase,
            SourceRead { s_inc, s: SObs::Present { sameness: Sameness::Same }, tomb: false, head: Head::Present { inc: s_inc, purging: false } },
        ) == Verdict::Commit,
{
}

pub proof fn lemma_a_head_purging_is_exactly_that_head_and_commits_when_it_is_not(via: Via, phase: Phase, s_inc: u128)
    ensures
        copy_spec(
            via,
            phase,
            SourceRead { s_inc, s: SObs::Present { sameness: Sameness::Same }, tomb: false, head: Head::Present { inc: s_inc, purging: true } },
        ) == Verdict::Refuse(Why::HeadPurging),
        copy_spec(
            via,
            phase,
            SourceRead { s_inc, s: SObs::Present { sameness: Sameness::Same }, tomb: false, head: Head::Present { inc: s_inc, purging: false } },
        ) == Verdict::Commit,
{
}

pub proof fn lemma_a_inc_tombed_is_exactly_an_absent_head_with_its_tomb_and_commits_without_it(via: Via, phase: Phase, s_inc: u128)
    ensures
        copy_spec(
            via,
            phase,
            SourceRead { s_inc, s: SObs::Present { sameness: Sameness::Same }, tomb: false, head: Head::Absent { inc_tomb: true } },
        ) == Verdict::Refuse(Why::IncTombed),
        copy_spec(
            via,
            phase,
            SourceRead { s_inc, s: SObs::Present { sameness: Sameness::Same }, tomb: false, head: Head::Absent { inc_tomb: false } },
        ) == Verdict::Commit,
{
}

/// The cut's refusals are exact: `CutHeadGone` is an absent head and nothing else, another incarnation's head and a Purging head are those and nothing
/// else; a head of the cut's incarnation, not Purging, with its count and manifest, commits whatever its version.
pub proof fn lemma_a_cut_refusal_is_exactly_its_cause(c: CutCommit, h: CutHead)
    ensures
        (cut_spec(c, h) == Verdict::Refuse(Why::CutHeadGone)) == (h is Absent),
        (cut_spec(c, h) == Verdict::Refuse(Why::HeadOfAnotherInc)) == (h is Present && h->Present_inc != c.inc),
        (cut_spec(c, h) == Verdict::Refuse(Why::HeadPurging)) == (h is Present && h->Present_inc == c.inc && h->Present_purging),
{
}

} // verus!

/// What this call's read of the source volume's head found (`P/h/{h}/{vol}`): the head's incarnation and whether it is Purging, or no head.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceHead {
    Absent,
    Present { inc: u128, purging: bool },
}

/// The fresh read of a snapshot fork's source after the child is PUT, built only from this call's store replies: `now` is the recheck's HEAD of S
/// (`None` the object is gone, `Some(None)` it is there and the store gave no ETag), `head` is a GET of the source volume's head. A source with no
/// ETag on either side is `Unknown`: it never matches, the fork fails closed. Snapshots are not yet keyed by incarnation (no `s_inc` on the object:
/// DESIGN-v5.2 T3.2), so S's incarnation is the head's own: a Purging head refuses, an absent head is a wiped volume's snapshot (CE-9), and the
/// cross-incarnation refusal and the tombs (`tomb`, `inc_tomb`) come with the inc-keyed keys, when a tomb family has a writer; until then no tomb
/// is claimed read. Production (`content_store::fork_source_read`) and the GC model (`models/src/gc.rs`) both build the read here.
/// Mutant `mut_fork_source_read_fabricated`: the head reply is ignored and a live head of S's incarnation is assumed (the removed constructor).
pub fn fork_source_read(
    read_version: Option<&str>,
    now: &Option<Option<String>>,
    head: SourceHead,
) -> SourceRead {
    let s = match now {
        None => SObs::Absent,
        Some(v) => SObs::Present {
            sameness: sameness(
                read_version.map(str::as_bytes),
                v.as_deref().map(str::as_bytes),
            ),
        },
    };
    if cfg!(feature = "mut_fork_source_read_fabricated") {
        return SourceRead {
            s_inc: 0,
            s,
            tomb: false,
            head: Head::Present {
                inc: 0,
                purging: false,
            },
        };
    }
    match head {
        SourceHead::Absent => SourceRead {
            s_inc: 0,
            s,
            tomb: false,
            head: Head::Absent { inc_tomb: false },
        },
        SourceHead::Present { inc, purging } => SourceRead {
            s_inc: inc,
            s,
            tomb: false,
            head: Head::Present { inc, purging },
        },
    }
}

/// The read of a source object no volume's head governs (a base manifest, a tag): it has no incarnation, tomb or head, so it is bound by its
/// ETag alone (`fork_source_read` with no head, `Head::Absent`, is a wiped volume's snapshot: forkable).
pub fn object_source_read(read_version: Option<&str>, now: &Option<Option<String>>) -> SourceRead {
    fork_source_read(read_version, now, SourceHead::Absent)
}
