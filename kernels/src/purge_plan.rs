//! A volume's purge as a step machine (design v5.1 s8, F4), proven with Verus. The production purge feeds each reply back and performs the
//! request [`Next`] names; every decision (admission, fast or slow path, step order, what a refusal or a failure does) is here.
//!
//! A purge names the incarnation it destroys (`expected inc`, required: CE-G) and holds a token. [`start`] gives the plan and its first request
//! (`ReadHead`); [`step`] takes the reply ([`Obs`]) and returns the next plan and request:
//!
//! * Admission: no head is `AlreadyGone`, a head of another incarnation is `AnothersHead`, and neither writes anything. A head already Purging (`tok == u128::MAX`,
//!   the retry handle of a crashed purge) resumes at the incarnation tomb for any token (D27: the claim was admitted and fenced every holder, so
//!   `token >= stored` would refuse every retry, the claimed head's tok being MAX; every later write is conditioned on `(inc, ver)` or on an etag read
//!   from an entry that names `inc`, so a stalled or redelivered purge of one incarnation touches nothing of a later one).
//!   Otherwise the token must be at or above the head's (`Stale` writes nothing: the token catches up and the purge is admitted).
//! * The image-index entry is keyed by name only, so a purge reads it (`ReadImage`) and deletes it only when it names this purge's inc, conditionally
//!   on the version read (`DeleteImageIf`): a stalled purger cannot delete the entry of a re-created incarnation (D27 amended).
//! * Fast path (`cut_hw == 0` and not indexed): one conditional delete of the head at the version read, no inc tomb.
//! * Slow path, in order: claim CAS (Purging, tok MAX), PUT the incarnation tomb (create-only), LIST + delete `ix/{vol}/{inc}/`, LIST + delete
//!   `so/{vol}/{inc}/`, delete the image entry when indexed, conditional delete of the head, LAST. The index entries are deleted by LIST, never
//!   by a `cut_hw` range (O(live entries)).
//! * Every failure or ambiguous reply (`Obs::Err`) ends the attempt loudly (`Failed`) and resets the plan to admission: the retry re-reads the
//!   head and resumes. A reply the phase cannot take is `Failed` too, never a fall-through to `Done`. A version that moved (`Obs::Moved`: a CAS or
//!   conditional delete refused) re-reads.
//!
//! The model ([`World`]) is the store (one head, the inc tomb, the three delete flags, the acked cut and its snapshot), the plan and its pending
//! request, with these events: the plan's request performed (ok, or an error whose effect may or may not have landed), a crash (the plan is lost
//! and restarts), a holder's commit (a cut, or not), a promote, a snapshot PUT. `apply` is the store's reply to a request.
//!
//! * [`lemma_every_event_keeps_the_invariant`]: `inv` holds after every event, from [`initial`].
//! * [`thm_the_inc_tomb_precedes_the_head_delete`] (F4, CE-3a): a slow head delete is requested only with the tomb PUT, the ix/so/image deletes
//!   done, and the head Purging; the head is deleted last.
//! * [`thm_fast_purge_leaves_no_snapshot`]: a head deleted with no inc tomb has no acked cut, and a snapshot is PUT only after an acked cut.
//! * [`markers_swept`] licenses both writes under `so/{vol}/{inc}/` (an owner's cut marker, a closed tag) only for a head with a W-cut, and
//!   [`lemma_a_purge_after_a_marker_is_never_fast`] says the purge of that incarnation then lists them. A close of a never-cut volume takes a W-cut.
//! * [`thm_done_means_every_item_was_removed`] (kept, new items): a deleted head of a volume that was cut or promoted has its tomb, ix and so
//!   entries (and its image entry) gone.
//! * [`thm_a_purge_destroys_only_its_expected_incarnation`] (CE-G): admission of another incarnation writes nothing, and no request changes a
//!   head of another incarnation.
//! * [`thm_purge_of_absent_writes_nothing`], [`thm_purge_is_resumable`] (a Purging head of the expected inc resumes at the tomb, and a
//!   crash resumes: `inv` holds across `Crash`), [`thm_no_attach_after_a_purge_claim`] (kept: the claim writes tok MAX, no holder commits on it).
//! * Liveness partners: [`lemma_a_stale_purge_is_admitted_once_its_token_catches_up`], [`lemma_a_moved_version_re_reads`], [`lemma_a_failed_attempt_restarts_at_admission`],
//!   [`lemma_a_clean_run_completes`] (every phase advances on its ok reply: a ranking, no fairness beyond the store answering).
//!
//! * [`thm_local_files_go_only_after_the_head_accepted`]: an [`Accepted`] (what the performer's discard of the volume's local files takes) is had
//!   exactly when the head has accepted the purge: it was already `Purging` or absent, the claim landed, or the clean
//!   head's delete did; over another incarnation's head only for local files that are the purged incarnation's. A stale token, a refused or unanswered write and every other reply give none. [`accepted`] is the only constructor.
//!
//! * [`purge_reaches`]: what an incarnation is found to be (a served export, the head admission read) is the purge's to act on only when it is
//!   the one asked, or none was asked.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and `kernels/tests/purge_plan.rs`): `mut_discard_before_accept`,
//! `mut_head_deleted_first`,
//! `mut_head_deleted_before_inc_tomb`, `mut_purge_absent_creates_head`, `mut_fast_path_with_cut_hw`, `mut_purge_plan_ignores_inc`,
//! `mut_ix_deleted_by_cut_hw_range`, `mut_image_delete_ignores_inc`, `mut_marker_before_any_cut`, `mut_discard_anothers_files`, `mut_purge_reaches_any_inc`.

use vstd::prelude::*;

verus! {

/// The Purging token: the claim stamps it and nothing is at or above it but a Purging head.
pub const PURGING: u128 = 0xFFFF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFFu128;

/// What the purge asks for: the incarnation it destroys (required) and the caller's token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Req {
    pub inc: u128,
    pub token: u128,
}

/// The head as a read returned it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeadRead {
    pub inc: u128,
    pub tok: u128,
    pub ver: u64,
    pub cut_hw: u64,
    pub indexed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
    /// Waiting for the head read.
    Admit,
    /// The claim CAS is out.
    Claim,
    /// The incarnation tomb PUT is out.
    Tomb,
    /// The LIST + delete of `ix/{vol}/{inc}/` is out.
    Ix,
    /// The LIST + delete of `so/{vol}/{inc}/` is out.
    So,
    /// The read of the image-index entry is out.
    ImgRead,
    /// The conditional delete of the image-index entry is out.
    ImgDel,
    /// The fast path's conditional head delete is out.
    DeleteFast,
    /// The slow path's conditional head delete is out.
    DeleteSlow,
    /// Done, AlreadyGone or Stale was returned.
    Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Plan {
    pub req: Req,
    pub phase: Phase,
    /// The head version the pending claim or delete is conditioned on.
    pub ver: u64,
    /// The head read says an image entry may name this volume.
    pub indexed: bool,
    /// The head read's `cut_hw` (only a mutant reads it, to range-delete the index).
    pub hw: u64,
    /// The version (etag) of the image-index entry read, the delete is conditioned on.
    pub tag: u64,
}

/// The image-index entry as a read returned it: the incarnation it names for this volume (`None`: `image_entry_goes` says it is not this
/// volume's), and its version. The entry is keyed by name only, so the incarnation is read from the entry, never assumed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImageEntry {
    pub names: Option<u128>,
    pub tag: u64,
}

/// The request the production performs next, and its reply is fed back as an [`Obs`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Next {
    /// GET the head. Reply `Obs::Head`.
    ReadHead,
    /// CAS the head at `(inc, ver)` to Purging (tok MAX). Reply `Applied(new ver)`, or `Moved` when the head is not that version.
    Claim { inc: u128, ver: u64 },
    /// PUT `P/s/{h}/{vol}/{inc}.purged` create-only (an existing one is Ok; an ambiguous one is HEADed). Reply `Ok`.
    PutIncTomb { inc: u128 },
    /// LIST `ix/{vol}/{inc}/` and delete every entry listed. Reply `Ok` only when every list and delete was clean (`purge_tally` Done).
    DeleteIx { inc: u128 },
    /// A range delete of the index by `cut_hw` (O(lifetime), D11). No decision returns it; the model has it so a mutant can.
    DeleteIxRange { inc: u128, hw: u64 },
    /// LIST `so/{vol}/{inc}/` and delete the owner markers. Reply `Ok` as above.
    DeleteSo { inc: u128 },
    /// GET the volume's image-index entry. Reply `Obs::Image`.
    ReadImage,
    /// Delete the image-index entry if it is still the version `tag` (read as naming `inc`). Reply `Ok` or `Moved`.
    DeleteImageIf { inc: u128, tag: u64 },
    /// Delete the head at `(inc, ver)` if it is that version. Reply `Ok` or `Moved`.
    DeleteHead { inc: u128, ver: u64 },
    /// The purge is complete.
    Done,
    /// Nothing to purge (no head): nothing was written.
    AlreadyGone,
    /// The head is another incarnation's: the one asked is gone, and nothing was written.
    AnothersHead,
    /// The token is below the head's: nothing was written; it is admitted once the token catches up.
    Stale,
    /// An error or an unexpected reply: the attempt ends loudly (error, metric, alert) and the retry starts again.
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Obs {
    Head(Option<HeadRead>),
    /// The image-index entry read (none: absent).
    Image(Option<ImageEntry>),
    /// The claim landed; the new head version.
    Applied(u64),
    /// The step's request succeeded.
    Ok,
    /// A CAS or conditional delete was refused: the version moved.
    Moved,
    /// The request failed or its outcome is unknown.
    Err,
}

pub open spec fn start_spec(req: Req) -> Plan {
    Plan { req, phase: Phase::Admit, ver: 0, indexed: false, hw: 0, tag: 0 }
}

pub fn start(req: Req) -> (r: (Plan, Next))
    ensures
        r.0 == start_spec(req),
        r.1 == Next::ReadHead,
{
    (Plan { req, phase: Phase::Admit, ver: 0, indexed: false, hw: 0, tag: 0 }, Next::ReadHead)
}

pub open spec fn ended(p: Plan) -> Plan {
    Plan { phase: Phase::Ended, ..p }
}

pub open spec fn restarted(p: Plan) -> Plan {
    Plan { phase: Phase::Admit, ver: 0, indexed: false, hw: 0, tag: 0, ..p }
}

/// Proof that the purge of this incarnation LISTs `so/{vol}/{inc}/`: the head holds a W-cut. Both writers of that prefix
/// (`ContentStore::put_snapshot_owner`, `put_owner_closed`) take one, so no marker can be written that its volume's purge would leave.
#[derive(Debug)]
pub struct MarkersSwept {
    cut_hw: u64,
}

impl MarkersSwept {
    pub closed spec fn hw(self) -> u64 {
        self.cut_hw
    }
}

/// Granted exactly when `cut_hw`, read from a head of the incarnation at any time before the write, is not 0. `cut_hw` never falls
/// (`head_kernel`), so every later purge of that incarnation refuses the fast path ([`lemma_a_purge_after_a_marker_is_never_fast`]).
#[cfg(not(feature = "mut_marker_before_any_cut"))]
pub fn markers_swept(cut_hw: u64) -> (r: Option<MarkersSwept>)
    ensures
        r is Some <==> cut_hw > 0,
        r matches Some(m) ==> m.hw() == cut_hw,
{
    if cut_hw > 0 {
        Some(MarkersSwept { cut_hw })
    } else {
        None
    }
}

/// Mutation: a marker is licensed for a volume that was never cut, whose purge deletes only the head.
#[cfg(feature = "mut_marker_before_any_cut")]
pub fn markers_swept(cut_hw: u64) -> (r: Option<MarkersSwept>)
    ensures
        r is Some <==> cut_hw > 0,
        r matches Some(m) ==> m.hw() == cut_hw,
{
    Some(MarkersSwept { cut_hw })
}

/// P.purge.glidefs-a-purge-lists-the-markers-of-every-volume-that-has-one: a marker was licensed at `m.hw() > 0` and the head a purge
/// admits on is no older (`cut_hw` never falls): admission never takes the fast head delete, so the plan reaches `DeleteSo` before the head
/// goes ([`thm_the_inc_tomb_precedes_the_head_delete`]).
pub proof fn lemma_a_purge_after_a_marker_is_never_fast(m: MarkersSwept, p: Plan, h: HeadRead)
    requires
        !cfg!(feature = "mut_fast_path_with_cut_hw"),
        p.phase == Phase::Admit,
        m.hw() > 0,
        h.cut_hw >= m.hw(),
    ensures
        admit_spec(p, h).0.phase != Phase::DeleteFast,
{
}

pub open spec fn fast_ok(h: HeadRead) -> bool {
    if cfg!(feature = "mut_fast_path_with_cut_hw") {
        !h.indexed
    } else {
        h.cut_hw == 0 && !h.indexed
    }
}

/// Admission: the head read, against the request.
pub open spec fn admit_spec(p: Plan, h: HeadRead) -> (Plan, Next) {
    let inc = p.req.inc;
    if h.inc != inc && !cfg!(feature = "mut_purge_plan_ignores_inc") {
        (ended(p), Next::AnothersHead)
    } else if h.tok == PURGING {
        (Plan { phase: Phase::Tomb, ver: h.ver, indexed: h.indexed, hw: h.cut_hw, ..p }, Next::PutIncTomb { inc })
    } else if p.req.token < h.tok {
        (ended(p), Next::Stale)
    } else if fast_ok(h) {
        (Plan { phase: Phase::DeleteFast, ver: h.ver, indexed: h.indexed, hw: h.cut_hw, ..p }, Next::DeleteHead { inc, ver: h.ver })
    } else {
        (Plan { phase: Phase::Claim, ver: h.ver, indexed: h.indexed, hw: h.cut_hw, ..p }, Next::Claim { inc, ver: h.ver })
    }
}

/// The image entry is deleted only when it names this purge's incarnation (the entry is keyed by name, so a re-created incarnation's entry
/// has the same key): `image_entry_goes` (it is this volume's) and the incarnation it names is `inc`.
pub open spec fn image_is_ours(e: ImageEntry, inc: u128) -> bool {
    if cfg!(feature = "mut_image_delete_ignores_inc") {
        e.names is Some
    } else {
        e.names == Some(inc)
    }
}

pub open spec fn step_spec(p: Plan, o: Obs) -> (Plan, Next) {
    let inc = p.req.inc;
    match (p.phase, o) {
        (Phase::Ended, _) => (p, Next::Failed),
        (_, Obs::Err) => (restarted(p), Next::Failed),
        (Phase::Admit, Obs::Head(None)) => if cfg!(feature = "mut_purge_absent_creates_head") {
            (Plan { phase: Phase::Claim, ver: 0, ..p }, Next::Claim { inc, ver: 0 })
        } else {
            (ended(p), Next::AlreadyGone)
        },
        (Phase::Admit, Obs::Head(Some(h))) => admit_spec(p, h),
        (Phase::Claim, Obs::Applied(v)) => if cfg!(feature = "mut_head_deleted_first") {
            (Plan { phase: Phase::DeleteSlow, ver: v, ..p }, Next::DeleteHead { inc, ver: v })
        } else if cfg!(feature = "mut_head_deleted_before_inc_tomb") {
            (Plan { phase: Phase::Ix, ver: v, ..p }, Next::DeleteIx { inc })
        } else {
            (Plan { phase: Phase::Tomb, ver: v, ..p }, Next::PutIncTomb { inc })
        },
        (Phase::Claim, Obs::Moved) => (restarted(p), Next::ReadHead),
        (Phase::Tomb, Obs::Ok) => if cfg!(feature = "mut_ix_deleted_by_cut_hw_range") {
            (Plan { phase: Phase::Ix, ..p }, Next::DeleteIxRange { inc, hw: p.hw })
        } else {
            (Plan { phase: Phase::Ix, ..p }, Next::DeleteIx { inc })
        },
        (Phase::Ix, Obs::Ok) => (Plan { phase: Phase::So, ..p }, Next::DeleteSo { inc }),
        (Phase::So, Obs::Ok) => if p.indexed {
            (Plan { phase: Phase::ImgRead, ..p }, Next::ReadImage)
        } else {
            (Plan { phase: Phase::DeleteSlow, ..p }, Next::DeleteHead { inc, ver: p.ver })
        },
        (Phase::ImgRead, Obs::Image(None)) => (Plan { phase: Phase::DeleteSlow, ..p }, Next::DeleteHead { inc, ver: p.ver }),
        (Phase::ImgRead, Obs::Image(Some(e))) => if image_is_ours(e, inc) {
            (Plan { phase: Phase::ImgDel, tag: e.tag, ..p }, Next::DeleteImageIf { inc, tag: e.tag })
        } else {
            (Plan { phase: Phase::DeleteSlow, ..p }, Next::DeleteHead { inc, ver: p.ver })
        },
        (Phase::ImgDel, Obs::Ok) => (Plan { phase: Phase::DeleteSlow, ..p }, Next::DeleteHead { inc, ver: p.ver }),
        (Phase::ImgDel, Obs::Moved) => (Plan { phase: Phase::ImgRead, ..p }, Next::ReadImage),
        (Phase::DeleteFast, Obs::Ok) | (Phase::DeleteSlow, Obs::Ok) => (ended(p), Next::Done),
        (Phase::DeleteFast, Obs::Moved) | (Phase::DeleteSlow, Obs::Moved) => (restarted(p), Next::ReadHead),
        _ => (restarted(p), Next::Failed),
    }
}

fn image_is_ours_exec(e: ImageEntry, inc: u128) -> (r: bool)
    ensures
        r == image_is_ours(e, inc),
{
    match e.names {
        Some(n) => if cfg!(feature = "mut_image_delete_ignores_inc") { true } else { n == inc },
        None => false,
    }
}

pub fn step(p: Plan, o: Obs) -> (r: (Plan, Next))
    ensures
        r == step_spec(p, o),
{
    let inc = p.req.inc;
    match (p.phase, o) {
        (Phase::Ended, _) => (p, Next::Failed),
        (_, Obs::Err) => (Plan { phase: Phase::Admit, ver: 0, indexed: false, hw: 0, tag: 0, ..p }, Next::Failed),
        (Phase::Admit, Obs::Head(None)) => if cfg!(feature = "mut_purge_absent_creates_head") {
            (Plan { phase: Phase::Claim, ver: 0, ..p }, Next::Claim { inc, ver: 0 })
        } else {
            (Plan { phase: Phase::Ended, ..p }, Next::AlreadyGone)
        },
        (Phase::Admit, Obs::Head(Some(h))) => {
            if h.inc != inc && !cfg!(feature = "mut_purge_plan_ignores_inc") {
                (Plan { phase: Phase::Ended, ..p }, Next::AnothersHead)
            } else if h.tok == PURGING {
                (Plan { phase: Phase::Tomb, ver: h.ver, indexed: h.indexed, hw: h.cut_hw, ..p }, Next::PutIncTomb { inc })
            } else if p.req.token < h.tok {
                (Plan { phase: Phase::Ended, ..p }, Next::Stale)
            } else if if cfg!(feature = "mut_fast_path_with_cut_hw") {
                !h.indexed
            } else {
                h.cut_hw == 0 && !h.indexed
            } {
                (Plan { phase: Phase::DeleteFast, ver: h.ver, indexed: h.indexed, hw: h.cut_hw, ..p }, Next::DeleteHead { inc, ver: h.ver })
            } else {
                (Plan { phase: Phase::Claim, ver: h.ver, indexed: h.indexed, hw: h.cut_hw, ..p }, Next::Claim { inc, ver: h.ver })
            }
        },
        (Phase::Claim, Obs::Applied(v)) => if cfg!(feature = "mut_head_deleted_first") {
            (Plan { phase: Phase::DeleteSlow, ver: v, ..p }, Next::DeleteHead { inc, ver: v })
        } else if cfg!(feature = "mut_head_deleted_before_inc_tomb") {
            (Plan { phase: Phase::Ix, ver: v, ..p }, Next::DeleteIx { inc })
        } else {
            (Plan { phase: Phase::Tomb, ver: v, ..p }, Next::PutIncTomb { inc })
        },
        (Phase::Claim, Obs::Moved) => (Plan { phase: Phase::Admit, ver: 0, indexed: false, hw: 0, tag: 0, ..p }, Next::ReadHead),
        (Phase::Tomb, Obs::Ok) => if cfg!(feature = "mut_ix_deleted_by_cut_hw_range") {
            (Plan { phase: Phase::Ix, ..p }, Next::DeleteIxRange { inc, hw: p.hw })
        } else {
            (Plan { phase: Phase::Ix, ..p }, Next::DeleteIx { inc })
        },
        (Phase::Ix, Obs::Ok) => (Plan { phase: Phase::So, ..p }, Next::DeleteSo { inc }),
        (Phase::So, Obs::Ok) => if p.indexed {
            (Plan { phase: Phase::ImgRead, ..p }, Next::ReadImage)
        } else {
            (Plan { phase: Phase::DeleteSlow, ..p }, Next::DeleteHead { inc, ver: p.ver })
        },
        (Phase::ImgRead, Obs::Image(None)) => (Plan { phase: Phase::DeleteSlow, ..p }, Next::DeleteHead { inc, ver: p.ver }),
        (Phase::ImgRead, Obs::Image(Some(e))) => if image_is_ours_exec(e, inc) {
            (Plan { phase: Phase::ImgDel, tag: e.tag, ..p }, Next::DeleteImageIf { inc, tag: e.tag })
        } else {
            (Plan { phase: Phase::DeleteSlow, ..p }, Next::DeleteHead { inc, ver: p.ver })
        },
        (Phase::ImgDel, Obs::Ok) => (Plan { phase: Phase::DeleteSlow, ..p }, Next::DeleteHead { inc, ver: p.ver }),
        (Phase::ImgDel, Obs::Moved) => (Plan { phase: Phase::ImgRead, ..p }, Next::ReadImage),
        (Phase::DeleteFast, Obs::Ok) | (Phase::DeleteSlow, Obs::Ok) => (Plan { phase: Phase::Ended, ..p }, Next::Done),
        (Phase::DeleteFast, Obs::Moved) | (Phase::DeleteSlow, Obs::Moved) => {
            (Plan { phase: Phase::Admit, ver: 0, indexed: false, hw: 0, tag: 0, ..p }, Next::ReadHead)
        },
        _ => (Plan { phase: Phase::Admit, ver: 0, indexed: false, hw: 0, tag: 0, ..p }, Next::Failed),
    }
}

// ---- The model: two purgers of one incarnation, then a re-created one ----
//
// Two plans purge incarnation `i1` (a stalled purge and its redelivery, any token, D27). After the head is gone the name is re-created as `i2`
// and may be promoted, so a stalled plan resuming against `i2`'s objects is explored. The store holds the head (either incarnation's), `i1`'s
// tomb, ix and so flags (inc-keyed objects: a request of `i1` can never name `i2`'s), the NAME-keyed image-index slot (one entry, `Img`, with
// a version from a counter that only rises), and `i1`'s acked cut and snapshot.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct H {
    pub inc: u128,
    pub tok: u128,
    pub ver: u64,
    pub cut_hw: u64,
    pub indexed: bool,
}

/// The image-index entry: keyed by name, it names the incarnation that promoted it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Img {
    pub inc: u128,
    pub tag: u64,
}

pub struct Store {
    pub head: Option<H>,
    /// `i1`'s incarnation tomb, ix and so deletes.
    pub tomb: bool,
    pub ix_gone: bool,
    pub so_gone: bool,
    pub image: Option<Img>,
    /// The next entry version: only rises, so a version names one entry for ever.
    pub ctr: u64,
    /// A W-cut commit of `i1` was acked (a snapshot of `i1` may now be PUT).
    pub cut_acked: bool,
    pub snap_put: bool,
    /// A W-promote of `i1` was acked.
    pub indexed_ever: bool,
}

pub struct World {
    pub store: Store,
    pub a: Plan,
    pub na: Next,
    pub b: Plan,
    pub nb: Next,
    /// The re-created incarnation.
    pub i2: u128,
}

pub open spec fn read_of(h: H) -> HeadRead {
    HeadRead { inc: h.inc, tok: h.tok, ver: h.ver, cut_hw: h.cut_hw, indexed: h.indexed }
}

pub open spec fn max_ver() -> u64 {
    0xFFFF_FFFF_FFFF_FFFFu64
}

/// The store's reply to a request, and the store after it.
pub open spec fn apply(s: Store, n: Next) -> (Store, Obs) {
    match n {
        Next::ReadHead => (s, Obs::Head(match s.head { Some(h) => Some(read_of(h)), None => None })),
        Next::Claim { inc, ver } => match s.head {
            Some(h) => if h.inc == inc && h.ver == ver && h.tok != PURGING && ver < max_ver() {
                (Store { head: Some(H { tok: PURGING, ver: (ver + 1) as u64, ..h }), ..s }, Obs::Applied((ver + 1) as u64))
            } else {
                (s, Obs::Moved)
            },
            None => (s, Obs::Moved),
        },
        Next::PutIncTomb { inc } => (Store { tomb: true, ..s }, Obs::Ok),
        Next::DeleteIx { inc } => (Store { ix_gone: true, ..s }, Obs::Ok),
        Next::DeleteIxRange { inc, hw } => (Store { ix_gone: true, ..s }, Obs::Ok),
        Next::DeleteSo { inc } => (Store { so_gone: true, ..s }, Obs::Ok),
        Next::ReadImage => (s, Obs::Image(match s.image {
            Some(i) => Some(ImageEntry { names: Some(i.inc), tag: i.tag }),
            None => None,
        })),
        // A conditional delete: it lands iff the entry is still the version read. The store cannot see the incarnation; the kernel's choice of
        // `tag` (read from an entry naming `inc`) is what keeps another incarnation's entry out of reach.
        Next::DeleteImageIf { inc, tag } => match s.image {
            Some(i) => if i.tag == tag {
                (Store { image: None, ..s }, Obs::Ok)
            } else {
                (s, Obs::Moved)
            },
            None => (s, Obs::Moved),
        },
        Next::DeleteHead { inc, ver } => match s.head {
            Some(h) => if h.inc == inc && h.ver == ver {
                (Store { head: None, ..s }, Obs::Ok)
            } else {
                (s, Obs::Moved)
            },
            None => (s, Obs::Moved),
        },
        Next::Done | Next::AlreadyGone | Next::AnothersHead | Next::Stale | Next::Failed => (s, Obs::Ok),
    }
}

pub open spec fn terminal(n: Next) -> bool {
    n is Done || n is AlreadyGone || n is AnothersHead || n is Stale || n is Failed
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Who {
    A,
    B,
}

pub enum Event {
    /// The plan's pending request is performed, and the reply fed to the plan.
    Perform(Who),
    /// The pending request errors; it landed (the reply was lost) or not.
    PerformErr(Who, bool),
    /// The process dies: the plan is lost and restarts.
    Crash(Who),
    /// A holder's commit on `i1`'s head (a cut or not). Only a head that is not Purging takes one.
    Commit(bool),
    /// A promote of `i1`: the head flag, and the name-keyed entry (only if the slot is empty: a held name refuses the promote).
    Promote1,
    /// The name is re-created as `i2` (only when no head exists).
    Create2,
    /// A promote of `i2` onto an empty slot.
    Promote2,
    /// A snapshot PUT (only after an acked cut).
    PutSnapshot,
}

pub open spec fn plan_of(w: World, who: Who) -> (Plan, Next) {
    match who {
        Who::A => (w.a, w.na),
        Who::B => (w.b, w.nb),
    }
}

pub open spec fn with_plan(w: World, who: Who, s: Store, p: Plan, n: Next) -> World {
    match who {
        Who::A => World { store: s, a: p, na: n, ..w },
        Who::B => World { store: s, b: p, nb: n, ..w },
    }
}

pub open spec fn step_world(w: World, e: Event) -> World {
    let s = w.store;
    match e {
        Event::Perform(who) => {
            let (p, n) = plan_of(w, who);
            if terminal(n) {
                w
            } else {
                let (s2, o) = apply(s, n);
                let (p2, n2) = step_spec(p, o);
                with_plan(w, who, s2, p2, n2)
            }
        },
        Event::PerformErr(who, landed) => {
            let (p, n) = plan_of(w, who);
            if terminal(n) {
                w
            } else {
                let s2 = if landed { apply(s, n).0 } else { s };
                let (p2, n2) = step_spec(p, Obs::Err);
                with_plan(w, who, s2, p2, n2)
            }
        },
        Event::Crash(who) => {
            let (p, n) = plan_of(w, who);
            with_plan(w, who, s, start_spec(p.req), Next::ReadHead)
        },
        Event::Commit(cut) => match s.head {
            Some(h) => if h.tok != PURGING && h.inc == w.a.req.inc && h.ver < max_ver() {
                World {
                    store: Store {
                        head: Some(H { ver: (h.ver + 1) as u64, cut_hw: if cut && h.cut_hw == 0 { 1 } else { h.cut_hw }, ..h }),
                        cut_acked: s.cut_acked || cut,
                        ..s
                    },
                    ..w
                }
            } else {
                w
            },
            None => w,
        },
        Event::Promote1 => match s.head {
            Some(h) => if h.tok != PURGING && h.inc == w.a.req.inc && h.ver < max_ver() && s.image is None && s.ctr < max_ver() {
                World {
                    store: Store {
                        head: Some(H { ver: (h.ver + 1) as u64, indexed: true, ..h }),
                        image: Some(Img { inc: h.inc, tag: s.ctr }),
                        ctr: (s.ctr + 1) as u64,
                        indexed_ever: true,
                        ..s
                    },
                    ..w
                }
            } else {
                w
            },
            None => w,
        },
        Event::Create2 => match s.head {
            None => World { store: Store { head: Some(H { inc: w.i2, tok: 0, ver: 1, cut_hw: 0, indexed: false }), ..s }, ..w },
            Some(h) => w,
        },
        Event::Promote2 => match s.head {
            Some(h) => if h.inc == w.i2 && s.image is None && s.ctr < max_ver() && h.ver < max_ver() {
                World {
                    store: Store {
                        head: Some(H { ver: (h.ver + 1) as u64, indexed: true, ..h }),
                        image: Some(Img { inc: w.i2, tag: s.ctr }),
                        ctr: (s.ctr + 1) as u64,
                        ..s
                    },
                    ..w
                }
            } else {
                w
            },
            None => w,
        },
        Event::PutSnapshot => if s.cut_acked {
            World { store: Store { snap_put: true, ..s }, ..w }
        } else {
            w
        },
    }
}

/// What the pending request is for each phase.
pub open spec fn pending_matches(p: Plan, n: Next) -> bool {
    let inc = p.req.inc;
    match p.phase {
        Phase::Admit => n == Next::ReadHead || n is Failed,
        Phase::Claim => n == Next::Claim { inc, ver: p.ver },
        Phase::Tomb => n == Next::PutIncTomb { inc },
        Phase::Ix => n == Next::DeleteIx { inc },
        Phase::So => n == Next::DeleteSo { inc },
        Phase::ImgRead => n == Next::ReadImage,
        Phase::ImgDel => n == Next::DeleteImageIf { inc, tag: p.tag },
        Phase::DeleteFast | Phase::DeleteSlow => n == Next::DeleteHead { inc, ver: p.ver },
        Phase::Ended => terminal(n),
    }
}

pub open spec fn image_is(s: Store, inc: u128) -> bool {
    s.image is Some && s.image->0.inc == inc
}

/// `i1`'s head is gone: absent, or the name was re-created.
pub open spec fn gone(s: Store, i1: u128) -> bool {
    s.head is None || s.head->0.inc != i1
}

/// What a plan's phase means about the store. Every clause survives another plan's step and a re-create (flags only turn on, a Purging head only
/// leaves, versions and entry tags only rise).
pub open spec fn plan_inv(s: Store, p: Plan, n: Next) -> bool {
    let i1 = p.req.inc;
    &&& pending_matches(p, n)
    &&& (p.phase == Phase::Ix || p.phase == Phase::So || p.phase == Phase::ImgRead || p.phase == Phase::ImgDel || p.phase == Phase::DeleteSlow)
        ==> s.tomb
    &&& (p.phase == Phase::So || p.phase == Phase::ImgRead || p.phase == Phase::ImgDel || p.phase == Phase::DeleteSlow) ==> s.ix_gone
    &&& (p.phase == Phase::ImgRead || p.phase == Phase::ImgDel || p.phase == Phase::DeleteSlow) ==> s.so_gone
    // The claim stands: an i1 head, if there is one, is Purging.
    &&& (p.phase == Phase::Tomb || p.phase == Phase::Ix || p.phase == Phase::So || p.phase == Phase::ImgRead || p.phase == Phase::ImgDel
        || p.phase == Phase::DeleteSlow) ==> (s.head is Some && s.head->0.inc == i1 ==> s.head->0.tok == PURGING)
    &&& (p.phase == Phase::Tomb || p.phase == Phase::Ix || p.phase == Phase::So || p.phase == Phase::ImgRead || p.phase == Phase::ImgDel
        || p.phase == Phase::DeleteSlow) ==> (s.indexed_ever <==> p.indexed)
    &&& (p.phase == Phase::ImgRead || p.phase == Phase::ImgDel) ==> p.indexed
    // The entry's version read names i1: the version names one entry for ever, so a delete at it cannot reach another incarnation's.
    &&& p.phase == Phase::ImgDel ==> p.tag < s.ctr && (s.image is Some && s.image->0.tag == p.tag ==> s.image->0.inc == i1)
    &&& p.phase == Phase::DeleteSlow ==> (p.indexed ==> !image_is(s, i1))
    &&& p.phase == Phase::Claim ==> (s.head is Some && s.head->0.inc == i1 ==> s.head->0.ver >= p.ver && (s.head->0.ver == p.ver
        ==> s.head->0.tok != PURGING && s.head->0.indexed == p.indexed))
    &&& p.phase == Phase::DeleteFast ==> (s.head is Some && s.head->0.inc == i1 ==> s.head->0.ver >= p.ver && (s.head->0.ver == p.ver
        ==> s.head->0.cut_hw == 0 && !s.head->0.indexed && s.head->0.tok != PURGING))
    &&& n is Done ==> gone(s, i1)
}

pub open spec fn inv(w: World) -> bool {
    let s = w.store;
    let i1 = w.a.req.inc;
    &&& w.b.req.inc == i1
    &&& w.i2 != i1
    &&& plan_inv(s, w.a, w.na)
    &&& plan_inv(s, w.b, w.nb)
    &&& s.head is Some ==> s.head->0.inc == i1 || s.head->0.inc == w.i2
    &&& s.head is Some && s.head->0.inc == i1 ==> (s.cut_acked <==> s.head->0.cut_hw >= 1) && (s.indexed_ever <==> s.head->0.indexed)
    &&& s.snap_put ==> s.cut_acked
    // The entries: a version below the counter, naming i1 or i2; i1's only after its promote; i2's only while i2's head stands.
    &&& s.image is Some ==> s.image->0.tag < s.ctr && (s.image->0.inc == i1 || s.image->0.inc == w.i2)
    &&& image_is(s, i1) ==> s.indexed_ever
    &&& image_is(s, w.i2) ==> s.head is Some && s.head->0.inc == w.i2
    // i1's head is gone: a volume that was cut or promoted had every item removed, tomb first.
    &&& gone(s, i1) && (s.cut_acked || s.indexed_ever) ==> s.tomb && s.ix_gone && s.so_gone && !image_is(s, i1)
}

pub open spec fn initial(w: World) -> bool {
    let s = w.store;
    let i1 = w.a.req.inc;
    &&& w.b.req.inc == i1
    &&& w.i2 != i1
    &&& s.head is None || (s.head->0.inc == i1 && s.head->0.tok != PURGING && (s.cut_acked <==> s.head->0.cut_hw >= 1) && (s.indexed_ever
        <==> s.head->0.indexed))
    &&& !s.tomb && !s.ix_gone && !s.so_gone && s.image is None && s.ctr == 0
    &&& !s.cut_acked && !s.snap_put && !s.indexed_ever
    &&& w.a == start_spec(w.a.req) && w.na == Next::ReadHead && w.b == start_spec(w.b.req) && w.nb == Next::ReadHead
}

pub proof fn lemma_the_start_is_in_the_invariant(w: World)
    requires
        initial(w),
    ensures
        inv(w),
{
}

pub proof fn lemma_perform_keeps_the_invariant(w: World, who: Who)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::Perform(who))),
{
    let (p, n) = plan_of(w, who);
    if !terminal(n) {
        let (s2, o) = apply(w.store, n);
        let (p2, n2) = step_spec(p, o);
        match p.phase {
            Phase::Admit => {},
            Phase::Claim => {},
            Phase::Tomb => {},
            Phase::Ix => {},
            Phase::So => {},
            Phase::ImgRead => {},
            Phase::ImgDel => {},
            Phase::DeleteFast => {},
            Phase::DeleteSlow => {},
            Phase::Ended => {},
        }
    }
}

pub proof fn lemma_perform_err_keeps_the_invariant(w: World, who: Who, landed: bool)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::PerformErr(who, landed))),
{
}

pub proof fn lemma_crash_keeps_the_invariant(w: World, who: Who)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::Crash(who))),
{
}

pub proof fn lemma_commit_keeps_the_invariant(w: World, cut: bool)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::Commit(cut))),
{
}

pub proof fn lemma_promote1_keeps_the_invariant(w: World)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::Promote1)),
{
}

pub proof fn lemma_create2_keeps_the_invariant(w: World)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::Create2)),
{
}

pub proof fn lemma_promote2_keeps_the_invariant(w: World)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::Promote2)),
{
}

pub proof fn lemma_put_snapshot_keeps_the_invariant(w: World)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::PutSnapshot)),
{
}

pub proof fn lemma_every_event_keeps_the_invariant(w: World, e: Event)
    requires
        inv(w),
    ensures
        inv(step_world(w, e)),
{
    match e {
        Event::Perform(who) => lemma_perform_keeps_the_invariant(w, who),
        Event::PerformErr(who, landed) => lemma_perform_err_keeps_the_invariant(w, who, landed),
        Event::Crash(who) => lemma_crash_keeps_the_invariant(w, who),
        Event::Commit(cut) => lemma_commit_keeps_the_invariant(w, cut),
        Event::Promote1 => lemma_promote1_keeps_the_invariant(w),
        Event::Create2 => lemma_create2_keeps_the_invariant(w),
        Event::Promote2 => lemma_promote2_keeps_the_invariant(w),
        Event::PutSnapshot => lemma_put_snapshot_keeps_the_invariant(w),
    }
}

// ---- Theorems ----

/// F4, CE-3a: the slow head delete is requested only from the phase after the tomb PUT and the ix and so deletes (and the image entry when
/// indexed). The head is deleted last, and the tomb precedes it.
pub proof fn thm_the_inc_tomb_precedes_the_head_delete(p: Plan, o: Obs)
    ensures
        ({
            let r = step_spec(p, o);
            r.1 is DeleteHead && r.0.phase == Phase::DeleteSlow ==> (p.phase == Phase::So && !p.indexed) || p.phase == Phase::ImgRead
                || p.phase == Phase::ImgDel
        }),
{
}

/// The same over the store, with a second purger and a re-create in play: a slow head delete is pending only with the tomb PUT, the ix and so
/// deletes done and, for an indexed volume, no entry of this incarnation left in the name-keyed slot.
pub proof fn thm_a_slow_head_delete_waits_on_every_item(w: World, who: Who)
    requires
        inv(w),
        plan_of(w, who).0.phase == Phase::DeleteSlow,
    ensures
        w.store.tomb && w.store.ix_gone && w.store.so_gone && (plan_of(w, who).0.indexed ==> !image_is(w.store, w.a.req.inc)),
{
}

/// A head that is gone with no incarnation tomb had no acked cut, no promote and no snapshot: the fast path (no tomb) leaves none behind,
/// because a snapshot is PUT only after its W-cut commit is acked, which sets cut_hw >= 1, and the fast delete lands only on an uncut head.
pub proof fn thm_fast_purge_leaves_no_snapshot(w: World)
    requires
        inv(w),
        gone(w.store, w.a.req.inc),
        !w.store.tomb,
    ensures
        !w.store.cut_acked && !w.store.indexed_ever && !w.store.snap_put,
{
}

/// A purge reports Done only with the head gone, and a gone head of a volume that was cut or promoted has its tomb, ix and so entries removed
/// and no image entry of its incarnation left.
pub proof fn thm_done_means_every_item_was_removed(w: World, who: Who)
    requires
        inv(w),
        plan_of(w, who).1 is Done,
    ensures
        gone(w.store, w.a.req.inc),
        w.store.cut_acked || w.store.indexed_ever ==> w.store.tomb && w.store.ix_gone && w.store.so_gone && !image_is(w.store, w.a.req.inc),
{
}

pub open spec fn plan_event(e: Event) -> bool {
    e is Perform || e is PerformErr || e is Crash
}

/// CE-G and the amended D27: whatever a purge of `i1` does (a stalled plan resuming after another finished and the name was re-created and
/// promoted as `i2`), the re-created incarnation's head and its name-keyed image entry are unchanged. The conditional delete cannot reach the
/// entry because the kernel only issues it with the version of an entry that names `i1`.
pub proof fn thm_a_stalled_purge_cannot_touch_the_next_incarnation(w: World, e: Event)
    requires
        inv(w),
        plan_event(e),
    ensures
        ({
            let n = step_world(w, e);
            &&& (w.store.head is Some && w.store.head->0.inc == w.i2 ==> n.store.head == w.store.head)
            &&& (image_is(w.store, w.i2) ==> n.store.image == w.store.image)
        }),
{
    match e {
        Event::Perform(who) => {
            let (p, nx) = plan_of(w, who);
            if !terminal(nx) {
                match p.phase {
                    Phase::ImgDel => {},
                    _ => {},
                }
            }
        },
        Event::PerformErr(who, landed) => {},
        Event::Crash(who) => {},
        _ => {},
    }
}

/// An admission for another incarnation is `AnothersHead` and writes nothing.
pub proof fn thm_a_purge_destroys_only_its_expected_incarnation(p: Plan, h: HeadRead, s: Store, inc: u128, ver: u64)
    requires
        p.phase == Phase::Admit,
        h.inc != p.req.inc,
    ensures
        step_spec(p, Obs::Head(Some(h))).1 == Next::AnothersHead,
        s.head is Some && s.head->0.inc != inc ==> apply(s, Next::Claim { inc, ver }).0.head == s.head && apply(
            s,
            Next::DeleteHead { inc, ver },
        ).0.head == s.head,
{
}

/// No head, no writes: an absent head is `AlreadyGone`, and `AlreadyGone`, `Stale` and `Failed` change nothing.
pub proof fn thm_purge_of_absent_writes_nothing(p: Plan, s: Store)
    requires
        p.phase == Phase::Admit,
    ensures
        step_spec(p, Obs::Head(None)).1 == Next::AlreadyGone,
        apply(s, Next::AlreadyGone).0 == s,
        apply(s, Next::Stale).0 == s,
        apply(s, Next::Failed).0 == s,
{
}

/// A crashed purge resumes: a Purging head of the expected incarnation re-enters at the tomb PUT (every step after it is idempotent), whatever
/// the token (D27); and the invariant holds across a crash of either purger at every point.
pub proof fn thm_purge_is_resumable(w: World, who: Who, h: HeadRead)
    requires
        inv(w),
        h.inc == w.a.req.inc,
        h.tok == PURGING,
    ensures
        inv(step_world(w, Event::Crash(who))),
        step_spec(start_spec(w.a.req), Obs::Head(Some(h))).1 == (Next::PutIncTomb { inc: w.a.req.inc }),
        step_spec(start_spec(w.a.req), Obs::Head(Some(h))).0.phase == Phase::Tomb,
{
}

/// Kept: the claim stamps Purging (tok MAX), and no holder commits or promotes on a Purging head.
pub proof fn thm_no_attach_after_a_purge_claim(w: World, inc: u128, ver: u64, cut: bool)
    requires
        w.store.head is Some,
        w.store.head->0.inc == inc,
        w.store.head->0.ver == ver,
        w.store.head->0.tok != PURGING,
        ver < max_ver(),
    ensures
        ({
            let claimed = World { store: apply(w.store, Next::Claim { inc, ver }).0, ..w };
            claimed.store.head is Some && claimed.store.head->0.tok == PURGING && step_world(claimed, Event::Commit(cut)) == claimed
                && step_world(claimed, Event::Promote1) == claimed
        }),
{
}

/// The index is deleted by LIST: no step requests a range delete by `cut_hw` (D11, O(live entries)).
pub proof fn thm_ix_is_deleted_by_list(p: Plan, o: Obs)
    ensures
        !(step_spec(p, o).1 is DeleteIxRange),
{
}

/// The head has accepted the purge. Sealed: [`accepted`] is the only constructor.
#[allow(dead_code)] // the private `seal` is the guarantee: nothing else builds one, and nothing reads it
#[derive(Debug)]
pub struct Accepted {
    seal: (),
}

/// Whether the local files go: the plan asks for `next` only once the head has accepted the purge (everything past the claim or the fast
/// delete), and over another incarnation's head only when the files (of incarnation `local`, `None`: unknown) are the purged one's (`inc`),
/// never the successor's.
pub open spec fn accepts_spec(next: Next, local: Option<u128>, inc: u128) -> bool {
    match next {
        Next::AnothersHead => local == Some(inc) || cfg!(feature = "mut_discard_anothers_files"),
        Next::PutIncTomb { .. } | Next::DeleteIx { .. } | Next::DeleteIxRange { .. } | Next::DeleteSo { .. } | Next::ReadImage
        | Next::DeleteImageIf { .. } | Next::Done | Next::AlreadyGone => true,
        Next::Claim { .. } | Next::DeleteHead { .. } => cfg!(feature = "mut_discard_before_accept"),
        Next::ReadHead | Next::Stale | Next::Failed => false,
    }
}

pub fn accepted(next: &Next, local: Option<u128>, inc: u128) -> (r: Option<Accepted>)
    ensures
        r is Some <==> accepts_spec(*next, local, inc),
{
    let yes = match next {
        Next::AnothersHead => matches!(local, Some(l) if l == inc) || cfg!(feature = "mut_discard_anothers_files"),
        Next::PutIncTomb { .. } | Next::DeleteIx { .. } | Next::DeleteIxRange { .. } | Next::DeleteSo { .. } | Next::ReadImage
        | Next::DeleteImageIf { .. } | Next::Done | Next::AlreadyGone => true,
        Next::Claim { .. } | Next::DeleteHead { .. } => cfg!(feature = "mut_discard_before_accept"),
        Next::ReadHead | Next::Stale | Next::Failed => false,
    };
    if yes { Some(Accepted { seal: () }) } else { None }
}

/// What the head has to have said, for each phase that comes before the acceptance.
pub open spec fn head_accepted(p: Plan, o: Obs, local: Option<u128>) -> bool {
    match p.phase {
        Phase::Admit => o matches Obs::Head(h) && (h matches Some(r) ==> if r.inc != p.req.inc { local == Some(p.req.inc) } else { r.tok == PURGING }),
        Phase::Claim => o is Applied,
        _ => o is Ok,
    }
}

/// Both directions: nothing is accepted that the head did not accept (safety), and everything it did accept is (the refusal's liveness partner: a
/// landed claim or delete, an absent head, a `Purging` one, all let the discard run).
pub proof fn thm_local_files_go_only_after_the_head_accepted(p: Plan, o: Obs, local: Option<u128>)
    requires
        p.phase == Phase::Admit || p.phase == Phase::Claim || p.phase == Phase::DeleteFast,
    ensures
        accepts_spec(step_spec(p, o).1, local, p.req.inc) <==> head_accepted(p, o, local),
{
}

pub open spec fn reaches_spec(found: Option<u128>, asked: Option<u128>) -> bool {
    cfg!(feature = "mut_purge_reaches_any_inc") || (found matches Some(f) ==> (asked matches Some(a) ==> f == a))
}

/// Whether a purge of the incarnation `asked` (`None`: the caller named none) may act on what was `found` under the name.
pub fn purge_reaches(found: Option<u128>, asked: Option<u128>) -> (r: bool)
    ensures
        r == reaches_spec(found, asked),
{
    if cfg!(feature = "mut_purge_reaches_any_inc") {
        return true;
    }
    match (found, asked) {
        (Some(f), Some(a)) => f == a,
        _ => true,
    }
}

/// A purge of one incarnation reaches nothing of another; nothing else is refused.
pub proof fn thm_a_purge_reaches_no_other_incarnation(found: u128, asked: u128)
    requires
        !cfg!(feature = "mut_purge_reaches_any_inc"),
    ensures
        reaches_spec(Some(found), Some(asked)) <==> found == asked,
        reaches_spec(None, Some(asked)),
        reaches_spec(Some(found), None),
{
}

/// The fast path is taken only for an uncut, unindexed head.
pub proof fn thm_the_fast_path_is_only_for_an_uncut_head(p: Plan, h: HeadRead)
    requires
        p.phase == Phase::Admit,
    ensures
        step_spec(p, Obs::Head(Some(h))).0.phase == Phase::DeleteFast ==> h.cut_hw == 0 && !h.indexed,
{
}

/// The image entry is deleted only when it names this purge's incarnation.
pub proof fn thm_the_image_delete_names_this_incarnation(p: Plan, e: ImageEntry)
    requires
        p.phase == Phase::ImgRead,
    ensures
        step_spec(p, Obs::Image(Some(e))).1 is DeleteImageIf ==> e.names == Some(p.req.inc),
{
}

// ---- Liveness partners (each refusal has its cure) ----
//
// Fairness axioms named, none proven: FA-holder-stopped (instd stops the volume's holder before it asks for the purge, so no commit moves the
// head during the purge's read-to-CAS round trip), FA-supervisor-retry (a `Failed` attempt is retried), FA-placer (a `Stale` purge is
// re-issued with the caught-up token), FA-store-answers (C9).

/// `Stale` is refused only below the head's token: once the placer re-issues with the token caught up (FA-placer) the purge is admitted.
pub proof fn lemma_a_stale_purge_is_admitted_once_its_token_catches_up(p: Plan, h: HeadRead)
    requires
        p.phase == Phase::Admit,
        h.inc == p.req.inc,
        h.tok != PURGING,
        p.req.token >= h.tok,
    ensures
        step_spec(p, Obs::Head(Some(h))).0.phase == Phase::DeleteFast || step_spec(p, Obs::Head(Some(h))).0.phase == Phase::Claim,
{
}

/// A refused CAS or conditional delete (the version moved) re-reads, and a re-read of the head decides again; under FA-holder-stopped the head
/// stops moving, so the re-read's decision lands.
pub proof fn lemma_a_moved_version_re_reads(p: Plan)
    requires
        p.phase == Phase::Claim || p.phase == Phase::DeleteFast || p.phase == Phase::DeleteSlow,
    ensures
        step_spec(p, Obs::Moved).1 == Next::ReadHead,
        step_spec(p, Obs::Moved).0.phase == Phase::Admit,
{
}

/// A moved image entry re-reads it (the entry changes only by a promote or a delete, finitely often under FA-holder-stopped).
pub proof fn lemma_a_moved_image_re_reads(p: Plan)
    requires
        p.phase == Phase::ImgDel,
    ensures
        step_spec(p, Obs::Moved).1 == Next::ReadImage,
        step_spec(p, Obs::Moved).0.phase == Phase::ImgRead,
{
}

/// A failed attempt ends loudly and the retry (FA-supervisor-retry) starts at admission, which resumes from the head.
pub proof fn lemma_a_failed_attempt_restarts_at_admission(p: Plan)
    requires
        p.phase != Phase::Ended,
    ensures
        step_spec(p, Obs::Err).1 == Next::Failed,
        step_spec(p, Obs::Err).0.phase == Phase::Admit,
{
}

pub open spec fn rank(ph: Phase) -> int {
    match ph {
        Phase::Admit => 8,
        Phase::Claim => 7,
        Phase::Tomb => 6,
        Phase::Ix => 5,
        Phase::So => 4,
        Phase::ImgRead => 3,
        Phase::ImgDel => 2,
        Phase::DeleteFast | Phase::DeleteSlow => 1,
        Phase::Ended => 0,
    }
}

/// A clean run completes: with no interference every phase past admission advances on its ok reply, strictly lowering the rank to Ended.
pub proof fn lemma_a_clean_run_completes(p: Plan, v: u64)
    requires
        p.phase != Phase::Admit,
        p.phase != Phase::Ended,
    ensures
        ({
            let o = if p.phase == Phase::Claim {
                Obs::Applied(v)
            } else if p.phase == Phase::ImgRead {
                Obs::Image(None)
            } else {
                Obs::Ok
            };
            rank(step_spec(p, o).0.phase) < rank(p.phase)
        }),
{
}

/// Admission is total: every head read (or none) is decided, so a re-entered purge always moves.
pub proof fn lemma_admission_is_total(p: Plan, h: Option<HeadRead>)
    requires
        p.phase == Phase::Admit,
    ensures
        step_spec(p, Obs::Head(h)).0.phase != Phase::Admit,
{
}


// ---- Admission from the holder's own version (design v5.2 T3.1, T3.7) ----

/// Where the admission's head read came from: the holder's own version (`HeadHandle::current`, held by this process after its teardown took
/// the flush lock), or a read of the store. A held version may be stale; that is safe because every write the plan makes is conditioned on exactly
/// that version, so a stale one is a refusal (`Obs::Moved`) and the plan re-reads ([`lemma_a_moved_version_re_reads`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Held(HeadRead),
    Read(Option<HeadRead>),
}

/// The head the source admits, as the caller observed it.
pub open spec fn source_head_spec(src: Source) -> Option<HeadRead> {
    match src {
        Source::Held(h) => Some(h),
        Source::Read(r) => r,
    }
}

/// What the plan is given: the observed head, except that a mutant drops the version of a held one.
pub open spec fn admitted_obs(src: Source) -> Obs {
    match src {
        Source::Held(h) => Obs::Head(Some(if cfg!(feature = "mut_held_version_dropped") { HeadRead { ver: 0, ..h } } else { h })),
        Source::Read(r) => Obs::Head(r),
    }
}

/// The plan and its first request, from a head the caller already holds or has read: [`start`] followed by [`step`] on that head, with no
/// `ReadHead` request in between (a fast purge of a held head is one conditional delete).
pub open spec fn admit_from_spec(req: Req, src: Source) -> (Plan, Next) {
    step_spec(start_spec(req), admitted_obs(src))
}

pub fn admit_from(req: Req, src: Source) -> (r: (Plan, Next))
    ensures
        r == admit_from_spec(req, src),
{
    let (p, _) = start(req);
    let o = match src {
        Source::Held(h) => Obs::Head(Some(if cfg!(feature = "mut_held_version_dropped") { HeadRead { ver: 0, ..h } } else { h })),
        Source::Read(r) => Obs::Head(r),
    };
    step(p, o)
}

/// The plan's first write is conditioned on the version the decision read: a claim or a delete the admission requests names the observed head's
/// version and incarnation, whichever source gave it (no write is conditioned on a version other than the one admitted).
pub proof fn thm_the_first_write_is_conditioned_on_the_version_admitted(req: Req, src: Source)
    ensures
        match (admit_from_spec(req, src).1, source_head_spec(src)) {
            (Next::DeleteHead { inc, ver }, Some(h)) => ver == h.ver && inc == h.inc,
            (Next::Claim { inc, ver }, Some(h)) => ver == h.ver && inc == h.inc,
            (Next::DeleteHead { .. }, None) => false,
            (Next::Claim { .. }, None) => cfg!(feature = "mut_purge_absent_creates_head"),
            _ => true,
        },
{
}

/// A head of this incarnation, admitted by the token (or a `Purging` one), makes progress from either source: the plan neither refuses nor
/// fails it (the liveness partner of the refusals above: a clean admission is never turned away).
pub proof fn lemma_an_admitted_head_makes_progress(req: Req, h: HeadRead, held: bool)
    requires
        h.inc == req.inc,
        h.tok == PURGING || req.token >= h.tok,
    ensures
        admit_from_spec(req, if held { Source::Held(h) } else { Source::Read(Some(h)) }).1 != Next::Failed,
        admit_from_spec(req, if held { Source::Held(h) } else { Source::Read(Some(h)) }).1 != Next::Stale,
        admit_from_spec(req, if held { Source::Held(h) } else { Source::Read(Some(h)) }).1 != Next::AlreadyGone,
        admit_from_spec(req, if held { Source::Held(h) } else { Source::Read(Some(h)) }).1 != Next::AnothersHead,
{
}

} // verus!
