//! The per-volume head register as a pure kernel (metastore DESIGN-v5 s2, D25): every decision about the one object that holds a volume's
//! mutable state, proven with Verus, to be called verbatim by the head store's writers. Nothing in the data path calls it yet: the
//! `MetaStore` trait (#236) wires it, and the trait accepts only a [`Checked`] that [`step`] returned.
//!
//! The head is [`Head`]: `fmt`, `vol`, `inc` (the incarnation nonce, minted by the create), `ver` (+1 on every write), `tok` (the composite fence
//! token, `u128::MAX` = the purge claim), `life` (`Creating` -> `Live` -> `Purging`, terminal), `def`, `published` (the number of commits: the slot of
//! the last one), `cut_hw`, `indexed` and `manifest` (inline, or a spill key). There is no reserved window: a commit names its packs at the slot
//! `published + 1` and nothing else (the slot rule, v5 s4.4).
//!
//! * [`step`]`(writer, pred, ev)`: every head write but the create and the delete. `pred` is the head the CAS is conditioned on, and the CAS is
//!   conditioned on the version THIS writer last wrote or adopted ([`Writer::own_ver`], F2): a `pred` of any other version is refused `Stale` and
//!   goes through [`on_conflict`]. The result is a [`Checked`], the only thing the store accepts; it carries the version the CAS is conditioned on,
//!   so a CAS on a fresh read cannot be written. Each [`HeadEvent`] carries only the fields its writer owns; every other field is copied from
//!   `pred` ([`thm_step_keeps_unowned_fields`]). `inc` is fixed, `ver` rises by 1, `tok`, `published` and `cut_hw` merge by max, `life` moves
//!   `Creating -> Live -> Purging` only.
//! * [`create`]: mints the nonce from its own draw (D19), never from the caller's command.
//! * [`delete`]: the conditional delete of the head (purge, last): at the writer's own version, for the expected incarnation, only a `Purging` head
//!   or a head with nothing to clean (`cut_hw == 0`, not indexed).
//! * [`on_conflict`]: after a refused or ambiguous CAS, the verdict on a re-read: adopt, gone, fenced, rebase, or the slot lost (F1: one `SlotLost`
//!   per attach, a second halts loudly).
//! * [`reread`]: after a `WrongIncarnation` or `Gone`, a definite answer: proceed, `LineageLost`, `NotFound`.
//! * [`decode`]: which decoded fields and lengths a node accepts (exact length, CRC ok, known tags, `life` and `tok` coherent). The byte layout
//!   and CRC32C are the caller's.
//!
//! The token ORDERS holders. It is NOT a holder identity: equal-token re-attach, the 0/0 caller, handoff adopt and a kill -9 restart share one.
//! What keeps two equal-token writers from corrupting a pack is the content-hash suffix of the pack key (D14), outside this kernel, and the slot
//! rule's `SlotLost`.
//!
//! Theorems (unbounded): fence [`thm_a_superseded_holder_is_refused`], [`thm_a_superseded_holder_is_refused_forever`]; counters
//! [`thm_head_counters_monotone`], [`thm_counters_never_fall_along_any_chain`]; [`thm_head_inc_is_fixed`]; slot rule [`thm_may_name_is_strict`],
//! [`thm_a_commit_names_only_pending_keys`], [`thm_a_passed_slot_is_never_named`], [`thm_a_higher_token_key_is_pending`],
//! [`thm_a_lower_token_key_is_never_pending`], [`thm_a_late_key_of_a_superseded_holder_is_not_pending`]; [`thm_purging_is_terminal`];
//! [`thm_step_keeps_unowned_fields`]; [`thm_a_commit_conditions_on_the_writers_own_version`]; [`thm_head_names_only_stored_content`];
//! [`thm_head_codec_roundtrip`], [`thm_decode_admits_only_valid_heads`]; [`thm_create_mints_the_inc`]; [`thm_a_purge_destroys_only_its_expected_incarnation`];
//! [`thm_one_slot_lost_per_attach`], [`thm_rebase_only_if_the_commit_chain_is_unmoved`]. Liveness partners: [`lemma_a_correct_commit_is_admitted`],
//! [`lemma_a_seize_cures_fenced`], [`lemma_a_same_generation_refork_is_fenced`], [`lemma_a_stale_writer_adopts_and_commits`],
//! [`lemma_a_lost_slot_commits`] (held 0 included), [`lemma_a_lost_slot_halts`], [`lemma_a_reread_cures_wrong_incarnation`],
//! [`lemma_a_stored_spill_cures_not_stored`], [`lemma_a_claim_then_delete_removes_the_head`].
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red in Verus, and `kernels/tests/head_kernel.rs` red): see `Cargo.toml`.

use vstd::prelude::*;

use crate::fence_kernel;

verus! {

pub const TOK_MAX: u128 = 0xFFFF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFFu128;
pub const FMT: u32 = 1;
/// The head's encoded length: fmt 4, vol 16, inc 16, ver 8, tok 16, life 1, def 16, published 8, cut_hw 8, indexed 1, manifest tag 1, manifest 16, crc 4.
pub const WIRE_LEN: usize = 115;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Life {
    Creating,
    Live,
    Purging,
}

/// The manifest: inline (an id of the GLVM bytes the head carries) or a spill key (an `m/` object). Opaque: the kernel compares them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Manifest {
    Inline(u128),
    Spill(u128),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Head {
    pub fmt: u32,
    pub vol: u128,
    pub inc: u128,
    pub ver: u64,
    pub tok: u128,
    pub life: Life,
    pub def: u128,
    pub published: u64,
    pub cut_hw: u64,
    pub indexed: bool,
    pub manifest: Manifest,
}

/// A pack key `p/{vol}/{inc}/{tok}/{seq}.{cid}` without its content id (D14: the cid only keeps one key to one byte string).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackKey {
    pub vol: u128,
    pub inc: u128,
    pub tok: u128,
    pub seq: u64,
}

/// What a writer knows of the head: the version it last WROTE (its CAS was applied, or re-read as landed) or ADOPTED (a re-read taken through
/// [`on_conflict`], or the read of an attach, seize or create).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Writer {
    pub own_ver: u64,
}

/// The only head a store accepts: the new head, and the version its CAS is conditioned on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Checked {
    pub head: Head,
    pub cond: u64,
}

/// Each variant carries only what its writer owns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeadEvent {
    /// The holder's commit (flush, compaction, drain, publish): the manifest, the held token (the sync decides `tok'`), the cut's high-water when
    /// this is a cut's final commit (0 otherwise), the new pack keys it names, and whether a spill's `m/` object is stored.
    Commit { inc: u128, held: u128, manifest: Manifest, content_stored: bool, cut_hw: u64, keys: Vec<PackKey> },
    /// An attach with a token above the stored one.
    Seize { inc: u128, tok: u128 },
    /// The purge claim: `Purging`, token `MAX`.
    Claim { inc: u128, held: u128 },
    Resize { inc: u128, held: u128, def: u128 },
    /// Sets `indexed` before the volume's own index entry is written.
    Promote { inc: u128, held: u128 },
    /// `Creating -> Live` after the create's recheck.
    Live { inc: u128 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// `pred` is not the version this writer last wrote or adopted: re-read and go through [`on_conflict`].
    Stale,
    WrongIncarnation,
    /// The head is `Purging`: terminal.
    Purging,
    /// The held token is below the stored one: a newer holder owns the volume.
    Fenced,
    /// The event does not apply to this life.
    BadLife,
    /// A seize whose token does not exceed the stored one.
    NotHigher,
    /// A holder token of `u128::MAX` (the purge claim's).
    BadToken,
    /// A commit names a spill whose `m/` object is not stored (the head is written after its content).
    NotStored,
    /// A commit names a key outside the slot `published + 1` of its own volume, incarnation and held token.
    OutsideSlot,
    /// `ver` or `published` is at the top of its range.
    Exhausted,
    /// A delete of a head that still has an index or snapshots to clean.
    NotClean,
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Specs
// ---------------------------------------------------------------------------------------------------------------------------------

/// The head is one the kernel could have made: `Purging` exactly when the token is `MAX`, and the format is current.
pub open spec fn head_valid(h: Head) -> bool {
    h.fmt == FMT && ((h.life == Life::Purging) == (h.tok == TOK_MAX))
}

pub open spec fn ev_inc(ev: HeadEvent) -> u128 {
    match ev {
        HeadEvent::Commit { inc, .. } => inc,
        HeadEvent::Seize { inc, .. } => inc,
        HeadEvent::Claim { inc, .. } => inc,
        HeadEvent::Resize { inc, .. } => inc,
        HeadEvent::Promote { inc, .. } => inc,
        HeadEvent::Live { inc } => inc,
    }
}

/// The token the writer holds or seizes with (a `Live` event holds none).
pub open spec fn ev_held(ev: HeadEvent) -> u128 {
    match ev {
        HeadEvent::Commit { held, .. } => held,
        HeadEvent::Seize { tok, .. } => tok,
        HeadEvent::Claim { held, .. } => held,
        HeadEvent::Resize { held, .. } => held,
        HeadEvent::Promote { held, .. } => held,
        HeadEvent::Live { .. } => 0,
    }
}

/// The events a holder writes under the fence: they carry a held token that must not be below the stored one.
pub open spec fn holder_write(ev: HeadEvent) -> bool {
    ev is Commit || ev is Resize || ev is Promote || ev is Claim
}

/// The same event aimed at incarnation `inc`.
pub open spec fn with_inc(ev: HeadEvent, inc: u128) -> HeadEvent {
    match ev {
        HeadEvent::Commit { held, manifest, content_stored, cut_hw, keys, .. } => HeadEvent::Commit { inc, held, manifest, content_stored, cut_hw, keys },
        HeadEvent::Seize { tok, .. } => HeadEvent::Seize { inc, tok },
        HeadEvent::Claim { held, .. } => HeadEvent::Claim { inc, held },
        HeadEvent::Resize { held, def, .. } => HeadEvent::Resize { inc, held, def },
        HeadEvent::Promote { held, .. } => HeadEvent::Promote { inc, held },
        HeadEvent::Live { .. } => HeadEvent::Live { inc },
    }
}

/// A key a commit may name: of the head's volume and incarnation, under the held token, at the slot AFTER the last commit (strict, s4.4).
pub open spec fn may_name_spec(pred: Head, held: u128, k: PackKey) -> bool {
    k.vol == pred.vol && k.inc == pred.inc && (k.tok == held || cfg!(feature = "mut_may_name_ignores_tok"))
        && (k.seq as int == pred.published as int + 1 || (cfg!(feature = "mut_may_name_accepts_old_slot") && k.seq == pred.published))
}

pub open spec fn all_may_name_spec(pred: Head, held: u128, keys: Seq<PackKey>) -> bool {
    forall|i: int| 0 <= i < keys.len() ==> #[trigger] may_name_spec(pred, held, keys[i])
}

/// A pack key is pending (a PUT in flight or landed, not yet named; D15) when it is of the head's volume and incarnation and its token is ABOVE
/// the head's (a seize whose head the reader has not seen: fail closed) or EQUAL with a seq at or above `published`. Every other key is garbage
/// on arrival: a fenced holder's late PUT (lower token), a slot already passed, another incarnation's.
pub open spec fn pending_spec(h: Head, k: PackKey) -> bool {
    k.vol == h.vol && (k.inc == h.inc || cfg!(feature = "mut_pending_ignores_inc"))
        && ((k.tok > h.tok && !cfg!(feature = "mut_higher_tok_reads_dead")) || (k.tok == h.tok && k.seq >= h.published))
}

/// What every writer checks first: the incarnation, then the version it conditions on, then the terminal state, then the counters' room.
pub open spec fn gate_spec(w: Writer, pred: Head, inc: u128) -> Option<Refusal> {
    if inc != pred.inc {
        Some(Refusal::WrongIncarnation)
    } else if pred.ver != w.own_ver && !cfg!(feature = "mut_commit_conditions_on_fresh_read") {
        Some(Refusal::Stale)
    } else if pred.life == Life::Purging && !cfg!(feature = "mut_purging_reopens") {
        Some(Refusal::Purging)
    } else if pred.ver == u64::MAX {
        Some(Refusal::Exhausted)
    } else {
        None
    }
}

/// The CAS version the result carries.
pub open spec fn cond_spec(w: Writer, pred: Head) -> u64 {
    if cfg!(feature = "mut_commit_conditions_on_fresh_read") { pred.ver } else { w.own_ver }
}

pub open spec fn commit_spec(
    w: Writer,
    pred: Head,
    held: u128,
    manifest: Manifest,
    stored: bool,
    cut_hw: u64,
    keys: Seq<PackKey>,
) -> Result<Checked, Refusal> {
    if pred.life != Life::Live {
        Err(Refusal::BadLife)
    } else if held == TOK_MAX {
        Err(Refusal::BadToken)
    } else if held < pred.tok && !cfg!(feature = "mut_fence_admits_older_tok") {
        Err(Refusal::Fenced)
    } else if manifest is Spill && !stored && !cfg!(feature = "mut_head_before_content") {
        Err(Refusal::NotStored)
    } else if pred.published == u64::MAX {
        Err(Refusal::Exhausted)
    } else if !all_may_name_spec(pred, held, keys) {
        Err(Refusal::OutsideSlot)
    } else {
        Ok(Checked {
            head: Head {
                ver: if cfg!(feature = "mut_ver_not_bumped") { pred.ver } else { (pred.ver + 1) as u64 },
                tok: held,
                published: (pred.published + 1) as u64,
                cut_hw: if cfg!(feature = "mut_rebase_overwrites_counters") {
                    cut_hw
                } else if cut_hw > pred.cut_hw {
                    cut_hw
                } else {
                    pred.cut_hw
                },
                manifest,
                ..pred
            },
            cond: cond_spec(w, pred),
        })
    }
}

/// One head write: from the writer, the head its CAS is conditioned on and the event, to the [`Checked`] head or a refusal.
pub open spec fn step_spec(w: Writer, pred: Head, ev: HeadEvent) -> Result<Checked, Refusal> {
    match gate_spec(w, pred, ev_inc(ev)) {
        Some(r) => Err(r),
        None => match ev {
            HeadEvent::Commit { held, manifest, content_stored, cut_hw, keys, .. } => commit_spec(w, pred, held, manifest, content_stored, cut_hw, keys@),
            HeadEvent::Seize { tok, .. } => if pred.life != Life::Live {
                Err(Refusal::BadLife)
            } else if tok == TOK_MAX {
                Err(Refusal::BadToken)
            } else if tok <= pred.tok && !cfg!(feature = "mut_seize_admits_lower") {
                Err(Refusal::NotHigher)
            } else {
                Ok(Checked { head: Head { inc: if cfg!(feature = "mut_step_changes_inc") { !pred.inc } else { pred.inc }, ver: (pred.ver + 1) as u64, tok, ..pred }, cond: cond_spec(w, pred) })
            },
            HeadEvent::Claim { held, .. } => if held < pred.tok && !cfg!(feature = "mut_fence_admits_older_tok") {
                Err(Refusal::Fenced)
            } else {
                Ok(Checked { head: Head { ver: (pred.ver + 1) as u64, tok: TOK_MAX, life: Life::Purging, ..pred }, cond: cond_spec(w, pred) })
            },
            HeadEvent::Resize { held, def, .. } => if pred.life != Life::Live {
                Err(Refusal::BadLife)
            } else if held == TOK_MAX {
                Err(Refusal::BadToken)
            } else if held < pred.tok && !cfg!(feature = "mut_fence_admits_older_tok") {
                Err(Refusal::Fenced)
            } else {
                Ok(Checked {
                    head: Head {
                        ver: (pred.ver + 1) as u64,
                        tok: held,
                        def,
                        indexed: if cfg!(feature = "mut_step_takes_unowned_field_from_writer") { false } else { pred.indexed },
                        ..pred
                    },
                    cond: cond_spec(w, pred),
                })
            },
            HeadEvent::Promote { held, .. } => if pred.life != Life::Live {
                Err(Refusal::BadLife)
            } else if held == TOK_MAX {
                Err(Refusal::BadToken)
            } else if held < pred.tok && !cfg!(feature = "mut_fence_admits_older_tok") {
                Err(Refusal::Fenced)
            } else {
                Ok(Checked { head: Head { ver: (pred.ver + 1) as u64, tok: held, indexed: true, ..pred }, cond: cond_spec(w, pred) })
            },
            HeadEvent::Live { .. } => if pred.life != Life::Creating && !cfg!(feature = "mut_purging_reopens") {
                Err(Refusal::BadLife)
            } else {
                Ok(Checked { head: Head { ver: (pred.ver + 1) as u64, life: Life::Live, ..pred }, cond: cond_spec(w, pred) })
            },
        },
    }
}

/// The create: the nonce is the create's own draw (D19). `caller_inc` is the incarnation the command carried (a redelivered command's is stale)
/// and is ignored.
pub open spec fn create_spec(vol: u128, draw: u128, caller_inc: u128, tok: u128, life: Life, def: u128, manifest: Manifest) -> Result<Head, Refusal> {
    if life == Life::Purging {
        Err(Refusal::BadLife)
    } else if tok == TOK_MAX {
        Err(Refusal::BadToken)
    } else {
        Ok(Head {
            fmt: FMT,
            vol,
            inc: if cfg!(feature = "mut_create_takes_caller_inc") { caller_inc } else { draw },
            ver: 1,
            tok,
            life,
            def,
            published: 0,
            cut_hw: 0,
            indexed: false,
            manifest,
        })
    }
}

/// The conditional delete of the head (purge, last): at the version the writer holds, for the incarnation the purge expected, and only a head
/// whose cleaning is done (`Purging`) or that has none (`cut_hw == 0`, not indexed). Returns the version the delete is conditioned on.
pub open spec fn delete_spec(w: Writer, pred: Head, expected_inc: u128) -> Result<u64, Refusal> {
    if pred.inc != expected_inc && !cfg!(feature = "mut_purge_ignores_inc") {
        Err(Refusal::WrongIncarnation)
    } else if pred.ver != w.own_ver {
        Err(Refusal::Stale)
    } else if !(pred.life == Life::Purging || (pred.cut_hw == 0 && !pred.indexed)) {
        Err(Refusal::NotClean)
    } else {
        Ok(w.own_ver)
    }
}

// ---- the fence token ---------------------------------------------------------------------------------------------------------------

/// The fence token a holder writes with: the COMPOSITE of the placement generation and the lease revision (`fence_kernel::compose_token`), never
/// the generation alone, so a same-generation re-fork on the same node (which bumps only the lease revision) outranks its predecessor.
pub open spec fn fence_token_spec(generation: u64, lease: u64) -> int {
    if cfg!(feature = "mut_head_token_gen_only") {
        generation as int
    } else {
        fence_kernel::compose_spec(generation, lease)
    }
}

pub fn fence_token(generation: u64, lease: u64) -> (t: u128)
    ensures
        t as int == fence_token_spec(generation, lease),
{
    if cfg!(feature = "mut_head_token_gen_only") {
        generation as u128
    } else {
        fence_kernel::compose_token(generation, lease)
    }
}

// ---- the codec ---------------------------------------------------------------------------------------------------------------------

/// The decoded scalars of an encoded head (the byte layout and CRC32C are the caller's).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Wire {
    pub fmt: u32,
    pub vol: u128,
    pub inc: u128,
    pub ver: u64,
    pub tok: u128,
    pub life_tag: u8,
    pub def: u128,
    pub published: u64,
    pub cut_hw: u64,
    pub indexed_tag: u8,
    pub man_tag: u8,
    pub man: u128,
}

pub open spec fn encode_spec(h: Head) -> Wire {
    Wire {
        fmt: h.fmt,
        vol: h.vol,
        inc: h.inc,
        ver: h.ver,
        tok: h.tok,
        life_tag: match h.life {
            Life::Creating => 0u8,
            Life::Live => 1u8,
            Life::Purging => 2u8,
        },
        def: h.def,
        published: h.published,
        cut_hw: h.cut_hw,
        indexed_tag: if h.indexed { 1u8 } else { 0u8 },
        man_tag: match h.manifest {
            Manifest::Inline(_) => 0u8,
            Manifest::Spill(_) => 1u8,
        },
        man: match h.manifest {
            Manifest::Inline(x) => x,
            Manifest::Spill(x) => x,
        },
    }
}

/// What a node accepts: the exact encoded length (trailing bytes refused), a matching CRC, the current format, known tags, and `life`/`tok`
/// coherent (`Purging` exactly when the token is `MAX`).
pub open spec fn decode_spec(w: Wire, len: int, crc_ok: bool) -> Option<Head> {
    if !(len == WIRE_LEN as int || (cfg!(feature = "mut_head_trailing_bytes_accepted") && len > WIRE_LEN as int)) || !crc_ok || w.fmt != FMT || w.life_tag > 2
        || w.indexed_tag > 1 || w.man_tag > 1 || ((w.life_tag == 2) != (w.tok == TOK_MAX)) {
        None
    } else {
        Some(Head {
            fmt: w.fmt,
            vol: w.vol,
            inc: w.inc,
            ver: w.ver,
            tok: w.tok,
            life: if w.life_tag == 0 { Life::Creating } else if w.life_tag == 1 { Life::Live } else { Life::Purging },
            def: w.def,
            published: w.published,
            cut_hw: w.cut_hw,
            indexed: w.indexed_tag == 1,
            manifest: if w.man_tag == 0 { Manifest::Inline(w.man) } else { Manifest::Spill(w.man) },
        })
    }
}

// ---- conflicts and re-reads ----------------------------------------------------------------------------------------------------------

/// The head the writer's own CAS would have written, as far as a conflict check compares it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnView {
    pub published: u64,
    pub manifest: Manifest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Conflict {
    /// The stored bytes are ours: the write landed. Adopt the stored version.
    Adopt,
    /// The head is absent, or another incarnation: a purge or a re-created name. Abandon.
    Gone,
    /// The held token is below the stored one: a newer holder. Abandon (the fence latch).
    Fenced,
    /// Held 0 below a stored token: today's Conflict, a halt.
    HaltConflict,
    /// Only `def`, `indexed` or `cut_hw` moved: adopt the stored version and re-run [`step`] on it.
    Rebase,
    /// Another process with the same token committed: rebuild from the stored head, adopt, re-stage. At most once per attach.
    SlotLost,
    /// A second slot lost against a second foreign commit in one attach: halt loudly (F1).
    HaltSecondSlotLost,
}

/// The verdict on a re-read after a refused or ambiguous CAS (v5 s4.3). `bytes_equal`: the stored bytes are the ones this writer wrote.
/// `slot_lost_used`: this attach already lost its slot once.
pub open spec fn on_conflict_spec(stored: Option<Head>, bytes_equal: bool, my_inc: u128, held: u128, own: OwnView, slot_lost_used: bool) -> Conflict {
    match stored {
        None => Conflict::Gone,
        Some(h) => if bytes_equal {
            Conflict::Adopt
        } else if h.inc != my_inc {
            Conflict::Gone
        } else if held < h.tok && (held != 0 || cfg!(feature = "mut_zero_held_below_is_fenced")) {
            Conflict::Fenced
        } else if held < h.tok {
            Conflict::HaltConflict
        } else if held == 0 && h.tok == 0 && cfg!(feature = "mut_zero_held_conflict_halts") {
            Conflict::HaltConflict
        } else if h.published == own.published && (h.manifest == own.manifest || cfg!(feature = "mut_rebase_when_manifest_moved")) {
            Conflict::Rebase
        } else if slot_lost_used {
            if cfg!(feature = "mut_second_slot_lost_merges") { Conflict::SlotLost } else { Conflict::HaltSecondSlotLost }
        } else if cfg!(feature = "mut_slot_lost_abandons") {
            Conflict::Gone
        } else {
            Conflict::SlotLost
        },
    }
}

/// Whether this attach has lost its slot, after the verdict.
pub open spec fn slot_lost_after(used: bool, c: Conflict) -> bool {
    used || c == Conflict::SlotLost
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reread {
    /// The store holds the incarnation the caller named: proceed on it.
    Proceed,
    /// The store holds another incarnation: the one the caller named is gone (`lineage_lost`).
    LineageLost,
    /// The store holds no head (`not_found`).
    NotFound,
}

pub open spec fn reread_spec(stored: Option<Head>, inc: u128) -> Reread {
    match stored {
        None => Reread::NotFound,
        Some(h) => if h.inc == inc { Reread::Proceed } else { Reread::LineageLost },
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The exec kernel
// ---------------------------------------------------------------------------------------------------------------------------------

#[allow(clippy::match_like_matches_macro)]
pub fn life_eq(a: Life, b: Life) -> (r: bool)
    ensures
        r == (a == b),
{
    match (a, b) {
        (Life::Creating, Life::Creating) => true,
        (Life::Live, Life::Live) => true,
        (Life::Purging, Life::Purging) => true,
        _ => false,
    }
}

pub fn manifest_eq(a: &Manifest, b: &Manifest) -> (r: bool)
    ensures
        r == (*a == *b),
{
    match (a, b) {
        (Manifest::Inline(x), Manifest::Inline(y)) => *x == *y,
        (Manifest::Spill(x), Manifest::Spill(y)) => *x == *y,
        _ => false,
    }
}

#[allow(clippy::match_like_matches_macro)]
pub fn is_spill(m: &Manifest) -> (r: bool)
    ensures
        r == (*m is Spill),
{
    match m {
        Manifest::Spill(_) => true,
        _ => false,
    }
}

pub fn may_name(pred: &Head, held: u128, k: &PackKey) -> (r: bool)
    ensures
        r == may_name_spec(*pred, held, *k),
{
    k.vol == pred.vol && k.inc == pred.inc && (k.tok == held || cfg!(feature = "mut_may_name_ignores_tok"))
        && ((k.seq as u128) == (pred.published as u128) + 1 || (cfg!(feature = "mut_may_name_accepts_old_slot") && k.seq == pred.published))
}

#[allow(clippy::ptr_arg)]
pub fn all_may_name(pred: &Head, held: u128, keys: &Vec<PackKey>) -> (r: bool)
    ensures
        r == all_may_name_spec(*pred, held, keys@),
{
    let mut i: usize = 0;
    while i < keys.len()
        invariant
            0 <= i <= keys.len(),
            forall|j: int| 0 <= j < i ==> may_name_spec(*pred, held, #[trigger] keys@[j]),
        decreases keys.len() - i,
    {
        if !may_name(pred, held, &keys[i]) {
            assert(!may_name_spec(*pred, held, keys@[i as int]));
            return false;
        }
        i += 1;
    }
    true
}

pub fn is_pending(h: &Head, k: &PackKey) -> (r: bool)
    ensures
        r == pending_spec(*h, *k),
{
    k.vol == h.vol && (k.inc == h.inc || cfg!(feature = "mut_pending_ignores_inc"))
        && ((k.tok > h.tok && !cfg!(feature = "mut_higher_tok_reads_dead")) || (k.tok == h.tok && k.seq >= h.published))
}

fn gate(w: Writer, pred: &Head, inc: u128) -> (r: Option<Refusal>)
    ensures
        r == gate_spec(w, *pred, inc),
{
    if inc != pred.inc {
        Some(Refusal::WrongIncarnation)
    } else if pred.ver != w.own_ver && !cfg!(feature = "mut_commit_conditions_on_fresh_read") {
        Some(Refusal::Stale)
    } else if life_eq(pred.life, Life::Purging) && !cfg!(feature = "mut_purging_reopens") {
        Some(Refusal::Purging)
    } else if pred.ver == u64::MAX {
        Some(Refusal::Exhausted)
    } else {
        None
    }
}

fn cond(w: Writer, pred: &Head) -> (c: u64)
    ensures
        c == cond_spec(w, *pred),
{
    if cfg!(feature = "mut_commit_conditions_on_fresh_read") { pred.ver } else { w.own_ver }
}

fn commit(w: Writer, pred: &Head, held: u128, manifest: Manifest, stored: bool, cut_hw: u64, keys: &Vec<PackKey>) -> (r: Result<Checked, Refusal>)
    requires
        pred.ver < u64::MAX,
    ensures
        r == commit_spec(w, *pred, held, manifest, stored, cut_hw, keys@),
{
    if !life_eq(pred.life, Life::Live) {
        Err(Refusal::BadLife)
    } else if held == TOK_MAX {
        Err(Refusal::BadToken)
    } else if held < pred.tok && !cfg!(feature = "mut_fence_admits_older_tok") {
        Err(Refusal::Fenced)
    } else if is_spill(&manifest) && !stored && !cfg!(feature = "mut_head_before_content") {
        Err(Refusal::NotStored)
    } else if pred.published == u64::MAX {
        Err(Refusal::Exhausted)
    } else if !all_may_name(pred, held, keys) {
        Err(Refusal::OutsideSlot)
    } else {
        let merged = if cfg!(feature = "mut_rebase_overwrites_counters") || cut_hw > pred.cut_hw { cut_hw } else { pred.cut_hw };
        Ok(Checked {
            head: Head {
                fmt: pred.fmt,
                vol: pred.vol,
                inc: pred.inc,
                ver: if cfg!(feature = "mut_ver_not_bumped") { pred.ver } else { pred.ver + 1 },
                tok: held,
                life: pred.life,
                def: pred.def,
                published: pred.published + 1,
                cut_hw: merged,
                indexed: pred.indexed,
                manifest,
            },
            cond: cond(w, pred),
        })
    }
}

/// One head write (v5 s2.1): see the module doc. The store accepts only the [`Checked`] this returns, conditioned on `cond`.
pub fn step(w: Writer, pred: &Head, ev: &HeadEvent) -> (r: Result<Checked, Refusal>)
    ensures
        r == step_spec(w, *pred, *ev),
{
    match ev {
        HeadEvent::Commit { inc, held, manifest, content_stored, cut_hw, keys } => match gate(w, pred, *inc) {
            Some(x) => Err(x),
            None => commit(w, pred, *held, *manifest, *content_stored, *cut_hw, keys),
        },
        HeadEvent::Seize { inc, tok } => match gate(w, pred, *inc) {
            Some(x) => Err(x),
            None => if !life_eq(pred.life, Life::Live) {
                Err(Refusal::BadLife)
            } else if *tok == TOK_MAX {
                Err(Refusal::BadToken)
            } else if *tok <= pred.tok && !cfg!(feature = "mut_seize_admits_lower") {
                Err(Refusal::NotHigher)
            } else {
                Ok(Checked {
                    head: Head {
                        fmt: pred.fmt,
                        vol: pred.vol,
                        inc: if cfg!(feature = "mut_step_changes_inc") { !pred.inc } else { pred.inc },
                        ver: pred.ver + 1,
                        tok: *tok,
                        life: pred.life,
                        def: pred.def,
                        published: pred.published,
                        cut_hw: pred.cut_hw,
                        indexed: pred.indexed,
                        manifest: pred.manifest,
                    },
                    cond: cond(w, pred),
                })
            },
        },
        HeadEvent::Claim { inc, held } => match gate(w, pred, *inc) {
            Some(x) => Err(x),
            None => if *held < pred.tok && !cfg!(feature = "mut_fence_admits_older_tok") {
                Err(Refusal::Fenced)
            } else {
                Ok(Checked {
                    head: Head {
                        fmt: pred.fmt,
                        vol: pred.vol,
                        inc: pred.inc,
                        ver: pred.ver + 1,
                        tok: TOK_MAX,
                        life: Life::Purging,
                        def: pred.def,
                        published: pred.published,
                        cut_hw: pred.cut_hw,
                        indexed: pred.indexed,
                        manifest: pred.manifest,
                    },
                    cond: cond(w, pred),
                })
            },
        },
        HeadEvent::Resize { inc, held, def } => match gate(w, pred, *inc) {
            Some(x) => Err(x),
            None => if !life_eq(pred.life, Life::Live) {
                Err(Refusal::BadLife)
            } else if *held == TOK_MAX {
                Err(Refusal::BadToken)
            } else if *held < pred.tok && !cfg!(feature = "mut_fence_admits_older_tok") {
                Err(Refusal::Fenced)
            } else {
                Ok(Checked {
                    head: Head {
                        fmt: pred.fmt,
                        vol: pred.vol,
                        inc: pred.inc,
                        ver: pred.ver + 1,
                        tok: *held,
                        life: pred.life,
                        def: *def,
                        published: pred.published,
                        cut_hw: pred.cut_hw,
                        indexed: if cfg!(feature = "mut_step_takes_unowned_field_from_writer") { false } else { pred.indexed },
                        manifest: pred.manifest,
                    },
                    cond: cond(w, pred),
                })
            },
        },
        HeadEvent::Promote { inc, held } => match gate(w, pred, *inc) {
            Some(x) => Err(x),
            None => if !life_eq(pred.life, Life::Live) {
                Err(Refusal::BadLife)
            } else if *held == TOK_MAX {
                Err(Refusal::BadToken)
            } else if *held < pred.tok && !cfg!(feature = "mut_fence_admits_older_tok") {
                Err(Refusal::Fenced)
            } else {
                Ok(Checked {
                    head: Head {
                        fmt: pred.fmt,
                        vol: pred.vol,
                        inc: pred.inc,
                        ver: pred.ver + 1,
                        tok: *held,
                        life: pred.life,
                        def: pred.def,
                        published: pred.published,
                        cut_hw: pred.cut_hw,
                        indexed: true,
                        manifest: pred.manifest,
                    },
                    cond: cond(w, pred),
                })
            },
        },
        HeadEvent::Live { inc } => match gate(w, pred, *inc) {
            Some(x) => Err(x),
            None => if !life_eq(pred.life, Life::Creating) && !cfg!(feature = "mut_purging_reopens") {
                Err(Refusal::BadLife)
            } else {
                Ok(Checked {
                    head: Head {
                        fmt: pred.fmt,
                        vol: pred.vol,
                        inc: pred.inc,
                        ver: pred.ver + 1,
                        tok: pred.tok,
                        life: Life::Live,
                        def: pred.def,
                        published: pred.published,
                        cut_hw: pred.cut_hw,
                        indexed: pred.indexed,
                        manifest: pred.manifest,
                    },
                    cond: cond(w, pred),
                })
            },
        },
    }
}

/// The create. The incarnation is `draw`, minted here; `caller_inc` is never read.
pub fn create(vol: u128, draw: u128, caller_inc: u128, tok: u128, life: Life, def: u128, manifest: Manifest) -> (r: Result<Head, Refusal>)
    ensures
        r == create_spec(vol, draw, caller_inc, tok, life, def, manifest),
{
    if life_eq(life, Life::Purging) {
        Err(Refusal::BadLife)
    } else if tok == TOK_MAX {
        Err(Refusal::BadToken)
    } else {
        Ok(Head {
            fmt: FMT,
            vol,
            inc: if cfg!(feature = "mut_create_takes_caller_inc") { caller_inc } else { draw },
            ver: 1,
            tok,
            life,
            def,
            published: 0,
            cut_hw: 0,
            indexed: false,
            manifest,
        })
    }
}

pub fn delete(w: Writer, pred: &Head, expected_inc: u128) -> (r: Result<u64, Refusal>)
    ensures
        r == delete_spec(w, *pred, expected_inc),
{
    if pred.inc != expected_inc && !cfg!(feature = "mut_purge_ignores_inc") {
        Err(Refusal::WrongIncarnation)
    } else if pred.ver != w.own_ver {
        Err(Refusal::Stale)
    } else if !(life_eq(pred.life, Life::Purging) || (pred.cut_hw == 0 && !pred.indexed)) {
        Err(Refusal::NotClean)
    } else {
        Ok(w.own_ver)
    }
}

/// The writer after its own CAS was applied (or re-read as landed): it holds the version it wrote.
pub fn after_applied(c: &Checked) -> (w: Writer)
    ensures
        w.own_ver == c.head.ver,
{
    Writer { own_ver: c.head.ver }
}

/// The writer after it adopted a head (an attach's read, a conflict's re-read).
pub fn after_adopt(h: &Head) -> (w: Writer)
    ensures
        w.own_ver == h.ver,
{
    Writer { own_ver: h.ver }
}

#[allow(clippy::if_same_then_else)]
pub fn on_conflict(stored: &Option<Head>, bytes_equal: bool, my_inc: u128, held: u128, own: &OwnView, slot_lost_used: bool) -> (r: Conflict)
    ensures
        r == on_conflict_spec(*stored, bytes_equal, my_inc, held, *own, slot_lost_used),
{
    match stored {
        None => Conflict::Gone,
        Some(h) => if bytes_equal {
            Conflict::Adopt
        } else if h.inc != my_inc {
            Conflict::Gone
        } else if held < h.tok && (held != 0 || cfg!(feature = "mut_zero_held_below_is_fenced")) {
            Conflict::Fenced
        } else if held < h.tok {
            Conflict::HaltConflict
        } else if held == 0 && h.tok == 0 && cfg!(feature = "mut_zero_held_conflict_halts") {
            Conflict::HaltConflict
        } else if h.published == own.published && (manifest_eq(&h.manifest, &own.manifest) || cfg!(feature = "mut_rebase_when_manifest_moved")) {
            Conflict::Rebase
        } else if slot_lost_used {
            if cfg!(feature = "mut_second_slot_lost_merges") { Conflict::SlotLost } else { Conflict::HaltSecondSlotLost }
        } else if cfg!(feature = "mut_slot_lost_abandons") {
            Conflict::Gone
        } else {
            Conflict::SlotLost
        },
    }
}

pub fn slot_lost_after_exec(used: bool, c: Conflict) -> (r: bool)
    ensures
        r == slot_lost_after(used, c),
{
    used || matches!(c, Conflict::SlotLost)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decoded {
    pub head: Option<Head>,
}

/// The decoder's decision over the decoded scalars and the encoded length.
pub fn decode(w: &Wire, len: usize, crc_ok: bool) -> (r: Option<Head>)
    ensures
        r == decode_spec(*w, len as int, crc_ok),
{
    let len_ok = len == WIRE_LEN || (cfg!(feature = "mut_head_trailing_bytes_accepted") && len > WIRE_LEN);
    if !len_ok || !crc_ok || w.fmt != FMT || w.life_tag > 2 || w.indexed_tag > 1 || w.man_tag > 1 || ((w.life_tag == 2) != (w.tok == TOK_MAX)) {
        None
    } else {
        Some(Head {
            fmt: w.fmt,
            vol: w.vol,
            inc: w.inc,
            ver: w.ver,
            tok: w.tok,
            life: if w.life_tag == 0 { Life::Creating } else if w.life_tag == 1 { Life::Live } else { Life::Purging },
            def: w.def,
            published: w.published,
            cut_hw: w.cut_hw,
            indexed: w.indexed_tag == 1,
            manifest: if w.man_tag == 0 { Manifest::Inline(w.man) } else { Manifest::Spill(w.man) },
        })
    }
}

pub fn encode(h: &Head) -> (w: Wire)
    ensures
        w == encode_spec(*h),
{
    Wire {
        fmt: h.fmt,
        vol: h.vol,
        inc: h.inc,
        ver: h.ver,
        tok: h.tok,
        life_tag: match h.life {
            Life::Creating => 0u8,
            Life::Live => 1u8,
            Life::Purging => 2u8,
        },
        def: h.def,
        published: h.published,
        cut_hw: h.cut_hw,
        indexed_tag: if h.indexed { 1u8 } else { 0u8 },
        man_tag: match h.manifest {
            Manifest::Inline(_) => 0u8,
            Manifest::Spill(_) => 1u8,
        },
        man: match h.manifest {
            Manifest::Inline(x) => x,
            Manifest::Spill(x) => x,
        },
    }
}

pub fn reread(stored: &Option<Head>, inc: u128) -> (r: Reread)
    ensures
        r == reread_spec(*stored, inc),
{
    match stored {
        None => Reread::NotFound,
        Some(h) => if h.inc == inc { Reread::Proceed } else { Reread::LineageLost },
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Theorems
// ---------------------------------------------------------------------------------------------------------------------------------

/// The head a step made, if it did.
pub open spec fn made(w: Writer, pred: Head, ev: HeadEvent) -> Head {
    step_spec(w, pred, ev)->Ok_0.head
}

/// Counters: every admitted write keeps the incarnation, raises `ver` by exactly 1, and never lowers `tok`, `published` or `cut_hw`
/// (merge by max). A commit raises `published` by exactly 1.
pub proof fn thm_head_counters_monotone(w: Writer, pred: Head, ev: HeadEvent)
    requires
        step_spec(w, pred, ev) is Ok,
    ensures
        made(w, pred, ev).inc == pred.inc,
        made(w, pred, ev).vol == pred.vol,
        made(w, pred, ev).ver == pred.ver + 1,
        made(w, pred, ev).tok >= pred.tok,
        made(w, pred, ev).published >= pred.published,
        made(w, pred, ev).cut_hw >= pred.cut_hw,
        ev is Commit ==> made(w, pred, ev).published == pred.published + 1,
{
}

/// The incarnation never changes under a write.
pub proof fn thm_head_inc_is_fixed(w: Writer, pred: Head, ev: HeadEvent)
    requires
        step_spec(w, pred, ev) is Ok,
    ensures
        made(w, pred, ev).inc == pred.inc,
        ev_inc(ev) == pred.inc,
{
}

/// `ver` is a strict counter: the bytes, and so the ETag, of an incarnation are unique to a version.
pub proof fn thm_ver_is_bumped(w: Writer, pred: Head, ev: HeadEvent)
    requires
        step_spec(w, pred, ev) is Ok,
    ensures
        made(w, pred, ev).ver == pred.ver + 1,
        made(w, pred, ev).ver > pred.ver,
{
}

/// A step keeps head validity (`Purging` exactly when the token is `MAX`, current format).
pub proof fn thm_step_preserves_validity(w: Writer, pred: Head, ev: HeadEvent)
    requires
        head_valid(pred),
        step_spec(w, pred, ev) is Ok,
    ensures
        head_valid(made(w, pred, ev)),
{
}

/// CE-B: each writer changes only the fields it owns; every other field is copied from `pred`.
pub proof fn thm_step_keeps_unowned_fields(w: Writer, pred: Head, ev: HeadEvent)
    requires
        step_spec(w, pred, ev) is Ok,
    ensures
        made(w, pred, ev).fmt == pred.fmt,
        made(w, pred, ev).vol == pred.vol,
        !(ev is Commit) ==> made(w, pred, ev).published == pred.published && made(w, pred, ev).manifest == pred.manifest && made(w, pred, ev).cut_hw == pred.cut_hw,
        !(ev is Resize) ==> made(w, pred, ev).def == pred.def,
        !(ev is Promote) ==> made(w, pred, ev).indexed == pred.indexed,
        !(ev is Claim || ev is Live) ==> made(w, pred, ev).life == pred.life,
        ev is Commit ==> made(w, pred, ev).def == pred.def && made(w, pred, ev).indexed == pred.indexed,
        ev is Seize ==> made(w, pred, ev).def == pred.def && made(w, pred, ev).indexed == pred.indexed,
        ev is Resize ==> made(w, pred, ev).indexed == pred.indexed,
{
}

/// F2: an admitted write is conditioned on the version this writer last wrote or adopted, which is `pred`'s; and its result is that version + 1.
pub proof fn thm_a_commit_conditions_on_the_writers_own_version(w: Writer, pred: Head, ev: HeadEvent)
    requires
        step_spec(w, pred, ev) is Ok,
    ensures
        step_spec(w, pred, ev)->Ok_0.cond == w.own_ver,
        pred.ver == w.own_ver,
        made(w, pred, ev).ver == step_spec(w, pred, ev)->Ok_0.cond + 1,
{
}

/// Purging is terminal: no write is admitted over a `Purging` head, so no write leaves it.
pub proof fn thm_purging_is_terminal(w: Writer, pred: Head, ev: HeadEvent)
    requires
        pred.life == Life::Purging,
    ensures
        step_spec(w, pred, ev) is Err,
{
}

/// Life moves `Creating -> Live` (a `Live` event) and `Creating|Live -> Purging` (a claim) only.
pub proof fn thm_life_moves_forward_only(w: Writer, pred: Head, ev: HeadEvent)
    requires
        step_spec(w, pred, ev) is Ok,
    ensures
        made(w, pred, ev).life != pred.life ==> (ev is Live && pred.life == Life::Creating && made(w, pred, ev).life == Life::Live)
            || (ev is Claim && made(w, pred, ev).life == Life::Purging),
{
}

/// Fence: a holder write whose held token is below the stored one is refused (a newer holder owns the volume) and writes nothing.
pub proof fn thm_a_superseded_holder_is_refused(w: Writer, pred: Head, ev: HeadEvent)
    requires
        holder_write(ev),
        ev_inc(ev) == pred.inc,
        pred.ver == w.own_ver,
        pred.life == Life::Live,
        pred.ver < u64::MAX,
        ev_held(ev) < pred.tok,
        ev_held(ev) != TOK_MAX || ev is Claim,
    ensures
        step_spec(w, pred, ev) == Result::<Checked, Refusal>::Err(Refusal::Fenced),
{
}

/// MAY_NAME is strict: a commit that names a key names it at the slot after the last commit, in its own volume and incarnation, under the held
/// token.
pub proof fn thm_may_name_is_strict(pred: Head, held: u128, k: PackKey)
    requires
        may_name_spec(pred, held, k),
    ensures
        k.vol == pred.vol,
        k.inc == pred.inc,
        k.tok == held,
        k.seq == pred.published + 1,
{
}

/// M1: every key an admitted commit names is pending against the head it was conditioned on (so no GC pass that read that head or a later one
/// deletes it before the commit lands), and it is at the new slot.
pub proof fn thm_a_commit_names_only_pending_keys(w: Writer, pred: Head, ev: HeadEvent, i: int)
    requires
        ev is Commit,
        step_spec(w, pred, ev) is Ok,
        0 <= i < ev->Commit_keys@.len(),
    ensures
        pending_spec(pred, ev->Commit_keys@[i]),
        ev->Commit_keys@[i].seq == made(w, pred, ev).published,
        ev->Commit_keys@[i].tok == made(w, pred, ev).tok,
{
    let keys = ev->Commit_keys@;
    assert(may_name_spec(pred, ev->Commit_held, keys[i]));
}

/// A key at a slot the head has passed (`seq <= published`) is never nameable: not by this head and, `published` only rising, by no later one.
pub proof fn thm_a_passed_slot_is_never_named(pred: Head, held: u128, k: PackKey)
    requires
        k.seq <= pred.published,
    ensures
        !may_name_spec(pred, held, k),
{
}

/// D15, pending fails closed: a key of the head's incarnation under a HIGHER token (a seize not yet read) is pending at any seq.
pub proof fn thm_a_higher_token_key_is_pending(h: Head, k: PackKey)
    requires
        k.vol == h.vol,
        k.inc == h.inc,
        k.tok > h.tok,
    ensures
        pending_spec(h, k),
{
}

/// A key under a lower token is never pending: its holder was superseded.
pub proof fn thm_a_lower_token_key_is_never_pending(h: Head, k: PackKey)
    requires
        k.tok < h.tok,
    ensures
        !pending_spec(h, k),
{
}

/// A key of another incarnation is never pending.
pub proof fn thm_a_foreign_incarnation_key_is_never_pending(h: Head, k: PackKey)
    requires
        k.inc != h.inc,
    ensures
        !pending_spec(h, k),
{
}

/// A late PUT: after any admitted write, a key of the same incarnation under a token below the new head's is not pending, and a key at a slot
/// below `published` under the head's own token is not pending: the fenced holder's keys are garbage on arrival.
pub proof fn thm_a_late_key_of_a_superseded_holder_is_not_pending(w: Writer, pred: Head, ev: HeadEvent, k: PackKey)
    requires
        step_spec(w, pred, ev) is Ok,
        k.tok < made(w, pred, ev).tok || (k.tok == made(w, pred, ev).tok && k.seq < made(w, pred, ev).published),
    ensures
        !pending_spec(made(w, pred, ev), k),
{
}

/// Chain: along any sequence of heads each of which is an admitted write from the one before, `tok`, `published`, `cut_hw` and `ver` only rise
/// and `inc` and `vol` stay.
pub open spec fn is_step(a: Head, b: Head) -> bool {
    exists|w: Writer, ev: HeadEvent| step_spec(w, a, ev) is Ok && made(w, a, ev) == b
}

pub open spec fn mono(a: Head, b: Head) -> bool {
    b.inc == a.inc && b.vol == a.vol && b.ver >= a.ver && b.tok >= a.tok && b.published >= a.published && b.cut_hw >= a.cut_hw
}

pub proof fn thm_counters_never_fall_along_any_chain(heads: Seq<Head>)
    requires
        heads.len() >= 1,
        forall|i: int| 0 <= i < heads.len() - 1 ==> #[trigger] is_step(heads[i], heads[i + 1]),
    ensures
        mono(heads[0], heads[heads.len() - 1]),
    decreases heads.len(),
{
    if heads.len() > 1 {
        let rest = heads.drop_first();
        assert forall|i: int| 0 <= i < rest.len() - 1 implies #[trigger] is_step(rest[i], rest[i + 1]) by {
            assert(rest[i] == heads[i + 1]);
            assert(rest[i + 1] == heads[i + 2]);
        }
        let z: int = 0;
        assert(is_step(heads[z], heads[z + 1]));
        assert(heads[z + 1] == heads[1]);
        let (w, ev) = choose|w: Writer, ev: HeadEvent| step_spec(w, heads[0], ev) is Ok && made(w, heads[0], ev) == heads[1];
        thm_head_counters_monotone(w, heads[0], ev);
        thm_counters_never_fall_along_any_chain(rest);
        assert(rest[rest.len() - 1] == heads[heads.len() - 1]);
        assert(rest[0] == heads[1]);
    }
}

/// Fence over every chain: once the stored token is above a writer's held token, it stays above it at every later head, so the writer's
/// holder writes are refused for good (until it seizes with a higher one).
pub proof fn thm_a_superseded_holder_is_refused_forever(heads: Seq<Head>, held: u128)
    requires
        heads.len() >= 1,
        forall|i: int| 0 <= i < heads.len() - 1 ==> #[trigger] is_step(heads[i], heads[i + 1]),
        held < heads[0].tok,
    ensures
        held < heads[heads.len() - 1].tok,
{
    thm_counters_never_fall_along_any_chain(heads);
}

/// CE-G: a purge destroys only its expected incarnation, and only the head it holds the version of; a head that still has index entries or
/// snapshots to clean is not deleted until the claim (`Purging`) is in.
pub proof fn thm_a_purge_destroys_only_its_expected_incarnation(w: Writer, pred: Head, expected: u128)
    requires
        delete_spec(w, pred, expected) is Ok,
    ensures
        pred.inc == expected,
        pred.ver == w.own_ver,
        pred.life == Life::Purging || (pred.cut_hw == 0 && !pred.indexed),
{
}

/// D19: the create mints the nonce itself. The head's inc is the create's own draw, whatever incarnation the command carried.
pub proof fn thm_create_mints_the_inc(vol: u128, draw: u128, a: u128, b: u128, tok: u128, life: Life, def: u128, man: Manifest)
    ensures
        create_spec(vol, draw, a, tok, life, def, man) == create_spec(vol, draw, b, tok, life, def, man),
        create_spec(vol, draw, a, tok, life, def, man) is Ok ==> create_spec(vol, draw, a, tok, life, def, man)->Ok_0.inc == draw,
{
}

/// A created head is empty and valid.
pub proof fn thm_create_makes_an_empty_valid_head(vol: u128, draw: u128, caller_inc: u128, tok: u128, life: Life, def: u128, man: Manifest)
    requires
        create_spec(vol, draw, caller_inc, tok, life, def, man) is Ok,
    ensures
        ({
            let h = create_spec(vol, draw, caller_inc, tok, life, def, man)->Ok_0;
            &&& head_valid(h)
            &&& h.ver == 1
            &&& h.published == 0
            &&& h.cut_hw == 0
            &&& !h.indexed
            &&& h.life != Life::Purging
        }),
{
}

/// The head is written after its content: an admitted commit that names a spill has the `m/` object stored.
pub proof fn thm_head_names_only_stored_content(w: Writer, pred: Head, ev: HeadEvent)
    requires
        ev is Commit,
        step_spec(w, pred, ev) is Ok,
    ensures
        made(w, pred, ev).manifest is Spill ==> ev->Commit_content_stored,
{
}

/// Codec: every valid head encodes to scalars that decode, at the exact length with a matching CRC, to itself.
pub proof fn thm_head_codec_roundtrip(h: Head)
    requires
        head_valid(h),
    ensures
        decode_spec(encode_spec(h), WIRE_LEN as int, true) == Some(h),
{
}

/// Codec: a head is decoded only if it is valid, of the exact length and with a matching CRC (trailing bytes are refused).
pub proof fn thm_decode_admits_only_valid_heads(w: Wire, len: int, crc_ok: bool)
    requires
        decode_spec(w, len, crc_ok) is Some,
    ensures
        head_valid(decode_spec(w, len, crc_ok)->Some_0),
        len == WIRE_LEN as int,
        crc_ok,
{
}

/// F1: one `SlotLost` per attach. Once an attach has lost its slot, no later conflict of that attach answers `SlotLost` or `Rebase`-by-merge: a
/// second foreign commit halts loudly.
pub proof fn thm_one_slot_lost_per_attach(stored: Option<Head>, bytes_equal: bool, my_inc: u128, held: u128, own: OwnView)
    ensures
        on_conflict_spec(stored, bytes_equal, my_inc, held, own, true) != Conflict::SlotLost,
        on_conflict_spec(stored, bytes_equal, my_inc, held, own, false) == Conflict::SlotLost ==> slot_lost_after(false, Conflict::SlotLost),
        slot_lost_after(true, on_conflict_spec(stored, bytes_equal, my_inc, held, own, true)),
{
}

/// A rebase happens only when the stored head's `published` and manifest are the writer's own: the only things that moved are `def`, `indexed`
/// or `cut_hw`.
pub proof fn thm_rebase_only_if_the_commit_chain_is_unmoved(stored: Option<Head>, bytes_equal: bool, my_inc: u128, held: u128, own: OwnView, used: bool)
    requires
        on_conflict_spec(stored, bytes_equal, my_inc, held, own, used) == Conflict::Rebase,
    ensures
        stored is Some,
        stored->Some_0.published == own.published,
        stored->Some_0.manifest == own.manifest,
        stored->Some_0.inc == my_inc,
        held >= stored->Some_0.tok,
{
}

/// D24: a holder with token 0 below a stored token is today's `Conflict`: it halts (it is neither fenced nor abandoned).
pub proof fn thm_a_zero_held_below_the_stored_token_halts(h: Head, my_inc: u128, own: OwnView, used: bool)
    requires
        h.inc == my_inc,
        h.tok > 0,
    ensures
        on_conflict_spec(Some(h), false, my_inc, 0, own, used) == Conflict::HaltConflict,
{
}

/// A slot lost halts and rebuilds (it is neither abandoned nor merged): equal tokens (0 included), a moved `published` or manifest.
pub proof fn lemma_a_lost_slot_halts(h: Head, my_inc: u128, held: u128, own: OwnView)
    requires
        h.inc == my_inc,
        held == h.tok,
        h.published != own.published,
    ensures
        on_conflict_spec(Some(h), false, my_inc, held, own, false) == Conflict::SlotLost,
        on_conflict_spec(Some(h), false, my_inc, held, own, true) == Conflict::HaltSecondSlotLost,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Liveness: every refusal has its cure
// ---------------------------------------------------------------------------------------------------------------------------------

/// A writer that holds the head's version, on a live head with room, with a token at least the stored one (and not `MAX`), naming keys at the
/// next slot under it, with a stored spill if it names one, is admitted.
pub proof fn lemma_a_correct_commit_is_admitted(w: Writer, pred: Head, ev: HeadEvent)
    requires
        ev is Commit,
        ev_inc(ev) == pred.inc,
        pred.ver == w.own_ver,
        pred.ver < u64::MAX,
        pred.published < u64::MAX,
        pred.life == Life::Live,
        ev_held(ev) >= pred.tok,
        ev_held(ev) != TOK_MAX,
        ev->Commit_manifest is Spill ==> ev->Commit_content_stored,
        all_may_name_spec(pred, ev_held(ev), ev->Commit_keys@),
    ensures
        step_spec(w, pred, ev) is Ok,
{
}

/// Stale / NotStored / OutsideSlot cure: a stale writer adopts the stored head (it holds that version) and its next commit, with its keys at the
/// stored head's next slot (re-staged), is admitted.
pub proof fn lemma_a_stale_writer_adopts_and_commits(stored: Head, ev: HeadEvent)
    requires
        ev is Commit,
        ev_inc(ev) == stored.inc,
        stored.ver < u64::MAX,
        stored.published < u64::MAX,
        stored.life == Life::Live,
        ev_held(ev) >= stored.tok,
        ev_held(ev) != TOK_MAX,
        ev->Commit_manifest is Spill ==> ev->Commit_content_stored,
        all_may_name_spec(stored, ev_held(ev), ev->Commit_keys@),
    ensures
        step_spec(Writer { own_ver: stored.ver }, stored, ev) is Ok,
{
}

/// F1 liveness, held 0 included: after a slot lost the writer adopts the stored head and re-stages at its next slot, and the next commit lands
/// (under FA-no-interleave: no third writer commits in between). The 0/0 caller is no exception.
pub proof fn lemma_a_lost_slot_commits(stored: Head, keys: Vec<PackKey>, man: Manifest)
    requires
        stored.life == Life::Live,
        stored.tok == 0,
        stored.ver < u64::MAX,
        stored.published < u64::MAX,
        all_may_name_spec(stored, 0, keys@),
        !(man is Spill),
        on_conflict_spec(Some(stored), false, stored.inc, 0, OwnView { published: 0, manifest: man }, false) == Conflict::SlotLost
            || on_conflict_spec(Some(stored), false, stored.inc, 0, OwnView { published: 0, manifest: man }, false) == Conflict::Rebase,
    ensures
        step_spec(
            Writer { own_ver: stored.ver },
            stored,
            HeadEvent::Commit { inc: stored.inc, held: 0, manifest: man, content_stored: true, cut_hw: 0, keys },
        ) is Ok,
{
}

/// Fenced cure: a seize above the stored token makes its writer the holder: its commit is admitted.
pub proof fn lemma_a_seize_cures_fenced(w: Writer, pred: Head, tok: u128, w2: Writer, keys: Vec<PackKey>, man: Manifest)
    requires
        pred.inc == pred.inc,
        pred.ver == w.own_ver,
        pred.ver < u64::MAX - 1,
        pred.published < u64::MAX,
        pred.life == Life::Live,
        tok > pred.tok,
        tok != TOK_MAX,
        w2.own_ver == pred.ver + 1,
        !(man is Spill),
        all_may_name_spec(Head { ver: (pred.ver + 1) as u64, tok, ..pred }, tok, keys@),
    ensures
        step_spec(w, pred, HeadEvent::Seize { inc: pred.inc, tok }) is Ok,
        step_spec(
            w2,
            made(w, pred, HeadEvent::Seize { inc: pred.inc, tok }),
            HeadEvent::Commit { inc: pred.inc, held: tok, manifest: man, content_stored: true, cut_hw: 0, keys },
        ) is Ok,
{
}

/// A same-generation re-fork on the same node (a higher lease revision) is a higher token: its seize is admitted and the old holder's commit is
/// refused `Fenced`.
pub proof fn lemma_a_same_generation_refork_is_fenced(
    w: Writer,
    pred: Head,
    generation: u64,
    l1: u64,
    l2: u64,
    w2: Writer,
    keys: Vec<PackKey>,
    man: Manifest,
)
    requires
        l1 < l2,
        pred.ver == w.own_ver,
        pred.ver < u64::MAX - 1,
        pred.life == Life::Live,
        pred.tok as int == fence_token_spec(generation, l1),
        fence_token_spec(generation, l2) != TOK_MAX as int,
        w2.own_ver == pred.ver + 1,
    ensures
        step_spec(w, pred, HeadEvent::Seize { inc: pred.inc, tok: fence_token_spec(generation, l2) as u128 }) is Ok,
        step_spec(
            w2,
            made(w, pred, HeadEvent::Seize { inc: pred.inc, tok: fence_token_spec(generation, l2) as u128 }),
            HeadEvent::Commit { inc: pred.inc, held: pred.tok, manifest: man, content_stored: true, cut_hw: 0, keys },
        ) == Result::<Checked, Refusal>::Err(Refusal::Fenced),
{
    fence_kernel::lemma_token_order(generation, l1, generation, l2);
    fence_kernel::lemma_token_injective(generation, l1, generation, l2);
}

/// NotStored cure: once the `m/` object is stored, the same commit is admitted.
pub proof fn lemma_a_stored_spill_cures_not_stored(w: Writer, pred: Head, ev: HeadEvent, ev2: HeadEvent)
    requires
        ev is Commit,
        ev2 is Commit,
        ev->Commit_manifest is Spill,
        !ev->Commit_content_stored,
        ev2 == (HeadEvent::Commit {
            inc: ev->Commit_inc,
            held: ev->Commit_held,
            manifest: ev->Commit_manifest,
            content_stored: true,
            cut_hw: ev->Commit_cut_hw,
            keys: ev->Commit_keys,
        }),
        step_spec(w, pred, ev) == Result::<Checked, Refusal>::Err(Refusal::NotStored),
        ev_inc(ev) == pred.inc,
        pred.ver == w.own_ver,
        pred.ver < u64::MAX,
        pred.published < u64::MAX,
        pred.life == Life::Live,
        ev_held(ev) >= pred.tok,
        ev_held(ev) != TOK_MAX,
        all_may_name_spec(pred, ev_held(ev), ev->Commit_keys@),
    ensures
        step_spec(w, pred, ev2) is Ok,
{
}

/// WrongIncarnation, for EVERY event kind: an event naming another incarnation than the head's is refused and writes nothing; the re-read
/// answers `LineageLost` (definite: the incarnation the caller named is gone) or, over no head, `NotFound`; and the event aimed at the head's
/// incarnation is not refused as `WrongIncarnation`.
pub proof fn lemma_a_reread_cures_wrong_incarnation(w: Writer, pred: Head, ev: HeadEvent)
    requires
        ev_inc(ev) != pred.inc,
    ensures
        step_spec(w, pred, ev) == Result::<Checked, Refusal>::Err(Refusal::WrongIncarnation),
        reread_spec(Some(pred), ev_inc(ev)) == Reread::LineageLost,
        reread_spec(Some(pred), pred.inc) == Reread::Proceed,
        reread_spec(None, ev_inc(ev)) == Reread::NotFound,
        step_spec(w, pred, with_inc(ev, pred.inc)) != Result::<Checked, Refusal>::Err(Refusal::WrongIncarnation),
{
}

/// Purge: a claim (admitted for a held token at least the stored one) makes the head `Purging`, and the delete at the version the claim wrote is
/// then admitted: the head can always be removed.
pub proof fn lemma_a_claim_then_delete_removes_the_head(w: Writer, pred: Head, held: u128, w2: Writer)
    requires
        pred.ver == w.own_ver,
        pred.ver < u64::MAX,
        pred.life != Life::Purging,
        held >= pred.tok,
        w2.own_ver == pred.ver + 1,
    ensures
        step_spec(w, pred, HeadEvent::Claim { inc: pred.inc, held }) is Ok,
        delete_spec(w2, made(w, pred, HeadEvent::Claim { inc: pred.inc, held }), pred.inc) is Ok,
{
}

} // verus!
