//! How many times a loop tries before it gives up, and how long it waits between tries: pure over the count of failed tries, proven with
//! Verus, called verbatim by every bounded retry in `glidefs` (the publish's rebase, the attach seize, the purge claim, the drain pass,
//! the zero-copy backfill, the blob hold, the NBD connect, the ublk device-map write, the pack re-upload). Each loop used to carry its own literal (`for _ in 0..3`), so "gives up after
//! N" was a comment; now the bound is one named [`Site`] and the verdict one function.
//!
//! `failed` is the number of tries that have failed so far, counting the one that just did. [`next_try`] says [`Next::Again`] only while
//! `failed < bound(site)` and the failure is one a retry can cure (`retryable`); otherwise [`Next::GiveUp`], and the caller owes a visible
//! error (every site returns `Err` or a metric-carrying `DrainIncomplete`, never `Ok`).
//!
//! * Safety [`lemma_a_site_never_tries_more_than_its_bound`]: a loop that retries only on `Again` makes at most `bound(site)` tries.
//! * Liveness (ranking `bound - failed`) [`lemma_a_failing_loop_gives_up_after_exactly_its_bound`]: a loop whose every try fails and is
//!   retryable gives up after exactly `bound(site)` tries, so none spins: the loop ends under no fairness axiom, only its own count.
//!   [`lemma_a_permanent_failure_gives_up_at_once`] is the other end: a failure no retry cures never costs a second try.
//! * [`backoff_after`]: the wait after a failed drain pass doubles from [`BACKOFF_START_MS`] and never exceeds [`BACKOFF_CAP_MS`];
//!   [`lemma_a_drain_waits_under_eight_and_a_half_minutes`] bounds the whole drain (the router's "about eight minutes").
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red; the glidefs tests in `attempts_sites` and the kernel's
//! `tests/attempts.rs` must fail too): `mut_attempts_off_by_one` (one try too many), `mut_attempts_unbounded` (never gives up),
//! `mut_attempts_retries_permanent` (a failure no retry cures is retried), `mut_backoff_uncapped` (the wait keeps doubling).

use vstd::prelude::*;

verus! {

/// A bounded retry loop in `glidefs`. The bound of each is [`bound`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Site {
    /// `ContentStore::publish_manifest`: rebases onto the writer's own newer version, then `ManifestRaced`.
    ManifestRebase,
    /// `ExportRouter::attach_export`'s seize: a concurrent attach moved the manifest under the CAS; then `HolderUnreadable`.
    AttachSeize,
    /// `ExportRouter::admit_mutation`'s purge claim: the record moved under the claim; then `HolderUnreadable`.
    AdmitClaim,
    /// A drain pass loop (`drain_cache`, `drain_until_clean`): passes that left blocks dirty; then `DrainIncomplete`.
    DrainPass,
    /// `Handler::zc_prepare_write`: a flush eviction raced the backfill; then `EIO`.
    ZcBackfill,
    /// `blob_pool::hold_blob`: a collector's claim stood on the blob; then an error.
    HoldBlob,
    /// `NbdServer::serve_client`'s netlink connect: the kernel still releases the device (EBUSY); then the error.
    NbdConnect,
    /// `ublk::device_map` writer: a write of `ublk_devices.json` that failed (full or unwritable cache dir); then every waiting flush gets the error.
    DeviceMapWrite,
    /// `cli::gc::remove_own_claim`: the collector's delete of its own layer or blob claim failed; then the claim is counted and left (only the
    /// owner's token may remove it, so a later pass cannot).
    ClaimRelease,
    /// `storage_compatibility::run_probes`: the re-read of the scratch key after a rejected write failed in a way a retry can cure; then the probe
    /// refuses with the read's error (`store_probe::reread_verdict`).
    ProbeReread,
    /// `ContentStore::stream_chunk_pack`: the HEAD after the claims listing found the pack gone (a collector deleted it between our upload and
    /// the listing); the writer uploads it again, then gives up with `PackMissing`.
    PackReupload,
    /// `ContentStore::upload_pack`'s single PUT: a create-only PUT answered `AlreadyExists` and the HEAD found the key absent (`pack_put`); then an error.
    PackCreate,
    /// `S3Delete::delete_if_match`: the conditional DELETE answered a 5xx (S3's 503 SlowDown under a hot prefix) or no answer; it is sent again after a
    /// jittered, doubling wait (`backoff_after`), then the caller gets the error. A 412 (a newer writer) or any other status is never sent again.
    ConditionalDelete,
    /// `WriteCache::snapshot_owned`'s snapshot PUT (`cut_plan`): a failed PUT is sent again after a doubling wait; then the cut reports the snapshot not persisted.
    CutSnapshotPut,
    /// `boot_set::resolve_real`: hops along a symlink chain in a layer index (Linux's `MAXSYMLINKS`); a longer chain or a loop resolves to nothing,
    /// so the path adds no boot-set seed (a prefetch hint, never data).
    SymlinkChain,
    /// `ContentStore::stream_chunk_pack`: a collector claimed the pack's key (`gc_liveness::upload_verdict`), so the same bytes go up under a fresh id
    /// (`fresh_pack_id`); after this many ids the upload fails with `PackClaimed` and removes its marker. The call is
    /// `upload_verdict(claim, attempt, bound(PackId))`: [`next_try`] at `failed = attempt + 1` agrees with it (`gc_liveness::lemma_a_pack_id_tries_end_at_the_bound`).
    PackId,
    /// `ObjectMetaStore`'s conditional write of a head: the store answered 429 (Google takes about one write a second of one object name); it is sent
    /// again after a jittered, doubling wait inside the one `HEAD_WRITE_TIMEOUT`, then the caller gets "ambiguous". What a refusal of a repeat means
    /// is `metastore_reply::after_throttle`.
    HeadThrottled,
}

pub open spec fn bound_spec(s: Site) -> u32 {
    match s {
        Site::ManifestRebase => 3,
        Site::AttachSeize => 3,
        Site::AdmitClaim => 5,
        Site::DrainPass => 100,
        Site::ZcBackfill => 16,
        Site::HoldBlob => 5,
        Site::NbdConnect => 10,
        Site::DeviceMapWrite => 8,
        Site::ClaimRelease => 3,
        Site::ProbeReread => 3,
        Site::PackReupload => 3,
        Site::PackCreate => 3,
        Site::ConditionalDelete => 6,
        Site::CutSnapshotPut => 3,
        Site::SymlinkChain => 40,
        Site::PackId => 8,
        Site::HeadThrottled => 6,
    }
}

/// Whether an S3 status is a throttle or a server fault a repeat can cure (500, 502, 503, 504). A 409 (a racing conditional write), a 412 (a newer
/// writer) and the 4xx are answers about the object, not about the store: never repeated as if the store were slow.
pub fn status_is_transient(status: u16) -> (r: bool)
    ensures
        r == (status == 429 || status == 500 || status == 502 || status == 503 || status == 504),
{
    status == 429 || status == 500 || status == 502 || status == 503 || status == 504
}

/// The number of tries a site makes at most (every site makes at least one).
pub fn bound(s: Site) -> (n: u32)
    ensures
        n == bound_spec(s),
        n >= 1,
{
    match s {
        Site::ManifestRebase => 3,
        Site::AttachSeize => 3,
        Site::AdmitClaim => 5,
        Site::DrainPass => 100,
        Site::ZcBackfill => 16,
        Site::HoldBlob => 5,
        Site::NbdConnect => 10,
        Site::DeviceMapWrite => 8,
        Site::ClaimRelease => 3,
        Site::ProbeReread => 3,
        Site::PackReupload => 3,
        Site::PackCreate => 3,
        Site::ConditionalDelete => 6,
        Site::CutSnapshotPut => 3,
        Site::SymlinkChain => 40,
        Site::PackId => 8,
        Site::HeadThrottled => 6,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// Try again.
    Again,
    /// Stop and report: the caller returns its error.
    GiveUp,
}

#[cfg(not(any(feature = "mut_attempts_off_by_one", feature = "mut_attempts_unbounded", feature = "mut_attempts_retries_permanent")))]
pub open spec fn next_spec(s: Site, failed: u32, retryable: bool) -> Next {
    if retryable && failed < bound_spec(s) { Next::Again } else { Next::GiveUp }
}

/// Mutations: one try too many; never gives up; retries a failure no retry cures.
#[cfg(any(feature = "mut_attempts_off_by_one", feature = "mut_attempts_unbounded", feature = "mut_attempts_retries_permanent"))]
pub open spec fn next_spec(s: Site, failed: u32, retryable: bool) -> Next {
    if cfg!(feature = "mut_attempts_unbounded") {
        Next::Again
    } else if cfg!(feature = "mut_attempts_off_by_one") {
        if retryable && failed <= bound_spec(s) { Next::Again } else { Next::GiveUp }
    } else {
        if failed < bound_spec(s) { Next::Again } else { Next::GiveUp }
    }
}

/// The verdict after a failed try (`failed` counts it).
pub fn next_try(s: Site, failed: u32, retryable: bool) -> (r: Next)
    ensures
        r == next_spec(s, failed, retryable),
{
    #[cfg(not(any(feature = "mut_attempts_off_by_one", feature = "mut_attempts_unbounded", feature = "mut_attempts_retries_permanent")))]
    {
        if retryable && failed < bound(s) { Next::Again } else { Next::GiveUp }
    }
    #[cfg(feature = "mut_attempts_unbounded")]
    {
        Next::Again
    }
    #[cfg(feature = "mut_attempts_off_by_one")]
    {
        if retryable && failed <= bound(s) { Next::Again } else { Next::GiveUp }
    }
    #[cfg(feature = "mut_attempts_retries_permanent")]
    {
        if failed < bound(s) { Next::Again } else { Next::GiveUp }
    }
}

/// The tries a loop makes from `failed` failures on, when every try fails with a retryable failure: it makes one, which fails, and goes on
/// only on `Again`. Ranking: `bound - failed`.
pub open spec fn tries_from(s: Site, failed: u32) -> nat
    decreases bound_spec(s) - failed,
    when failed < bound_spec(s)
{
    if next_spec(s, (failed + 1) as u32, true) is Again { 1 + tries_from(s, (failed + 1) as u32) } else { 1 }
}

/// Liveness: a loop whose every try fails and is retryable gives up after exactly `bound(site)` tries.
pub proof fn lemma_a_failing_loop_gives_up_after_exactly_its_bound(s: Site, failed: u32)
    requires
        failed < bound_spec(s),
    ensures
        tries_from(s, failed) == bound_spec(s) - failed,
    decreases bound_spec(s) - failed,
{
    if next_spec(s, (failed + 1) as u32, true) is Again {
        lemma_a_failing_loop_gives_up_after_exactly_its_bound(s, (failed + 1) as u32);
    }
}

/// Safety: no loop retries past its bound: from `failed >= bound` the verdict is `GiveUp` whatever the failure.
pub proof fn lemma_a_site_never_tries_more_than_its_bound(s: Site, failed: u32, retryable: bool)
    requires
        failed >= bound_spec(s),
    ensures
        next_spec(s, failed, retryable) is GiveUp,
{
}

/// A failure no retry cures costs no second try.
pub proof fn lemma_a_permanent_failure_gives_up_at_once(s: Site, failed: u32)
    ensures
        next_spec(s, failed, false) is GiveUp,
{
}

/// Whether `Handler::zc_prepare_write` looks again after its promote was refused. Every refusal is a sibling's doing or a flush's (a sibling's
/// materialization holding the slot, a sibling's claim met on a re-read, an eviction before the pin was seen), and the pin keeps the flusher out
/// after it is seen, so each refusal is the other side making progress. How many siblings a block meets is not bounded by the range (under load
/// a block met a second one after the first's slot was released: `held=1 evicted=1 blocks=1`, then EIO for a write that had lost nothing), so a
/// count of refusals is no bound. The one bound is the write's own deadline, the budget every wait of the prepare spends (`backfill_kernel::
/// ZC_SLOT_WAIT_DEADLINE_MS`): the write looks again while `waited_ms < deadline_ms` and fails loud at it.
#[cfg(not(feature = "mut_zc2_refusal_gives_up_at_once"))]
pub open spec fn zc_refused_spec(waited_ms: u64, deadline_ms: u64) -> Next {
    if waited_ms < deadline_ms { Next::Again } else { Next::GiveUp }
}

/// Mutation: the first refusal ends the write (the count-bound's failure: a write refused by a sibling and then by another gives up with its
/// deadline unspent).
#[cfg(feature = "mut_zc2_refusal_gives_up_at_once")]
pub open spec fn zc_refused_spec(waited_ms: u64, deadline_ms: u64) -> Next {
    Next::GiveUp
}

/// The verdict after the zero-copy prepare was refused (see [`zc_refused_spec`]).
pub fn zc_refused_next(waited_ms: u64, deadline_ms: u64) -> (r: Next)
    ensures
        r == zc_refused_spec(waited_ms, deadline_ms),
        // Liveness: a write refused with its deadline unspent is never given up on.
        waited_ms < deadline_ms ==> r is Again,
        // Termination (ranking: the deadline that remains, `deadline_ms - waited_ms`, falls as the clock advances; FA-clock): at the deadline it ends.
        waited_ms >= deadline_ms ==> r is GiveUp,
{
    #[cfg(not(feature = "mut_zc2_refusal_gives_up_at_once"))]
    {
        if waited_ms < deadline_ms { Next::Again } else { Next::GiveUp }
    }
    #[cfg(feature = "mut_zc2_refusal_gives_up_at_once")]
    { Next::GiveUp }
}

/// The longest pause before a zero-copy write looks again after an eviction refusal (no slot held).
pub const ZC_EVICT_PAUSE_CAP_MS: u64 = 64;

/// The pause before a zero-copy write that was refused with NO promote slot held (a flush eviction; nothing to wait on) looks again: a ramp of
/// 4 ms per refusal so far (`evicted >= 1`, counting this one) up to [`ZC_EVICT_PAUSE_CAP_MS`], never past what remains of the write's one
/// deadline, and 0 only once none remains (the caller's `zc_refused_next` has already given up by then). Before this a refusal with no slot to
/// wait on went straight round again and spun, re-backfilling, until the deadline.
#[cfg(not(feature = "mut_zc7_evict_refusal_spins"))]
pub open spec fn zc_evict_pause_spec(evicted: u32, waited_ms: u64, deadline_ms: u64) -> u64 {
    let e = (evicted as int) * 4;
    let step: int = if e < ZC_EVICT_PAUSE_CAP_MS as int { e } else { ZC_EVICT_PAUSE_CAP_MS as int };
    let left: int = deadline_ms as int - waited_ms as int;
    (if left <= 0 { 0 } else if step < left { step } else { left }) as u64
}

/// Mutation: no pause (the hot loop until the deadline).
#[cfg(feature = "mut_zc7_evict_refusal_spins")]
pub open spec fn zc_evict_pause_spec(evicted: u32, waited_ms: u64, deadline_ms: u64) -> u64 {
    0
}

pub fn zc_evict_pause_ms(evicted: u32, waited_ms: u64, deadline_ms: u64) -> (r: u64)
    requires
        evicted >= 1,
    ensures
        r == zc_evict_pause_spec(evicted, waited_ms, deadline_ms),
        // Liveness (the partner of the refusal's wait): with deadline left the write pauses a positive time, so refusals cost wall clock and fall
        // toward `zc_refused_next`'s GiveUp (ranking: the deadline that remains; FA-clock). Never longer than the cap or the remaining deadline.
        waited_ms < deadline_ms ==> r > 0,
        r <= ZC_EVICT_PAUSE_CAP_MS,
        waited_ms < deadline_ms ==> r <= deadline_ms - waited_ms,
{
    #[cfg(not(feature = "mut_zc7_evict_refusal_spins"))]
    {
        let e = (evicted as u64) * 4;
        let step = if e < ZC_EVICT_PAUSE_CAP_MS { e } else { ZC_EVICT_PAUSE_CAP_MS };
        if waited_ms >= deadline_ms { 0 } else if step < deadline_ms - waited_ms { step } else { deadline_ms - waited_ms }
    }
    #[cfg(feature = "mut_zc7_evict_refusal_spins")]
    { 0 }
}

/// The first wait after a failed drain pass, and what a passing pass resets to.
pub const BACKOFF_START_MS: u64 = 100;
/// The longest wait between two drain passes.
pub const BACKOFF_CAP_MS: u64 = 5000;

#[cfg(not(feature = "mut_backoff_uncapped"))]
pub open spec fn backoff_spec(prev: u64) -> u64 {
    if prev >= BACKOFF_CAP_MS / 2 { BACKOFF_CAP_MS } else { (prev * 2) as u64 }
}

/// Mutation: the wait doubles without a cap.
#[cfg(feature = "mut_backoff_uncapped")]
pub open spec fn backoff_spec(prev: u64) -> u64 {
    if prev >= 0x4000_0000_0000_0000u64 { prev } else { (prev * 2) as u64 }
}

/// The wait after a failed drain pass that waited `prev_ms`: doubled, at most [`BACKOFF_CAP_MS`], never shorter than `prev_ms` below the cap.
pub fn backoff_after(prev_ms: u64) -> (r: u64)
    requires
        prev_ms <= BACKOFF_CAP_MS,
    ensures
        r == backoff_spec(prev_ms),
        r <= BACKOFF_CAP_MS,
        r >= prev_ms,
        prev_ms >= 1 ==> r >= 1,
{
    #[cfg(not(feature = "mut_backoff_uncapped"))]
    {
        if prev_ms >= BACKOFF_CAP_MS / 2 { BACKOFF_CAP_MS } else { prev_ms * 2 }
    }
    #[cfg(feature = "mut_backoff_uncapped")]
    {
        if prev_ms >= 0x4000_0000_0000_0000u64 { prev_ms } else { prev_ms * 2 }
    }
}

/// The drain's whole wait is under the cap times its passes: 100 passes at 5 s is 500 s, under the 510 s the router's comment promises.
pub proof fn lemma_a_drain_waits_under_eight_and_a_half_minutes()
    ensures
        bound_spec(Site::DrainPass) as int * BACKOFF_CAP_MS as int <= 510_000,
{
}

} // verus!
