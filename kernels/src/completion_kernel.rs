//! What a device I/O reports to the guest, as pure functions proven with Verus. Every completion path calls it: the zero-copy worker's
//! chunk CQEs (`ublk-core` `zc.rs::finalize`), the USER_COPY transfer (`ublk/device.rs`), the NBD read reply (`block/server.rs`) and a ZC
//! worker's exit (`zc.rs::run_zc_worker`). A completion reports exactly what happened: never success on a short or failed I/O.
//!
//! * [`on_chunk`] / [`finish`]: an I/O is `requested` bytes moved by chunks. Each chunk's result is folded in; the first failure (a negative
//!   result, or a short one) is kept and later chunks cannot clear it; [`finish`] is the length only when every chunk moved all its bytes and
//!   they add up to `requested`, else the first error (`NEG_EIO` for a short chunk or a gap in the chunks).
//! * [`copy_result`]: one transfer (USER_COPY `pread`/`pwrite`): the same verdict for a single chunk.
//! * [`read_reply`]: an NBD read reply carries a payload only when the read succeeded in full (the spec: no payload on an error reply).
//! * [`exit_result`]: a ZC worker that stops for any cause but a requested shutdown reports its queues as failed.
//! * [`session_stop`]: after a kernel disconnect, an NBD session is left to finish its drain; it is aborted only once it has outlived its budget.
//!
//! Theorems (the rows' whole text, no bound on the chunks):
//! * [`thm_a_completion_is_success_only_when_every_chunk_moved_every_byte`]
//! * [`thm_a_full_io_completes_with_its_length`] (liveness partner: the refusal is never spurious)
//! * [`thm_a_read_reply_carries_a_payload_only_on_a_full_success`], [`thm_a_full_read_replies_with_its_payload`]
//! * [`thm_a_worker_reports_success_only_for_a_requested_shutdown`], [`thm_a_requested_shutdown_reports_success`]
//! * [`thm_a_session_is_aborted_only_after_its_drain_budget`], [`thm_a_session_that_outlives_its_budget_is_aborted`]
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red): `mut_dv1_today` (a short chunk counts as moved in full),
//! `mut_dv3_today` (a short transfer returns the requested length), `mut_dv7_today` (an error reply carries the payload),
//! `mut_dv6_today` (every worker exit reports success), `mut_dv13_today` (a session is aborted as soon as the disconnect returns).

use vstd::prelude::*;

verus! {

pub const EIO: i32 = 5;
pub const NEG_EIO: i32 = -5;

/// One I/O's fold: the bytes the chunks that finished in full moved, and the first failure (0 = none; else a negative errno).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Io {
    pub requested: u32,
    pub done: u64,
    pub err: i32,
}

pub open spec fn start_spec(requested: u32) -> Io {
    Io { requested, done: 0, err: 0 }
}

pub open spec fn on_chunk_spec(io: Io, len: u32, res: i32) -> Io {
    if io.err != 0 {
        io
    } else if res < 0 {
        Io { err: res, ..io }
    } else if res as int != len as int {
        Io { err: NEG_EIO, ..io }
    } else {
        Io { done: sat_add(io.done, len), ..io }
    }
}

/// `done + len`, saturating at `u64::MAX` (a request is at most `u32::MAX` bytes, so a saturated sum is never the requested length).
pub open spec fn sat_add(done: u64, len: u32) -> u64 {
    if done as int + len as int > u64::MAX as int { u64::MAX } else { (done + len) as u64 }
}

pub open spec fn finish_spec(io: Io) -> i32 {
    if io.err != 0 {
        io.err
    } else if io.done == io.requested as u64 && io.requested <= i32::MAX as u32 {
        io.requested as i32
    } else {
        NEG_EIO
    }
}

pub fn start(requested: u32) -> (io: Io)
    ensures
        io == start_spec(requested),
{
    Io { requested, done: 0, err: 0 }
}

/// Fold one chunk's completion: `len` bytes were asked of it and it returned `res`. A failed chunk keeps its error (the first one wins);
/// a short one is `NEG_EIO`; only a chunk that moved all `len` bytes adds to `done`.
#[cfg(not(feature = "mut_dv1_today"))]
pub fn on_chunk(io: Io, len: u32, res: i32) -> (r: Io)
    ensures
        r == on_chunk_spec(io, len, res),
        // A chunk adds to `done` only when it moved all its bytes.
        (io.err == 0 && r.err == 0) ==> res as int == len as int,
{
    if io.err != 0 {
        io
    } else if res < 0 {
        Io { err: res, ..io }
    } else if res as u32 != len {
        Io { err: NEG_EIO, ..io }
    } else {
        Io { done: if io.done > u64::MAX - len as u64 { u64::MAX } else { io.done + len as u64 }, ..io }
    }
}

/// Mutation (today's `zc.rs:709`): only a negative result is an error; a short chunk counts as moved in full.
#[cfg(feature = "mut_dv1_today")]
pub fn on_chunk(io: Io, len: u32, res: i32) -> (r: Io)
    ensures
        r == on_chunk_spec(io, len, res),
        // A chunk adds to `done` only when it moved all its bytes.
        (io.err == 0 && r.err == 0) ==> res as int == len as int,
{
    if io.err != 0 {
        io
    } else if res < 0 {
        Io { err: res, ..io }
    } else {
        Io { done: if io.done > u64::MAX - len as u64 { u64::MAX } else { io.done + len as u64 }, ..io }
    }
}

pub fn finish(io: Io) -> (r: i32)
    ensures
        r == finish_spec(io),
{
    if io.err != 0 {
        io.err
    } else if io.done == io.requested as u64 && io.requested <= i32::MAX as u32 {
        io.requested as i32
    } else {
        NEG_EIO
    }
}

pub open spec fn copy_result_spec(requested: u32, ret: i64) -> i32 {
    if ret < 0 {
        if ret < i32::MIN as i64 { i32::MIN } else { ret as i32 }
    } else if ret == requested as i64 && requested <= i32::MAX as u32 {
        requested as i32
    } else {
        NEG_EIO
    }
}

/// A single transfer (`pread`/`pwrite` on the ublk char device) of `requested` bytes returned `ret`: the length if it moved them all, the
/// negative errno it failed with, `-EIO` if it moved fewer (or more).
#[cfg(not(feature = "mut_dv3_today"))]
pub fn copy_result(requested: u32, ret: i64) -> (r: i32)
    ensures
        r == copy_result_spec(requested, ret),
        r >= 0 ==> ret == requested as i64,
{
    if ret < 0 {
        if ret < i32::MIN as i64 { i32::MIN } else { ret as i32 }
    } else if ret == requested as i64 && requested <= i32::MAX as u32 {
        requested as i32
    } else {
        NEG_EIO
    }
}

/// Mutation (today's `device.rs:2283`): only a negative return is checked; the I/O completes with the requested length.
#[cfg(feature = "mut_dv3_today")]
pub fn copy_result(requested: u32, ret: i64) -> (r: i32)
    ensures
        r == copy_result_spec(requested, ret),
        r >= 0 ==> ret == requested as i64,
{
    if ret < 0 {
        if ret < i32::MIN as i64 { i32::MIN } else { ret as i32 }
    } else if requested <= i32::MAX as u32 {
        requested as i32
    } else {
        NEG_EIO
    }
}

// ---- the chunk fold, over every list of chunks ----

/// A chunk's `(length asked, result)`.
pub open spec fn run(requested: u32, evs: Seq<(u32, i32)>) -> Io
    decreases evs.len(),
{
    if evs.len() == 0 {
        start_spec(requested)
    } else {
        let last = evs[evs.len() - 1];
        on_chunk_spec(run(requested, evs.drop_last()), last.0, last.1)
    }
}

pub open spec fn all_full(evs: Seq<(u32, i32)>) -> bool
    decreases evs.len(),
{
    if evs.len() == 0 {
        true
    } else {
        let last = evs[evs.len() - 1];
        all_full(evs.drop_last()) && last.1 as int == last.0 as int
    }
}

pub open spec fn sum_len(evs: Seq<(u32, i32)>) -> int
    decreases evs.len(),
{
    if evs.len() == 0 {
        0
    } else {
        sum_len(evs.drop_last()) + evs[evs.len() - 1].0 as int
    }
}

/// The invariant of the fold: no error iff every chunk so far moved all its bytes, and then `done` is their total.
proof fn lemma_run(requested: u32, evs: Seq<(u32, i32)>)
    ensures
        (run(requested, evs).err == 0) <==> all_full(evs),
        run(requested, evs).err == 0 ==> run(requested, evs).done as int == (if sum_len(evs) > u64::MAX as int { u64::MAX as int } else { sum_len(evs) }),
        run(requested, evs).err == 0 || run(requested, evs).err < 0,
        run(requested, evs).requested == requested,
    decreases evs.len(),
{
    if evs.len() > 0 {
        lemma_run(requested, evs.drop_last());
    }
}

/// The row's whole text: a completion reports success (a non-negative result) only when every chunk moved all the bytes it was asked for and
/// the chunks add up to the bytes requested; then the result is the requested length.
pub proof fn thm_a_completion_is_success_only_when_every_chunk_moved_every_byte(requested: u32, evs: Seq<(u32, i32)>)
    ensures
        finish_spec(run(requested, evs)) >= 0 ==> {
            &&& all_full(evs)
            &&& sum_len(evs) == requested as int
            &&& finish_spec(run(requested, evs)) == requested as int
        },
{
    lemma_run(requested, evs);
}

/// Liveness partner: an I/O whose chunks all moved every byte and cover the request completes with its length (the refusal of a short or
/// failed I/O is never spurious).
pub proof fn thm_a_full_io_completes_with_its_length(requested: u32, evs: Seq<(u32, i32)>)
    requires
        all_full(evs),
        sum_len(evs) == requested as int,
        requested <= i32::MAX as u32,
    ensures
        finish_spec(run(requested, evs)) == requested as int,
{
    lemma_run(requested, evs);
}

/// A transfer reports success only when it moved every requested byte; and one that did completes with the length.
pub proof fn thm_a_transfer_reports_success_only_when_it_moved_every_byte(requested: u32, ret: i64)
    ensures
        copy_result_spec(requested, ret) >= 0 ==> ret == requested as i64 && copy_result_spec(requested, ret) == requested as int,
        (requested <= i32::MAX as u32 && ret == requested as i64) ==> copy_result_spec(requested, ret) == requested as int,
{
}

// ---- the NBD read reply ----

/// An NBD simple reply: the error (0 = success) and the payload length that follows the header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reply {
    pub error: u32,
    pub payload: u32,
}

pub open spec fn read_reply_spec(error: u32, requested: u32, got: u32) -> Reply {
    if error != 0 {
        Reply { error, payload: 0 }
    } else if got == requested {
        Reply { error: 0, payload: requested }
    } else {
        Reply { error: EIO as u32, payload: 0 }
    }
}

/// The reply to an NBD read of `requested` bytes whose handler failed with `error` (0 = succeeded) or returned `got` bytes: an error reply
/// carries no payload (the Linux client does not read one, so a payload would be taken for the next reply header); a read that returned
/// fewer or more bytes than asked is `EIO`.
#[cfg(not(any(feature = "mut_dv7_today")))]
pub fn read_reply(error: u32, requested: u32, got: u32) -> (r: Reply)
    ensures
        r == read_reply_spec(error, requested, got),
        r.payload != 0 ==> error == 0 && got == requested,
{
    if error != 0 {
        Reply { error, payload: 0 }
    } else if got == requested {
        Reply { error: 0, payload: requested }
    } else {
        Reply { error: EIO as u32, payload: 0 }
    }
}

/// Mutation (today's `server.rs:983`): an error reply carries `requested` bytes of zeros.
#[cfg(feature = "mut_dv7_today")]
pub fn read_reply(error: u32, requested: u32, got: u32) -> (r: Reply)
    ensures
        r == read_reply_spec(error, requested, got),
        r.payload != 0 ==> error == 0 && got == requested,
{
    if error != 0 {
        Reply { error, payload: requested }
    } else if got == requested {
        Reply { error: 0, payload: requested }
    } else {
        Reply { error: EIO as u32, payload: 0 }
    }
}

/// The row's whole text: an NBD read reply carries a payload only when the read succeeded and returned exactly the bytes asked for.
pub proof fn thm_a_read_reply_carries_a_payload_only_on_a_full_success(error: u32, requested: u32, got: u32)
    ensures
        read_reply_spec(error, requested, got).payload != 0 ==> error == 0 && got == requested && read_reply_spec(error, requested, got).error == 0,
        read_reply_spec(error, requested, got).error != 0 ==> read_reply_spec(error, requested, got).payload == 0,
{
}

/// Liveness partner: a successful read of the full length is replied to with success and its payload.
pub proof fn thm_a_full_read_replies_with_its_payload(requested: u32)
    ensures
        read_reply_spec(0, requested, requested) == (Reply { error: 0, payload: requested }),
{
}

// ---- a ZC worker's exit ----

/// Why a ZC worker stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    /// `shutdown()` was requested.
    Shutdown,
    /// The submission queue could not take an entry, or `io_uring_enter` failed.
    RingError,
    /// A target callback or the worker panicked.
    Panicked,
}

pub open spec fn exit_result_spec(cause: Exit) -> i32 {
    match cause {
        Exit::Shutdown => 0,
        Exit::RingError => NEG_EIO,
        Exit::Panicked => NEG_EIO,
    }
}

/// The result the worker hands to every queue's `done` on its way out: success only for a requested shutdown.
#[cfg(not(feature = "mut_dv6_today"))]
pub fn exit_result(cause: Exit) -> (r: i32)
    ensures
        r == exit_result_spec(cause),
        r == 0 ==> cause == Exit::Shutdown,
{
    match cause {
        Exit::Shutdown => 0,
        Exit::RingError => NEG_EIO,
        Exit::Panicked => NEG_EIO,
    }
}

/// Mutation (today's `zc.rs:604` and `:756`): every exit reports success.
#[cfg(feature = "mut_dv6_today")]
pub fn exit_result(cause: Exit) -> (r: i32)
    ensures
        r == exit_result_spec(cause),
        r == 0 ==> cause == Exit::Shutdown,
{
    0
}

pub proof fn thm_a_worker_reports_success_only_for_a_requested_shutdown(cause: Exit)
    ensures
        exit_result_spec(cause) == 0 ==> cause == Exit::Shutdown,
        exit_result_spec(cause) != 0 ==> exit_result_spec(cause) < 0,
{
}

/// Liveness partner: a requested shutdown is reported as the clean exit it is.
pub proof fn thm_a_requested_shutdown_reports_success()
    ensures
        exit_result_spec(Exit::Shutdown) == 0,
{
}

// ---- the NBD session after a disconnect ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    /// The session has ended (its disconnect drain included): join it.
    Joined,
    /// The session is still draining and has budget left: wait.
    Again,
    /// The session outlived its budget: abort it.
    Abort,
}

pub open spec fn session_stop_spec(finished: bool, waited_ms: u64, budget_ms: u64) -> Stop {
    if finished {
        Stop::Joined
    } else if waited_ms < budget_ms {
        Stop::Again
    } else {
        Stop::Abort
    }
}

/// `finished`: the session task has ended. `budget_ms` is how long the drain a kernel disconnect starts may take; it is 0 when the disconnect did
/// not reach the session (nothing will drain).
#[cfg(not(feature = "mut_dv13_today"))]
pub fn session_stop(finished: bool, waited_ms: u64, budget_ms: u64) -> (r: Stop)
    ensures
        r == session_stop_spec(finished, waited_ms, budget_ms),
        r is Abort ==> !finished && waited_ms >= budget_ms,
{
    if finished {
        Stop::Joined
    } else if waited_ms < budget_ms {
        Stop::Again
    } else {
        Stop::Abort
    }
}

/// Mutation (today's `nbd/mod.rs:438`): the session is aborted as soon as the disconnect returns, whatever it is doing.
#[cfg(feature = "mut_dv13_today")]
pub fn session_stop(finished: bool, waited_ms: u64, budget_ms: u64) -> (r: Stop)
    ensures
        r == session_stop_spec(finished, waited_ms, budget_ms),
        r is Abort ==> !finished && waited_ms >= budget_ms,
{
    if finished { Stop::Joined } else { Stop::Abort }
}

/// A session is aborted only when it has not finished and its drain budget is spent.
pub proof fn thm_a_session_is_aborted_only_after_its_drain_budget(finished: bool, waited_ms: u64, budget_ms: u64)
    ensures
        session_stop_spec(finished, waited_ms, budget_ms) == Stop::Abort ==> !finished && waited_ms >= budget_ms,
{
}

/// Liveness partner: each wait is a positive step under a finite budget, so a session that never finishes is aborted (the ranking is the
/// budget left, `budget_ms - waited_ms`).
pub proof fn thm_a_session_that_outlives_its_budget_is_aborted(waited_ms: u64, budget_ms: u64)
    requires
        waited_ms >= budget_ms,
    ensures
        session_stop_spec(false, waited_ms, budget_ms) == Stop::Abort,
        session_stop_spec(true, waited_ms, budget_ms) == Stop::Joined,
{
}

/// Ranking for `Again`: each wait of `step_ms > 0` lowers the budget left (`budget_ms - waited_ms`), so the loop reaches `Abort` or `Joined`.
pub proof fn lemma_session_again_ranks(waited_ms: u64, budget_ms: u64, step_ms: u64)
    requires
        session_stop_spec(false, waited_ms, budget_ms) == Stop::Again,
        step_ms > 0,
        waited_ms as int + step_ms as int <= u64::MAX as int,
    ensures
        0 <= budget_ms as int - (waited_ms as int + step_ms as int) + step_ms as int,
        budget_ms as int - (waited_ms as int + step_ms as int) < budget_ms as int - waited_ms as int,
        waited_ms as int + step_ms as int >= budget_ms as int
            ==> session_stop_spec(false, (waited_ms + step_ms) as u64, budget_ms) == Stop::Abort,
{
}

} // verus!
