//! What a small file GlideFS wrote for itself says, before it decides anything: the WAL header, `.meta`, `.token`, `.rotation`, `.attach`, `.pool`,
//! `.boot`, `.node-holder` and the device maps. Called by `glidefs`'s `block/local_record.rs`, which reads and seals them, and by the router.
//!
//! Absent and damaged are two different answers, and a damaged file is never read as absent or as an older format.
//!
//! * [`replaced_verdict`]: a file written whole beside its name, synced and renamed over it (every one but the two below) is read only when it
//!   has its length and checks. A crash leaves the old file or the new one, so nothing else is a state the writer can leave.
//! * [`slot_verdict`]: a record written in place (the WAL header, the rotation boundary, a `.boot` slot) may also be left unwritten by a crash:
//!   short of its end, or all zeros where the length reached the disk and the bytes did not. Assumption E-sector-atomic: a record inside one
//!   512-byte sector is otherwise written whole or not at all.
//! * [`damaged_open`]: a directory with a damaged file holds nothing the store lacks when the head has no writer mark, and is dropped. With a
//!   mark it may hold acknowledged writes: it is a lost cache, which only a rollback gives up.
//!
//! Completeness (what our own code wrote, cut where a crash can cut it, is accepted): [`lemma_a_slot_a_crash_left_is_never_damaged`] and the
//! `ensures` of [`replaced_verdict`].
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red, and the glidefs test named beside it fail): `mut_damaged_record_accepted`
//! (a record that does not check is read: `local_bits::a_flipped_token_over_an_undrained_volume_is_a_lost_cache_not_fenced`),
//! `mut_damaged_slot_unwritten` (a damaged record is taken for one never written: `local_bits::a_flipped_boot_record_is_refused`),
//! `mut_damaged_dir_dropped_under_mark` (a directory is dropped although the head holds a mark:
//! `local_bits::a_flipped_token_over_an_undrained_volume_is_a_lost_cache_not_fenced`).
//!
//! `mut_mark_has_no_room` (an open leaves no room for the failed-sync mark:
//! `local_sync::tests::the_failed_sync_mark_is_written_over_bytes_the_open_made`).
//!
//! `mut_old_record_is_unwritten` (a previous release's record is taken for one a crash left):
//! `local_bits::an_older_releases_files_are_damaged`.

use vstd::prelude::*;

verus! {

/// What an in-place record is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Slot {
    /// Never written, or a crash left it unwritten.
    Unwritten,
    /// The writer's record.
    Value,
    /// Neither: something else changed it.
    Damaged,
}

pub open spec fn slot_spec(present: u64, len: u64, all_zero: bool, checks: bool) -> Slot {
    if present < len {
        Slot::Unwritten
    } else if checks {
        Slot::Value
    } else if all_zero {
        Slot::Unwritten
    } else {
        Slot::Damaged
    }
}

/// `present`: the bytes of the record the file holds, of its `len`; `all_zero`: every one of them is zero; `checks`: they are a sealed record.
pub fn slot_verdict(present: u64, len: u64, all_zero: bool, checks: bool) -> (r: Slot)
    ensures
        r == slot_spec(present, len, all_zero, checks),
        r == Slot::Value ==> present >= len && checks,
        present >= len && !checks && !all_zero ==> r == Slot::Damaged,
{
    if present < len {
        Slot::Unwritten
    } else if checks {
        Slot::Value
    } else if all_zero || cfg!(feature = "mut_damaged_slot_unwritten") {
        Slot::Unwritten
    } else {
        Slot::Damaged
    }
}

/// Liveness partner (completeness): what an in-place write leaves at any crash point, a prefix of the record, zeros, or the record, is never
/// damaged.
pub proof fn lemma_a_slot_a_crash_left_is_never_damaged(present: u64, len: u64, all_zero: bool, checks: bool)
    requires
        present < len || all_zero || checks,
    ensures
        slot_spec(present, len, all_zero, checks) != Slot::Damaged,
{
}

/// The zeros an open appends to a record of in-place slots, `len` bytes long, so that the file holds two slots of `slot` bytes: the `.boot`
/// record, whose second slot takes the failed-sync mark. They go at `2 * slot - r`, after what the file holds, and read as unwritten. The row's
/// text: after an open records itself the file holds both slots, so the mark is written over bytes the file already has and never has to grow
/// it (a full disk refuses a file that grows, and is also when syncs fail).
/// Liveness partner (completeness): a record that holds both slots is left as it is.
pub fn mark_room(len: u64, slot: u64) -> (r: u64)
    requires
        slot <= u64::MAX / 2,
    ensures
        len >= 2 * slot ==> r == 0,
        len < 2 * slot ==> r <= slot && 2 * slot - r == (if len > slot { len } else { slot }),
{
    if len >= 2 * slot || cfg!(feature = "mut_mark_has_no_room") {
        0
    } else if len > slot {
        2 * slot - len
    } else {
        slot
    }
}

/// Whether a replaced file is read. `len_ok`: it has the length its record has; `checks`: its checksum matches. The row's text: a replaced file
/// is read exactly when it has its length and checks, so the writer's own file always is (completeness) and no other is.
pub fn replaced_verdict(len_ok: bool, checks: bool) -> (r: bool)
    ensures
        r == (len_ok && checks),
{
    len_ok && (checks || cfg!(feature = "mut_damaged_record_accepted"))
}

/// Whether a file is a previous release's record, `old_len` bytes of it and no checksum: damaged, never one a crash left unwritten.
pub fn older_release(file_len: u64, old_len: u64, all_zero: bool) -> (r: bool)
    ensures
        r == (file_len == old_len && !all_zero),
{
    file_len == old_len && !all_zero && !cfg!(feature = "mut_old_record_is_unwritten")
}

/// What an open does with a directory that holds a damaged file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Damaged {
    /// The store holds every write: the files are removed and the volume is read from the store.
    Discard,
    /// The directory may hold the only copy of acknowledged writes: a lost cache (`cache_lost`), nothing touched.
    Lost,
}

pub open spec fn damaged_open_spec(mark: u128, passive: bool) -> Damaged {
    if mark == 0 && !passive { Damaged::Discard } else { Damaged::Lost }
}

/// `mark`: the head's writer mark; `passive`: a handoff successor, whose predecessor still holds the files. The row's text: a damaged directory
/// is removed only when the head holds no writer mark and no predecessor holds it.
/// Liveness partner: with no mark and no predecessor it is removed, and a rollback clears the mark (`cache_loss`), so no refusal lasts.
pub fn damaged_open(mark: u128, passive: bool) -> (r: Damaged)
    ensures
        r == damaged_open_spec(mark, passive),
{
    if (mark == 0 || cfg!(feature = "mut_damaged_dir_dropped_under_mark")) && !passive {
        Damaged::Discard
    } else {
        Damaged::Lost
    }
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    /// Red under `mut_mark_has_no_room`: the open fills the file up to its second slot, from wherever it ends.
    #[test]
    fn an_open_leaves_room_for_the_mark() {
        assert_eq!((mark_room(0, 40), mark_room(40, 40), mark_room(57, 40)), (40, 40, 23));
        assert_eq!((mark_room(80, 40), mark_room(81, 40)), (0, 0));
    }

    /// Red under `mut_damaged_record_accepted`: a replaced file is read only when it has its length and checks.
    #[test]
    fn a_replaced_file_that_does_not_check_is_not_read() {
        assert!(replaced_verdict(true, true));
        assert!(!replaced_verdict(true, false) && !replaced_verdict(false, true));
    }

    /// Red under `mut_damaged_slot_unwritten`: a whole record that does not check and is not zeros is damaged, not unwritten.
    #[test]
    fn a_damaged_slot_is_not_an_unwritten_one() {
        assert_eq!(slot_verdict(12, 12, false, false), Slot::Damaged);
        assert_eq!((slot_verdict(11, 12, false, false), slot_verdict(12, 12, true, false)), (Slot::Unwritten, Slot::Unwritten));
        assert_eq!(slot_verdict(12, 12, false, true), Slot::Value);
    }

    /// Red under `mut_old_record_is_unwritten`: the previous release's 8-byte rotation boundary is not a torn record.
    #[test]
    fn an_older_releases_record_is_not_an_unwritten_one() {
        assert!(older_release(8, 8, false));
        assert!(!older_release(8, 8, true) && !older_release(7, 8, false) && !older_release(12, 8, false));
    }

    /// Red under `mut_damaged_dir_dropped_under_mark`: a directory is dropped only with no writer mark and no predecessor.
    #[test]
    fn a_damaged_directory_under_a_writer_mark_is_kept() {
        assert_eq!(damaged_open(7, false), Damaged::Lost);
        assert_eq!(damaged_open(0, true), Damaged::Lost);
        assert_eq!(damaged_open(0, false), Damaged::Discard);
    }
}
