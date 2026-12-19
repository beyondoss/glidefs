//! WAL ownership, before `flushing_file::wal_open_verdict`. Inputs are
//! nonblocking flock results on the current named inodes. Parent means a
//! kernel-confirmed exclusive lock held by the warming process's parent.
//! Neither the contents of a lockfile nor process liveness convey authority.
//! The shell must keep both descriptors until the decision and retain each
//! selected grant. Kernel locking and procfs observations are OS assumptions.

use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Cold,
    Passive,
    Purge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Slot {
    Acquired,
    Parent,
    Busy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hold {
    Primary,
    Alternate,
    Both,
    Refuse,
}

/// An open descriptor alone does not protect the name across unlink/recreate.
pub fn observe(
    single_link: bool,
    regular: bool,
    same_device: bool,
    same_inode: bool,
    acquired: bool,
    parent: bool,
) -> (slot: Slot)
    ensures
        (slot == Slot::Acquired) == (single_link && regular && same_device && same_inode && acquired),
        (slot == Slot::Parent) == (single_link && regular && same_device && same_inode && !acquired && parent),
        (!single_link || !regular || !same_device || !same_inode) ==> slot == Slot::Busy,
{
    if !single_link || !regular || !same_device || !same_inode {
        Slot::Busy
    } else if acquired {
        Slot::Acquired
    } else if parent {
        Slot::Parent
    } else {
        Slot::Busy
    }
}

/// Check progress and exclusion independently of the implementation's branches.
/// In particular a cold opener with both locks must be admitted, even after
/// reboot with a live but unrelated process named in the primary lockfile.
pub fn claim(mode: Mode, primary: Slot, alternate: Slot) -> (hold: Hold)
    ensures
        (mode == Mode::Cold && primary == Slot::Acquired && alternate == Slot::Acquired)
            ==> hold == Hold::Primary,
        (hold == Hold::Both) == (mode == Mode::Purge && primary == Slot::Acquired && alternate == Slot::Acquired),
        hold == Hold::Primary ==> primary == Slot::Acquired,
        hold == Hold::Alternate ==> alternate == Slot::Acquired,
        (primary == Slot::Busy || alternate == Slot::Busy) ==> hold == Hold::Refuse,
        (hold != Hold::Refuse && (primary == Slot::Parent || alternate == Slot::Parent))
            ==> mode == Mode::Passive,
        (mode == Mode::Passive && primary == Slot::Parent && alternate == Slot::Acquired)
            ==> hold == Hold::Alternate,
        (mode == Mode::Passive && primary == Slot::Acquired && alternate != Slot::Busy)
            ==> hold == Hold::Primary,
{
    match (primary, alternate) {
        (Slot::Acquired, Slot::Acquired) => match mode {
            Mode::Purge => Hold::Both,
            // Negative control: take the old live-PID refusal on two free slots.
            Mode::Cold if cfg!(feature = "mut_wal_live_pid") => Hold::Refuse,
            _ => Hold::Primary,
        },
        // Negative control: a cold opener takes the primary beside a live holder of the alternate.
        (Slot::Acquired, Slot::Busy) if matches!(mode, Mode::Cold) && cfg!(feature = "mut_wal_cold_takes_busy") => Hold::Primary,
        (Slot::Parent, Slot::Acquired) if matches!(mode, Mode::Passive) => Hold::Alternate,
        (Slot::Acquired, Slot::Parent) if matches!(mode, Mode::Passive) => Hold::Primary,
        _ => Hold::Refuse,
    }
}

} // verus!
