//! Whether what arrived on the handoff socket is what was sent, as pure functions proven with Verus. The export list is as long as the node is
//! big (up to `max_exports`, 20,000) and a `SOCK_SEQPACKET` datagram is not: it goes in `Exports` messages after `HELLO_ACK`, which states how
//! many there are. A successor adopts the list only when [`list_step`] answers [`List::Complete`], and no message is read from a datagram the
//! kernel cut ([`datagram_whole`]): a receive into a buffer too small discards the rest and says so only in `msg_flags`.
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red, as must `kernels/tests/handoff_list.rs`): `mut_h_partial_list_adopted`
//! takes whatever arrived first for the whole list; `mut_h_cut_datagram_read` ignores the truncation flags.

use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum List {
    /// Every announced export arrived.
    Complete,
    /// Receive the next chunk.
    More,
    /// More arrived than announced.
    Over,
}

/// `announced`: the count in `HELLO_ACK`; `have`: the exports received so far.
pub fn list_step(announced: u64, have: u64) -> (r: List)
    ensures
        r == List::Complete <==> have == announced,
        r == List::More <==> have < announced,
        r == List::Over <==> have > announced,
{
    if cfg!(feature = "mut_h_partial_list_adopted") {
        return List::Complete;
    }
    if have == announced {
        List::Complete
    } else if have < announced {
        List::More
    } else {
        List::Over
    }
}

/// `data_cut`: `MSG_TRUNC`; `control_cut`: `MSG_CTRUNC` (passed fds were dropped).
pub fn datagram_whole(data_cut: bool, control_cut: bool) -> (r: bool)
    ensures
        r == (!data_cut && !control_cut),
{
    if cfg!(feature = "mut_h_cut_datagram_read") {
        return true;
    }
    !data_cut && !control_cut
}

} // verus!
