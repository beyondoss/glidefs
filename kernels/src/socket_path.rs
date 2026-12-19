//! What a Unix-socket server does with the file at its path before it binds, as a pure function proven with Verus, called by `block::server::Server::start`
//! (`prepare_socket_path`). A bind fails on any existing file, so the server used to remove whatever was there: an operator's regular file, or the
//! socket a live peer is serving on, which is then unreachable while that peer runs on.
//!
//! * [`path_verdict`]: nothing there binds; a socket nobody answers on (a crashed server's) is removed and bound; a socket a peer answers on, or any
//!   other file, is refused and left alone.
//! * [`thm_a_path_is_removed_only_when_it_is_a_stale_socket`]: `RemoveAndBind` only for a socket no peer answers on.
//! * [`lemma_a_stale_socket_or_a_free_path_binds`]: the refusal lasts only while a live peer or an operator's file does.
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_socket_removes_anything` must go red): today's `server.rs:363-366` removes any file at the path.

use vstd::prelude::*;

verus! {

/// What the server read at its path (`symlink_metadata`, then a connect for a socket).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seen {
    Nothing,
    /// A socket file no peer answers on.
    StaleSocket,
    /// A socket file a peer answers on.
    LiveSocket,
    /// A regular file, directory or symlink.
    OtherFile,
}

/// What to do with the file at the path. `RemoveAndBind` carries the go-ahead to unlink it ([`RemoveStale`]): the verdict IS the licence, so no
/// removal exists unless [`path_verdict`] read a stale socket (not `Clone` or `Copy`: one verdict licenses one unlink).
#[derive(Debug, PartialEq, Eq)]
pub enum PathAct {
    Bind,
    RemoveAndBind(RemoveStale),
    Refuse,
}

/// The go-ahead to unlink a stale socket: built only inside this file, as the payload of `PathAct::RemoveAndBind` (no `Clone`, no `Copy`, no
/// constructor outside it).
#[derive(Debug, PartialEq, Eq)]
pub struct RemoveStale {
    seal: (),
}

#[cfg(not(feature = "mut_socket_removes_anything"))]
pub closed spec fn path_spec(s: Seen) -> PathAct {
    match s {
        Seen::Nothing => PathAct::Bind,
        Seen::StaleSocket => PathAct::RemoveAndBind(RemoveStale { seal: () }),
        Seen::LiveSocket => PathAct::Refuse,
        Seen::OtherFile => PathAct::Refuse,
    }
}

/// Today: whatever exists is removed.
#[cfg(feature = "mut_socket_removes_anything")]
pub closed spec fn path_spec(s: Seen) -> PathAct {
    match s {
        Seen::Nothing => PathAct::Bind,
        _ => PathAct::RemoveAndBind(RemoveStale { seal: () }),
    }
}

pub fn path_verdict(s: Seen) -> (r: PathAct)
    ensures
        r == path_spec(s),
{
    match s {
        Seen::Nothing => PathAct::Bind,
        Seen::StaleSocket => PathAct::RemoveAndBind(RemoveStale { seal: () }),
        Seen::LiveSocket => if cfg!(feature = "mut_socket_removes_anything") { PathAct::RemoveAndBind(RemoveStale { seal: () }) } else { PathAct::Refuse },
        Seen::OtherFile => if cfg!(feature = "mut_socket_removes_anything") { PathAct::RemoveAndBind(RemoveStale { seal: () }) } else { PathAct::Refuse },
    }
}

/// A file is removed only when it is a socket nobody answers on.
pub proof fn thm_a_path_is_removed_only_when_it_is_a_stale_socket(s: Seen)
    requires
        path_spec(s) is RemoveAndBind,
    ensures
        s == Seen::StaleSocket,
{
}

/// Liveness: a free path and a crashed server's socket both end in a bind.
pub proof fn lemma_a_stale_socket_or_a_free_path_binds()
    ensures
        path_spec(Seen::Nothing) == PathAct::Bind,
        path_spec(Seen::StaleSocket) is RemoveAndBind,
{
}

} // verus!
