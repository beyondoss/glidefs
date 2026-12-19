//! `glidefs_kernels::socket_path::path_verdict` as `Server::start` calls it. Red under `mut_socket_removes_anything`.

use glidefs_kernels::socket_path::{PathAct, Seen, path_verdict};

/// A server removes only the socket a crashed predecessor left; an operator's file and a live peer's socket stay.
#[test]
fn only_a_stale_socket_is_removed() {
    assert_eq!(path_verdict(Seen::Nothing), PathAct::Bind);
    assert!(matches!(path_verdict(Seen::StaleSocket), PathAct::RemoveAndBind(_)));
    assert_eq!(path_verdict(Seen::LiveSocket), PathAct::Refuse);
    assert_eq!(path_verdict(Seen::OtherFile), PathAct::Refuse);
}
