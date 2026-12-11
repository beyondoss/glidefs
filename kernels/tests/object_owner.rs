use glidefs_kernels::object_owner::{child_rollback, marker_fate, ChildRead, MarkerDelete, MarkerFate, Rollback};

#[test]
fn oo1_a_rollback_deletes_only_the_bytes_the_fork_sent() {
    assert_eq!(child_rollback(ChildRead::Sent), Rollback::Delete, "the fork's own manifest goes (no GC root is left)");
    assert_eq!(child_rollback(ChildRead::Other), Rollback::Keep, "another writer's volume at the name is never deleted");
    assert_eq!(child_rollback(ChildRead::Absent), Rollback::Keep, "nothing to delete: the rollback is idempotent");
}

#[test]
fn oo2_a_child_that_cannot_be_read_is_reported_not_forgiven() {
    assert_eq!(child_rollback(ChildRead::Failed), Rollback::Report);
}

#[test]
fn oo3_a_marker_leaves_the_list_only_when_the_store_confirmed_it_gone() {
    assert_eq!(marker_fate(MarkerDelete::Gone), MarkerFate::Released);
    assert_eq!(marker_fate(MarkerDelete::Failed), MarkerFate::Owed, "a failed delete is owed again, not forgotten");
}
