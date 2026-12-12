//! F2 (DESIGN-v5.1 s2.1, CE-5) is a type fact, so it is proven by programs that must NOT compile: no caller can forge an `Owned`, a `Fresh` or a
//! `Checked`, and a commit cannot take a read. Each `tests/ui/*.rs` must fail with the error in its `.stderr`.

#[test]
fn a_predecessor_cannot_be_forged_and_a_commit_cannot_take_a_read() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/*.rs");
}
