//! The correspondence table is checked: every anchor is still on its production line, and `models/CORRESPONDENCE.md` is what the table
//! renders. `UPDATE_CORRESPONDENCE=1` rewrites the doc.
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::never_loop,
    clippy::unwrap_used
)]
use glidefs_models::correspondence;

#[test]
fn every_step_names_a_production_line_and_the_doc_is_current() {
    let rendered = correspondence::render().unwrap_or_else(|e| panic!("{e}"));
    let path = correspondence::root().join("models/CORRESPONDENCE.md");
    if std::env::var_os("UPDATE_CORRESPONDENCE").is_some() {
        std::fs::write(&path, &rendered).expect("write the doc");
        return;
    }
    let on_disk = std::fs::read_to_string(&path).unwrap_or_default();
    if on_disk != rendered {
        println!("=====RENDERED=====\n{rendered}=====END=====");
    }
    assert_eq!(
        on_disk, rendered,
        "models/CORRESPONDENCE.md is stale: UPDATE_CORRESPONDENCE=1 cargo test -p glidefs-models --test correspondence"
    );
}
