//! `glidefs_kernels::key_map::KeyMap`: the bucketed map `gc_pass` reads its decisions from. Red under `mut_keymap_insert_drops`.

use glidefs_kernels::key_map::KeyMap;

#[test]
fn an_inserted_key_is_found_with_its_value_and_no_other_is() {
    let mut m: KeyMap<u32> = KeyMap::new(4);
    for i in 0..200u32 {
        m.insert(format!("db/exports/pool/p/{i}").into_bytes(), i);
    }
    for i in 0..200u32 {
        let k = format!("db/exports/pool/p/{i}").into_bytes();
        assert!(m.contains(&k), "{i}");
        assert_eq!(m.get(&k), Some(&i));
    }
    assert!(!m.contains(b"db/exports/pool/p/200"));
    assert_eq!(m.get(b"nope"), None);
}

#[test]
fn a_second_insert_of_a_key_replaces_its_value_only() {
    let mut m: KeyMap<u32> = KeyMap::new(1);
    m.insert(b"a".to_vec(), 1);
    m.insert(b"b".to_vec(), 2);
    m.insert(b"a".to_vec(), 3);
    assert_eq!(m.get(b"a"), Some(&3));
    assert_eq!(m.get(b"b"), Some(&2));
}
