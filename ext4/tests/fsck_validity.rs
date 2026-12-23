//! Filesystem-validity harness gated on the REAL `e2fsck`, not the in-crate
//! reader. The in-crate reader is lenient and hid a real multi-block-group
//! corruption bug for a long time; `e2fsck` (kernel-grade structural check)
//! catches it. Every writer change should be validated here.
//!
//! These tests shell out to `e2fsck`; they skip (pass with a notice) when it is
//! not installed so they do not break environments without e2fsprogs.
//!
//! Run with: `cargo test -p ext4 --test fsck_validity -- --include-ignored`

use std::io::Write;
use std::path::PathBuf;
use std::process::Command;

use ext4::tar_convert::{ConvertOptions, convert_tar_to_ext4};
use ext4::writer::WriterOption;

/// Locate `e2fsck` (often in /sbin, not on a service PATH). Returns None to skip.
fn find_e2fsck() -> Option<PathBuf> {
    for p in ["/sbin/e2fsck", "/usr/sbin/e2fsck", "/usr/bin/e2fsck", "/bin/e2fsck"] {
        if std::path::Path::new(p).exists() {
            return Some(PathBuf::from(p));
        }
    }
    None
}

/// Deterministic, non-trivial file content (so blocks are actually allocated and
/// the layout is reproducible — no RNG).
fn content(seed: u64, len: usize) -> Vec<u8> {
    let mut v = Vec::with_capacity(len);
    let mut s = seed.wrapping_mul(0x9E3779B97F4A7C15).wrapping_add(1);
    while v.len() < len {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        v.extend_from_slice(&s.to_le_bytes());
    }
    v.truncate(len);
    v
}

/// Build an in-memory tar of `(path, size)` files, convert to ext4 via the real
/// production path, write it to a temp file, and run `e2fsck -fn` on it.
/// Returns Ok(()) if e2fsck reports a clean filesystem (exit 0), else Err(report).
fn build_and_fsck(files: &[(&str, usize)], align: Option<(u32, u32)>) -> Result<(), String> {
    let owned: Vec<(String, usize)> = files.iter().map(|(p, s)| ((*p).to_string(), *s)).collect();
    e2fsck_clean(&build_image(&owned, align))
}

/// Build a real ext4 image (production convert path) from `(path, size)` files,
/// each filled with the deterministic `content(index, size)`.
fn build_image(files: &[(String, usize)], align: Option<(u32, u32)>) -> Vec<u8> {
    let mut tar = tar::Builder::new(Vec::new());
    for (i, (path, size)) in files.iter().enumerate() {
        let data = content(i as u64, *size);
        let mut h = tar::Header::new_gnu();
        h.set_size(data.len() as u64);
        h.set_mode(0o644);
        h.set_mtime(0);
        h.set_entry_type(tar::EntryType::Regular);
        h.set_cksum();
        tar.append_data(&mut h, path, &data[..]).unwrap();
    }
    let tar_bytes = tar.into_inner().unwrap();

    let mut writer_options = vec![
        WriterOption::MaximumDiskSize(4 * 1024 * 1024 * 1024),
        WriterOption::Uuid([0x11; 16]),
        // Match the production bless config: an internal 4 MiB journal. The
        // journal (and inode table / dir blocks) are written at close() and can
        // land near a block-group backup-superblock boundary, so exercising it
        // is part of validating the reserved-block handling.
        WriterOption::Journal(1024),
    ];
    if let Some((a, m)) = align {
        writer_options.push(WriterOption::AlignData { align: a, min_size: m });
    }
    let opts = ConvertOptions { convert_backslash: false, writer_options };
    let mut img: Vec<u8> = Vec::new();
    convert_tar_to_ext4(std::io::Cursor::new(tar_bytes), std::io::Cursor::new(&mut img), &opts)
        .unwrap();
    img
}

/// The oracle: run `e2fsck -fn` on the image. Ok == clean (exit 0). Skips
/// (returns Ok) when e2fsck is not installed.
fn e2fsck_clean(img: &[u8]) -> Result<(), String> {
    let Some(e2fsck) = find_e2fsck() else {
        eprintln!("SKIP: e2fsck not installed");
        return Ok(());
    };
    let mut tmp = tempfile::NamedTempFile::new().map_err(|e| format!("tmp: {e}"))?;
    tmp.write_all(img).map_err(|e| format!("write: {e}"))?;
    tmp.flush().ok();
    let output = Command::new(&e2fsck)
        .args(["-fn"])
        .arg(tmp.path())
        .output()
        .map_err(|e| format!("spawn e2fsck: {e}"))?;
    if output.status.code() == Some(0) {
        Ok(())
    } else {
        let mut report = format!("e2fsck exit={:?} (nonzero = filesystem errors)\n", output.status.code());
        report.push_str(&String::from_utf8_lossy(&output.stdout));
        // Trim the giant bitmap-difference dumps to keep failures readable.
        Err(report.lines().take(30).collect::<Vec<_>>().join("\n"))
    }
}

/// Read every file back via the reader (which assembles from the on-disk extent
/// tree) and assert byte-exact equality with the known input — catches any
/// logical-ordering bug introduced by fragmentation around reserved blocks.
fn content_matches(img: &[u8], files: &[(String, usize)]) -> Result<(), String> {
    let mut want: std::collections::HashMap<String, (u64, usize)> = std::collections::HashMap::new();
    for (i, (p, s)) in files.iter().enumerate() {
        want.insert(p.trim_start_matches('/').to_string(), (i as u64, *s));
    }
    let mut reader =
        ext4::reader::Reader::new(std::io::Cursor::new(img)).map_err(|e| format!("reader: {e}"))?;
    let entries = reader.walk().map_err(|e| format!("walk: {e}"))?;
    let mut checked = 0;
    for e in entries {
        if (e.mode & 0xF000) != 0x8000 {
            continue;
        }
        let path = e.path.trim_start_matches('/').to_string();
        let Some(&(idx, size)) = want.get(&path) else { continue };
        let inode = reader.read_inode(e.inode_number).map_err(|e| format!("{path}: inode: {e}"))?;
        let got = reader.read_data(&inode).map_err(|e| format!("{path}: read: {e}"))?;
        if got.len() != size {
            return Err(format!("{path}: size {} != {size}", got.len()));
        }
        if got != content(idx, size) {
            return Err(format!("{path}: CONTENT MISMATCH (fragmentation reordered bytes)"));
        }
        checked += 1;
    }
    if checked != files.len() {
        return Err(format!("read back {checked}/{} files", files.len()));
    }
    Ok(())
}

/// Baseline: a single-block-group filesystem (< 128 MiB) must be e2fsck-clean.
/// This proves the harness works and the writer is sound when it doesn't cross
/// a block-group boundary.
#[test]
fn fsck_single_group_clean() {
    let files = &[
        ("etc/hostname", 12),
        ("etc/config.toml", 4096),
        ("usr/bin/tool", 8 * 1024 * 1024),
        ("usr/lib/data.bin", 32 * 1024 * 1024),
        ("var/log/app.log", 1024),
    ];
    if let Err(report) = build_and_fsck(files, None) {
        panic!("single-group image is not e2fsck-clean:\n{report}");
    }
}

/// A filesystem that crosses a block-group boundary (> 128 MiB) must be
/// e2fsck-clean. Regression for the original corruption: the linear allocator
/// used to place file data on the Group 1 backup superblock / group descriptors
/// (block 32768+), producing multiply-claimed blocks. The group-aware allocator
/// now skips those reserved blocks and fragments files around them.
#[test]
fn fsck_multi_group_clean() {
    // ~160 MiB of file data guarantees crossing into block group 1 (32768 blocks
    // == 128 MiB), regardless of group-0 metadata overhead.
    let files = &[
        ("data/a.bin", 40 * 1024 * 1024),
        ("data/b.bin", 40 * 1024 * 1024),
        ("data/c.bin", 40 * 1024 * 1024),
        ("data/d.bin", 40 * 1024 * 1024),
    ];
    if let Err(report) = build_and_fsck(files, None) {
        panic!("multi-group image is not e2fsck-clean:\n{report}");
    }
}

/// Content correctness across fragmentation. e2fsck validates *structure*, not
/// that a file's logical blocks are in the right order. A file that spans a
/// reserved metadata region is split into multiple extents by the allocator; if
/// the logical offsets were assigned wrong, the bytes would come back reordered.
/// Build a multi-group image with KNOWN deterministic content, read every file
/// back through the reader (which assembles by the on-disk extent tree,
/// independent of the writer's allocation state), and assert byte-exact equality.
#[test]
fn content_survives_fragmentation() {
    // Files sized so several cross the block-group boundary (block 32768).
    let specs: &[(&str, usize)] = &[
        ("data/a.bin", 50 * 1024 * 1024),
        ("data/b.bin", 50 * 1024 * 1024),
        ("data/c.bin", 50 * 1024 * 1024),
        ("small/x", 1234),
        ("data/d.bin", 30 * 1024 * 1024),
    ];

    // Build the tar.
    let mut tar = tar::Builder::new(Vec::new());
    let mut expected: std::collections::HashMap<String, Vec<u8>> = std::collections::HashMap::new();
    for (i, (path, size)) in specs.iter().enumerate() {
        let data = content(i as u64, *size);
        let mut h = tar::Header::new_gnu();
        h.set_size(data.len() as u64);
        h.set_mode(0o644);
        h.set_mtime(0);
        h.set_entry_type(tar::EntryType::Regular);
        h.set_cksum();
        tar.append_data(&mut h, path, &data[..]).unwrap();
        expected.insert((*path).to_string(), data);
    }
    let tar_bytes = tar.into_inner().unwrap();

    // Convert to ext4 (multi-group, group-aware allocator).
    let opts = ConvertOptions {
        convert_backslash: false,
        writer_options: vec![
            WriterOption::MaximumDiskSize(2 * 1024 * 1024 * 1024),
            WriterOption::Uuid([0x22; 16]),
        ],
    };
    let mut img: Vec<u8> = Vec::new();
    convert_tar_to_ext4(std::io::Cursor::new(tar_bytes), std::io::Cursor::new(&mut img), &opts).unwrap();

    // Read every file back via the reader and compare to known input.
    let mut reader = ext4::reader::Reader::new(std::io::Cursor::new(&img)).unwrap();
    let entries = reader.walk().unwrap();
    let mut checked = 0;
    for e in entries {
        if (e.mode & 0xF000) != 0x8000 {
            continue;
        }
        let path = e.path.trim_start_matches('/').to_string();
        let Some(want) = expected.get(&path) else { continue };
        let inode = reader.read_inode(e.inode_number).unwrap();
        let got = reader.read_data(&inode).unwrap();
        assert_eq!(got.len(), want.len(), "{path}: size mismatch");
        assert!(got == *want, "{path}: CONTENT MISMATCH (fragmentation reordered bytes)");
        checked += 1;
    }
    assert_eq!(checked, specs.len(), "did not read back all files");
}

/// Once the allocator is group-aware, the aligned multi-group build must ALSO be
/// e2fsck-clean (alignment padding must be marked free, and aligned file starts
/// must skip reserved blocks). Captures both the metadata-collision and the
/// padding-bitmap issues found via e2fsck.
#[test]
fn fsck_multi_group_aligned_clean() {
    let files = &[
        ("data/a.bin", 40 * 1024 * 1024),
        ("data/b.bin", 40 * 1024 * 1024),
        ("data/c.bin", 40 * 1024 * 1024),
        ("data/d.bin", 40 * 1024 * 1024),
    ];
    if let Err(report) = build_and_fsck(files, Some((128 * 1024, 16 * 1024))) {
        panic!("aligned multi-group image is not e2fsck-clean:\n{report}");
    }
}

/// Targeted sweep of the block-group boundary (block 32768 == 128 MiB). With a
/// journal enabled (production config), the journal — and the inode table / dir
/// blocks — are written at close() and can land straddling the Group 1 backup
/// superblock. Sweep data sizes that push those close()-time structures across
/// the boundary; every one must be e2fsck-clean. Regression for reserved-block
/// handling of NON-file-data writes.
#[test]
fn fsck_journal_straddles_group_boundary() {
    if find_e2fsck().is_none() {
        eprintln!("SKIP: e2fsck not installed");
        return;
    }
    // 120..136 MiB in 1 MiB steps: data ends near block 32768, so the trailing
    // journal (1024 blocks = 4 MiB) and inode table cross the boundary.
    for mib in 120..=136 {
        let files = vec![(format!("data/blob_{mib}.bin"), mib * 1024 * 1024)];
        for align in [None, Some((128 * 1024u32, 128 * 1024u32))] {
            let img = build_image(&files, align);
            if let Err(e) = e2fsck_clean(&img) {
                panic!("{mib} MiB align={align:?} NOT e2fsck-clean:\n{e}");
            }
            if let Err(e) = content_matches(&img, &files) {
                panic!("{mib} MiB align={align:?} content error: {e}");
            }
        }
    }
}

/// Many files whose data ends near block 32768 make the flex_bg inode table
/// large enough to straddle the Group 1 backup superblock. The inode table is
/// contiguous and pointed at by per-group descriptors, so it must also dodge
/// reserved blocks. Regression for inode-table/bitmap reserved-block handling.
#[test]
fn fsck_inode_table_straddles_boundary() {
    if find_e2fsck().is_none() {
        eprintln!("SKIP: e2fsck not installed");
        return;
    }
    // N one-block files put data just below block 32768 while the inode table
    // (N/16 blocks) crosses it. Sweep a few counts so one reliably straddles.
    for n in [30_500usize, 31_000, 31_500] {
        let files: Vec<(String, usize)> =
            (0..n).map(|i| (format!("d{}/f{i}.bin", i % 256), 4096)).collect();
        for align in [None, Some((128 * 1024u32, 128 * 1024u32))] {
            let img = build_image(&files, align);
            if let Err(e) = e2fsck_clean(&img) {
                panic!("inode-table straddle n={n} align={align:?} NOT e2fsck-clean:\n{e}");
            }
        }
    }
}

/// Property fuzzer: random multi-group filesets must be e2fsck-clean AND read
/// back byte-exact — both unaligned and aligned. Seeds are deterministic so any
/// failure reproduces verbatim (the panic prints the seed and fileset). This is
/// the generalized gate: it sweeps the size/position space where the original
/// data-on-backup-superblock and alignment-bitmap bugs lived. Crank coverage
/// with `EXT4_FUZZ_SEEDS=64 cargo test -p ext4 --test fsck_validity fuzz`.
#[test]
fn fuzz_multigroup_validity_and_content() {
    if find_e2fsck().is_none() {
        eprintln!("SKIP: e2fsck not installed");
        return;
    }
    let seeds: u64 = std::env::var("EXT4_FUZZ_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8);

    for seed in 0..seeds {
        let mut state = seed.wrapping_mul(0x9E3779B97F4A7C15) | 1;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        // Random fileset with a deliberate mix: small files (below the align
        // threshold), medium, and large (which straddle group boundaries).
        let nfiles = 4 + (next() % 10) as usize;
        let mut files: Vec<(String, usize)> = Vec::new();
        let mut total: u64 = 0;
        for k in 0..nfiles {
            let size = match next() % 10 {
                0..=3 => 1 + (next() % (64 * 1024)) as usize,
                4..=6 => 4096 + (next() % (8 * 1024 * 1024)) as usize,
                _ => 8 * 1024 * 1024 + (next() % (40 * 1024 * 1024)) as usize,
            };
            files.push((format!("d/s{seed}_f{k}.bin"), size));
            total += size as u64;
        }
        // Guarantee at least one block-group boundary (128 MiB) is crossed so the
        // reserved-block / fragmentation paths are always exercised.
        if total < 160 * 1024 * 1024 {
            let pad = (160 * 1024 * 1024 - total) as usize + 4 * 1024 * 1024;
            files.push((format!("d/s{seed}_big.bin"), pad));
        }

        for align in [None, Some((128 * 1024u32, 16 * 1024u32))] {
            let img = build_image(&files, align);
            if let Err(e) = e2fsck_clean(&img) {
                panic!("seed={seed} align={align:?} NOT e2fsck-clean:\n{e}\nfiles={files:?}");
            }
            if let Err(e) = content_matches(&img, &files) {
                panic!("seed={seed} align={align:?} content error: {e}\nfiles={files:?}");
            }
        }
    }
}

/// Privileged kernel-mount content check: loop-mount the image with the REAL
/// Linux ext4 driver and verify every file's bytes against the known input —
/// the strongest oracle, independent of both the writer and the in-crate reader.
/// Opt-in (needs root / passwordless sudo + loop devices), so it skips by
/// default and runs in a privileged/nightly job:
///   EXT4_MOUNT_TEST=1 cargo test -p ext4 --test fsck_validity kernel_mount
#[test]
fn kernel_mount_content() {
    if std::env::var("EXT4_MOUNT_TEST").is_err() {
        eprintln!("SKIP: set EXT4_MOUNT_TEST=1 to run the privileged kernel-mount check");
        return;
    }
    let sudo_ok = Command::new("sudo")
        .args(["-n", "true"])
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if !sudo_ok {
        eprintln!("SKIP: passwordless sudo not available for mount");
        return;
    }

    // Multi-group fileset (~180 MiB) with known deterministic content.
    let files: Vec<(String, usize)> = vec![
        ("data/a.bin".into(), 50 * 1024 * 1024),
        ("data/b.bin".into(), 50 * 1024 * 1024),
        ("small/x".into(), 4096),
        ("data/c.bin".into(), 50 * 1024 * 1024),
        ("data/d.bin".into(), 30 * 1024 * 1024),
    ];

    for align in [None, Some((128 * 1024u32, 128 * 1024u32))] {
        let img = build_image(&files, align);
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        tmp.write_all(&img).unwrap();
        tmp.flush().unwrap();
        let mnt = tempfile::tempdir().unwrap();

        let mounted = Command::new("sudo")
            .args(["-n", "mount", "-o", "ro,loop"])
            .arg(tmp.path())
            .arg(mnt.path())
            .status()
            .expect("spawn mount");
        assert!(mounted.success(), "kernel mount failed (align={align:?})");

        // Read every file through the kernel and compare to known input. Collect
        // the result first so we always unmount, even on mismatch.
        let mut err: Option<String> = None;
        for (i, (path, size)) in files.iter().enumerate() {
            match std::fs::read(mnt.path().join(path)) {
                Ok(got) if got.len() == *size && got == content(i as u64, *size) => {}
                Ok(got) => {
                    err = Some(format!("{path}: kernel read mismatch (len {} vs {size})", got.len()));
                    break;
                }
                Err(e) => {
                    err = Some(format!("{path}: kernel read failed: {e}"));
                    break;
                }
            }
        }

        let _ = Command::new("sudo").args(["-n", "umount"]).arg(mnt.path()).status();
        if let Some(e) = err {
            panic!("kernel-mount content check failed (align={align:?}): {e}");
        }
    }
}

/// One tar entry: a file of `content(seed, size)`, a directory, a symlink or a hardlink.
#[derive(Clone, Copy)]
enum Put<'a> {
    File(&'a str, u64, usize),
    Dir(&'a str),
    Symlink(&'a str, &'a str),
    Hardlink(&'a str, &'a str),
}

fn tar_of(puts: &[Put<'_>]) -> Vec<u8> {
    let mut tar = tar::Builder::new(Vec::new());
    for put in puts {
        let mut h = tar::Header::new_gnu();
        h.set_mode(0o644);
        h.set_size(0);
        match *put {
            Put::File(path, seed, size) => {
                h.set_size(size as u64);
                tar.append_data(&mut h, path, content(seed, size).as_slice()).unwrap();
            }
            Put::Dir(path) => {
                h.set_entry_type(tar::EntryType::Directory);
                h.set_mode(0o755);
                tar.append_data(&mut h, path, &[][..]).unwrap();
            }
            Put::Symlink(path, to) => {
                h.set_entry_type(tar::EntryType::Symlink);
                tar.append_link(&mut h, path, to).unwrap();
            }
            Put::Hardlink(path, to) => {
                h.set_entry_type(tar::EntryType::Link);
                tar.append_link(&mut h, path, to).unwrap();
            }
        }
    }
    tar.into_inner().unwrap()
}

/// A layer may hold one path more than once: the later entry replaces the earlier one, whatever each of them is, as extracting the tar
/// does. The image holds exactly what is left, and e2fsck finds every block and inode of the replaced one given back.
#[test]
fn a_later_entry_of_a_layer_replaces_the_earlier_one() {
    use Put::{Dir, File, Hardlink, Symlink};
    let long = "t/".repeat(100);
    let cases: &[(&str, &[Put<'_>], &[(&str, u64, usize)])] = &[
        ("grows", &[File("d1/a/b/c/deep.dat", 1, 5000), File("d1/a/b/c/deep.dat", 2, 65536)], &[("d1/a/b/c/deep.dat", 2, 65536)]),
        ("shrinks", &[File("f", 1, 65536), File("g", 3, 9000), File("f", 2, 5000)], &[("f", 2, 5000), ("g", 3, 9000)]),
        ("to empty and back", &[File("f", 1, 9000), File("f", 2, 0), File("f", 3, 9000)], &[("f", 3, 9000)]),
        ("a hardlink keeps the old content", &[File("f", 1, 9000), Hardlink("l", "f"), File("f", 2, 5000)], &[("f", 2, 5000), ("l", 1, 9000)]),
        ("a hardlink over a file", &[File("f", 1, 9000), File("g", 2, 9000), Hardlink("g", "f")], &[("f", 1, 9000), ("g", 1, 9000)]),
        ("a long symlink", &[Symlink("f", &long), File("f", 1, 9000)], &[("f", 1, 9000)]),
        ("a file by a directory", &[File("f", 1, 9000), Dir("f"), File("f/x", 2, 5000)], &[("f/x", 2, 5000)]),
        ("a directory by a file", &[Dir("d"), Dir("d/e"), File("d/e/x", 1, 9000), File("d", 2, 5000)], &[("d", 2, 5000)]),
    ];
    for (what, puts, want) in cases {
        for align in [None, Some((4096, 4096)), Some((131072, 4096))] {
            let mut options = ConvertOptions::default();
            if let Some((align, min)) = align {
                options.writer_options.push(WriterOption::AlignData { align, min_size: min });
            }
            let image = |single: bool| {
                let tar = std::io::Cursor::new(tar_of(puts));
                let out = std::io::Cursor::new(Vec::new());
                if single {
                    ext4::tar_convert::convert_layer_to_ext4(tar, out, &options)
                } else {
                    ext4::tar_convert::convert_oci_layers_to_ext4(&mut [tar], out, &options)
                }
                .unwrap_or_else(|e| panic!("{what}, single={single}: {e}"))
                .into_inner()
            };
            for single in [true, false] {
                let img = image(single);
                e2fsck_clean(&img).unwrap_or_else(|e| panic!("{what}, single={single}, {align:?}: {e}"));
                let mut reader = ext4::reader::Reader::new(std::io::Cursor::new(&img)).unwrap();
                let mut got: Vec<(String, Vec<u8>)> = Vec::new();
                for e in reader.walk().unwrap() {
                    if e.mode & 0xF000 == 0x8000 {
                        let inode = reader.read_inode(e.inode_number).unwrap();
                        got.push((e.path.trim_start_matches('/').to_string(), reader.read_data(&inode).unwrap()));
                    }
                }
                got.sort();
                let want: Vec<(String, Vec<u8>)> = want.iter().map(|(p, seed, size)| ((*p).to_string(), content(*seed, *size))).collect();
                assert!(got == want, "{what}, single={single}, {align:?}: the image holds {:?}", got.iter().map(|(p, d)| (p, d.len())).collect::<Vec<_>>());
            }
        }
    }
}
