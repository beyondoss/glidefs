//! The disk's rules. Each story runs in its own OS process. A rule is shown both ways: what the disk must keep it keeps on every disk, and what it
//! may lose is lost on some disk and kept on another, or the disk could not find the bug that forgets the sync.
use simos::{Config, Disk, Proc, Rng};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, IoSlice, Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

type Story = fn() -> String;

const STORIES: &[(&str, Story)] = &[
    ("unsynced_data", unsynced_data),
    ("a_sector_keeps_its_order", a_sector_keeps_its_order),
    ("synced_data", synced_data),
    ("name_needs_its_directory", name_needs_its_directory),
    ("rename_over", rename_over),
    ("size_without_data", size_without_data),
    ("a_cut_inside_a_page", a_cut_inside_a_page),
    ("directory_order", directory_order),
    ("failed_sync", failed_sync),
    ("failed_sync_is_told_to_every_open_file", failed_sync_is_told_to_every_open_file),
    ("write_during_sync", write_during_sync),
    ("sync_of_a_mapping", sync_of_a_mapping),
    ("zeroed_ranges", zeroed_ranges),
    ("full", full),
    ("wipe", wipe),
    ("failing_reads", failing_reads),
    ("rot", rot),
    ("rot_spares_the_page_cache", rot_spares_the_page_cache),
    ("names_and_links", names_and_links),
    ("locks", locks),
    ("kill_between_writes", kill_between_writes),
    ("random_operations", random_operations),
    ("production_wal", production_wal),
    ("production_wal_cut", production_wal_cut),
    ("story", story),
];

/// Stories that must end the process, and what it must say.
const FATAL: &[(&str, Story, &str)] = &[
    ("unseen_change", unseen_change, "changed behind the disk's back"),
    ("shared_mapping", shared_mapping, "a shared writable mapping"),
    ("blocking_lock", blocking_lock, "a blocking flock that must wait"),
    ("rename_out", rename_out, "a rename into or out of the disk"),
    ("record_lock", record_lock, "an fcntl lock"),
    ("synchronous_open", synchronous_open, "open with O_SYNC or O_DSYNC"),
    ("unknown_fallocate", unknown_fallocate, "this fallocate mode"),
    ("unknown_ioctl", unknown_ioctl, "an ioctl"),
];

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if let [_, flag, name, seed] = args.as_slice()
        && flag == "--child"
    {
        let all = STORIES.iter().copied().chain(FATAL.iter().map(|&(n, f, _)| (n, f)));
        let f = all.into_iter().find(|(n, _)| n == name).expect("a story").1;
        let schedule = simos::Schedule::Random { one_in: 2 };
        let (out, report) = simos::run(Config { seed: seed.parse().expect("seed"), schedule, trace: None, limit: Duration::from_secs(24 * 3600) }, f);
        println!("{out} {report:?}");
        std::process::exit(0);
    }
    let run = |name: &str, seed: u64| {
        Command::new(&args[0]).args(["--child", name, &seed.to_string()]).output().expect("spawn")
    };
    let mut failed = false;
    let mut verdict = |name: &str, ok: bool, why: String| {
        failed |= !ok;
        println!("test {name} ... {}", if ok { "ok".to_string() } else { format!("FAILED\n{why}") });
    };
    for (name, _) in STORIES {
        let o = run(name, 1);
        verdict(name, o.status.success(), format!("{}\n{}", o.status, String::from_utf8_lossy(&o.stderr)));
    }
    for (name, _, says) in FATAL {
        let o = run(name, 1);
        let err = String::from_utf8_lossy(&o.stderr);
        verdict(name, !o.status.success() && err.contains(says), format!("{}\n{err}", o.status));
    }
    let seeds: u64 = std::env::var("SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(20);
    let mut outcomes = BTreeSet::new();
    let differs: Vec<u64> = (0..seeds)
        .filter(|&seed| {
            let (a, b) = (run("story", seed), run("story", seed));
            outcomes.insert(a.stdout.clone());
            !a.status.success() || a.stdout != b.stdout
        })
        .collect();
    verdict("repeats", differs.is_empty() && outcomes.len() as u64 > seeds / 2, format!("seeds {differs:?} differ, {} outcomes", outcomes.len()));
    println!("test result: {}", if failed { "FAILED" } else { "ok" });
    std::process::exit(i32::from(failed));
}

// --- what the stories share ---

fn disk() -> (tempfile::TempDir, Disk) {
    let dir = tempfile::tempdir().expect("a directory");
    let disk = Disk::mount(dir.path());
    (dir, disk)
}

fn create(path: &Path) -> File {
    OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path).expect("opens")
}

fn sync_dir(dir: &Path) {
    File::open(dir).expect("a directory opens").sync_all().expect("a directory syncs");
}

/// A file whose contents and name are both durable.
fn durable(path: &Path, data: &[u8]) -> File {
    let f = create(path);
    f.write_all_at(data, 0).expect("writes");
    f.sync_all().expect("syncs");
    sync_dir(path.parent().expect("a parent"));
    f
}

fn read(path: &Path) -> Option<Vec<u8>> {
    match std::fs::read(path) {
        Ok(b) => Some(b),
        Err(e) if e.kind() == ErrorKind::NotFound => None,
        Err(e) => panic!("{}: {e}", path.display()),
    }
}

/// Every outcome `f` has over many disks.
fn over_disks<T: Ord>(n: usize, f: impl Fn(&Path, &Disk) -> T) -> BTreeSet<T> {
    (0..n)
        .map(|_| {
            let (dir, disk) = disk();
            f(dir.path(), &disk)
        })
        .collect()
}

fn set<const N: usize>(a: [&'static str; N]) -> BTreeSet<&'static str> {
    a.into_iter().collect()
}

// --- the rules ---

fn unsynced_data() -> String {
    let seen = over_disks(64, |dir, disk| {
        let f = durable(&dir.join("f"), &[1; 4096]);
        f.write_all_at(&[2; 4096], 0).expect("writes");
        disk.power_loss();
        let got = read(&dir.join("f")).expect("a synced name");
        assert_eq!(got.len(), 4096);
        assert!(got.chunks(512).all(|s| s.iter().all(|b| *b == s[0]) && (s[0] == 1 || s[0] == 2)), "torn inside a sector");
        match got.chunks(512).filter(|s| s[0] == 2).count() {
            0 => "lost",
            8 => "kept",
            _ => "torn",
        }
    });
    assert_eq!(seen, set(["kept", "lost", "torn"]));
    String::new()
}

/// Two writes to one sector: the later one never survives without the earlier. In two sectors it may.
fn a_sector_keeps_its_order() -> String {
    let two_writes = |second: u64| {
        over_disks(128, move |dir, disk| {
            let f = durable(&dir.join("f"), &[0; 1024]);
            f.write_all_at(&[1; 8], 0).expect("writes");
            f.write_all_at(&[2; 8], second).expect("writes");
            disk.power_loss();
            let got = read(&dir.join("f")).expect("a synced name");
            match (got[0], got[second as usize]) {
                (0, 0) => "neither",
                (1, 0) => "first",
                (0, 2) => "second",
                (1, 2) => "both",
                other => panic!("{other:?}"),
            }
        })
    };
    assert_eq!(two_writes(8), set(["both", "first", "neither"]));
    assert_eq!(two_writes(512), set(["both", "first", "neither", "second"]));
    String::new()
}

fn synced_data() -> String {
    for i in 0..64u8 {
        let (dir, disk) = disk();
        let f = durable(&dir.path().join("f"), &[1; 9000]);
        f.write_all_at(&[i; 700], 8800).expect("writes");
        if i % 2 == 0 { f.sync_all() } else { f.sync_data() }.expect("syncs");
        let before = simos::now();
        f.sync_data().expect("syncs");
        let took = simos::now() - before;
        assert!(took >= Duration::from_micros(100) && took < Duration::from_millis(11), "a sync took {took:?}");
        disk.power_loss();
        let mut want = vec![1; 8800];
        want.extend([i; 700]);
        assert_eq!(read(&dir.path().join("f")).expect("there"), want);
    }
    String::new()
}

fn name_needs_its_directory() -> String {
    let seen = over_disks(64, |dir, disk| {
        let f = create(&dir.join("f"));
        f.write_all_at(b"data", 0).expect("writes");
        f.sync_all().expect("syncs");
        disk.power_loss();
        match read(&dir.join("f")) {
            None => "gone",
            Some(b) => {
                assert_eq!(b, b"data", "a synced file that kept its name keeps its data");
                "there"
            }
        }
    });
    assert_eq!(seen, set(["gone", "there"]));
    String::new()
}

fn rename_over() -> String {
    let swap = |dir: &Path| {
        durable(&dir.join("name"), b"old");
        durable(&dir.join("tmp"), b"new");
        std::fs::rename(dir.join("tmp"), dir.join("name")).expect("renames");
    };
    let seen = over_disks(64, |dir, disk| {
        swap(dir);
        disk.power_loss();
        match (read(&dir.join("name")).expect("never neither").as_slice(), read(&dir.join("tmp")).as_deref()) {
            (b"old", Some(b"new")) => "old",
            (b"new", None) => "new",
            other => panic!("{other:?}"),
        }
    });
    assert_eq!(seen, set(["new", "old"]));
    let synced = over_disks(32, |dir, disk| {
        swap(dir);
        sync_dir(dir);
        disk.power_loss();
        (read(&dir.join("name")), read(&dir.join("tmp")))
    });
    assert_eq!(synced, BTreeSet::from([(Some(b"new".to_vec()), None)]));
    String::new()
}

/// Delayed allocation: the classic rename of a file never synced.
fn size_without_data() -> String {
    let seen = over_disks(128, |dir, disk| {
        create(&dir.join("tmp")).write_all(&[7; 2048]).expect("writes");
        std::fs::rename(dir.join("tmp"), dir.join("name")).expect("renames");
        sync_dir(dir);
        disk.power_loss();
        let got = read(&dir.join("name")).expect("a synced name");
        assert!(got.iter().all(|b| *b == 0 || *b == 7), "never garbage");
        match got.len() {
            0 => "empty",
            2048 if got.iter().all(|b| *b == 0) => "zeros",
            2048 if got.iter().all(|b| *b == 7) => "whole",
            2048 => "holes",
            n => panic!("a size it never had: {n}"),
        }
    });
    assert_eq!(seen, set(["empty", "holes", "whole", "zeros"]));
    String::new()
}

/// A cut inside a page may leave the old size over the zeros it put behind the new end; one at a page's edge writes nothing.
fn a_cut_inside_a_page() -> String {
    let cut = |to: u64| {
        over_disks(128, move |dir, disk| {
            let f = durable(&dir.join("f"), &[7; 8192]);
            f.set_len(to).expect("truncates");
            disk.power_loss();
            let got = read(&dir.join("f")).expect("a synced name");
            assert!(got[..to as usize].iter().all(|b| *b == 7), "what was kept is whole");
            match got.len() as u64 {
                n if n == to => "cut",
                8192 if got.iter().all(|b| *b == 7) => "old",
                8192 if got[4096..].iter().all(|b| *b == 7) && to < 4096 => "zeros under the old size",
                n => panic!("a size it never had, or a page that was given back: {n}"),
            }
        })
    };
    assert_eq!(cut(16), set(["cut", "old", "zeros under the old size"]));
    assert_eq!(cut(4096), set(["cut", "old"]));
    assert_eq!(cut(0), set(["cut", "old"]));
    String::new()
}

fn directory_order() -> String {
    let seen = over_disks(128, |dir, disk| {
        for name in ["a", "b", "c"] {
            create(&dir.join(name)).sync_all().expect("syncs");
        }
        disk.power_loss();
        ["a", "b", "c"].into_iter().filter(|n| dir.join(n).exists()).collect::<String>()
    });
    assert_eq!(seen, ["", "a", "ab", "abc"].map(String::from).into(), "a prefix of the order, and every prefix");
    // A directory's sync commits what was changed before its last change, elsewhere too; not what came after.
    let seen = over_disks(64, |dir, disk| {
        let (x, y) = (dir.join("x"), dir.join("y"));
        std::fs::create_dir(&x).expect("made");
        std::fs::create_dir(&y).expect("made");
        create(&x.join("before"));
        create(&y.join("last"));
        create(&x.join("after"));
        sync_dir(&y);
        disk.power_loss();
        assert!(x.join("before").exists() && y.join("last").exists(), "committed");
        x.join("after").exists()
    });
    assert_eq!(seen, BTreeSet::from([false, true]));
    String::new()
}

fn failed_sync() -> String {
    for _ in 0..32 {
        let (dir, disk) = disk();
        let path = dir.path().join("f");
        let f = durable(&path, &[1; 1024]);
        f.write_all_at(&[2; 2048], 0).expect("writes");
        disk.fail_syncs(2);
        for _ in 0..2 {
            assert_eq!(f.sync_data().expect_err("fails").raw_os_error(), Some(libc::EIO));
        }
        f.sync_data().expect("the next one succeeds");
        assert_eq!(read(&path).expect("there"), [2; 2048], "still readable");
        f.write_all_at(&[3; 512], 2048).expect("writes");
        f.sync_data().expect("later writes are unaffected");
        disk.power_loss();
        let mut want = vec![1; 1024];
        want.extend([0; 1024]);
        want.extend([3; 512]);
        assert_eq!(read(&path).expect("there"), want, "what a failed sync covered never becomes durable; its size does");
    }
    let seen = over_disks(64, |dir, disk| {
        create(&dir.join("f"));
        disk.fail_syncs(1);
        let e = File::open(dir).expect("opens").sync_all().expect_err("fails");
        assert_eq!(e.raw_os_error(), Some(libc::EIO));
        disk.power_loss();
        dir.join("f").exists()
    });
    assert_eq!(seen, BTreeSet::from([false, true]), "a failed directory sync commits nothing");
    String::new()
}

/// Two descriptions were open when it failed: both hear of it, once. A duplicate is the same description; a later one hears nothing.
fn failed_sync_is_told_to_every_open_file() -> String {
    let (dir, disk) = disk();
    let path = dir.path().join("f");
    let a = durable(&path, &[1; 512]);
    let b = create(&path);
    let dup = b.try_clone().expect("a duplicate");
    a.write_all_at(&[2; 512], 0).expect("writes");
    disk.fail_syncs(1);
    assert_eq!(a.sync_data().expect_err("its own").raw_os_error(), Some(libc::EIO));
    let later = create(&path);
    later.sync_data().expect("opened after the error was told");
    assert_eq!(b.sync_data().expect_err("open when it happened").raw_os_error(), Some(libc::EIO));
    dup.sync_data().expect("the same description was told");
    a.sync_data().expect("told once");
    b.sync_data().expect("told once");
    disk.power_loss();
    assert_eq!(read(&path).expect("there"), [1; 512], "a later success does not write what failed");
    String::new()
}

fn write_during_sync() -> String {
    let seen = over_disks(64, |dir, disk| {
        let f = Arc::new(durable(&dir.join("f"), &[1; 512]));
        f.write_all_at(&[2; 512], 0).expect("writes");
        let syncing = Arc::clone(&f);
        let t = std::thread::spawn(move || syncing.sync_data().expect("syncs"));
        std::thread::sleep(Duration::from_micros(20)); // the sync takes at least 100
        f.write_all_at(&[3; 512], 512).expect("writes");
        t.join().expect("joins");
        disk.power_loss();
        let got = read(&dir.join("f")).expect("there");
        assert_eq!(got[..512], [2; 512], "covered");
        got.len()
    });
    assert_eq!(seen, BTreeSet::from([512, 1024]), "what was written meanwhile is not covered");
    String::new()
}

/// `msync` of the first `len` bytes, as GlideFS syncs its cache file.
fn sync_mapped(f: &File, len: usize) -> std::io::Result<()> {
    // SAFETY: a new read-only mapping of an open file, unmapped before it returns; nothing goes through it.
    unsafe {
        let map = libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ, libc::MAP_SHARED, f.as_raw_fd(), 0);
        assert_ne!(map, libc::MAP_FAILED);
        let synced = if libc::msync(map, len, libc::MS_SYNC) == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) };
        assert_eq!(libc::munmap(map, len), 0);
        synced
    }
}

/// It covers the file up to its end, in whole pages: one write across that end is durable before it and not behind it.
fn sync_of_a_mapping() -> String {
    let seen = over_disks(64, |dir, disk| {
        let f = durable(&dir.join("f"), &[1; 8192]);
        f.write_all_at(&[2; 8192], 0).expect("writes");
        sync_mapped(&f, 100).expect("syncs");
        disk.power_loss();
        let got = read(&dir.join("f")).expect("there");
        assert_eq!(got[..4096], [2; 4096], "covered");
        got[4096..].contains(&1)
    });
    assert_eq!(seen, BTreeSet::from([false, true]), "what lies behind the mapping is not covered");

    let (dir, disk) = disk();
    let path = dir.path().join("f");
    let f = durable(&path, &[1; 8192]);
    f.write_all_at(&[2; 8192], 0).expect("writes");
    disk.fail_syncs(1);
    assert_eq!(sync_mapped(&f, 4096).expect_err("fails").raw_os_error(), Some(libc::EIO));
    f.sync_data().expect("told once");
    disk.power_loss();
    let got = read(&path).expect("there");
    assert_eq!((&got[..4096], &got[4096..]), (&[1; 4096][..], &[2; 4096][..]), "only what the failed sync covered is lost");

    let f = durable(&path, &[1; 8192]);
    f.write_all_at(&[2; 8192], 0).expect("writes");
    f.set_len(4096).expect("cuts");
    f.set_len(8192).expect("grows");
    sync_mapped(&f, 4096).expect("syncs");
    f.sync_data().expect("syncs");
    disk.power_loss();
    let got = read(&path).expect("there");
    assert_eq!((&got[..4096], &got[4096..]), (&[2; 4096][..], &[0; 4096][..]), "what a cut took does not come back");
    String::new()
}

fn fallocate(f: &File, mode: i32, off: i64, len: i64) -> std::io::Result<()> {
    // SAFETY: an open descriptor.
    if unsafe { libc::fallocate(f.as_raw_fd(), mode, off, len) } == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) }
}

const PUNCH: i32 = libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE;

fn zeroed_ranges() -> String {
    for mode in [PUNCH, libc::FALLOC_FL_ZERO_RANGE] {
        let seen = over_disks(64, |dir, disk| {
            let f = durable(&dir.join("f"), &[1; 8192]);
            fallocate(&f, mode, 1000, 5000).expect("zeroes");
            disk.power_loss();
            let got = read(&dir.join("f")).expect("there");
            assert!(got[..1000].iter().chain(&got[6000..]).all(|b| *b == 1), "outside the range");
            match got[1000..6000].iter().filter(|b| **b == 0).count() {
                0 => "lost",
                5000 => "kept",
                _ => "torn",
            }
        });
        assert_eq!(seen, set(["kept", "lost", "torn"]));
        let (dir, disk) = disk();
        let f = durable(&dir.path().join("f"), &[1; 8192]);
        fallocate(&f, mode, 1000, 5000).expect("zeroes");
        f.sync_data().expect("syncs");
        disk.power_loss();
        assert!(read(&dir.path().join("f")).expect("there")[1000..6000].iter().all(|b| *b == 0));
    }
    let (dir, disk) = disk();
    let f = durable(&dir.path().join("f"), b"x");
    fallocate(&f, 0, 0, 10_000).expect("preallocates");
    f.sync_all().expect("syncs");
    disk.power_loss();
    assert_eq!(read(&dir.path().join("f")).expect("there").len(), 10_000);
    String::new()
}

fn free(dir: &Path) -> u64 {
    let path = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes()).expect("no nul");
    // SAFETY: zero is a valid `statvfs`, filled by the call.
    unsafe {
        let mut s: libc::statvfs = std::mem::zeroed();
        assert_eq!(libc::statvfs(path.as_ptr(), &raw mut s), 0);
        s.f_bavail
    }
}

fn full() -> String {
    let (dir, disk) = disk();
    let f = durable(&dir.path().join("f"), &[1; 4096]);
    f.set_len(1 << 20).expect("sparse");
    assert!(free(dir.path()) > 0);
    disk.set_full(true);
    assert_eq!(free(dir.path()), 0);
    let no = |r: std::io::Result<()>| assert_eq!(r.expect_err("full").raw_os_error(), Some(libc::ENOSPC));
    no(f.write_all_at(&[2; 10], 1 << 20)); // past the end
    no(f.write_all_at(&[2; 10], 1 << 19)); // into a hole
    no(create(&dir.path().join("g")).write_all(b"x"));
    no(fallocate(&f, libc::FALLOC_FL_ZERO_RANGE, 1 << 19, 4096));
    f.write_all_at(&[2; 4096], 0).expect("an allocated block takes a write");
    fallocate(&f, PUNCH, 0, 4096).expect("punching frees");
    f.set_len(2 << 20).expect("a size needs no block");
    disk.set_full(false);
    f.write_all_at(&[2; 10], 1 << 19).expect("room again");
    String::new()
}

fn wipe() -> String {
    let (dir, disk) = disk();
    std::fs::create_dir(dir.path().join("d")).expect("made");
    durable(&dir.path().join("d/f"), b"x");
    disk.wipe();
    assert_eq!(std::fs::read_dir(dir.path()).expect("lists").count(), 0);
    durable(&dir.path().join("g"), b"y");
    disk.power_loss();
    assert_eq!(read(&dir.path().join("g")).as_deref(), Some(b"y".as_slice()));
    assert!(!dir.path().join("d").exists());
    String::new()
}

/// Every other way the code and its libraries change a tree, each recorded: a power cut would panic on a change it had not seen.
fn names_and_links() -> String {
    let (dir, disk) = disk();
    let at = |n: &str| dir.path().join(n);
    // `tempfile` renames and links through `rustix`.
    let mut t = tempfile::NamedTempFile::new_in(dir.path()).expect("a temporary");
    t.write_all(b"one").expect("writes");
    t.as_file().sync_all().expect("syncs");
    t.persist(at("one")).expect("persists");
    let mut t = tempfile::NamedTempFile::new_in(dir.path()).expect("a temporary");
    assert_eq!(t.write_vectored(&[IoSlice::new(b"tw"), IoSlice::new(b"o")]).expect("writes"), 3);
    t.as_file().sync_all().expect("syncs");
    t.persist_noclobber(at("two")).expect("persists");
    std::fs::hard_link(at("two"), at("three")).expect("links");
    std::fs::remove_file(at("two")).expect("removes");
    std::fs::create_dir_all(at("d/e")).expect("made");
    durable(&at("d/e/f"), b"f");
    std::fs::create_dir_all(at("gone/deeper")).expect("made");
    create(&at("gone/deeper/f"));
    std::fs::remove_dir_all(at("gone")).expect("removes");
    std::fs::create_dir(at("empty")).expect("made");
    std::fs::remove_dir(at("empty")).expect("removes");
    std::fs::rename(at("d"), at("moved")).expect("renames a directory");
    let old = OpenOptions::new().write(true).truncate(true).open(at("one")).expect("opens");
    old.write_all_at(b"ONE", 0).expect("writes");
    old.sync_all().expect("syncs");
    OpenOptions::new().append(true).open(at("one")).expect("opens").write_all(b"!").expect("appends");
    let appending = OpenOptions::new().append(true).open(at("one")).expect("opens");
    appending.write_all_at(b"?", 0).expect("appends, whatever the offset");
    appending.try_clone().expect("duplicates").sync_all().expect("syncs through the duplicate");
    sync_dir(dir.path());
    disk.power_loss();
    let mut names: Vec<_> = std::fs::read_dir(dir.path()).expect("lists").map(|e| e.expect("an entry").file_name()).collect();
    names.sort();
    assert_eq!(names, ["moved", "one", "three"]);
    assert_eq!(read(&at("one")).as_deref(), Some(b"ONE!?".as_slice()));
    assert_eq!(read(&at("three")).as_deref(), Some(b"two".as_slice()));
    assert_eq!(read(&at("moved/e/f")).as_deref(), Some(b"f".as_slice()));
    // SAFETY: an open descriptor; a write of nothing needs no buffer.
    assert_eq!(unsafe { libc::write(appending.as_raw_fd(), std::ptr::null(), 0) }, 0);
    // An unnamed file is gone with its process.
    drop(tempfile::tempfile_in(dir.path()).expect("an unnamed file"));
    std::fs::create_dir(at("sub")).expect("made");
    tempfile::tempfile_in(at("sub")).expect("an unnamed file").write_all(b"x").expect("writes");
    disk.power_loss();
    // A file outside every disk is left alone.
    let outside = tempfile::tempdir().expect("a directory");
    create(&outside.path().join("f")).write_all(b"unsynced").expect("writes");
    disk.power_loss();
    assert_eq!(read(&outside.path().join("f")).as_deref(), Some(b"unsynced".as_slice()));
    String::new()
}

fn would_block(r: Result<(), std::fs::TryLockError>) -> bool {
    matches!(r, Err(std::fs::TryLockError::WouldBlock))
}

fn locks() -> String {
    let (dir, _disk) = disk();
    let path = dir.path().join("lock");
    let (a, b) = (create(&path), create(&path));
    a.try_lock().expect("free");
    assert!(would_block(b.try_lock()), "one description at a time, in one process too");
    assert!(would_block(b.try_lock_shared()));
    let twin = a.try_clone().expect("duplicates");
    drop(a);
    assert!(would_block(b.try_lock()), "a duplicate keeps it");
    drop(twin);
    b.try_lock().expect("the last close frees it");
    b.unlock().expect("unlocks");
    let c = create(&path);
    c.try_lock_shared().expect("free");
    b.try_lock_shared().expect("shared");
    assert!(would_block(c.try_lock()), "a failed conversion loses the lock it had");
    b.try_lock().expect("so this one is alone");
    drop((b, c));

    let holder = path.clone();
    simos::spawn_in(Proc(1), move || {
        let f = create(&holder);
        f.try_lock().expect("free");
        loop {
            std::thread::sleep(Duration::from_secs(1));
        }
    });
    std::thread::sleep(Duration::from_millis(5));
    let d = create(&path);
    assert!(would_block(d.try_lock()), "another process holds it");
    simos::kill(Proc(1));
    d.try_lock().expect("a dead process holds nothing");
    String::new()
}

fn kill_between_writes() -> String {
    let seen: BTreeSet<usize> = (1..=32)
        .map(|p| {
            let (dir, _disk) = disk();
            let path = dir.path().join("f");
            let writer = path.clone();
            simos::spawn_in(Proc(p), move || {
                let mut f = create(&writer);
                loop {
                    f.write_all(b"12345678").expect("writes");
                }
            });
            std::thread::sleep(Duration::from_micros(1 + simos::random() % 50));
            simos::kill(Proc(p));
            let got = read(&path).unwrap_or_default();
            assert_eq!(got.len() % 8, 0, "a write happens or does not");
            got.len() / 8
        })
        .collect();
    assert!(seen.len() > 8, "a kill lands between any two writes: {seen:?}");
    String::new()
}

// --- a random run against a model ---

const SIZE: usize = 2048;

/// What a file may hold after a power cut: every value each byte had, and every size, since the file's last sync. Values are bits of a mask.
#[derive(Clone)]
struct May {
    live: Vec<u8>,
    bytes: Vec<u16>,
    sizes: BTreeSet<usize>,
}

impl May {
    fn new() -> May {
        May { live: Vec::new(), bytes: vec![1; SIZE], sizes: [0].into() }
    }
    fn changed(&mut self) {
        for (i, m) in self.bytes.iter_mut().enumerate() {
            *m |= 1 << self.live.get(i).copied().unwrap_or(0);
        }
        self.sizes.insert(self.live.len());
    }
    fn synced(&mut self) {
        for (i, m) in self.bytes.iter_mut().enumerate() {
            *m = 1 << self.live.get(i).copied().unwrap_or(0);
        }
        self.sizes = [self.live.len()].into();
    }
}

type Names = BTreeMap<String, usize>;

fn random_operations() -> String {
    let (mut lost_data, mut lost_names) = (0, 0);
    for round in 0..300 {
        let (dir, disk) = disk();
        let mut rng = Rng::new(simos::random());
        let mut files: Vec<May> = Vec::new();
        // The names after each change since the last directory sync, oldest first: a power cut leaves one of them.
        let mut names: Vec<Names> = vec![Names::new()];
        let mut trace = Vec::new();
        for _ in 0..24 {
            let now = names.last().expect("the live names").clone();
            let name = format!("f{}", rng.below(3));
            let path = dir.path().join(&name);
            let id = now.get(&name).copied();
            let op = rng.below(8);
            trace.push(format!("{op} {name}"));
            match (op, id) {
                (0..=2, _) => {
                    let id = id.unwrap_or_else(|| {
                        files.push(May::new());
                        let mut next = now.clone();
                        next.insert(name, files.len() - 1);
                        names.push(next);
                        files.len() - 1
                    });
                    let (off, len, value) = (rng.below(SIZE / 2), 1 + rng.below(SIZE / 2), 1 + rng.below(15) as u8);
                    create(&path).write_all_at(&vec![value; len], off as u64).expect("writes");
                    let m = &mut files[id];
                    m.live.resize(m.live.len().max(off + len), 0);
                    m.live[off..off + len].fill(value);
                    m.changed();
                }
                (3, Some(id)) => {
                    let len = rng.below(SIZE);
                    create(&path).set_len(len as u64).expect("truncates");
                    files[id].live.resize(len, 0);
                    files[id].changed();
                }
                (4, Some(id)) => {
                    create(&path).sync_data().expect("syncs");
                    files[id].synced();
                }
                (5, _) => {
                    sync_dir(dir.path());
                    names = vec![now];
                }
                (6, Some(id)) => {
                    let to = format!("f{}", rng.below(3));
                    std::fs::rename(&path, dir.path().join(&to)).expect("renames");
                    if to != name {
                        let mut next = now.clone();
                        next.remove(&name);
                        next.insert(to, id);
                        names.push(next);
                    }
                }
                (7, Some(_)) => {
                    std::fs::remove_file(&path).expect("removes");
                    let mut next = now.clone();
                    next.remove(&name);
                    names.push(next);
                }
                _ => {}
            }
        }
        disk.power_loss();
        let entries = std::fs::read_dir(dir.path()).expect("lists");
        let mut there: Vec<String> = entries.map(|e| e.expect("an entry").file_name().into_string().expect("ascii")).collect();
        there.sort();
        let got: BTreeMap<&String, Vec<u8>> = there.iter().map(|n| (n, read(&dir.path().join(n)).expect("listed"))).collect();
        let allowed = |names: &Names| {
            names.keys().eq(there.iter())
                && names.iter().all(|(n, &id)| {
                    let (m, data) = (&files[id], &got[n]);
                    m.sizes.contains(&data.len()) && data.iter().zip(&m.bytes).all(|(b, may)| may & (1 << b) != 0)
                })
        };
        assert!(names.iter().any(allowed), "round {round}: {got:?} is nothing {trace:?} may leave");
        let live = names.last().expect("the live names");
        lost_names += usize::from(!live.keys().eq(there.iter()));
        lost_data += usize::from(live.keys().eq(there.iter()) && live.iter().any(|(n, &id)| files[id].live != got[n]));
    }
    assert!(lost_data > 30 && lost_names > 30, "the disk loses little: {lost_data} lost data, {lost_names} lost names");
    format!("{lost_data} {lost_names}")
}

// --- production code ---

fn production_wal() -> String {
    use glidefs::block::local_sync::LocalSync;
    use glidefs::block::wal::{Wal, serialize_entry};
    let (mut shorter, mut longer) = (0, 0);
    for seed in 0..200u32 {
        let (dir, disk) = disk();
        let path = dir.path().join("vol.wal");
        // Records below `synced` were covered by a sync that returned; `appended` were written.
        let (synced, appended) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        let (s, a, wal_path, root) = (Arc::clone(&synced), Arc::clone(&appended), path.clone(), dir.path().to_path_buf());
        simos::spawn_in(Proc(seed + 1), move || {
            let wal = Wal::open(&wal_path).expect("opens");
            let door = LocalSync::new("vol", root.join("vol.boot"));
            sync_dir(&root);
            let mut next = 0;
            loop {
                let mut batch = Vec::new();
                for _ in 0..1 + simos::random() % 20 {
                    serialize_entry(&mut batch, next, next + 1);
                    next += 1;
                }
                wal.append_batch(&mut batch).expect("appends");
                a.store(next, Ordering::SeqCst);
                if simos::random() % 3 == 0 {
                    wal.sync(&door).expect("syncs");
                    s.store(next, Ordering::SeqCst);
                }
            }
        });
        std::thread::sleep(Duration::from_micros(simos::random() % 30_000));
        simos::kill(Proc(seed + 1));
        disk.power_loss();
        let (synced, appended) = (synced.load(Ordering::SeqCst), appended.load(Ordering::SeqCst));
        if !path.exists() {
            assert_eq!(synced, 0, "seed {seed}: a synced WAL is gone");
            continue;
        }
        let got: Vec<u64> = Wal::replay(&path, 0).unwrap_or_else(|e| panic!("seed {seed}: {e}")).iter().map(|e| e.block_index).collect();
        assert!(got.iter().copied().take(synced as usize).eq(0..synced), "seed {seed}: synced {synced}, replayed {got:?}");
        shorter += usize::from((got.len() as u64) < appended);
        longer += usize::from(got.len() as u64 > synced);
        Wal::open(&path).expect("the dead writer's lock is free");
    }
    assert!(shorter > 0 && longer > 0, "unsynced records are sometimes lost ({shorter}) and sometimes kept ({longer})");
    String::new()
}

/// A checkpoint empties the WAL and the power goes: the next boot reads the whole old log or an empty one, never a damaged one.
fn production_wal_cut() -> String {
    use glidefs::block::local_sync::LocalSync;
    use glidefs::block::wal::{Wal, serialize_entry};
    let seen = over_disks(200, |dir, disk| {
        let path = dir.join("vol.wal");
        let n = 1 + simos::random() % 200;
        {
            let wal = Wal::open(&path).expect("opens");
            let door = LocalSync::new("vol", dir.join("vol.boot"));
            sync_dir(dir);
            let mut batch = Vec::new();
            (0..n).for_each(|i| serialize_entry(&mut batch, i, i + 1));
            wal.append_batch(&mut batch).expect("appends");
            wal.append_marker(n + 1).expect("marks");
            wal.sync(&door).expect("syncs");
            wal.truncate().expect("empties");
        }
        disk.power_loss();
        match Wal::replay(&path, 0).unwrap_or_else(|e| panic!("{n} records: {e}")).len() as u64 {
            0 => "empty",
            m if m == n => "whole",
            m => panic!("{m} of {n} records"),
        }
    });
    assert_eq!(seen, set(["empty", "whole"]));
    String::new()
}

// --- what must end the process ---

fn unseen_change() -> String {
    let (dir, disk) = disk();
    let f = durable(&dir.path().join("f"), b"seen");
    // SAFETY: `pwrite64` of a live buffer to an open descriptor, by the instruction itself: libc's doors, `syscall(2)` among them, are all watched.
    unsafe {
        std::arch::asm!("syscall", inlateout("rax") libc::SYS_pwrite64 => _, in("rdi") f.as_raw_fd(), in("rsi") b"hide".as_ptr(), in("rdx") 4,
                        in("r10") 0, lateout("rcx") _, lateout("r11") _);
    }
    disk.power_loss();
    String::new()
}

fn shared_mapping() -> String {
    let (dir, _disk) = disk();
    let f = durable(&dir.path().join("f"), &[0; 4096]);
    // SAFETY: a new mapping of an open file.
    unsafe { libc::mmap(std::ptr::null_mut(), 4096, libc::PROT_WRITE, libc::MAP_SHARED, f.as_raw_fd(), 0) };
    String::new()
}

fn blocking_lock() -> String {
    let (dir, _disk) = disk();
    let path = dir.path().join("f");
    let (a, b) = (create(&path), create(&path));
    a.lock().expect("free");
    let _ = b.lock();
    String::new()
}

fn record_lock() -> String {
    let (dir, _disk) = disk();
    let f = create(&dir.path().join("f"));
    // SAFETY: zero is a valid `flock`.
    let mut lock: libc::flock = unsafe { std::mem::zeroed() };
    lock.l_type = libc::F_WRLCK as i16;
    // SAFETY: an open descriptor and a live lock.
    unsafe { libc::fcntl(f.as_raw_fd(), libc::F_SETLK, &raw const lock) };
    String::new()
}

fn synchronous_open() -> String {
    let (dir, _disk) = disk();
    let _ = OpenOptions::new().write(true).create(true).truncate(false).custom_flags(libc::O_DSYNC).open(dir.path().join("f"));
    String::new()
}

fn unknown_fallocate() -> String {
    let (dir, _disk) = disk();
    let f = durable(&dir.path().join("f"), &[1; 8192]);
    let _ = fallocate(&f, libc::FALLOC_FL_COLLAPSE_RANGE, 0, 4096);
    String::new()
}

fn unknown_ioctl() -> String {
    let (dir, _disk) = disk();
    let f = create(&dir.path().join("f"));
    let mut n = 0;
    // SAFETY: an open descriptor and a live int.
    unsafe { libc::ioctl(f.as_raw_fd(), libc::FIONREAD, &raw mut n) };
    String::new()
}

fn rename_out() -> String {
    let (dir, _disk) = disk();
    let outside = tempfile::tempdir().expect("a directory");
    let _ = std::fs::rename(durable_path(dir.path()), outside.path().join("f"));
    String::new()
}

fn durable_path(dir: &Path) -> std::path::PathBuf {
    let path = dir.join("f");
    OpenOptions::new().write(true).create(true).truncate(false).mode(0o600).open(&path).expect("opens");
    path
}

/// Bits in which `a` and `b` differ.
fn differ(a: &[u8], b: &[u8]) -> u32 {
    assert_eq!(a.len(), b.len(), "rot changes no size");
    a.iter().zip(b).map(|(a, b)| (a ^ b).count_ones()).sum()
}

fn failing_reads() -> String {
    let (dir, disk) = disk();
    let path = dir.path().join("f");
    let mut f = durable(&path, &[1; 4096]);
    disk.fail_reads(6);
    let (mut at, mut here) = (0, 0);
    for _ in 0..200 {
        let mut buf = [0; 8];
        let positioned = f.read_at(&mut buf, 0);
        f.seek(SeekFrom::Start(0)).expect("seeks");
        let sequential = f.read(&mut buf);
        for (got, failed) in [(positioned, &mut at), (sequential, &mut here)] {
            match got {
                Ok(n) => assert_eq!(n, 8),
                Err(e) => {
                    assert_eq!(e.raw_os_error(), Some(libc::EIO));
                    *failed += 1;
                }
            }
        }
    }
    assert!(at + here == 6 && at > 0 && here > 0, "six reads fail, some by each call: {at} {here}");
    for heal in [|d: &Disk| d.fail_reads(0), Disk::power_loss] {
        disk.fail_reads(1000);
        heal(&disk);
        let f = File::open(&path).expect("opens");
        for _ in 0..100 {
            f.read_exact_at(&mut [0; 8], 0).expect("reads again");
        }
    }
    String::new()
}

fn rot() -> String {
    let (dir, disk) = disk();
    let (big, small) = (dir.path().join("big"), dir.path().join("small"));
    durable(&big, &[1; 64 * 4096]);
    durable(&small, &[2; 16]);
    disk.flip_bits(1);
    let one = differ(&read(&big).expect("there"), &[1; 64 * 4096]) + differ(&read(&small).expect("there"), &[2; 16]);
    assert_eq!(one, 1);
    disk.flip_bits(40);
    let got = (read(&big).expect("there"), read(&small).expect("there"));
    // Weighted by file: the small one is hit about as often as the big one.
    assert!(differ(&got.1, &[2; 16]) > 8, "the small file is spared");
    assert!(differ(&got.0, &[1; 64 * 4096]) > 8, "the big file is spared");
    disk.power_loss();
    assert_eq!((read(&big).expect("there"), read(&small).expect("there")), got, "rot is on the medium");
    String::new()
}

fn rot_spares_the_page_cache() -> String {
    let (dir, disk) = disk();
    let path = dir.path().join("f");
    let f = durable(&path, &[1; 8192]);
    f.write_all_at(&[2; 4096], 0).expect("writes");
    disk.flip_bits(20);
    let got = read(&path).expect("there");
    assert_eq!(&got[..4096], &[2; 4096], "the page not yet written back cannot rot");
    assert!(differ(&got[4096..], &[1; 4096]) > 0);
    String::new()
}

// --- the whole thing repeats ---

/// Threads writing, syncing and renaming, a kill and a power cut: the tree left behind is a function of the seed.
fn story() -> String {
    let (dir, disk) = disk();
    let root = dir.path().to_path_buf();
    for t in 0..3 {
        let root = root.clone();
        simos::spawn_in(Proc(1), move || {
            for i in 0u64.. {
                let tmp = root.join(format!("{t}.tmp"));
                let f = create(&tmp);
                f.write_all_at(&[t; 1500], i * 700).expect("writes");
                if i % 3 == 0 {
                    f.sync_data().expect("syncs");
                }
                std::fs::rename(&tmp, root.join(format!("{t}.{}", i % 2))).expect("renames");
                if i % 4 == 0 {
                    sync_dir(&root);
                }
            }
        });
    }
    std::thread::sleep(Duration::from_millis(1 + simos::random() % 40));
    simos::kill(Proc(1));
    disk.power_loss();
    let mut files: Vec<_> = std::fs::read_dir(&root).expect("lists").map(|e| e.expect("an entry")).collect();
    files.sort_by_key(std::fs::DirEntry::file_name);
    files.iter().map(|e| {
        let data = std::fs::read(e.path()).expect("reads");
        format!("{:?}:{}:{} ", e.file_name(), data.len(), data.iter().map(|b| u64::from(*b)).sum::<u64>())
    })
    .collect()
}
