//! A node's cache directory, as ext4 or xfs would leave it after a crash.
//!
//! The files are real, so a running program reads what it wrote. Beside them this keeps what of it a power cut may take, and [`Disk::power_loss`]
//! rebuilds the tree from that. The rules, each from the contract the production code is written against:
//!
//! * A file's data and size are durable once it is `fsync`ed or `fdatasync`ed (`fsync(2)`: "transfers all modified in-core data of the file", and
//!   `fdatasync` the metadata "needed in order to allow a subsequent data retrieval", the size among it). `sync_file_range` makes nothing durable
//!   (`sync_file_range(2)`: it writes no metadata and flushes no disk cache).
//! * A name is durable once its directory is `fsync`ed, not when the file is (`fsync(2)`: "does not necessarily ensure that the entry in the
//!   directory containing the file has also reached disk").
//! * Directory changes reach the disk in the order they were made (ext4 `data=ordered` and xfs journal metadata in order: kernel
//!   `Documentation/filesystems/ext4/journal.rst`, `xfs-delayed-logging-design.rst`). After a power cut a prefix of them happened, and a directory
//!   `fsync` commits every change up to the last one of that directory.
//! * An `msync(MS_SYNC)` of a mapping is a sync of the file up to the mapping's end and no further (`mm/msync.c` calls `vfs_fsync_range` with the
//!   mapped range): a write past that end stays unsynced, and the part of one that straddles it.
//! * A rename over an existing name is one change: afterwards the name holds the old file or the new one, never neither (`rename(2)`).
//! * Of the writes not yet synced any subset survives, each torn at 512 bytes, the only size a disk writes whole. The page cache hands the disk a
//!   sector as it is then, with every earlier write to it: a write that survives in a sector is never there without the ones before it.
//! * A file's size changes also reach the disk in order, apart from its data: a size that survived without its data reads zeros, and data beyond the
//!   size that survived is gone (delayed allocation, ext4 `delalloc`).
//! * A cut inside a page keeps the page and zeros it behind the new end. That is data, and it may be on the disk while the shorter size is not
//!   (ext4 `data=ordered` writes a file's data, then commits the transaction): the old length over zeros. GlideFS #502 was that.
//! * A failed sync answers `EIO`, and the data it covered is no longer dirty: it stays readable and no later sync writes it (the PostgreSQL
//!   "fsyncgate" reports). Its size change is still journaled. The error is the file's, not the caller's: every open file description that was open
//!   when it happened is told once, at its next sync (Linux 6.12 `file_check_and_advance_wb_err`: "report wb error (if any) that was previously"
//!   not reported to this `struct file`, "since the file was opened"). One opened after somebody was told hears nothing (`errseq_sample`: "If the
//!   error has been \"seen\", new callers will not see an old error"). A failed directory sync loses nothing and is told to its caller alone.
//!
//! * A disk that cannot read answers `EIO` to some of the reads and not others, and the next read of the same bytes may succeed.
//! * A disk that rots flips bits of what is on the medium, and says nothing. A reader sees it as soon as the page cache has let go of the good copy,
//!   which here is at once. Bytes not yet synced are still only in the page cache, so they are not on the medium to rot.
//!
//! A full disk refuses a write that needs a new block, and `statvfs` says nothing is free. Otherwise `statvfs` says the same of every disk, so a
//! run does not depend on the space left on the machine it runs on.
//!
//! What is changed through a call this layer does not see would survive or vanish by accident, so a power cut first compares the tree with what was
//! recorded and panics on a difference.
use crate::rng::Rng;
use crate::sched::{Proc, enter};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

pub(crate) const PAGE: u64 = 4096;
const SECTOR: u64 = 512;

/// A table keyed by numbers the machine chose: a device and an inode. A `BTreeMap` or a `HashMap` of them allocates by their values (where a node
/// splits, where a tombstone lies), so the heap of the code under test, whose it shares, would be laid out by the machine. This one is sorted in a
/// vector, which grows by its length alone.
pub(crate) struct Numbered<V>(Vec<((u64, u64), V)>);

impl<V: Copy> Numbered<V> {
    pub const fn new() -> Self {
        Self(Vec::new())
    }

    fn at(&self, key: (u64, u64)) -> Result<usize, usize> {
        self.0.binary_search_by_key(&key, |e| e.0)
    }

    /// Room for `n` entries, taken once.
    pub fn reserve(&mut self, n: usize) {
        if self.0.capacity() < n {
            self.0.reserve_exact(n - self.0.len());
        }
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn get(&self, key: (u64, u64)) -> Option<V> {
        self.at(key).ok().map(|i| self.0[i].1)
    }

    pub fn insert(&mut self, key: (u64, u64), value: V) {
        match self.at(key) {
            Ok(i) => self.0[i].1 = value,
            Err(i) => self.0.insert(i, (key, value)),
        }
    }

    pub fn remove(&mut self, key: (u64, u64)) {
        if let Ok(i) = self.at(key) {
            self.0.remove(i);
        }
    }

    pub fn retain(&mut self, keep: impl Fn(V) -> bool) {
        self.0.retain(|e| keep(e.1));
    }
}

/// One cache directory that outlives the processes using it.
#[derive(Clone, Debug)]
pub struct Disk {
    id: usize,
    path: PathBuf,
}

impl Disk {
    /// Track an existing directory tree, all of it durable as it stands.
    pub fn mount(dir: &Path) -> Disk {
        let seed = crate::random();
        inside(|| {
            let mut s = state();
            let id = s.volumes.len();
            let (nodes, journal, rng) = (Vec::new(), Vec::new(), Rng::new(seed));
            s.volumes.push(Volume { root: dir.to_path_buf(), nodes, journal, full: false, syncs: 0, fail_syncs: 0, fail_reads: 0, sync_failed: None, rng });
            s.adopt(id, dir);
            Disk { id, path: dir.to_path_buf() }
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Leave the tree in a state a power cut may leave. No live process may be using it.
    pub fn power_loss(&self) {
        inside(|| {
            let mut s = state();
            s.volumes[self.id].verify();
            s.volumes[self.id].cut();
            (s.volumes[self.id].fail_syncs, s.volumes[self.id].fail_reads) = (0, 0);
            s.forget(self.id);
            s.rebuild(self.id);
        });
    }

    /// What a file of the disk holds now, read by the simulator itself: no fault of the disk's applies.
    pub fn peek(&self, path: &std::path::Path) -> Option<Vec<u8>> {
        inside(|| std::fs::read(path).ok())
    }

    /// A new, empty disk in place of this one.
    pub fn wipe(&self) {
        inside(|| {
            let mut s = state();
            s.forget(self.id);
            empty(&self.path);
            let v = &mut s.volumes[self.id];
            v.nodes.clear();
            v.journal.clear();
            (v.full, v.fail_syncs, v.fail_reads) = (false, 0, 0);
            s.adopt(self.id, &self.path);
        });
    }

    /// Whether a write that needs a new block answers `ENOSPC`.
    pub fn set_full(&self, full: bool) {
        inside(|| state().volumes[self.id].full = full);
    }

    /// How many syncs this disk was asked for, over all its machine's lives.
    pub fn syncs(&self) -> u32 {
        inside(|| state().volumes[self.id].syncs)
    }

    /// The next `n` `fsync`/`fdatasync` answer `EIO`.
    pub fn fail_syncs(&self, n: u32) {
        inside(|| state().volumes[self.id].fail_syncs = n);
    }

    /// `f` is told of each sync that fails, on the thread that asked for it.
    pub fn on_sync_failed(&self, f: impl Fn(&Path) + Send + Sync + 'static) {
        inside(|| state().volumes[self.id].sync_failed = Some(Arc::new(f)));
    }

    /// Of the reads of this disk's files that follow, the seed picks `n` to answer `EIO`.
    pub fn fail_reads(&self, n: u32) {
        inside(|| state().volumes[self.id].fail_reads = n);
    }

    /// Flip one bit in each of `n` places of what is on the medium. A place is a file, any with bytes there equally likely (so that the small ones
    /// are not lost beside the data), then a byte of it. Says which file and byte each flip hit: fewer than `n` when the medium holds nothing.
    pub fn flip_bits(&self, n: u32) -> Vec<(PathBuf, u64)> {
        inside(|| {
            let mut s = state();
            let v = &mut s.volumes[self.id];
            (0..n).filter_map(|_| v.flip_bit()).collect()
        })
    }
}

/// Run `f` as the simulator: what it does to files is not itself simulated.
fn inside<R>(f: impl FnOnce() -> R) -> R {
    enter(|_| f()).expect("inside a simulation")
}

/// Every disk, and what the running processes hold open on them. Locked only between hooked calls: a thread parked or killed never holds it.
static STATE: Mutex<State> =
    Mutex::new(State { volumes: Vec::new(), dirs: Numbered::new(), fds: BTreeMap::new(), locks: Vec::new(), writing: Vec::new(), seq: 0, descriptions: 0, told: BTreeMap::new() });

pub(crate) fn state() -> MutexGuard<'static, State> {
    STATE.lock().expect("the disk's state is whole")
}

/// The locks of a killed process are free: the kernel closes what a dead process held, but ours keeps its descriptors open.
pub(crate) fn release(proc: Proc) {
    let mut state = state();
    state.locks.retain(|l| l.proc != proc);
    state.writing.retain(|&(p, _)| p != proc);
}

pub(crate) struct State {
    volumes: Vec<Volume>,
    /// Which directory of which disk an inode is, so a path is resolved by the kernel and not by us.
    pub dirs: Numbered<At>,
    pub fds: BTreeMap<i32, Open>,
    locks: Vec<Lock>,
    /// The files a buffered write of several hooked calls is in, and whose it is ([`crate::writing`]).
    pub writing: Vec<(Proc, At)>,
    /// Orders changes, so a sync covers what was written before it began and nothing later.
    seq: u64,
    descriptions: u64,
    /// The last write-back error each open file description was told of, or found when it opened.
    told: BTreeMap<u64, u32>,
}

/// A file or directory of a disk.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct At {
    pub disk: usize,
    pub node: usize,
}

#[derive(Clone, Copy)]
pub(crate) struct Open {
    pub at: At,
    /// The open file description, shared by duplicates: what `flock` locks belong to.
    pub description: u64,
}

struct Lock {
    at: At,
    /// The device and inode `/proc/locks` names it by.
    file: (u64, u64),
    description: u64,
    exclusive: bool,
    proc: Proc,
}

struct Volume {
    root: PathBuf,
    /// The root is node 0. Nodes are never freed: an unlinked file may come back after a power cut.
    nodes: Vec<Node>,
    journal: Vec<(u64, DirChange)>,
    full: bool,
    /// How many syncs were asked of it.
    syncs: u32,
    fail_syncs: u32,
    fail_reads: u32,
    sync_failed: Option<SyncFailed>,
    rng: Rng,
}

/// Told the file or directory whose sync failed, as a path from the root, before the caller is.
type SyncFailed = Arc<dyn Fn(&Path) + Send + Sync>;

type Names = BTreeMap<OsString, usize>;

enum Node {
    Dir {
        live: Names,
        durable: Names,
    },
    File {
        durable: Image,
        pending: Vec<(u64, Change)>,
        /// A failed sync left the real file holding bytes that are recorded nowhere else.
        lost: bool,
        errors: Errseq,
    },
}

/// Linux's `errseq_t` (`lib/errseq.c`): the write-back errors of one file, as each open file description is told them.
#[derive(Clone, Copy, Default)]
struct Errseq {
    count: u32,
    seen: bool,
}

impl Errseq {
    fn record(&mut self) {
        // Counted anew only once somebody has been told: until then whoever has not heard of the last one has not heard of this one.
        if self.seen || self.count == 0 {
            self.count += 1;
        }
        self.seen = false;
    }

    /// What a new description starts from: nothing, if no one has been told of the newest error yet.
    fn sample(self) -> u32 {
        if self.seen { self.count } else { 0 }
    }

    /// Whether there is an error `since` has not been told of; it is told now.
    fn check_and_advance(&mut self, since: &mut u32) -> bool {
        let news = *since != self.count;
        if news {
            (self.seen, *since) = (true, self.count);
        }
        news
    }
}

#[derive(Clone)]
pub(crate) enum DirChange {
    Set { dir: usize, name: OsString, node: usize },
    Remove { dir: usize, name: OsString },
    Move { dir: usize, name: OsString, to: usize, to_name: OsString },
}

pub(crate) enum Change {
    Write { off: u64, data: Box<[u8]> },
    /// `fallocate` punching or zeroing a range; `grow` if it may extend the file.
    Zero { off: u64, len: u64, grow: bool },
    Resize(u64),
    /// A size that only grows: preallocation, or what is left of a write whose sync failed.
    Extend(u64),
}

impl Change {
    fn size_after(&self, size: u64) -> u64 {
        match self {
            Change::Write { off, data } => size.max(off + data.len() as u64),
            Change::Zero { off, len, grow: true } => size.max(off + len),
            Change::Zero { grow: false, .. } => size,
            Change::Extend(to) => size.max(*to),
            Change::Resize(to) => *to,
        }
    }

    /// Keep the part of it before `end`, and return the part behind, if both have bytes.
    fn split_off(&mut self, end: u64) -> Option<Change> {
        let (from, to) = self.range()?;
        if end <= from || to <= end {
            return None;
        }
        match self {
            Change::Write { data, .. } => {
                let (before, behind) = data.split_at((end - from) as usize);
                let behind = Change::Write { off: end, data: behind.into() };
                *data = before.into();
                Some(behind)
            }
            Change::Zero { len, grow, .. } => {
                *len = end - from;
                Some(Change::Zero { off: end, len: to - end, grow: *grow })
            }
            Change::Resize(_) | Change::Extend(_) => None,
        }
    }

    /// The bytes it puts on the disk.
    fn range(&self) -> Option<(u64, u64)> {
        match self {
            Change::Write { off, data } => Some((*off, off + data.len() as u64)),
            Change::Zero { off, len, .. } => Some((*off, off + len)),
            Change::Resize(_) | Change::Extend(_) => None,
        }
    }

    /// Put the part of it between `from` and `to` on `image`.
    fn land(&self, image: &mut Image, from: u64, to: u64) {
        match self {
            Change::Write { off, data } => image.write(from, &data[(from - off) as usize..(to - off) as usize]),
            Change::Zero { grow, .. } => image.zero(from, if *grow { to } else { to.min(image.len) }),
            Change::Resize(_) | Change::Extend(_) => {}
        }
    }

    fn apply(&self, image: &mut Image) {
        if let Some((from, to)) = self.range() {
            self.land(image, from, to);
        }
        image.resize(self.size_after(image.len));
    }
}

/// A file's bytes, sparse.
#[derive(Clone, Default)]
struct Image {
    len: u64,
    pages: BTreeMap<u64, Box<[u8; PAGE as usize]>>,
}

impl Image {
    fn write(&mut self, off: u64, data: &[u8]) {
        let mut at = off;
        let mut data = data;
        while !data.is_empty() {
            let inner = (at % PAGE) as usize;
            let n = data.len().min(PAGE as usize - inner);
            self.pages.entry(at / PAGE).or_insert_with(|| Box::new([0; PAGE as usize]))[inner..inner + n].copy_from_slice(&data[..n]);
            at += n as u64;
            data = &data[n..];
        }
        self.len = self.len.max(at);
    }

    fn zero(&mut self, off: u64, end: u64) {
        if end <= off {
            return;
        }
        let touched: Vec<u64> = self.pages.range(off / PAGE..end.div_ceil(PAGE)).map(|(p, _)| *p).collect();
        for p in touched {
            let (from, to) = (off.max(p * PAGE), end.min((p + 1) * PAGE));
            if to - from == PAGE {
                self.pages.remove(&p);
            } else if let Some(page) = self.pages.get_mut(&p) {
                page[(from - p * PAGE) as usize..(to - p * PAGE) as usize].fill(0);
            }
        }
        self.len = self.len.max(end);
    }

    fn resize(&mut self, len: u64) {
        if len < self.len {
            self.zero(len, self.len);
            self.pages.retain(|p, _| p * PAGE < len);
        }
        self.len = len;
    }

    fn read_from(path: &Path) -> Image {
        let bytes = std::fs::read(path).expect("a file of the disk reads");
        let mut image = Image::default();
        for (i, page) in bytes.chunks(PAGE as usize).enumerate() {
            if page.iter().any(|b| *b != 0) {
                image.write(i as u64 * PAGE, page);
            }
        }
        image.len = bytes.len() as u64;
        image
    }

    fn bytes(&self) -> Vec<u8> {
        let mut out = vec![0; self.len as usize];
        for (p, page) in &self.pages {
            let at = (p * PAGE) as usize;
            let n = page.len().min(out.len() - at);
            out[at..at + n].copy_from_slice(&page[..n]);
        }
        out
    }

    fn create(&self, path: &Path) {
        let f = std::fs::File::create(path).expect("a file of the disk is created");
        f.set_len(self.len).expect("sized");
        for (p, page) in &self.pages {
            let n = PAGE.min(self.len - p * PAGE) as usize;
            f.write_all_at(&page[..n], p * PAGE).expect("written");
        }
    }
}

impl DirChange {
    fn touches(&self, node: usize) -> bool {
        match self {
            DirChange::Set { dir, .. } | DirChange::Remove { dir, .. } => *dir == node,
            DirChange::Move { dir, to, .. } => *dir == node || *to == node,
        }
    }

    fn apply(&self, nodes: &mut [Node], durable: bool) {
        let mut names = |dir: usize, f: &mut dyn FnMut(&mut Names)| match &mut nodes[dir] {
            Node::Dir { live, durable: d } => f(if durable { d } else { live }),
            Node::File { .. } => unreachable!("a directory change names a directory"),
        };
        match self {
            DirChange::Set { dir, name, node } => names(*dir, &mut |n| {
                n.insert(name.clone(), *node);
            }),
            DirChange::Remove { dir, name } => names(*dir, &mut |n| {
                n.remove(name);
            }),
            DirChange::Move { dir, name, to, to_name } => {
                let mut moved = None;
                names(*dir, &mut |n| moved = n.remove(name));
                let moved = moved.expect("what is renamed exists");
                names(*to, &mut |n| {
                    n.insert(to_name.clone(), moved);
                });
            }
        }
    }
}

impl Volume {
    fn flip_bit(&mut self) -> Option<(PathBuf, u64)> {
        // Every file that has a name now, once, with its pages that are on the medium and are still what a reader gets.
        let mut files: BTreeMap<usize, (PathBuf, Vec<(u64, u64)>)> = BTreeMap::new();
        let mut todo = vec![(self.root.clone(), 0)];
        while let Some((path, node)) = todo.pop() {
            match &self.nodes[node] {
                Node::Dir { live, .. } => todo.extend(live.iter().map(|(name, n)| (path.join(name), *n))),
                Node::File { durable, pending, .. } => {
                    let cut = pending.iter().filter_map(|(_, c)| if let Change::Resize(to) = c { Some(*to) } else { None });
                    let end = cut.fold(durable.len, u64::min);
                    let changed = |from: u64| pending.iter().filter_map(|(_, c)| c.range()).any(|(a, b)| a < from + PAGE && b > from);
                    let pages = durable.pages.keys().map(|p| p * PAGE).filter(|&at| at < end && !changed(at));
                    let pages: Vec<_> = pages.map(|at| (at, PAGE.min(end - at))).collect();
                    if !pages.is_empty() {
                        files.insert(node, (path, pages));
                    }
                }
            }
        }
        if files.is_empty() {
            return None;
        }
        let (node, (path, pages)) = files.iter().nth(self.rng.below(files.len())).expect("in range");
        let (at, len) = pages[self.rng.below(pages.len())];
        let at = at + self.rng.below(len as usize) as u64;
        let Node::File { durable, .. } = &mut self.nodes[*node] else { unreachable!("only files were collected") };
        let page = durable.pages.get_mut(&(at / PAGE)).expect("a page of the file");
        let byte = &mut page[(at % PAGE) as usize];
        *byte ^= 1 << self.rng.below(8);
        let file = std::fs::OpenOptions::new().write(true).open(path).expect("a file of the disk opens");
        file.write_all_at(&[*byte], at).expect("written");
        Some((path.clone(), at))
    }

    /// Panic if the tree is not what was recorded: something changed it through a call that is not simulated.
    fn verify(&self) {
        let mut todo = vec![(self.root.clone(), 0)];
        while let Some((path, node)) = todo.pop() {
            match &self.nodes[node] {
                Node::Dir { live, .. } => {
                    let entries = std::fs::read_dir(&path).expect("a directory of the disk lists");
                    let mut real: Vec<OsString> = entries.map(|e| e.expect("an entry").file_name()).collect();
                    real.sort();
                    let recorded: Vec<_> = live.keys().collect();
                    let at = path.display();
                    assert!(real.iter().eq(live.keys()), "simos: {at} changed behind the disk's back: holds {real:?}, recorded {recorded:?}");
                    todo.extend(live.iter().map(|(name, n)| (path.join(name), *n)));
                }
                Node::File { durable, pending, lost, .. } => {
                    let mut image = durable.clone();
                    pending.iter().for_each(|(_, c)| c.apply(&mut image));
                    let real = std::fs::read(&path).expect("a file of the disk reads");
                    let same = if *lost { real.len() as u64 == image.len } else { real == image.bytes() };
                    assert!(same, "simos: {} changed behind the disk's back", path.display());
                }
            }
        }
    }

    /// Decide what of the unsynced changes reached the disk, and make that the durable state.
    fn cut(&mut self) {
        let kept = self.rng.below(self.journal.len() + 1);
        for (_, change) in self.journal.drain(..).take(kept) {
            change.apply(&mut self.nodes, true);
        }
        let rng = &mut self.rng;
        for node in &mut self.nodes {
            match node {
                Node::Dir { live, durable } => live.clone_from(durable),
                Node::File { durable, pending, lost, errors } => {
                    survive(durable, pending, rng);
                    pending.clear();
                    *lost = false;
                    // The reboot forgets it: it is the page cache's, not the medium's.
                    *errors = Errseq::default();
                }
            }
        }
    }
}

/// What a file holds after a power cut: any of its unsynced data, under the size some prefix of its size changes gives it.
fn survive(image: &mut Image, pending: &[(u64, Change)], rng: &mut Rng) {
    let mut size = image.len;
    let sizes: Vec<(usize, u64)> = pending
        .iter()
        .enumerate()
        .filter_map(|(i, (_, c))| {
            let next = c.size_after(size);
            (std::mem::replace(&mut size, next) != next).then_some((i, next))
        })
        .collect();
    let kept = rng.below(sizes.len() + 1);
    let size = if kept == 0 { image.len } else { sizes[kept - 1].1 };
    let last_size_change = if kept == 0 { None } else { Some(sizes[kept - 1].0) };
    // The last change of each sector that reached the disk.
    let mut landed: BTreeMap<u64, usize> = BTreeMap::new();
    for (i, (_, change)) in pending.iter().enumerate() {
        let Some((from, to)) = change.range() else { continue };
        // Lost, whole, or torn: each sector on its own.
        let fate = rng.below(3);
        for (sector, ..) in sectors(from, to) {
            if fate == 1 || (fate == 2 && rng.below(2) == 1) {
                landed.insert(sector, i);
            }
        }
    }
    for (i, (_, change)) in pending.iter().enumerate() {
        if let Change::Resize(to) = change
            && last_size_change.is_some_and(|last| i <= last)
        {
            image.resize(*to);
        }
        let Some((from, to)) = change.range() else { continue };
        for (sector, from, to) in sectors(from, to) {
            if landed.get(&sector).is_some_and(|&last| i <= last) {
                change.land(image, from, to);
            }
        }
    }
    image.resize(size);
}

/// The sectors a range touches, with the part of the range in each.
fn sectors(from: u64, to: u64) -> impl Iterator<Item = (u64, u64, u64)> {
    (from / SECTOR..to.div_ceil(SECTOR)).map(move |s| (s, from.max(s * SECTOR), to.min((s + 1) * SECTOR)))
}

/// Remove everything under `dir`.
fn empty(dir: &Path) {
    for e in std::fs::read_dir(dir).expect("the disk lists") {
        let e = e.expect("an entry");
        if e.file_type().expect("a type").is_dir() {
            std::fs::remove_dir_all(e.path()).expect("removed");
        } else {
            std::fs::remove_file(e.path()).expect("removed");
        }
    }
}

fn identity(path: &Path) -> (u64, u64) {
    let m = std::fs::metadata(path).expect("a directory of the disk");
    (m.dev(), m.ino())
}

impl State {
    /// Record the tree at `dir` as the whole of disk `id`, durable.
    fn adopt(&mut self, id: usize, dir: &Path) {
        let node = self.volumes[id].nodes.len();
        if dir.is_dir() {
            self.volumes[id].nodes.push(Node::Dir { live: Names::new(), durable: Names::new() });
            self.dirs.insert(identity(dir), At { disk: id, node });
            let mut entries: Vec<_> = std::fs::read_dir(dir).expect("the disk lists").map(|e| e.expect("an entry")).collect();
            entries.sort_by_key(std::fs::DirEntry::file_name);
            for e in entries {
                let kind = e.file_type().expect("a type");
                assert!(kind.is_dir() || kind.is_file(), "simos: {} is neither a file nor a directory", e.path().display());
                let child = self.volumes[id].nodes.len();
                self.adopt(id, &e.path());
                let change = DirChange::Set { dir: node, name: e.file_name(), node: child };
                change.apply(&mut self.volumes[id].nodes, false);
                change.apply(&mut self.volumes[id].nodes, true);
            }
        } else {
            self.volumes[id].nodes.push(Node::File { durable: Image::read_from(dir), pending: Vec::new(), lost: false, errors: Errseq::default() });
        }
    }

    /// Drop what processes held of disk `id`: after a power cut or a new disk none of it exists.
    fn forget(&mut self, id: usize) {
        self.dirs.retain(|at| at.disk != id);
        self.fds.retain(|_, o| o.at.disk != id);
        self.locks.retain(|l| l.at.disk != id);
    }

    /// Write the durable tree of disk `id` out again.
    fn rebuild(&mut self, id: usize) {
        let v = &self.volumes[id];
        empty(&v.root);
        self.dirs.insert(identity(&v.root), At { disk: id, node: 0 });
        // A file with several names is written once and linked.
        let mut written: BTreeMap<usize, PathBuf> = BTreeMap::new();
        let mut todo = vec![(v.root.clone(), 0)];
        while let Some((path, node)) = todo.pop() {
            let Node::Dir { live, .. } = &v.nodes[node] else { unreachable!("only directories are queued") };
            for (name, &child) in live {
                let to = path.join(name);
                match &v.nodes[child] {
                    Node::Dir { .. } => {
                        std::fs::create_dir(&to).expect("a directory of the disk is created");
                        self.dirs.insert(identity(&to), At { disk: id, node: child });
                        todo.push((to, child));
                    }
                    Node::File { durable, .. } => match written.get(&child) {
                        Some(first) => std::fs::hard_link(first, &to).expect("linked"),
                        None => {
                            durable.create(&to);
                            written.insert(child, to);
                        }
                    },
                }
            }
        }
    }

    pub fn lookup(&self, dir: At, name: &std::ffi::OsStr) -> Option<At> {
        match &self.volumes[dir.disk].nodes[dir.node] {
            Node::Dir { live, .. } => live.get(name).map(|&node| At { disk: dir.disk, node }),
            Node::File { .. } => None,
        }
    }

    pub fn new_file(&mut self, disk: usize) -> usize {
        self.push_node(disk, Node::File { durable: Image::default(), pending: Vec::new(), lost: false, errors: Errseq::default() })
    }

    pub fn new_dir(&mut self, disk: usize) -> usize {
        self.push_node(disk, Node::Dir { live: Names::new(), durable: Names::new() })
    }

    fn push_node(&mut self, disk: usize, node: Node) -> usize {
        self.volumes[disk].nodes.push(node);
        self.volumes[disk].nodes.len() - 1
    }

    /// A directory change that happened.
    pub fn dir_change(&mut self, disk: usize, change: DirChange) {
        self.seq += 1;
        let v = &mut self.volumes[disk];
        change.apply(&mut v.nodes, false);
        v.journal.push((self.seq, change));
    }

    /// A change to a file that happened.
    pub fn file_change(&mut self, at: At, change: Change) {
        self.seq += 1;
        match &mut self.volumes[at.disk].nodes[at.node] {
            Node::File { pending, .. } => pending.push((self.seq, change)),
            Node::Dir { .. } => unreachable!("data is written to files"),
        }
    }

    pub fn open(&mut self, fd: i32, at: At) {
        self.descriptions += 1;
        self.fds.insert(fd, Open { at, description: self.descriptions });
        if let Node::File { errors, .. } = &self.volumes[at.disk].nodes[at.node] {
            self.told.insert(self.descriptions, errors.sample());
        }
    }

    /// `new` now names what `old` does (or nothing tracked).
    pub fn duplicate(&mut self, old: i32, new: i32) {
        self.close(new);
        if let Some(&o) = self.fds.get(&old) {
            self.fds.insert(new, o);
        }
    }

    pub fn close(&mut self, fd: i32) {
        let Some(o) = self.fds.remove(&fd) else { return };
        if !self.fds.values().any(|other| other.description == o.description) {
            self.locks.retain(|l| l.description != o.description);
            self.told.remove(&o.description);
        }
    }

    /// `flock(2)`: locks belong to the open file description, and converting one drops it first. Whether it was granted.
    pub fn flock(&mut self, o: Open, file: (u64, u64), lock: Option<bool>, proc: Proc) -> bool {
        self.locks.retain(|l| l.description != o.description);
        let Some(exclusive) = lock else { return true };
        if self.locks.iter().any(|l| l.at == o.at && (exclusive || l.exclusive)) {
            return false;
        }
        self.locks.push(Lock { at: o.at, file, description: o.description, exclusive, proc });
        true
    }

    /// Every lock held: whose, whether it is exclusive, and of which device and inode.
    pub fn locks(&self) -> impl Iterator<Item = (Proc, bool, (u64, u64))> {
        self.locks.iter().map(|l| (l.proc, l.exclusive, l.file))
    }

    pub fn is_full(&self, disk: usize) -> bool {
        self.volumes[disk].full
    }

    /// Whether this read is one of those that fail.
    pub fn read_fails(&mut self, disk: usize) -> bool {
        let v = &mut self.volumes[disk];
        let fails = v.fail_reads > 0 && v.rng.below(4) == 0;
        v.fail_reads -= u32::from(fails);
        fails
    }

    /// A sync begins: what it covers, how long it takes (0.1 to 10 ms), and whether it fails.
    pub fn sync_begins(&mut self, disk: usize) -> (u64, u64, bool) {
        let v = &mut self.volumes[disk];
        v.syncs += 1;
        let fails = v.fail_syncs > 0;
        v.fail_syncs -= u32::from(fails);
        (self.seq, 100_000 + v.rng.next() % 9_900_000, fails)
    }

    /// Whom to tell that the sync of `path` failed, and its path from the root.
    pub fn sync_failed(&self, disk: usize, path: &Path) -> Option<(SyncFailed, PathBuf)> {
        let v = &self.volumes[disk];
        let root = v.root.canonicalize().expect("the root is there");
        Some((v.sync_failed.clone()?, path.strip_prefix(root).expect("a file of this disk").to_path_buf()))
    }

    /// The sync through `o` of the file up to `end` that began at `covers` is over; `fails` if writing back did. Whether it answers `EIO`.
    pub fn sync_ends(&mut self, o: Open, covers: u64, end: u64, fails: bool) -> bool {
        let at = o.at;
        let mut eio = fails;
        let v = &mut self.volumes[at.disk];
        match &mut v.nodes[at.node] {
            Node::File { durable, pending, lost, errors } => {
                if fails {
                    errors.record();
                }
                eio = errors.check_and_advance(self.told.entry(o.description).or_default());
                let later = pending.split_off(pending.partition_point(|(seq, _)| *seq <= covers));
                let mut begun = Vec::with_capacity(pending.len());
                for (seq, mut c) in pending.drain(..) {
                    let behind = c.split_off(end);
                    begun.push((seq, c));
                    begun.extend(behind.map(|c| (seq, c)));
                }
                let behind = |c: &Change| c.range().is_some_and(|(from, _)| from >= end);
                if fails {
                    let mut size = durable.len;
                    for (_, c) in &mut begun {
                        let next = c.size_after(size);
                        if c.range().is_some() && !behind(c) {
                            *c = Change::Extend(next);
                            *lost = true;
                        }
                        size = next;
                    }
                } else {
                    let mut left: Vec<(u64, Change)> = Vec::new();
                    for (seq, c) in begun {
                        if behind(&c) {
                            left.push((seq, c));
                            continue;
                        }
                        // What a cut took off the file is not written back later.
                        if let Change::Resize(to) = c {
                            left.iter_mut().for_each(|(_, c)| drop(c.split_off(to)));
                            left.retain(|(_, c)| c.range().is_some_and(|(from, _)| from < to));
                        }
                        c.apply(durable);
                    }
                    begun = left;
                }
                begun.extend(later);
                *pending = begun;
            }
            Node::Dir { .. } => {
                if let Some(last) = v.journal.iter().rposition(|(seq, c)| !fails && *seq <= covers && c.touches(at.node)) {
                    for (_, c) in v.journal.drain(..=last) {
                        c.apply(&mut v.nodes, true);
                    }
                }
            }
        }
        eio
    }
}
