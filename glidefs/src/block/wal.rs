#![allow(
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation
)]
//! Write-Ahead Log for crash recovery.
//!
//! Append-only log on local SSD. Each entry records which chunk was modified
//! (metadata only — no block data). On recovery, block data is re-read from the
//! SSD cache file and re-hashed. Each entry has a CRC32 trailer so replay can
//! detect and discard a torn final write. Truncated after each block map
//! persistence (~5s).
//!
//! # Concurrency Model
//!
//! Uses O_APPEND for lock-free concurrent appends. The kernel's inode rwsem
//! serializes all `write()` calls on the fd, guaranteeing no interleaving of
//! bytes between concurrent writers. An `RwLock<()>` provides mutual exclusion
//! between appends (read guard) and truncation (write guard) — truncation is
//! rare (~5s).

use std::fs::{File, OpenOptions};
use std::os::unix::fs::MetadataExt;
use std::io::{self, Read, Seek, SeekFrom};
use std::os::unix::io::{AsRawFd, RawFd};
use std::path::{Path, PathBuf};

use glidefs_kernels::wal_lock::{self, Hold, Mode, Slot};
use parking_lot::RwLock;

/// Both slots must refer to their current directory entries, including
/// when an opener was descheduled between open(2) and flock(2) during a
/// purge. A descriptor on an unlinked inode no longer protects the name.
fn recheck_lock(file: &File, path: &Path, mode: Mode, acquired: bool) -> io::Result<Slot> {
    let held = file.metadata()?;
    let named = std::fs::symlink_metadata(path)?;
    Ok(wal_lock::observe(
        held.nlink() == 1,
        named.is_file(),
        held.dev() == named.dev(),
        held.ino() == named.ino(),
        acquired,
        !acquired && mode == Mode::Passive && parent_holds(file)?,
    ))
}

fn lock_slot(path: &Path) -> io::Result<(File, bool)> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    let locked = match file.try_lock() {
        Ok(()) => true,
        Err(std::fs::TryLockError::WouldBlock) => false,
        Err(err) => return Err(err.into()),
    };
    Ok((file, locked))
}

/// A cold owner and a purger each have to acquire both slots. A passive
/// successor takes the free slot while the predecessor still owns the
/// other, retaining exclusion through activation or an aborted warm.
struct Slots {
    primary: File,
    alternate: File,
}

impl Slots {
    fn acquire(path: &Path, mode: Mode) -> io::Result<(Self, Hold)> {
        let first_path = path.with_extension("wal.lock");
        let second_path = path.with_extension("wal.handoff.lock");
        let (primary, got_primary) = lock_slot(&first_path)?;
        let (alternate, got_alternate) = lock_slot(&second_path)?;
        // Check the contended slot only after taking the free one. Otherwise
        // the parent could exit and a new cold owner take its place in between.
        let first = recheck_lock(&primary, &first_path, mode, got_primary)?;
        let second = recheck_lock(&alternate, &second_path, mode, got_alternate)?;
        let hold = wal_lock::claim(mode, first, second);
        if hold == Hold::Refuse {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        if mode != Mode::Purge && second == Slot::Acquired {
            // Leave the parent's diagnostic PID untouched on a return to
            // primary in case the handoff aborts.
            record_pid(&primary)?;
        }
        Ok((Self { primary, alternate }, hold))
    }
}

/// An owner may replace the WAL inode during recovery. Even another open
/// from this process must wait until the previous cache has closed.
pub(crate) struct WalLease {
    path: PathBuf,
    slot: File,
    held: glidefs_kernels::boot_sweep::Held,
}

impl WalLease {
    pub(crate) fn acquire(path: &Path, passive: bool) -> io::Result<Self> {
        let mode = if passive { Mode::Passive } else { Mode::Cold };
        let (slots, hold) = Slots::acquire(path, mode)?;
        let slot = match hold {
            Hold::Primary => slots.primary,
            Hold::Alternate => slots.alternate,
            _ => return Err(io::ErrorKind::WouldBlock.into()),
        };
        // A cold open that was not refused took BOTH lockfiles (`wal_lock::claim`: a `Parent` slot is held only by a `Passive` open), so no other process
        // writes the export's files; a passive open's predecessor still does.
        let held = if passive { glidefs_kernels::boot_sweep::Held::Shared } else { glidefs_kernels::boot_sweep::Held::Exclusive };
        Ok(Self { path: path.to_owned(), slot, held })
    }

    /// What this lease holds of the export's files: `Exclusive` for a cold open (`boot_sweep::removes` sweeps only then).
    pub(crate) fn held(&self) -> glidefs_kernels::boot_sweep::Held {
        self.held
    }

    pub(crate) fn open(self) -> io::Result<Wal> {
        Wal::open_locked(&self.path, self.slot)
    }
}

/// Hold both slots through removal of local data and remote state. On any
/// failure the lockfiles stay available for retry. Release the primary
/// name last, after the final operation that could affect a new owner.
pub(crate) struct WalPurge {
    path: PathBuf,
    slots: Slots,
}

impl WalPurge {
    pub(crate) fn acquire(path: PathBuf) -> io::Result<Self> {
        let (slots, Hold::Both) = Slots::acquire(&path, Mode::Purge)? else {
            return Err(io::ErrorKind::WouldBlock.into());
        };
        Ok(Self { path, slots })
    }

    pub(crate) fn finish(self) -> io::Result<()> {
        let primary = self.path.with_extension("wal.lock");
        let alternate = self.path.with_extension("wal.handoff.lock");
        // Revalidate both grants before removing either name. These
        // descriptors have been exclusively locked since acquire().
        let first = recheck_lock(&self.slots.primary, &primary, Mode::Purge, true)?;
        let second = recheck_lock(&self.slots.alternate, &alternate, Mode::Purge, true)?;
        if wal_lock::claim(Mode::Purge, first, second) != Hold::Both {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        std::fs::remove_file(alternate)?;
        std::fs::remove_file(primary)
    }
}

fn record_pid(file: &File) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    let owner = format!("{}\n", std::process::id());
    file.write_all_at(owner.as_bytes(), 0)?;
    file.set_len(owner.len() as u64)
}

/// Only used on the warm path. Verify the kernel's actual exclusive
/// flock owner against the direct parent. A stale PID in either file
/// cannot authorize a handoff. Missing procfs visibility fails closed.
fn parent_holds(file: &File) -> io::Result<bool> {
    let status = std::fs::read_to_string("/proc/self/status")?;
    let Some(parent) = status.lines().find_map(|s| s.strip_prefix("PPid:")) else {
        return Ok(false);
    };
    let meta = file.metadata()?;
    let dev = meta.dev();
    let inode = format!("{:02x}:{:02x}:{}", libc::major(dev), libc::minor(dev), meta.ino());
    let fields = ["FLOCK", "ADVISORY", "WRITE", parent.trim(), &inode, "0", "EOF"];
    Ok(std::fs::read_to_string("/proc/locks")?
        .lines()
        .any(|s| s.split_ascii_whitespace().skip(1).eq(fields)))
}

/// What a WAL replay found.
#[derive(Debug, Default)]
pub struct Replay {
    pub entries: Vec<WalEntry>,
    /// Bad records no completed WAL sync covered, dropped (`durability::wal_record_verdict`).
    pub torn_tails: u64,
    /// Bad records a completed WAL sync covered: the open must refuse (`durability::recover_plan`).
    pub corrupt_records: u64,
    /// Intact records after a power loss that no durable marker covers: their data may not have reached the disk, so they mark no block
    /// (`durability::replay_action`).
    pub untrusted_records: u64,
    /// The highest sequence among every intact record (markers' bound excluded): the sequence counter restarts above it.
    pub max_seq_seen: u64,
    /// The highest `trusted_below` among the intact markers: the sequences below it are covered.
    pub trusted_below: u64,
}

/// The `block_index` of a marker record: a marker names no block; its `sequence` field is the `trusted_below` bound.
pub const MARKER_BLOCK: u64 = u64::MAX;

/// Corrupt (covered, bad-CRC) WAL records seen by any replay in this process: a counted error, never a silent skip.
pub static CORRUPT_RECORDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Size of one V2 WAL record: `[magic:u32][session:u32][block_index:u64][sequence:u64][syncs_started:u32][syncs_done:u32][crc32:u32]`, all LE,
/// the CRC over the first 32 bytes. `syncs_started` and `syncs_done` are the WAL syncs begun and completed when the record was appended
/// (the witness `durability::wal_record_verdict` reads); `session` names the `Wal` that appended it, so counters of different opens are
/// never compared.
pub const WAL_RECORD_BYTES: usize = 36;
const WAL_MAGIC: u32 = 0x3257_4c47; // "GLW2"

/// The V2 file header, written when the file is created and kept by every truncate (`WAL_HEADER_BYTES`): the version is in the file, decided by
/// `durability::wal_format`, never guessed from a record size. A file without it is a previous release's (V1).
pub const WAL_HEADER: [u8; 8] = *b"GLWAL\0v2";
pub const WAL_HEADER_BYTES: usize = WAL_HEADER.len();

/// A single WAL entry: records that a chunk was modified.
///
/// Block data is NOT stored in the WAL — on recovery, the SSD cache file
/// is the source of truth for block contents (the SSD pwrite always completes
/// before the WAL append).
///
/// Used for replay (deserialized from WAL file).
#[derive(Debug, Clone)]
pub struct WalEntry {
    pub block_index: u64,
    pub sequence: u64,
}

/// Serialize one WAL record into the buffer, its session and sync counters zero and its CRC unset: `Wal::append_batch` fills both under its
/// read guard, at the moment the record is appended.
pub fn serialize_entry(buf: &mut Vec<u8>, block_index: u64, sequence: u64) {
    buf.extend_from_slice(&WAL_MAGIC.to_le_bytes());
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&block_index.to_le_bytes());
    buf.extend_from_slice(&sequence.to_le_bytes());
    buf.extend_from_slice(&[0u8; 12]);
}

/// Seal records with no sync witness (session 0, counters 0): for entries rewritten after a recovery, which are durable already.
pub fn seal_records_without_witness(buf: &mut [u8]) {
    for rec in buf.chunks_exact_mut(WAL_RECORD_BYTES) {
        seal_record(rec, 0, 0, 0);
    }
}

fn seal_record(rec: &mut [u8], session: u32, started: u32, done: u32) {
    rec[4..8].copy_from_slice(&session.to_le_bytes());
    rec[24..28].copy_from_slice(&started.to_le_bytes());
    rec[28..32].copy_from_slice(&done.to_le_bytes());
    let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32Iscsi);
    hasher.update(&rec[..32]);
    let crc = hasher.finalize() as u32;
    rec[32..36].copy_from_slice(&crc.to_le_bytes());
}

/// What one read of a V2 record found.
enum Entry {
    Eof,
    Intact(Intact),
    /// A complete record that fails its CRC; `zero` when it is all zero bytes (a hole).
    Bad { zero: bool },
}

/// An intact record read back.
struct Intact {
    entry: WalEntry,
    session: u32,
    started: u32,
    done: u32,
}

/// Append-only write-ahead log backed by a file on local SSD.
///
/// Uses O_APPEND for lock-free concurrent appends. Multiple threads can call
/// `append_batch()` concurrently — the kernel serializes the writes. An
/// internal `RwLock<()>` ensures `truncate()` has exclusive access (blocks
/// concurrent appends during the truncate window).
pub struct Wal {
    /// O_APPEND file descriptor for atomic appends: the last of `files`. Swapped (under the write guard) when a previous release's WAL is
    /// rewritten as V2; a retired descriptor stays open until the `Wal` drops, so a `sync` that read it just before the swap is still valid.
    fd: std::sync::atomic::AtomicI32,
    /// Owns every fd this `Wal` has used so they get closed on drop.
    files: parking_lot::Mutex<Vec<File>>,
    /// `durability::WalFormat` of the file now: V1 (a previous release's, read-only until the first append or truncate) or V2.
    format_v2: std::sync::atomic::AtomicBool,
    /// This open rewrote a previous release's WAL as V2 (a rename), and whether the directory fsync that makes the rename durable has
    /// succeeded. `durability::wal_append_gate` holds every append until it has.
    rewrote: std::sync::atomic::AtomicBool,
    swap_dir_synced: std::sync::atomic::AtomicBool,
    _owner: File,
    /// RwLock: read = append (concurrent), write = truncate (exclusive).
    guard: RwLock<()>,
    /// The highest `trusted_below` this open appended since the WAL was last emptied (reset under the write guard, with the markers it empties).
    marker_below: std::sync::atomic::AtomicU64,
    /// Names this open: the records it appends carry it, so counters of different opens are never compared.
    session: u32,
    /// WAL syncs begun and completed by this open. A sync is counted as begun under the write guard, so no append samples the counters
    /// between a sync being counted and the append landing: a record's `started` is at least the syncs that began before it was appended.
    syncs_started: std::sync::atomic::AtomicU32,
    syncs_done: std::sync::atomic::AtomicU32,
    #[allow(dead_code)]
    path: PathBuf,
    /// Test-only fault injection: every append fails while set.
    #[cfg(feature = "test-utils")]
    fail_appends: std::sync::atomic::AtomicBool,
}

// SAFETY: Wal only exposes:
// - append_batch(): O_APPEND write() under read guard — kernel serializes
// - sync()/flush(): fdatasync — thread-safe on an fd
// - truncate(): ftruncate under exclusive write guard
// The RawFd is derived from the owned File and never used for seek-based I/O.
unsafe impl Sync for Wal {}

impl Wal {
    /// Open an existing WAL file for appending, or create a new one.
    ///
    /// Direct opens require exclusive ownership before any mutation.
    pub fn open(path: &Path) -> io::Result<Self> {
        WalLease::acquire(path, false)?.open()
    }

    fn open_locked(path: &Path, owner: File) -> io::Result<Self> {
        // Open the data file (O_APPEND for atomic appends).
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .append(true)
            .open(path)?;
        let fd = file.as_raw_fd();
        // The format is decided by the kernel from the file's length and header; a new file gets the V2 header now.
        let (len, header_is_v2) = Self::probe_header(&file)?;
        let format = glidefs_kernels::durability::wal_format(len, header_is_v2);
        if len == 0 {
            // No fsync of its own: the header is written before any record, in this file, so the WAL fdatasync that makes the first record
            // durable (a FLUSH, `Wal::sync`) flushes the header with it; a crash before that has no acknowledged record to lose. The file's
            // directory entry is covered by the cache's directory epoch (`CacheInner::dir_epoch`), synced by the first FLUSH.
            // SAFETY: `fd` is the valid O_APPEND descriptor just opened; the buffer is a live constant.
            let w = unsafe { libc::write(fd, WAL_HEADER.as_ptr().cast(), WAL_HEADER.len()) };
            if w != WAL_HEADER.len() as isize {
                return Err(io::Error::other("could not write the WAL header"));
            }
        }

        Ok(Wal {
            fd: std::sync::atomic::AtomicI32::new(fd),
            files: parking_lot::Mutex::new(vec![file]),
            format_v2: std::sync::atomic::AtomicBool::new(format == glidefs_kernels::durability::WalFormat::V2),
            rewrote: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "test-utils")]
            fail_appends: std::sync::atomic::AtomicBool::new(false),
            swap_dir_synced: std::sync::atomic::AtomicBool::new(false),
            marker_below: std::sync::atomic::AtomicU64::new(0),
            _owner: owner,
            guard: RwLock::new(()),
            session: {
                let nanos = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.subsec_nanos() ^ (d.as_secs() as u32));
                nanos ^ std::process::id().rotate_left(16)
            },
            syncs_started: std::sync::atomic::AtomicU32::new(0),
            syncs_done: std::sync::atomic::AtomicU32::new(0),
            path: path.to_path_buf(),
        })
    }

    fn fd(&self) -> RawFd {
        self.fd.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The file's length and whether it starts with the V2 header.
    fn probe_header(file: &File) -> io::Result<(u64, bool)> {
        use std::os::unix::fs::FileExt;
        Self::probe_header_with(file.metadata()?.len(), |buf| file.read_exact_at(buf, 0))
    }

    /// `probe_header` over a length and a reader of the first bytes. A header that cannot be READ is an error, never "not V2": a file read as a
    /// previous release's WAL is rewritten by the first append (`upgrade_to_v2_locked`) with that release's decoder, which drops every record of a V2 file.
    fn probe_header_with(len: u64, read_header: impl FnOnce(&mut [u8]) -> io::Result<()>) -> io::Result<(u64, bool)> {
        let mut header = [0u8; WAL_HEADER_BYTES];
        if len < WAL_HEADER_BYTES as u64 {
            return Ok((len, false));
        }
        let read = read_header(&mut header);
        if cfg!(feature = "mut_wal_header_read_error_is_v1") {
            return Ok((len, read.is_ok() && header == WAL_HEADER));
        }
        read?;
        Ok((len, header == WAL_HEADER))
    }

    /// Whether the file is V2 now: false for a previous release's WAL not yet rewritten.
    pub fn is_v2(&self) -> bool {
        self.format_v2.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Rewrite a previous release's (V1) WAL as V2: its entries, read with that release's decoder, sealed as V2 records after the header, in
    /// a temp file that is synced and renamed over the WAL, then the descriptor swapped. Under the write guard, so no append or truncate
    /// interleaves. The caller (the first append) runs only once the previous release's process is gone (handoff cutover) or never held it.
    fn upgrade_to_v2_locked(&self) -> io::Result<()> {
        if self.is_v2() {
            return Ok(());
        }
        let entries = v1::replay(&self.path, 0)?;
        let mut buf = Vec::with_capacity(WAL_HEADER_BYTES + entries.len() * WAL_RECORD_BYTES);
        buf.extend_from_slice(&WAL_HEADER);
        let mut records = Vec::with_capacity(entries.len() * WAL_RECORD_BYTES);
        for e in &entries {
            serialize_entry(&mut records, e.block_index, e.sequence);
        }
        seal_records_without_witness(&mut records);
        buf.extend_from_slice(&records);
        let tmp = self.path.with_extension("wal.v2tmp");
        // The rewrite's temporary is the export's own (`{name}.wal.v2tmp`): a crash leaves it for the next cold open's sweep (`local_tmp::sweep_strays`).
        let (dir, export) = (self.path.parent().unwrap_or(Path::new(".")), self.path.file_stem().and_then(|n| n.to_str()).unwrap_or_default());
        let own = tmp
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| glidefs_kernels::local_files::own_file(export, n))
            .ok_or_else(|| io::Error::other("the WAL's rewrite temporary is not a file of its export"))?;
        {
            use std::io::Write;
            let mut f = File::create(&tmp)?;
            f.write_all(&buf)?;
            f.sync_all()?;
        }
        // Before the rename any error fails the upgrade and keeps the V1 file untouched. After it both files hold every entry (the temp file was
        // synced), so the swap completes whatever the directory fsync does, and `durability::wal_append_gate` keeps every append unacknowledged
        // until that fsync has succeeded: an append acknowledged through the new file while the rename is unsynced would be lost with it if a
        // crash brought the old file back.
        crate::block::local_tmp::commit(dir, &own, &self.path)?;
        let file = OpenOptions::new().read(true).append(true).open(&self.path)?;
        self.fd.store(file.as_raw_fd(), std::sync::atomic::Ordering::Release);
        self.files.lock().push(file);
        self.format_v2.store(true, std::sync::atomic::Ordering::Release);
        self.rewrote.store(true, std::sync::atomic::Ordering::Release);
        self.swap_dir_synced.store(false, std::sync::atomic::Ordering::Release);
        tracing::info!(entries = entries.len(), "rewrote a previous release's WAL as V2");
        self.sync_parent_dir()
    }

    /// fsync the WAL's directory (under the write guard): the rewrite's rename is durable once it succeeds. Any error is returned.
    fn sync_parent_dir(&self) -> io::Result<()> {
        let dir = self.path.parent().ok_or_else(|| io::Error::other("WAL path has no parent directory"))?;
        File::open(dir)?.sync_all()?;
        self.swap_dir_synced.store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// Empty the WAL (under the write guard): V2 keeps its header; a V1 file (its entries covered by whatever the caller persisted) becomes an
    /// empty V2 file.
    fn reset_locked(&self) -> io::Result<()> {
        self.marker_below.store(0, std::sync::atomic::Ordering::Release);
        if self.is_v2() {
            // SAFETY: `fd` is a valid open descriptor; appends are excluded by the caller's write guard.
            if unsafe { libc::ftruncate(self.fd(), WAL_HEADER_BYTES as libc::off_t) } != 0 {
                return Err(io::Error::last_os_error());
            }
            return Ok(());
        }
        // SAFETY: as above.
        if unsafe { libc::ftruncate(self.fd(), 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: as above; the buffer is a live constant.
        let w = unsafe { libc::write(self.fd(), WAL_HEADER.as_ptr().cast(), WAL_HEADER.len()) };
        if w != WAL_HEADER.len() as isize {
            return Err(io::Error::other("could not write the WAL header"));
        }
        self.format_v2.store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// Append a pre-serialized batch of WAL entries to the log.
    ///
    /// Takes a read guard (concurrent with other appends, exclusive with
    /// truncation). Issues a single `write()` syscall — atomic under
    /// O_APPEND because the kernel holds the inode rwsem for the duration.
    ///
    /// The `buf` should contain one or more entries serialized via
    /// `serialize_entry()`.
    /// Test-only: make every append fail (or stop failing).
    #[cfg(feature = "test-utils")]
    pub fn set_fail_appends(&self, on: bool) {
        self.fail_appends.store(on, std::sync::atomic::Ordering::Release);
    }

    pub fn append_batch(&self, buf: &mut [u8]) -> io::Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        #[cfg(feature = "test-utils")]
        if self.fail_appends.load(std::sync::atomic::Ordering::Acquire) {
            return Err(io::Error::other("injected WAL append failure"));
        }
        self.prepare_append()?;
        let _guard = self.guard.read();
        self.write_sealed_locked(buf)
    }

    /// What an append waits for before it takes the read guard: a previous release's WAL rewritten as V2, and the rewrite's rename durable.
    fn prepare_append(&self) -> io::Result<()> {
        use glidefs_kernels::durability::{SwapGate, wal_append_gate};
        if !self.is_v2() {
            let _w = self.guard.write();
            self.upgrade_to_v2_locked()?;
        }
        // No append is acknowledged through a rewritten WAL before the rewrite's rename is durable.
        if wal_append_gate(
            self.rewrote.load(std::sync::atomic::Ordering::Acquire),
            self.swap_dir_synced.load(std::sync::atomic::Ordering::Acquire),
        ) == SwapGate::SyncDirFirst
        {
            let _w = self.guard.write();
            if !self.swap_dir_synced.load(std::sync::atomic::Ordering::Acquire) {
                self.sync_parent_dir()?;
            }
        }
        Ok(())
    }

    /// Seal and write whole records, under the read guard the caller holds.
    fn write_sealed_locked(&self, buf: &mut [u8]) -> io::Result<()> {
        debug_assert_eq!(buf.len() % WAL_RECORD_BYTES, 0, "a batch is whole records");
        // Sampled under the read guard: `sync` counts itself as begun under the write guard, so no sync begins between this sample and the
        // write below.
        let started = self.syncs_started.load(std::sync::atomic::Ordering::Acquire);
        let done = self.syncs_done.load(std::sync::atomic::Ordering::Acquire);
        for rec in buf.chunks_exact_mut(WAL_RECORD_BYTES) {
            seal_record(rec, self.session, started, done);
        }

        // O_APPEND write: single syscall, no retry loop.
        // Short writes cannot be retried with O_APPEND because each write()
        // atomically seeks to EOF — a retry would append at the new EOF,
        // leaving a gap of partial data. For regular files, write() of
        // small buffers (< page size) should never short-write.
        // SAFETY: `self.fd` is a valid open O_APPEND descriptor owned by
        // `Wal` for its entire lifetime (closed only in `Drop`). The read
        // guard the caller holds excludes concurrent `truncate`. `buf`/`buf.len()`
        // describe a live, initialized slice; the kernel only reads from it.
        let written =
            unsafe { libc::write(self.fd(), buf.as_ptr() as *const libc::c_void, buf.len()) };
        if written < 0 {
            return Err(io::Error::last_os_error());
        }
        let written = written as usize;
        if written != buf.len() {
            return Err(io::Error::other(format!(
                "WAL short write: expected {} bytes, wrote {}",
                buf.len(),
                written
            )));
        }

        Ok(())
    }

    /// Append a FLUSH's marker: every record with a sequence below `next_seq` had its data written before the data sync this FLUSH has just
    /// completed, so recovery may trust those records (`durability::replay_action`). `durability::flush_marker` decides under the read guard
    /// (an emptying of the WAL cannot fall between the decision and the append) and appends nothing when an earlier marker already covers it.
    /// Call it after the data syncs, before [`sync`](Self::sync).
    pub fn append_marker(&self, next_seq: u64) -> io::Result<()> {
        use glidefs_kernels::durability::flush_marker;
        self.prepare_append()?;
        let _guard = self.guard.read();
        let Some(below) = flush_marker(next_seq, self.marker_below.load(std::sync::atomic::Ordering::Acquire)) else {
            return Ok(());
        };
        let mut rec = Vec::with_capacity(WAL_RECORD_BYTES);
        serialize_entry(&mut rec, MARKER_BLOCK, below);
        self.write_sealed_locked(&mut rec)?;
        self.marker_below.fetch_max(below, std::sync::atomic::Ordering::AcqRel);
        Ok(())
    }

    /// Sync the WAL file to stable storage.
    ///
    /// Thread-safe — fsync/fdatasync operates on kernel state, not userspace buffers.
    /// Uses fdatasync on Linux (skips metadata update), fsync on other platforms.
    pub fn sync(&self) -> io::Result<()> {
        {
            // Counted as begun before the fdatasync, under the write guard: see `syncs_started`.
            let _guard = self.guard.write();
            self.syncs_started.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
        // SAFETY: `self.fd` is a valid open descriptor owned by `Wal` for its
        // lifetime; fdatasync/fsync only operate on kernel state for that fd
        // and take no userspace buffer, so they are safe to call concurrently.
        #[cfg(target_os = "linux")]
        let ret = unsafe { libc::fdatasync(self.fd()) };
        #[cfg(not(target_os = "linux"))]
        let ret = unsafe { libc::fsync(self.fd()) };
        if ret != 0 {
            return Err(io::Error::last_os_error());
        }
        self.syncs_done.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Ok(())
    }

    /// Flush kernel buffers (no-op for direct write() — included for API
    /// symmetry with the old BufWriter-based WAL).
    ///
    /// With O_APPEND + direct write(), data goes straight to the kernel
    /// page cache on each write() call. There's no userspace buffer to flush.
    /// This method exists so callers don't need to know the implementation.
    pub fn flush(&self) -> io::Result<()> {
        // No-op: write() already pushed data to kernel page cache.
        // The old BufWriter needed an explicit flush; we don't.
        Ok(())
    }

    /// The WAL's length in bytes now (no guard taken): a checkpoint compares it across its snapshot to know nothing was appended meanwhile.
    pub fn len(&self) -> io::Result<u64> {
        // SAFETY: `self.fd` is a valid open descriptor owned by `Wal`; `st` is a zeroed out-parameter fstat fills.
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstat(self.fd(), &mut st) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(u64::try_from(st.st_size).unwrap_or(0))
    }

    /// Truncate the WAL to zero length.
    ///
    /// Takes an exclusive write guard, blocking all concurrent appends.
    /// This is called by the checkpoint path (~every 5 seconds).
    pub fn truncate(&self) -> io::Result<()> {
        let _guard = self.guard.write();

        self.reset_locked()
    }

    /// Truncate the WAL to zero length only if `still_covered()` holds while
    /// no append can run. Returns whether it truncated.
    ///
    /// The predicate runs under the exclusive guard, so an append that has
    /// already taken its sequence number but not yet reached `append_batch`
    /// is ordered after this truncate, and one that already appended makes
    /// the predicate see a newer sequence.
    pub fn truncate_if(&self, still_covered: impl FnOnce() -> bool) -> io::Result<bool> {
        let _guard = self.guard.write();
        if !still_covered() {
            return Ok(false);
        }
        self.reset_locked()?;
        Ok(true)
    }

    /// Run `f` with appends excluded, then truncate the WAL to zero length.
    /// Every entry written before `f` ran is covered by whatever `f` persisted;
    /// none can be appended while it runs. The truncate is skipped if `f` fails or
    /// `still_ok()` (checked last, under the guard) is false.
    pub fn exclusive_then_truncate<R>(
        &self,
        f: impl FnOnce() -> io::Result<R>,
        still_ok: impl FnOnce() -> bool,
    ) -> io::Result<R> {
        let _guard = self.guard.write();
        let r = f()?;
        if !still_ok() {
            return Ok(r);
        }
        self.reset_locked()?;
        Ok(r)
    }

    /// Replay a WAL file, returning entries with sequence > min_sequence.
    ///
    /// Returns `Ok(vec![])` if the file does not exist. A torn last record is discarded; a record that fails its CRC with more of the file
    /// after it is an error (`replay_outcome`).
    pub fn replay(path: &Path, min_sequence: u64) -> io::Result<Vec<WalEntry>> {
        // No power loss between the writes and this replay (a handoff's tail replay): every intact record marks its block.
        let outcome = Self::replay_outcome(path, min_sequence, false)?;
        if outcome.corrupt_records > 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WAL record with a bad CRC that is not the tail",
            ));
        }
        Ok(outcome.entries)
    }

    /// Every record of a V2 WAL, in file order: intact (with its counters) or bad (complete or short), and what each bad one looked like.
    /// A read error that is not a short record fails the replay (`flushing_file::replay_read_verdict`).
    fn read_slots(reader: &mut impl Read) -> io::Result<(Vec<(bool, Option<Intact>)>, std::collections::HashMap<usize, bool>)> {
        use std::collections::HashMap;
        // Every record, in file order: intact (with its counters) or bad (complete or short).
        let mut slots: Vec<(bool, Option<Intact>)> = Vec::new();
        // What a bad record looked like, by index into `slots` (a diagnosis aid: a page-sized hole of zeros and a garbled record read differently).
        let mut bad_zero: HashMap<usize, bool> = HashMap::new();
        loop {
            match Self::read_entry(reader) {
                Ok(Entry::Intact(rec)) => slots.push((true, Some(rec))),
                Ok(Entry::Eof) => break,
                Ok(Entry::Bad { zero }) => {
                    bad_zero.insert(slots.len(), zero);
                    slots.push((true, None));
                }
                // A short record is the torn tail; any other read error (EIO) is not: it must not silently drop the entries after it.
                // Decided by `flushing_file::replay_read_verdict`.
                Err(e) => {
                    use glidefs_kernels::flushing_file::{ReadFailure, Replay as Rp, replay_read_verdict};
                    let failure = if e.kind() == io::ErrorKind::UnexpectedEof { ReadFailure::ShortRecord } else { ReadFailure::Io };
                    match replay_read_verdict(failure) {
                        Rp::StopAtTornTail => {
                            slots.push((false, None));
                            break;
                        }
                        Rp::FailRead => return Err(e),
                    }
                }
            }
        }
        Ok((slots, bad_zero))
    }

    /// Replay a WAL file, judging every record with `durability::wal_record_verdict`: an intact record is kept; a bad record (short, or
    /// failing its CRC) that a completed WAL sync covered is counted in `corrupt_records` for the caller to refuse
    /// (`durability::recover_plan`): it may have held an acknowledged dirty mark; every other bad record is dropped and counted in
    /// `torn_tails`, and the records after it that did land are kept (a power loss tears unsynced records anywhere in the unsynced tail).
    ///
    /// A bad record is covered when a later intact record of the same session as the first intact record after it saw more syncs completed
    /// than that first record saw started (`durability::lemma_a_sync_completed_by_a_later_record_started_after_an_earlier_one`). A
    /// WAL without the V2 header is a previous release's: `v1::replay_outcome`.
    ///
    /// `power_loss` is whether the process may have died with a power loss (an open): then a record marks its block only when a durable marker
    /// covers it (`durability::replay_action`), because a WAL sync can make a record's entry durable while its data is not.
    pub fn replay_outcome(path: &Path, min_sequence: u64, power_loss: bool) -> io::Result<Replay> {
        use glidefs_kernels::durability::{Mark, Record, Tally, replay_action, wal_record_verdict};
        use std::collections::HashMap;
        let mut out = Replay::default();
        let mut file = match File::open(path) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(out),
            Err(e) => return Err(e),
        };
        // The version is in the file (`durability::wal_format`): a previous release's WAL is read with that release's decoder and verdict.
        let (len, header_is_v2) = Self::probe_header(&file)?;
        if len == 0 {
            return Ok(out);
        }
        if glidefs_kernels::durability::wal_format(len, header_is_v2) == glidefs_kernels::durability::WalFormat::V1 {
            return v1::replay_outcome(file, min_sequence);
        }
        file.seek(SeekFrom::Start(WAL_HEADER_BYTES as u64))?;
        let mut reader = io::BufReader::new(file);

        let (slots, bad_zero) = Self::read_slots(&mut reader)?;

        // From the end: the first intact record after each bad one, and the highest `done` among the intact records after it of its session.
        let mut tally = Tally::default();
        let mut verdicts = vec![Record::Accept; slots.len()];
        let mut best_done: HashMap<u32, u32> = HashMap::new();
        let mut first_after: Option<(u32, u32)> = None; // (session, started)
        let mut corrupt_at: Vec<(usize, Option<u32>, Option<u32>)> = Vec::new();
        for (i, (complete, intact)) in slots.iter().enumerate().rev() {
            let (ref_started, witness_done) = match (intact, first_after) {
                (Some(_), _) | (None, None) => (None, None),
                (None, Some((session, started))) => (Some(started), best_done.get(&session).copied()),
            };
            let judged = wal_record_verdict(*complete, intact.is_some(), ref_started, witness_done, tally);
            tally = judged.tally;
            verdicts[i] = judged.record;
            if judged.record == Record::Corrupt {
                corrupt_at.push((i, ref_started, witness_done));
            }
            if let Some(rec) = intact {
                best_done.entry(rec.session).and_modify(|d| *d = (*d).max(rec.done)).or_insert(rec.done);
                first_after = Some((rec.session, rec.started));
            }
        }
        out.torn_tails = tally.torn_tails;
        out.corrupt_records = tally.corrupt;
        if tally.corrupt > 0 {
            CORRUPT_RECORDS.fetch_add(tally.corrupt, std::sync::atomic::Ordering::Relaxed);
            // Where the covered bad records are and what they hold: the first run's byte range, whether it is all zeros (a hole) and the witness
            // counters, so a refusal can be told from a hole in synced data and from a garbled record.
            corrupt_at.sort_unstable();
            let first = corrupt_at.first().copied();
            let last = corrupt_at.last().copied();
            let zero_records = corrupt_at.iter().filter(|(i, _, _)| bad_zero.get(i).copied().unwrap_or(false)).count();
            tracing::error!(
                corrupt = tally.corrupt,
                first_offset = first.map(|(i, _, _)| WAL_HEADER_BYTES + i * WAL_RECORD_BYTES),
                last_offset = last.map(|(i, _, _)| WAL_HEADER_BYTES + i * WAL_RECORD_BYTES),
                zero_records,
                ref_started = ?first.and_then(|(_, s, _)| s),
                witness_done = ?first.and_then(|(_, _, d)| d),
                records = slots.len(),
                "WAL record with a bad CRC that a completed sync covered: it may hold an acknowledged write"
            );
        }
        if tally.torn_tails > 0 {
            tracing::warn!(torn = tally.torn_tails, "WAL replay dropped bad records no completed sync covered");
        }
        let intact: Vec<Intact> = slots
            .into_iter()
            .zip(verdicts)
            .filter_map(|((_, intact), verdict)| if verdict == Record::Accept { intact } else { None })
            .collect();
        out.trusted_below = intact
            .iter()
            .filter(|r| r.entry.block_index == MARKER_BLOCK)
            .map(|r| r.entry.sequence)
            .max()
            .unwrap_or(0);
        for rec in intact {
            let is_marker = rec.entry.block_index == MARKER_BLOCK;
            if !is_marker {
                out.max_seq_seen = out.max_seq_seen.max(rec.entry.sequence);
            }
            if is_marker || rec.entry.sequence <= min_sequence {
                continue;
            }
            match replay_action(false, rec.entry.sequence, out.trusted_below, power_loss) {
                Mark::Dirty => out.entries.push(rec.entry),
                Mark::Skip => out.untrusted_records += 1,
            }
        }
        if out.untrusted_records > 0 {
            tracing::warn!(
                untrusted = out.untrusted_records,
                trusted_below = out.trusted_below,
                "WAL replay ignored records no durable marker covers: their data may not have reached the disk"
            );
        }
        Ok(out)
    }

    /// Try to read one record from the reader. Returns:
    /// - `Ok(Some(record))` on success
    /// - `Ok(None)` on clean EOF (zero bytes remaining)
    /// - `Err(InvalidData)` on a CRC mismatch (the stride is fixed, so the next record is aligned)
    /// - `Err(UnexpectedEof)` on a short record
    fn read_entry(reader: &mut impl Read) -> io::Result<Entry> {
        let mut rec = [0u8; WAL_RECORD_BYTES];
        let mut got = 0;
        while got < rec.len() {
            let n = reader.read(&mut rec[got..])?;
            if n == 0 {
                break;
            }
            got += n;
        }
        if got == 0 {
            return Ok(Entry::Eof);
        }
        if got < rec.len() {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short WAL record"));
        }
        let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32Iscsi);
        hasher.update(&rec[..32]);
        let stored = u32::from_le_bytes(rec[32..36].try_into().unwrap());
        if stored != hasher.finalize() as u32 {
            return Ok(Entry::Bad { zero: rec.iter().all(|&b| b == 0) });
        }
        let u32_at = |o: usize| u32::from_le_bytes(rec[o..o + 4].try_into().unwrap());
        let u64_at = |o: usize| u64::from_le_bytes(rec[o..o + 8].try_into().unwrap());
        Ok(Entry::Intact(Intact {
            entry: WalEntry { block_index: u64_at(8), sequence: u64_at(16) },
            session: u32_at(4),
            started: u32_at(24),
            done: u32_at(28),
        }))
    }
}

/// The previous release's WAL: 20-byte records `[block_index:u64][sequence:u64][crc32:u32]` with no header, read exactly as that release read
/// it (a record with a bad CRC is skipped, any other read error ends the replay, nothing is counted). Kept so an upgrade, a handoff from the
/// previous release's predecessor and a cold boot on its files recover; the first append or truncate rewrites the file as V2. Remove once no
/// V1 WAL is left.
mod v1 {
    use super::{Replay, WalEntry};
    use std::fs::File;
    use std::io::{self, Read};

    pub(super) fn replay(path: &std::path::Path, min_sequence: u64) -> io::Result<Vec<WalEntry>> {
        match File::open(path) {
            Ok(f) => Ok(replay_outcome(f, min_sequence)?.entries),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(vec![]),
            Err(e) => Err(e),
        }
    }

    pub(super) fn replay_outcome(file: File, min_sequence: u64) -> io::Result<Replay> {
        let mut reader = io::BufReader::new(file);
        let mut entries = Vec::new();
        loop {
            match read_entry(&mut reader) {
                Ok(Some(entry)) => {
                    if entry.sequence > min_sequence {
                        entries.push(entry);
                    }
                }
                Ok(None) => break, // clean EOF
                Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                    tracing::warn!(recovered = entries.len(), error = %e, "skipping WAL record with bad CRC (previous release's format)");
                    continue;
                }
                Err(e) => {
                    use glidefs_kernels::flushing_file::{ReadFailure, Replay as Rp, replay_read_verdict};
                    let failure = if e.kind() == io::ErrorKind::UnexpectedEof { ReadFailure::ShortRecord } else { ReadFailure::Io };
                    match replay_read_verdict(failure) {
                        Rp::StopAtTornTail => {
                            tracing::warn!(recovered = entries.len(), error = %e, "WAL replay stopped at truncated entry (previous release's format)");
                            break;
                        }
                        Rp::FailRead => return Err(e),
                    }
                }
            }
        }
        let max_seq_seen = entries.iter().map(|e| e.sequence).max().unwrap_or(0);
        Ok(Replay { entries, max_seq_seen, ..Replay::default() })
    }

    fn read_entry(reader: &mut impl Read) -> io::Result<Option<WalEntry>> {
        let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32Iscsi);
        let mut buf8 = [0u8; 8];
        match reader.read_exact(&mut buf8) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e),
        }
        hasher.update(&buf8);
        let block_index = u64::from_le_bytes(buf8);
        reader.read_exact(&mut buf8)?;
        hasher.update(&buf8);
        let sequence = u64::from_le_bytes(buf8);
        let mut buf4 = [0u8; 4];
        reader.read_exact(&mut buf4)?;
        let stored_crc = u32::from_le_bytes(buf4);
        if stored_crc != hasher.finalize() as u32 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "WAL entry CRC mismatch"));
        }
        Ok(Some(WalEntry { block_index, sequence }))
    }

    /// A V1 record, for tests.
    #[cfg(test)]
    pub(super) fn serialize(buf: &mut Vec<u8>, block_index: u64, sequence: u64) {
        let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32Iscsi);
        let (b, q) = (block_index.to_le_bytes(), sequence.to_le_bytes());
        hasher.update(&b);
        hasher.update(&q);
        buf.extend_from_slice(&b);
        buf.extend_from_slice(&q);
        buf.extend_from_slice(&(hasher.finalize() as u32).to_le_bytes());
    }
}

#[cfg(test)]
mod tests {
    /// `mut_wal_header_read_error_is_v1`: a WAL whose header cannot be read is an error, not a previous release's WAL (whose rewrite would drop
    /// every record of a V2 file).
    #[test]
    fn a_wal_header_that_cannot_be_read_is_an_error_not_v1() {
        if !runs_alone("a_wal_header_that_cannot_be_read_is_an_error_not_v1") {
            return;
        }
        let eio = |_: &mut [u8]| Err(io::Error::from_raw_os_error(libc::EIO));
        let err = Wal::probe_header_with(4096, eio).expect_err("an unreadable header fails the open");
        assert_eq!(err.raw_os_error(), Some(libc::EIO));
        assert_eq!(Wal::probe_header_with(4096, |b: &mut [u8]| { b.copy_from_slice(&WAL_HEADER); Ok(()) }).unwrap(), (4096, true));
        assert_eq!(Wal::probe_header_with(4096, |b: &mut [u8]| { b.fill(7); Ok(()) }).unwrap(), (4096, false), "a header that reads and differs is a previous release's WAL");
        assert_eq!(Wal::probe_header_with(3, |_: &mut [u8]| unreachable!()).unwrap(), (3, false), "shorter than a header: nothing to read");
    }

    use super::*;
    use std::io::Write as IoWrite;
    use tempfile::TempDir;

    fn append_test_entry(wal: &Wal, seq: u64) {
        let mut buf = Vec::new();
        serialize_entry(&mut buf, seq * 10, seq);
        wal.append_batch(&mut buf).unwrap();
    }

    /// A reader that yields its bytes, then fails with EIO (a medium error mid-WAL).
    struct EioAfter(std::io::Cursor<Vec<u8>>);
    impl io::Read for EioAfter {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self.0.read(buf)? {
                0 => Err(io::Error::from_raw_os_error(5)),
                n => Ok(n),
            }
        }
    }

    /// F-DUR10 (`mut_f10_today`): an I/O error mid-read is not a torn tail. The production record loop (`read_slots`, which `replay_outcome`
    /// runs after the header probe) reads one intact record, then EIO: the replay fails with that error and does not keep the prefix.
    #[test]
    fn test_replay_fails_on_an_io_error_instead_of_dropping_the_rest() {
        if !runs_alone("test_replay_fails_on_an_io_error_instead_of_dropping_the_rest") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("eio.wal");
        {
            let wal = Wal::open(&wal_path).unwrap();
            append_test_entry(&wal, 1);
        }
        let bytes = std::fs::read(&wal_path).unwrap();
        let mut reader = EioAfter(std::io::Cursor::new(bytes[WAL_HEADER_BYTES..].to_vec()));
        let err = Wal::read_slots(&mut reader).err().expect("an I/O error is not a torn tail");
        assert_eq!(err.raw_os_error(), Some(5));
    }

    /// A torn last record still replays the prefix.
    #[test]
    fn test_replay_keeps_the_prefix_before_a_torn_record() {
        if !runs_alone("test_replay_keeps_the_prefix_before_a_torn_record") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("torn.wal");
        {
            let wal = Wal::open(&wal_path).unwrap();
            append_test_entry(&wal, 1);
            append_test_entry(&wal, 2);
        }
        let mut f = std::fs::OpenOptions::new().append(true).open(&wal_path).unwrap();
        f.write_all(&[7u8; 11]).unwrap();
        drop(f);
        let entries = Wal::replay(&wal_path, 0).unwrap();
        assert_eq!(entries.len(), 2);
    }

    #[test]
    fn test_wal_append_and_replay() {
        if !runs_alone("test_wal_append_and_replay") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");

        {
            let wal = Wal::open(&wal_path).unwrap();
            for i in 1..=10 {
                append_test_entry(&wal, i);
            }
        }

        let entries = Wal::replay(&wal_path, 0).unwrap();
        assert_eq!(entries.len(), 10);

        for (i, entry) in entries.iter().enumerate() {
            let seq = (i + 1) as u64;
            assert_eq!(entry.block_index, seq * 10);
            assert_eq!(entry.sequence, seq);
        }
    }

    #[test]
    fn test_wal_replay_skip_old() {
        if !runs_alone("test_wal_replay_skip_old") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");

        {
            let wal = Wal::open(&wal_path).unwrap();
            for i in 1..=10 {
                append_test_entry(&wal, i);
            }
        }

        let entries = Wal::replay(&wal_path, 5).unwrap();
        assert_eq!(entries.len(), 5);
        for (i, entry) in entries.iter().enumerate() {
            assert_eq!(entry.sequence, (i + 6) as u64);
        }
    }

    #[test]
    fn test_wal_truncated_entry() {
        if !runs_alone("test_wal_truncated_entry") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");

        {
            let wal = Wal::open(&wal_path).unwrap();
            for i in 1..=5 {
                append_test_entry(&wal, i);
            }
        }

        // Append a partial 6th entry by writing some garbage bytes at the end
        {
            let mut file = OpenOptions::new().append(true).open(&wal_path).unwrap();
            // Write a partial header (less than a full entry)
            file.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02])
                .unwrap();
            file.flush().unwrap();
        }

        let entries = Wal::replay(&wal_path, 0).unwrap();
        assert_eq!(entries.len(), 5);
    }

    #[test]
    fn test_wal_crc_corruption_keeps_suffix() {
        if !runs_alone("test_wal_crc_corruption_keeps_suffix") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");

        // Write 3 entries
        {
            let wal = Wal::open(&wal_path).unwrap();
            for i in 1..=3u64 {
                append_test_entry(&wal, i);
            }
        }

        // Corrupt the CRC of entry 2 (last 4 bytes of entry 2)
        {
            // Each record is WAL_RECORD_BYTES. Record 2 ends at 2 * WAL_RECORD_BYTES.
            let crc_offset = (WAL_HEADER_BYTES + 2 * WAL_RECORD_BYTES) as u64 - 4;
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&wal_path)
                .unwrap();
            use std::io::{Seek, SeekFrom};
            file.seek(SeekFrom::Start(crc_offset)).unwrap();
            let mut crc_bytes = [0u8; 4];
            file.read_exact(&mut crc_bytes).unwrap();
            crc_bytes[0] ^= 0xFF; // flip bits
            file.seek(SeekFrom::Start(crc_offset)).unwrap();
            file.write_all(&crc_bytes).unwrap();
            file.flush().unwrap();
        }

        match Wal::replay(&wal_path, 0) {
            Err(_) => {}
            Ok(entries) => {
                let seqs: Vec<u64> = entries.iter().map(|e| e.sequence).collect();
                assert!(
                    seqs.contains(&3),
                    "mid-file CRC must not drop later CRC-ok records; got {seqs:?}"
                );
            }
        }
    }

    #[test]
    fn test_wal_truncate() {
        if !runs_alone("test_wal_truncate") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");

        let wal = Wal::open(&wal_path).unwrap();
        for i in 1..=5 {
            append_test_entry(&wal, i);
        }

        // Truncate the WAL
        wal.truncate().unwrap();

        // New entries should work
        for i in 10..=12 {
            append_test_entry(&wal, i);
        }
        drop(wal);

        let entries = Wal::replay(&wal_path, 0).unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].sequence, 10);
        assert_eq!(entries[1].sequence, 11);
        assert_eq!(entries[2].sequence, 12);
    }

    #[test]
    fn test_wal_single_entry() {
        if !runs_alone("test_wal_single_entry") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");

        {
            let wal = Wal::open(&wal_path).unwrap();
            let mut buf = Vec::new();
            serialize_entry(&mut buf, 42, 1);
            wal.append_batch(&mut buf).unwrap();
        }

        let entries = Wal::replay(&wal_path, 0).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].block_index, 42);
        assert_eq!(entries[0].sequence, 1);
    }

    #[test]
    fn test_wal_first_entry_corrupted() {
        if !runs_alone("test_wal_first_entry_corrupted") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");

        // Write 3 entries
        {
            let wal = Wal::open(&wal_path).unwrap();
            for i in 1..=3u64 {
                append_test_entry(&wal, i);
            }
        }

        // Corrupt the CRC of entry 1 (the very first entry)
        {
            let entry_1_end: u64 = (WAL_HEADER_BYTES + WAL_RECORD_BYTES) as u64;
            let crc_offset = entry_1_end - 4;
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&wal_path)
                .unwrap();
            use std::io::{Seek, SeekFrom};
            file.seek(SeekFrom::Start(crc_offset)).unwrap();
            let mut crc_bytes = [0u8; 4];
            file.read_exact(&mut crc_bytes).unwrap();
            crc_bytes[0] ^= 0xFF; // flip bits
            file.seek(SeekFrom::Start(crc_offset)).unwrap();
            file.write_all(&crc_bytes).unwrap();
            file.flush().unwrap();
        }

        match Wal::replay(&wal_path, 0) {
            Err(_) => {}
            Ok(entries) => {
                let seqs: Vec<u64> = entries.iter().map(|e| e.sequence).collect();
                assert!(
                    seqs.contains(&3),
                    "first-record CRC miss must not drop later CRC-ok records; got {seqs:?}"
                );
            }
        }
    }

    #[test]
    fn test_wal_all_entries_corrupted() {
        if !runs_alone("test_wal_all_entries_corrupted") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");

        {
            let wal = Wal::open(&wal_path).unwrap();
            for i in 1..=3u64 {
                append_test_entry(&wal, i);
            }
        }

        // Overwrite entire file with garbage
        {
            let len = std::fs::metadata(&wal_path).unwrap().len() as usize;
            let garbage = vec![0xDE; len];
            std::fs::write(&wal_path, &garbage).unwrap();
        }

        let entries = Wal::replay(&wal_path, 0).unwrap();
        assert!(
            entries.is_empty(),
            "fully corrupted WAL should yield empty replay"
        );
    }

    #[test]
    fn test_wal_empty_replay() {
        if !runs_alone("test_wal_empty_replay") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("empty.wal");

        // Create an empty file
        File::create(&wal_path).unwrap();

        let entries = Wal::replay(&wal_path, 0).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_wal_missing_file_replay() {
        if !runs_alone("test_wal_missing_file_replay") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("nonexistent.wal");

        let entries = Wal::replay(&wal_path, 0).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_wal_concurrent_appends() {
        if !runs_alone("test_wal_concurrent_appends") {
            return;
        }
        use std::sync::Arc;

        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("concurrent.wal");

        let wal = Arc::new(Wal::open(&wal_path).unwrap());
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let wal = Arc::clone(&wal);
                std::thread::spawn(move || {
                    for i in 1..=100 {
                        let seq = (t * 1000 + i) as u64;
                        let mut buf = Vec::new();
                        serialize_entry(&mut buf, seq, seq);
                        wal.append_batch(&mut buf).unwrap();
                    }
                })
            })
            .collect();

        for t in threads {
            t.join().unwrap();
        }
        drop(wal);

        let entries = Wal::replay(&wal_path, 0).unwrap();
        assert_eq!(
            entries.len(),
            800,
            "all 8×100 entries should be recoverable"
        );

        // All sequence numbers should be present (order may vary)
        let mut seqs: Vec<u64> = entries.iter().map(|e| e.sequence).collect();
        seqs.sort();
        let mut expected: Vec<u64> = (0..8)
            .flat_map(|t| (1..=100).map(move |i| (t * 1000 + i) as u64))
            .collect();
        expected.sort();
        assert_eq!(seqs, expected);
    }

    #[test]
    fn test_serialize_entry_format() {
        let mut buf = Vec::new();
        serialize_entry(&mut buf, 42, 7);
        assert_eq!(buf.len(), WAL_RECORD_BYTES);
    }

    /// `true`: run the test's body here. Called from the multi-threaded harness it instead runs the test alone in a process of its own (`--exact`, one
    /// thread), checks it passed, and returns `false` (the body already ran there). A WAL lock is a flock, and a flock lives as long as ANY descriptor of its
    /// open file description does: a test in this process that spawns a child (`Command::spawn` forks, and the child holds a copy of every descriptor the
    /// process has until its exec) keeps another test's just-released lock held for that window. The tests that assert a lock is free after a release (or
    /// reclaimable) failed with `WouldBlock` at `--test-threads=8`, whichever test forked at that moment (`two_opens_in_one_process_are_exclusive`,
    /// `delayed_descriptor_cannot_adopt_unlinked_lock`). Alone in a fresh process they have no sibling that forks; the parent holds no lock while it waits.
    fn runs_alone(name: &str) -> bool {
        const ISOLATED: &str = "GLIDEFS_TEST_WAL_ISOLATED";
        if std::env::var_os(ISOLATED).is_some() {
            return true;
        }
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &format!("block::wal::tests::{name}"), "--test-threads=1", "--nocapture"])
            .env(ISOLATED, "1")
            .output()
            .unwrap();
        assert!(out.status.success(), "{name} failed alone:\n{}\n{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        false
    }

    /// After a reboot a PID may already belong to an unrelated live task.
    #[test]
    fn test_wal_lockfile_reclaims_reused_live_pid() {
        if !runs_alone("test_wal_lockfile_reclaims_reused_live_pid") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("reused.wal");
        let sibling = path.with_extension("wal.lock");
        let mut unrelated = std::process::Command::new("cat")
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        std::fs::write(&sibling, format!("{}\n", unrelated.id())).unwrap();
        let result = Wal::open(&path);
        assert!(unrelated.try_wait().unwrap().is_none());
        assert!(unrelated.wait().unwrap().success());
        let _owner = result.expect("a stale PID is not a held kernel lock");
        assert_eq!(std::fs::read_to_string(&sibling).unwrap(), format!("{}\n", std::process::id()));
    }

    /// A separately opened descriptor holds an independent flock even in this process.
    #[test]
    fn test_wal_lockfile_blocks_foreign_process() {
        if !runs_alone("test_wal_lockfile_blocks_foreign_process") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("locked.wal");
        let lockfile_path = wal_path.with_extension("wal.lock");

        std::fs::write(&lockfile_path, format!("{}\n", std::process::id())).unwrap();
        let owner = File::open(&lockfile_path).unwrap();
        owner.try_lock().unwrap();

        let result = Wal::open(&wal_path);
        match result {
            Ok(_) => panic!("expected open to fail when foreign pid holds lockfile"),
            Err(e) => assert_eq!(
                e.kind(),
                std::io::ErrorKind::WouldBlock,
                "expected WouldBlock, got: {e:?}"
            ),
        }
        // A losing opener cannot create the WAL or write a header.
        assert!(!wal_path.exists());
    }

    /// A stale lockfile (PID that no longer exists) must be reclaimable
    /// — otherwise daemons wedge after a crash.
    #[test]
    fn test_wal_lockfile_reclaims_stale_pid() {
        if !runs_alone("test_wal_lockfile_reclaims_stale_pid") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("stale.wal");
        let lockfile_path = wal_path.with_extension("wal.lock");

        // Use a PID we're confident is dead. PID 0xFFFFFE (16,777,214)
        // is well above pid_max on every reasonable Linux config.
        std::fs::write(&lockfile_path, b"16777214\n").unwrap();

        let wal = Wal::open(&wal_path).expect("stale PID should be reclaimable");
        // Lockfile now contains our PID.
        let content = std::fs::read_to_string(&lockfile_path).unwrap();
        let our_pid = std::process::id();
        assert!(
            content.trim().parse::<u32>().unwrap() == our_pid,
            "lockfile should now contain our PID {our_pid}, got: {content:?}"
        );
        drop(wal);
    }

    #[test]
    fn test_wal_lockfile_warming_requires_kernel_parent_owner() {
        if !runs_alone("test_wal_lockfile_warming_requires_kernel_parent_owner") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("other.wal");
        let file = File::create(path.with_extension("wal.lock")).unwrap();
        file.try_lock().unwrap();
        assert!(matches!(WalLease::acquire(&path, true), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
        assert!(!path.exists());
    }

    // Exercise both slot directions with separate processes. Each successor
    // warms while its parent owns the other slot, then stays live while
    // the parent probes for accidental release.
    #[test]
    fn test_wal_lockfile_successive_handoffs() {
        if !runs_alone("test_wal_lockfile_successive_handoffs") {
            return;
        }
        use std::io::{BufRead, BufReader};
        use std::process::{Command, Stdio};
        const LEVEL: &str = "GLIDEFS_TEST_WAL_GENERATION";
        let level: u8 = std::env::var(LEVEL).map_or(0, |s| s.parse().unwrap());
        let dir = TempDir::new().unwrap();
        let path = if level == 0 {
            dir.path().join("transition.wal")
        } else {
            PathBuf::from(std::env::var_os("GLIDEFS_TEST_WAL_PATH").unwrap())
        };
        if level != 0 {
            assert!(matches!(Wal::open(&path), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
        }
        let owner = WalLease::acquire(&path, level != 0).unwrap().open().unwrap();
        if level != 0 {
            println!("WARM");
            let mut line = String::new();
            std::io::stdin().read_line(&mut line).unwrap();
            assert_eq!(line, "ACTIVATE\n");
        }
        assert!(matches!(File::open(path.with_extension(if level == 1 {
            "wal.handoff.lock"
        } else {
            "wal.lock"
        })).unwrap().try_lock(), Err(std::fs::TryLockError::WouldBlock)));
        if level == 2 {
            return;
        }
        let mut next = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "block::wal::tests::test_wal_lockfile_successive_handoffs", "--nocapture"])
            .env(LEVEL, (level + 1).to_string())
            .env("GLIDEFS_TEST_WAL_PATH", &path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn().unwrap();
        let mut stdout = BufReader::new(next.stdout.take().unwrap());
        assert!(stdout.by_ref().lines().any(|line| line.unwrap().ends_with("WARM")));
        drop(owner);
        assert!(matches!(Wal::open(&path), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
        next.stdin.take().unwrap().write_all(b"ACTIVATE\n").unwrap();
        assert!(next.wait().unwrap().success());
        Wal::open(&path).expect("last successor released both slots");
    }

    #[test]
    fn test_wal_lockfile_two_opens_in_one_process_are_exclusive() {
        if !runs_alone("test_wal_lockfile_two_opens_in_one_process_are_exclusive") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("reopen.wal");
        let owner = Wal::open(&path).unwrap();
        assert!(matches!(Wal::open(&path), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
        drop(owner);
        Wal::open(&path).expect("ownership ends at last release");
    }

    #[test]
    fn test_wal_lockfile_delayed_descriptor_cannot_adopt_unlinked_lock() {
        if !runs_alone("test_wal_lockfile_delayed_descriptor_cannot_adopt_unlinked_lock") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("purged.wal");
        let cleanup = WalPurge::acquire(path.clone()).unwrap();
        let primary = path.with_extension("wal.lock");
        let alternate = path.with_extension("wal.handoff.lock");
        let first = File::open(&primary).unwrap();
        let second = File::open(&alternate).unwrap();
        assert!(matches!(Wal::open(&path), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
        cleanup.finish().unwrap();
        let _next = Wal::open(&path).unwrap();
        for (stale, name) in [(first, primary), (second, alternate)] {
            stale.try_lock().unwrap();
            assert_eq!(recheck_lock(&stale, &name, Mode::Cold, true).unwrap(), Slot::Busy);
        }
    }

    fn flip_crc_of_entry(path: &std::path::Path, entry_end: u64) {
        let mut file = OpenOptions::new().read(true).write(true).open(path).unwrap();
        file.seek(SeekFrom::Start(entry_end - 4)).unwrap();
        let mut b = [0u8; 4];
        file.read_exact(&mut b).unwrap();
        b[0] ^= 0xFF;
        file.seek(SeekFrom::Start(entry_end - 4)).unwrap();
        file.write_all(&b).unwrap();
    }

    /// Red under `mut_d5_today` (a bad record was skipped and nothing counted): a bad record a completed WAL sync covered is counted and
    /// refused.
    #[test]
    fn a_bad_record_a_completed_sync_covered_is_counted_and_refused() {
        if !runs_alone("a_bad_record_a_completed_sync_covered_is_counted_and_refused") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");
        {
            let wal = Wal::open(&wal_path).unwrap();
            append_test_entry(&wal, 1);
            append_test_entry(&wal, 2); // the record that goes bad
            wal.sync().unwrap();
            append_test_entry(&wal, 3); // the first intact record after it: 1 sync started, 1 completed
            wal.sync().unwrap();
            append_test_entry(&wal, 4); // 2 completed > 1 started: the sync that began after record 3 covers record 2
        }
        flip_crc_of_entry(&wal_path, (WAL_HEADER_BYTES + 2 * WAL_RECORD_BYTES) as u64);
        let before = CORRUPT_RECORDS.load(std::sync::atomic::Ordering::Relaxed);
        let out = Wal::replay_outcome(&wal_path, 0, false).unwrap();
        assert_eq!((out.corrupt_records, out.torn_tails), (1, 0));
        assert!(CORRUPT_RECORDS.load(std::sync::atomic::Ordering::Relaxed) > before);
        assert!(Wal::replay(&wal_path, 0).is_err(), "replay must refuse, never skip");
    }

    /// Red under `mut_d5b_today` (a bad record refuses whenever a later record landed): a power loss tears unsynced records anywhere in the
    /// unsynced tail, so a bad record no completed sync covered is dropped and counted and the later records that landed are kept.
    #[test]
    fn a_bad_record_no_completed_sync_covered_is_dropped_and_counted_and_later_records_are_kept() {
        if !runs_alone("a_bad_record_no_completed_sync_covered_is_dropped_and_counted_and_later_records_are_kept") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");
        {
            let wal = Wal::open(&wal_path).unwrap();
            for i in 1..=3 {
                append_test_entry(&wal, i);
            }
            wal.sync().unwrap();
            append_test_entry(&wal, 4); // 1 started, 1 completed
            append_test_entry(&wal, 5); // the same: never covered by a sync that began after record 4
        }
        flip_crc_of_entry(&wal_path, (WAL_HEADER_BYTES + 4 * WAL_RECORD_BYTES) as u64);
        let out = Wal::replay_outcome(&wal_path, 0, false).unwrap();
        assert_eq!((out.corrupt_records, out.torn_tails), (0, 1));
        let seqs: Vec<u64> = out.entries.iter().map(|e| e.sequence).collect();
        assert_eq!(seqs, vec![1, 2, 3, 5]);
        assert!(Wal::replay(&wal_path, 0).is_ok());
    }

    /// A short last record is the torn tail: dropped and counted, never refused.
    #[test]
    fn a_short_last_record_is_dropped_and_counted_not_refused() {
        if !runs_alone("a_short_last_record_is_dropped_and_counted_not_refused") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");
        {
            let wal = Wal::open(&wal_path).unwrap();
            for i in 1..=3 {
                append_test_entry(&wal, i);
            }
        }
        OpenOptions::new().write(true).open(&wal_path).unwrap().set_len((WAL_HEADER_BYTES + 2 * WAL_RECORD_BYTES + 10) as u64).unwrap();
        let out = Wal::replay_outcome(&wal_path, 0, false).unwrap();
        assert_eq!((out.entries.len(), out.torn_tails, out.corrupt_records), (2, 1, 0));
        assert!(Wal::replay(&wal_path, 0).is_ok());
    }

    fn write_v1_wal(path: &std::path::Path, seqs: &[u64]) {
        let mut old = Vec::new();
        for &i in seqs {
            v1::serialize(&mut old, i * 10, i);
        }
        std::fs::write(path, &old).unwrap();
    }

    /// Red under `mut_d5c_today`: a previous release's WAL (no header, 20-byte records) is read with that release's decoder, not withheld.
    #[test]
    fn a_previous_release_wal_is_read_as_v1() {
        if !runs_alone("a_previous_release_wal_is_read_as_v1") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");
        write_v1_wal(&wal_path, &[1, 2, 3]);
        // That release's verdict, unchanged: a bad record in the middle is skipped, the rest replayed.
        flip_crc_of_entry(&wal_path, 40);
        let out = Wal::replay_outcome(&wal_path, 0, false).unwrap();
        let seqs: Vec<u64> = out.entries.iter().map(|e| e.sequence).collect();
        assert_eq!(seqs, vec![1, 3]);
        assert_eq!((out.torn_tails, out.corrupt_records), (0, 0));
    }

    /// A previous release's WAL is rewritten as V2 by the first append, entries kept, and its header is there from then on.
    #[test]
    fn the_first_append_rewrites_a_previous_release_wal_as_v2() {
        if !runs_alone("the_first_append_rewrites_a_previous_release_wal_as_v2") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");
        write_v1_wal(&wal_path, &[1, 2]);
        let wal = Wal::open(&wal_path).unwrap();
        assert!(!wal.is_v2());
        append_test_entry(&wal, 3);
        assert!(wal.is_v2());
        let out = Wal::replay_outcome(&wal_path, 0, false).unwrap();
        assert_eq!(out.entries.iter().map(|e| e.sequence).collect::<Vec<_>>(), vec![1, 2, 3]);
        assert_eq!(&std::fs::read(&wal_path).unwrap()[..WAL_HEADER_BYTES], &WAL_HEADER);
        // A V2 truncate keeps the header, so the version survives it.
        wal.truncate().unwrap();
        assert_eq!(std::fs::read(&wal_path).unwrap(), WAL_HEADER);
        append_test_entry(&wal, 4);
        assert_eq!(Wal::replay(&wal_path, 0).unwrap().len(), 1);
    }

    /// Red under `mut_h2_today` (origin/main): after a power loss a record whose data no durable marker covers must not mark its block (H-2:
    /// a WAL sync made the entry durable while the data was not, and recovery marked the block DIRTY over zeros where the store held a value).
    #[test]
    fn after_a_power_loss_only_records_below_a_durable_marker_mark_their_blocks() {
        if !runs_alone("after_a_power_loss_only_records_below_a_durable_marker_mark_their_blocks") {
            return;
        }
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");
        {
            let wal = Wal::open(&wal_path).unwrap();
            for i in 1..=3 {
                append_test_entry(&wal, i);
            }
            // A FLUSH read the counter at 3 before its data sync: its marker covers sequences below 4.
            wal.append_marker(4).unwrap();
            // Records that landed after the data sync: the WAL sync below makes their entries durable, their data may not be.
            for i in 4..=5 {
                append_test_entry(&wal, i);
            }
            wal.sync().unwrap();
            // A second FLUSH with nothing new appends no marker.
            wal.append_marker(4).unwrap();
        }
        let after_power_loss = Wal::replay_outcome(&wal_path, 0, true).unwrap();
        assert_eq!(after_power_loss.entries.iter().map(|e| e.sequence).collect::<Vec<_>>(), vec![1, 2, 3]);
        assert_eq!((after_power_loss.untrusted_records, after_power_loss.trusted_below, after_power_loss.max_seq_seen), (2, 4, 5));
        // No power loss (a handoff's tail replay): every record marks.
        let tail = Wal::replay_outcome(&wal_path, 0, false).unwrap();
        assert_eq!(tail.entries.iter().map(|e| e.sequence).collect::<Vec<_>>(), vec![1, 2, 3, 4, 5]);
        // The marker is one record, and emptying the WAL forgets it so the next FLUSH appends a fresh one.
        assert_eq!(std::fs::metadata(&wal_path).unwrap().len() as usize, WAL_HEADER_BYTES + 6 * WAL_RECORD_BYTES);
        let wal = Wal::open(&wal_path).unwrap();
        wal.truncate().unwrap();
        wal.append_marker(9).unwrap();
        assert_eq!(std::fs::metadata(&wal_path).unwrap().len() as usize, WAL_HEADER_BYTES + WAL_RECORD_BYTES);
    }
}
