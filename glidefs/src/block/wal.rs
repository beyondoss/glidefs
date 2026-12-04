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
use std::io::{self, Read, Seek, SeekFrom};
use std::os::unix::io::{AsRawFd, RawFd};
use std::path::{Path, PathBuf};

use parking_lot::RwLock;

/// Read the PID stored in a lockfile (one decimal integer per line, our
/// own format). Returns `None` if the file is empty or unparseable.
fn read_pid_from_lockfile(file: &File) -> Option<u32> {
    let mut buf = String::new();
    let mut f = file;
    f.seek(SeekFrom::Start(0)).ok()?;
    f.read_to_string(&mut buf).ok()?;
    buf.trim().parse::<u32>().ok()
}

/// Test whether a Linux process is alive without sending it a signal.
/// `/proc/<pid>` exists iff the process exists. Used to detect stale
/// PIDs left by a daemon that crashed without removing the lockfile.
fn process_alive(pid: u32) -> bool {
    std::path::Path::new(&format!("/proc/{pid}")).exists()
}

/// What a WAL replay found.
#[derive(Debug, Default)]
pub struct Replay {
    pub entries: Vec<WalEntry>,
    /// Torn tail records dropped (at most one).
    pub torn_tails: u64,
    /// Records that failed their CRC with more of the file after them.
    pub corrupt_records: u64,
}

/// Corrupt (non-tail, bad-CRC) WAL records seen by any replay in this process: a counted error, never a silent skip.
pub static CORRUPT_RECORDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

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

/// Serialize a normal WAL entry (20 bytes) into the buffer.
///
/// Wire format: `[block_index:u64 LE][sequence:u64 LE][crc32:u32 LE]`
pub fn serialize_entry(buf: &mut Vec<u8>, block_index: u64, sequence: u64) {
    let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32Iscsi);

    let block_index_le = block_index.to_le_bytes();
    hasher.update(&block_index_le);
    buf.extend_from_slice(&block_index_le);

    let sequence_le = sequence.to_le_bytes();
    hasher.update(&sequence_le);
    buf.extend_from_slice(&sequence_le);

    let crc = hasher.finalize() as u32;
    buf.extend_from_slice(&crc.to_le_bytes());
}

/// Append-only write-ahead log backed by a file on local SSD.
///
/// Uses O_APPEND for lock-free concurrent appends. Multiple threads can call
/// `append_batch()` concurrently — the kernel serializes the writes. An
/// internal `RwLock<()>` ensures `truncate()` has exclusive access (blocks
/// concurrent appends during the truncate window).
pub struct Wal {
    /// O_APPEND file descriptor for atomic appends.
    fd: RawFd,
    /// Owns the fd so it gets closed on drop.
    _file: File,
    /// Cross-process lockfile. Held for the lifetime of the `Wal`. The
    /// fd's flock (if we acquired it — see [`Wal::open`] for the
    /// PID-skip case where we don't) is released on close.
    _lockfile: File,
    /// RwLock: read = append (concurrent), write = truncate (exclusive).
    guard: RwLock<()>,
    #[allow(dead_code)]
    path: PathBuf,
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
    /// Defense-in-depth against double-open: a sibling lockfile
    /// `<wal>.lock` records the owning process's PID and (when held by
    /// a different process) is `flock(LOCK_EX | LOCK_NB)`'d.
    ///
    /// **Why a sibling lockfile, not flock-on-the-WAL-itself**: per-fd
    /// `flock` semantics mean two opens of the same path within one
    /// process conflict with each other. This breaks
    /// `resize_export`'s legitimate drop+recreate cycle when a
    /// transient extra `Arc<WriteCache>` reference delays the old
    /// WAL's fd close past the new WAL's open. The PID-aware lockfile
    /// catches cross-process double-opens (the dangerous case — two
    /// daemons with diverging in-memory state) without false-positiving
    /// on same-process re-opens (the benign case — the old instance is
    /// idle and being torn down).
    ///
    /// **What is NOT caught**: two `Wal` instances within the same
    /// process holding the same path simultaneously. We trust the
    /// existing teardown logic (`teardown_export`'s drop-then-recreate
    /// sequence + the warning it logs on `Arc::try_unwrap` failure) to
    /// keep that scenario benign — only one of the instances has an
    /// active handler/writer attached.
    pub fn open(path: &Path) -> io::Result<Self> {
        // 1. Open the data file (O_APPEND for atomic appends).
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .append(true)
            .open(path)?;
        let fd = file.as_raw_fd();

        // 2. Open the sibling lockfile and check ownership.
        let lockfile_path = path.with_extension("wal.lock");
        let lockfile = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lockfile_path)?;

        let our_pid = std::process::id();
        // SAFETY: getppid() is an always-succeeds syscall taking no arguments
        // and touching no userspace memory.
        let our_ppid = unsafe { libc::getppid() } as u32;
        let existing_pid = read_pid_from_lockfile(&lockfile);

        match existing_pid {
            Some(pid) if pid == our_pid => {
                // Same process — accept (resize_export drop+recreate
                // race). The flock isn't reacquired here because per-fd
                // semantics would conflict with the existing fd.
            }
            Some(pid) if pid == our_ppid && process_alive(pid) => {
                // **Graceful handoff scenario**: the predecessor process
                // (our parent — we were forked+exec'd by it via
                // `handoff::run_predecessor::spawn_successor`) still
                // holds the WAL open while we WARM. This is the
                // intentional, correct pattern for CRH and is NOT a
                // double-open hazard: we only read existing WAL state
                // here, and the predecessor's `freeze_all()` fsyncs
                // before our `replay_wal_tail()` runs. The predecessor
                // will exit shortly after sending ALIVE, releasing the
                // flock; future re-opens in this (successor) process
                // see the stale PID and reclaim ownership normally.
                tracing::info!(
                    pid, path = %path.display(),
                    "WAL open: accepting parent-process ownership (handoff successor WARMING)"
                );
            }
            Some(pid) if process_alive(pid) => {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!(
                        "WAL is locked by process {pid}: {} (lockfile {})",
                        path.display(),
                        lockfile_path.display()
                    ),
                ));
            }
            _ => {
                // No existing PID OR stale PID (process gone). Acquire
                // flock + write our PID. flock catches the race where
                // two processes see "no PID" and both try to claim:
                // only one will get the flock.
                // SAFETY: lockfile is a valid open fd we own.
                let lock_ret =
                    unsafe { libc::flock(lockfile.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
                if lock_ret != 0 {
                    let err = io::Error::last_os_error();
                    return Err(if err.kind() == io::ErrorKind::WouldBlock {
                        io::Error::new(
                            io::ErrorKind::WouldBlock,
                            format!(
                                "WAL lockfile contention: {} (lockfile {})",
                                path.display(),
                                lockfile_path.display()
                            ),
                        )
                    } else {
                        err
                    });
                }
                // Write our PID to the lockfile so future opens in
                // this process can short-circuit. Seek to 0 because
                // `read_pid_from_lockfile` left the cursor at EOF;
                // without seeking, write_all would extend the file
                // with zeros before our PID and parse would fail.
                //
                // These must not be swallowed: a silent failure here
                // (full disk, etc.) leaves the lockfile empty or stale,
                // so the next opener reads no PID, takes the "stale —
                // reclaim" path, and double-opens a WAL we are actively
                // writing. Hold the flock either way, but surface the
                // error so the caller knows ownership wasn't recorded.
                use std::io::Write;
                lockfile.set_len(0)?;
                (&lockfile).seek(SeekFrom::Start(0))?;
                (&lockfile).write_all(format!("{our_pid}\n").as_bytes())?;
            }
        }

        Ok(Wal {
            fd,
            _file: file,
            _lockfile: lockfile,
            guard: RwLock::new(()),
            path: path.to_path_buf(),
        })
    }

    /// Append a pre-serialized batch of WAL entries to the log.
    ///
    /// Takes a read guard (concurrent with other appends, exclusive with
    /// truncation). Issues a single `write()` syscall — atomic under
    /// O_APPEND because the kernel holds the inode rwsem for the duration.
    ///
    /// The `buf` should contain one or more entries serialized via
    /// `serialize_entry()`.
    pub fn append_batch(&self, buf: &[u8]) -> io::Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        let _guard = self.guard.read();

        // O_APPEND write: single syscall, no retry loop.
        // Short writes cannot be retried with O_APPEND because each write()
        // atomically seeks to EOF — a retry would append at the new EOF,
        // leaving a gap of partial data. For regular files, write() of
        // small buffers (< page size) should never short-write.
        // SAFETY: `self.fd` is a valid open O_APPEND descriptor owned by
        // `Wal` for its entire lifetime (closed only in `Drop`). The read
        // guard taken above excludes concurrent `truncate`. `buf`/`buf.len()`
        // describe a live, initialized slice; the kernel only reads from it.
        let written =
            unsafe { libc::write(self.fd, buf.as_ptr() as *const libc::c_void, buf.len()) };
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

    /// Sync the WAL file to stable storage.
    ///
    /// Thread-safe — fsync/fdatasync operates on kernel state, not userspace buffers.
    /// Uses fdatasync on Linux (skips metadata update), fsync on other platforms.
    pub fn sync(&self) -> io::Result<()> {
        // SAFETY: `self.fd` is a valid open descriptor owned by `Wal` for its
        // lifetime; fdatasync/fsync only operate on kernel state for that fd
        // and take no userspace buffer, so they are safe to call concurrently.
        #[cfg(target_os = "linux")]
        let ret = unsafe { libc::fdatasync(self.fd) };
        #[cfg(not(target_os = "linux"))]
        let ret = unsafe { libc::fsync(self.fd) };
        if ret != 0 {
            return Err(io::Error::last_os_error());
        }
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
        if unsafe { libc::fstat(self.fd, &mut st) } != 0 {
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

        // SAFETY: `self.fd` is a valid open descriptor owned by `Wal` for its
        // lifetime. The exclusive write guard taken above excludes all
        // concurrent appends, so no write() races this truncation.
        let ret = unsafe { libc::ftruncate(self.fd, 0) };
        if ret != 0 {
            return Err(io::Error::last_os_error());
        }

        Ok(())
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
        // SAFETY: as in `truncate`: valid fd, appends excluded by the write guard.
        if unsafe { libc::ftruncate(self.fd, 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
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
        // SAFETY: as in `truncate`: valid fd, appends excluded by the write guard.
        if unsafe { libc::ftruncate(self.fd, 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(r)
    }

    /// Replay a WAL file, returning entries with sequence > min_sequence.
    ///
    /// Returns `Ok(vec![])` if the file does not exist. A torn last record is discarded; a record that fails its CRC with more of the file
    /// after it is an error (`replay_outcome`).
    pub fn replay(path: &Path, min_sequence: u64) -> io::Result<Vec<WalEntry>> {
        let outcome = Self::replay_outcome(path, min_sequence)?;
        if outcome.corrupt_records > 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WAL record with a bad CRC that is not the tail",
            ));
        }
        Ok(outcome.entries)
    }

    /// Replay a WAL file, judging each record with `durability::wal_record_verdict`: an intact record is kept; the torn last record is
    /// dropped and counted; a record that fails its CRC with more of the file after it is counted and ends the scan, for the caller to
    /// refuse (`durability::recover_plan`): it may have held an acknowledged dirty mark, so skipping it would lose the write.
    pub fn replay_outcome(path: &Path, min_sequence: u64) -> io::Result<Replay> {
        use glidefs_kernels::durability::{Record, wal_record_verdict};
        let mut out = Replay::default();
        let file = match File::open(path) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(out),
            Err(e) => return Err(e),
        };
        let mut reader = io::BufReader::new(file);

        loop {
            let (complete, entry) = match Self::read_entry(&mut reader) {
                Ok(Some(entry)) => (true, Some(entry)),
                Ok(None) => break, // clean EOF
                Err(e) if e.kind() == io::ErrorKind::InvalidData => (true, None),
                // A short record is the torn tail; any other read error (EIO) is not: it must not silently drop the entries after it.
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => (false, None),
                Err(e) => return Err(e),
            };
            let last = if entry.is_some() {
                false
            } else {
                use std::io::BufRead;
                reader.fill_buf()?.is_empty()
            };
            match wal_record_verdict(complete, entry.is_some(), last) {
                Record::Accept => {
                    if let Some(entry) = entry {
                        if entry.sequence > min_sequence {
                            out.entries.push(entry);
                        }
                    }
                }
                Record::TornTail => {
                    out.torn_tails += 1;
                    tracing::warn!(recovered = out.entries.len(), "WAL replay dropped the torn tail record");
                    break;
                }
                Record::Corrupt => {
                    out.corrupt_records += 1;
                    CORRUPT_RECORDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::error!(
                        recovered = out.entries.len(),
                        "WAL record with a bad CRC is not the tail: it may hold an acknowledged write"
                    );
                    break;
                }
            }
        }

        Ok(out)
    }

    /// Try to read one entry from the reader. Returns:
    /// - `Ok(Some(entry))` on success
    /// - `Ok(None)` on clean EOF (zero bytes remaining)
    /// - `Err(_)` on CRC mismatch or short read (torn entry)
    fn read_entry(reader: &mut impl Read) -> io::Result<Option<WalEntry>> {
        let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32Iscsi);

        // block_index
        let mut buf8 = [0u8; 8];
        match reader.read_exact(&mut buf8) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e),
        }
        hasher.update(&buf8);
        let block_index = u64::from_le_bytes(buf8);

        // sequence
        reader.read_exact(&mut buf8)?;
        hasher.update(&buf8);
        let sequence = u64::from_le_bytes(buf8);

        // crc32
        let mut buf4 = [0u8; 4];
        reader.read_exact(&mut buf4)?;
        let stored_crc = u32::from_le_bytes(buf4);
        let computed_crc = hasher.finalize() as u32;

        if stored_crc != computed_crc {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WAL entry CRC mismatch",
            ));
        }

        Ok(Some(WalEntry {
            block_index,
            sequence,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as IoWrite;
    use tempfile::TempDir;

    fn append_test_entry(wal: &Wal, seq: u64) {
        let mut buf = Vec::new();
        serialize_entry(&mut buf, seq * 10, seq);
        wal.append_batch(&buf).unwrap();
    }

    #[test]
    fn test_wal_append_and_replay() {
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
            // Each entry is 20 bytes. Entry 2 ends at byte 40.
            let crc_offset = 40 - 4; // = 36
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
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");

        {
            let wal = Wal::open(&wal_path).unwrap();
            let mut buf = Vec::new();
            serialize_entry(&mut buf, 42, 1);
            wal.append_batch(&buf).unwrap();
        }

        let entries = Wal::replay(&wal_path, 0).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].block_index, 42);
        assert_eq!(entries[0].sequence, 1);
    }

    #[test]
    fn test_wal_first_entry_corrupted() {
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
            // Entry 1: block_index(8) + seq(8) + crc(4) = 20 bytes
            let entry_1_end: u64 = 20;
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
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("empty.wal");

        // Create an empty file
        File::create(&wal_path).unwrap();

        let entries = Wal::replay(&wal_path, 0).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_wal_missing_file_replay() {
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("nonexistent.wal");

        let entries = Wal::replay(&wal_path, 0).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_wal_concurrent_appends() {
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
                        wal.append_batch(&buf).unwrap();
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
        assert_eq!(buf.len(), 20); // 8 + 8 + 4
    }

    /// Lockfile defense-in-depth: a second `Wal::open` on the same path
    /// from a different process must fail fast. Simulated by writing a
    /// foreign PID into the lockfile and then attempting to open.
    #[test]
    fn test_wal_lockfile_blocks_foreign_process() {
        use std::io::Write;

        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("locked.wal");
        let lockfile_path = wal_path.with_extension("wal.lock");

        // Write the init pid (1, always alive) to simulate ownership by
        // another live process.
        std::fs::write(&lockfile_path, b"1\n").unwrap();

        let result = Wal::open(&wal_path);
        match result {
            Ok(_) => panic!("expected open to fail when foreign pid holds lockfile"),
            Err(e) => assert_eq!(
                e.kind(),
                std::io::ErrorKind::WouldBlock,
                "expected WouldBlock, got: {e:?}"
            ),
        }
    }

    /// A stale lockfile (PID that no longer exists) must be reclaimable
    /// — otherwise daemons wedge after a crash.
    #[test]
    fn test_wal_lockfile_reclaims_stale_pid() {
        use std::io::Write;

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

    /// Handoff scenario: lockfile holds our parent's pid. Successor
    /// (us, forked+exec'd by predecessor) must be able to open WAL
    /// during WARMING. The parent process is alive (init=1 is always
    /// alive); we simulate parent ownership by writing PPID into the
    /// lockfile.
    #[test]
    fn test_wal_lockfile_allows_parent_process_during_handoff() {
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("handoff.wal");
        let lockfile_path = wal_path.with_extension("wal.lock");

        // Write our PPID into the lockfile — the handoff scenario.
        let ppid = unsafe { libc::getppid() } as u32;
        std::fs::write(&lockfile_path, format!("{ppid}\n").as_bytes()).unwrap();

        let wal = Wal::open(&wal_path)
            .expect("WAL open should accept parent-process ownership during handoff");
        drop(wal);
    }

    /// Same-process re-open of the same path must succeed (resize_export
    /// drop+recreate). The PID-skip path in `Wal::open` exists for this.
    #[test]
    fn test_wal_lockfile_allows_same_process_reopen() {
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("reopen.wal");

        let wal1 = Wal::open(&wal_path).unwrap();
        // wal1 is alive — its lockfile holds our PID. Open a second
        // instance: should succeed (PID match → skip flock).
        let wal2 = Wal::open(&wal_path).unwrap();
        // Both can append independently; under O_APPEND the kernel
        // serializes byte-level writes per inode.
        let mut buf = Vec::new();
        serialize_entry(&mut buf, 1, 1);
        wal1.append_batch(&buf).unwrap();
        wal2.append_batch(&buf).unwrap();
        drop(wal1);
        drop(wal2);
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

    /// Red under `mut_d5_today`: a bad-CRC record with more of the file after it was skipped, silently losing its dirty mark.
    #[test]
    fn a_bad_record_that_is_not_the_tail_is_counted_and_refused() {
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");
        {
            let wal = Wal::open(&wal_path).unwrap();
            for i in 1..=3 {
                append_test_entry(&wal, i);
            }
        }
        flip_crc_of_entry(&wal_path, 40);
        let before = CORRUPT_RECORDS.load(std::sync::atomic::Ordering::Relaxed);
        let out = Wal::replay_outcome(&wal_path, 0).unwrap();
        assert_eq!(out.corrupt_records, 1);
        assert_eq!(out.torn_tails, 0);
        assert!(CORRUPT_RECORDS.load(std::sync::atomic::Ordering::Relaxed) > before);
        assert!(Wal::replay(&wal_path, 0).is_err(), "replay must refuse, never skip");
    }

    /// The torn tail (a short or bad-CRC last record) is dropped and counted, and it is not an error.
    #[test]
    fn a_torn_tail_is_dropped_and_counted_not_refused() {
        let dir = TempDir::new().unwrap();
        let wal_path = dir.path().join("test.wal");
        {
            let wal = Wal::open(&wal_path).unwrap();
            for i in 1..=3 {
                append_test_entry(&wal, i);
            }
        }
        flip_crc_of_entry(&wal_path, 60);
        let out = Wal::replay_outcome(&wal_path, 0).unwrap();
        assert_eq!((out.entries.len(), out.torn_tails, out.corrupt_records), (2, 1, 0));
        OpenOptions::new().write(true).open(&wal_path).unwrap().set_len(50).unwrap();
        let out = Wal::replay_outcome(&wal_path, 0).unwrap();
        assert_eq!((out.entries.len(), out.torn_tails, out.corrupt_records), (2, 1, 0));
        assert!(Wal::replay(&wal_path, 0).is_ok());
    }
}
