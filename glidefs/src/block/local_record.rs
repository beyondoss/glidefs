//! The small files GlideFS writes for itself are read through here: checked before they decide anything, and damaged is never read as absent,
//! as never written or as an older format. What is believed is `glidefs_kernels::local_record`.
//!
//! A sealed record is its payload and the CRC32C of it (4 bytes, little-endian). `.meta`, `.token`, `.attach`, `.pool`, `.node-holder` and the
//! device maps are one sealed record, replaced whole ([`write`]: temporary, fsync, rename, directory fsync). The `.rotation` boundary and the two
//! `.boot` slots are sealed records written in place ([`slot`]). The WAL seals each record itself; its header is a constant in place (`wal.rs`).

use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use glidefs_kernels::device_map_kernel::{Load, load_verdict};
use glidefs_kernels::local_record::{Slot, replaced_verdict, slot_verdict};

use crate::block::write_cache::CacheError;

/// Bytes a seal adds to its payload.
pub const SEAL_BYTES: usize = 4;

/// Damaged local files found (`glidefs_local_file_damaged_total`): each is logged at ERROR with its path, every time an open meets it.
pub static DAMAGED: AtomicU64 = AtomicU64::new(0);

/// `payload` followed by its CRC32C.
pub fn seal(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + SEAL_BYTES);
    out.extend_from_slice(payload);
    out.extend_from_slice(&crc_fast::crc32_iscsi(payload).to_le_bytes());
    out
}

/// The payload of `bytes` as a sealed record, and whether its checksum matches. `None`: too short to hold a checksum.
fn split(bytes: &[u8]) -> Option<(&[u8], bool)> {
    let (payload, crc) = bytes.split_last_chunk::<SEAL_BYTES>()?;
    Some((payload, crc_fast::crc32_iscsi(payload) == u32::from_le_bytes(*crc)))
}

/// The payload of a replaced file's bytes (`len`: the payload length the record has, `None` when it varies). `None`: damaged.
pub(crate) fn unseal(bytes: &[u8], len: Option<usize>) -> Option<&[u8]> {
    let (payload, checks) = split(bytes)?;
    replaced_verdict(len.is_none_or(|l| payload.len() == l), checks).then_some(payload)
}

/// The way out of the refusal for the file at `path`, by its kind (ARCHITECTURE.md "Local files say when they are damaged").
pub(crate) fn way_out(path: &Path) -> &'static str {
    match (path.file_name().and_then(|n| n.to_str()), path.extension().and_then(|e| e.to_str())) {
        (Some("ublk_devices.json" | "nbd_devices.json"), _) => "move it aside, start the daemon, then attach each volume again",
        (Some(".node-holder"), _) => "an attach that names the holder writes it again",
        (_, Some("pool")) => "an attach that names the pool writes it again",
        // The export's own files.
        _ => "with no writer mark the next attach drops the volume's local files and reads it from the store; with one it answers cache_lost until a rollback accepts the loss",
    }
}

/// The refusal for a file that does not check: counted and logged.
pub(crate) fn damaged(path: &Path, what: &'static str) -> CacheError {
    DAMAGED.fetch_add(1, Ordering::Relaxed);
    tracing::error!(path = %path.display(), what, "a local file is damaged: it is not read");
    CacheError::LocalDamaged { path: path.to_path_buf(), what }
}

/// The payload of the replaced file at `path`. `None`: there is no file. A file that cannot be read or does not check is an error.
pub(crate) fn read(path: &Path, len: Option<usize>, what: &'static str) -> Result<Option<Vec<u8>>, CacheError> {
    let mut bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let Some(n) = unseal(&bytes, len).map(<[u8]>::len) else { return Err(damaged(path, what)) };
    bytes.truncate(n);
    Ok(Some(bytes))
}

/// `payload`, sealed, written to `tmp` and synced: a replaced file's next content. The caller renames it over the record and syncs the directory.
pub(crate) fn write_tmp(tmp: &Path, payload: &[u8]) -> io::Result<()> {
    use std::io::Write;
    let mut f = std::fs::File::create(tmp)?;
    f.write_all(&seal(payload))?;
    f.sync_all()
}

/// The in-place record of `len` payload bytes at `at` in `file`, the whole contents of `path`. `None`: never written, or a crash left it
/// unwritten.
pub(crate) fn slot<'a>(file: &'a [u8], at: usize, len: usize, path: &Path, what: &'static str) -> Result<Option<&'a [u8]>, CacheError> {
    let record = len + SEAL_BYTES;
    let held = file.get(at..).unwrap_or_default();
    let held = &held[..held.len().min(record)];
    let sealed = split(held).filter(|_| held.len() == record);
    let checks = sealed.is_some_and(|(_, ok)| ok);
    match slot_verdict(held.len() as u64, record as u64, held.iter().all(|&b| b == 0), checks) {
        Slot::Unwritten => Ok(None),
        Slot::Value => Ok(sealed.map(|(payload, _)| payload)),
        Slot::Damaged => Err(damaged(path, what)),
    }
}

/// A device map (`ublk_devices.json`, `nbd_devices.json`): export name to device id, sealed. No file is an empty map; a file that exists and
/// cannot be used is an error naming it, and stays where it is (`device_map_kernel::load_verdict`): the set of exports it names is unknown.
pub(crate) fn read_device_map(path: &Path) -> Result<HashMap<String, i32>, CacheError> {
    let (absent, bytes) = match std::fs::read(path) {
        Ok(b) => (false, Some(b)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (true, None),
        Err(e) => return Err(io::Error::new(e.kind(), format!("{}: {e}", path.display())).into()),
    };
    let map = bytes.as_deref().and_then(|b| unseal(b, None)).and_then(|j| serde_json::from_slice::<HashMap<String, i32>>(j).ok());
    match load_verdict(absent, map.is_some()) {
        Load::Fresh => Ok(HashMap::new()),
        Load::Use => Ok(map.unwrap_or_default()),
        Load::Refuse => Err(damaged(path, "the device map")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sealed_record_reads_back_and_no_flipped_bit_does() {
        let sealed = seal(b"poolA");
        assert_eq!(unseal(&sealed, None), Some(&b"poolA"[..]));
        for bit in 0..sealed.len() * 8 {
            let mut bad = sealed.clone();
            bad[bit / 8] ^= 1 << (bit % 8);
            assert_eq!(unseal(&bad, None), None, "bit {bit}");
        }
    }

    /// Completeness for the records written in place: every prefix, and zeros of every length, read as never written.
    #[test]
    fn what_a_crash_leaves_of_an_in_place_record_is_never_damaged() {
        let sealed = seal(&7u64.to_le_bytes());
        for cut in 0..sealed.len() {
            assert_eq!(slot(&sealed[..cut], 0, 8, Path::new("r"), "r").unwrap(), None, "cut {cut}");
        }
        assert_eq!(slot(&[0; 12], 0, 8, Path::new("r"), "r").unwrap(), None);
        assert_eq!(slot(&sealed, 0, 8, Path::new("r"), "r").unwrap(), Some(&7u64.to_le_bytes()[..]));
    }
}
