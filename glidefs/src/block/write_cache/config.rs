#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
use glidefs_kernels::cache_loss::DiscardGo;
use std::path::PathBuf;

use super::CacheError;

/// Configuration for the write cache.
#[derive(Clone, Debug)]
pub struct WriteCacheConfig {
    /// Path to the local cache directory
    pub cache_dir: PathBuf,

    /// Device name (used for cache file naming)
    pub device_name: String,

    /// Device size in bytes
    pub device_size: u64,

    /// Block size in bytes
    pub block_size: usize,

}

impl WriteCacheConfig {
    /// Calculate the number of blocks for this device.
    pub fn num_blocks(&self) -> usize {
        self.device_size.div_ceil(self.block_size as u64) as usize
    }

    /// Path to the cache data file.
    pub fn data_path(&self) -> PathBuf {
        self.cache_dir.join(format!("{}.cache", self.device_name))
    }

    /// Path to the cache metadata file.
    pub fn metadata_path(&self) -> PathBuf {
        self.cache_dir.join(format!("{}.meta", self.device_name))
    }

    /// Path to the v2 WAL file.
    pub fn wal_path(&self) -> PathBuf {
        self.cache_dir.join(format!("{}.wal", self.device_name))
    }

    /// Remove the files recovery would read, once the store has passed them: a cache whose local sync failed published bytes they may not hold,
    /// so no checkpoint can bring them up to date. The WAL and the metadata go first and are gone durably before the data files: an open between
    /// the two finds data files that nothing names, never a WAL or metadata whose data files are gone. The boot record goes last, so an open
    /// before then still reads the failure or, without it, trusts only what is durable.
    pub(crate) fn discard_replayable(&self, _go: DiscardGo) -> std::io::Result<()> {
        let dir = std::fs::File::open(&self.cache_dir)?;
        for paths in [&[self.wal_path(), self.metadata_path()][..], &[self.flushing_path(), self.data_path()], &[self.boot_path()]] {
            for path in paths {
                match std::fs::remove_file(path) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
                    _ => {}
                }
            }
            dir.sync_all()?;
        }
        Ok(())
    }

    /// Path to the flushing data file (exists only during active flush).
    pub fn flushing_path(&self) -> PathBuf {
        self.cache_dir.join(format!("{}.flushing", self.device_name))
    }

    /// Path to the rotation marker: the sequence of the newest write that was in the active file when it was last rotated to the flushing
    /// file, made durable before the rename (`rotate_data_file_inner`). Recovery reads it to tell the writes in the flushing file from the
    /// ones in the new active file.
    pub fn rotation_path(&self) -> PathBuf {
        self.cache_dir.join(format!("{}.rotation", self.device_name))
    }

    /// Path to what the next open needs to know of this one: the boot it was opened in, and a failed sync (`LocalSync`).
    pub fn boot_path(&self) -> PathBuf {
        self.cache_dir.join(format!("{}.boot", self.device_name))
    }

    /// Path to the held fencing token: 16 bytes, `generation` then `lease_revision`, little-endian. Written (atomically, durably) before an
    /// attach is granted, so a writer that restarts (a kill -9 included) recovers owning the token the store carries instead of `0/0`.
    pub fn token_path(&self) -> PathBuf {
        self.cache_dir.join(format!("{}.token", self.device_name))
    }

    /// Path to the attach id this directory's last writer set in the head (`cache_loss`): 16 bytes, little-endian, written (atomically, durably) before the
    /// attach's seize sets the same id as the head's writer mark. Absent: a fresh or lost directory. The id is what tells a cache that holds a mark's
    /// acknowledged writes from one that does not.
    pub fn attach_path(&self) -> PathBuf {
        self.cache_dir.join(format!("{}.attach", self.device_name))
    }

    /// The attach id the directory holds (`cache_loss::Local`). A file that does not check, or holds no id, is damaged, never "absent" (an absent
    /// answer would let an attach proceed over a mark).
    pub fn read_attach_id(&self) -> Result<glidefs_kernels::cache_loss::Local, CacheError> {
        use glidefs_kernels::cache_loss::Local;
        const WHAT: &str = "the attach id";
        let path = self.attach_path();
        let Some(b) = crate::block::local_record::read(&path, Some(16), WHAT)? else { return Ok(Local::Absent) };
        match u128::from_le_bytes(b.try_into().map_err(|_| crate::block::local_record::damaged(&path, WHAT))?) {
            0 => Err(crate::block::local_record::damaged(&path, WHAT)),
            id => Ok(Local::Attached(id)),
        }
    }

    /// Validate configuration. Guards against zero block_size which would
    /// cause division-by-zero in num_blocks().
    pub fn validate(&self) -> Result<(), CacheError> {
        if self.block_size == 0 {
            return Err(CacheError::InvalidMetadata);
        }
        if self.device_size == 0 {
            return Err(CacheError::InvalidMetadata);
        }
        Ok(())
    }
}
