#![allow(
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation
)]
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

    /// Path to the flushing data file (exists only during active flush).
    pub fn flushing_path(&self) -> PathBuf {
        self.cache_dir
            .join(format!("{}.flushing", self.device_name))
    }

    /// Path to the rotation marker: the sequence of the newest write that was in the active file when it was last rotated to the flushing
    /// file, made durable before the rename (`rotate_data_file_inner`). Recovery reads it to tell the writes in the flushing file from the
    /// ones in the new active file.
    pub fn rotation_path(&self) -> PathBuf {
        self.cache_dir
            .join(format!("{}.rotation", self.device_name))
    }

    /// Path to the held fencing token: 16 bytes, `generation` then `lease_revision`, little-endian. Written (atomically, durably) before an
    /// attach is granted, so a writer that restarts (a kill -9 included) recovers owning the token the store carries instead of `0/0`.
    pub fn token_path(&self) -> PathBuf {
        self.cache_dir.join(format!("{}.token", self.device_name))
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
