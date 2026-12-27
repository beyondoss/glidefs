#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
use crate::block::local_sync::{LocalSync, SyncOf};
use glidefs_kernels::durability::{Trust, open_trust};
use glidefs_kernels::flushing_file::{WalOpen, WalOpenResult, recovered_phase, wal_open_verdict};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64};
use tracing::{info, instrument, warn};

use crate::block::block_map::{
    SequenceNumber, SparseBlockState, SparseStateMap, shared_zero_block,
};
use crate::block::state::{Active, Initializing, Recovering};
use crate::block::wal::{Wal, WalLease};

use super::inner::{CacheInner, SyncFile};
use super::{CacheError, WriteCache, WriteCacheConfig};

const CORRUPT_RECORD: &str = "a WAL record whose checksum does not match, in a file nothing has cut";

fn checked_wal<T>(path: &std::path::Path, opened: std::io::Result<T>) -> Result<T, CacheError> {
    let result = match &opened {
        Ok(_) => WalOpenResult::Opened,
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => WalOpenResult::WouldBlock,
        Err(_) => WalOpenResult::Failed,
    };
    match (wal_open_verdict(result), opened) {
        (WalOpen::Proceed, Ok(w)) => Ok(w),
        (WalOpen::RefuseLocked, _) => Err(CacheError::Locked(path.to_owned())),
        (_, Err(source)) => {
            warn!(error = %source, path = %path.display(), "failed to open WAL; leaving it in place and refusing to open the cache");
            Err(CacheError::WalUnreadable { path: path.to_owned(), source })
        }
        (_, Ok(_)) => unreachable!("wal_open_verdict refuses only a WAL that failed to open"),
    }
}

/// The one copy-back from a flushing file, for a cold open and for a handoff takeover: both decide from the files alone, so they cannot
/// disagree. `meta_phases`, `meta_seq` and `rotation_seq` are the `.meta` on disk, `wal` the records above `durability::replay_floor`.
/// Every block the `.meta` or the WAL names is judged by `flushing_file::recopy_verdict` over its recovered phase; the flushing file is
/// finished (`plan`) only after every block whose bytes are only there has been copied, and any failure leaves it in place.
///
/// Returns each judged block's recovered phase and the number of blocks copied.
#[allow(clippy::too_many_arguments)]
pub(super) fn copy_back_flushing(
    config: &WriteCacheConfig,
    meta_phases: &std::collections::HashMap<usize, u8>,
    meta_seq: u64,
    rotation_seq: u64,
    wal: &[crate::block::wal::WalEntry],
    data_file: &SyncFile,
    plan: &glidefs_kernels::durability::RecoverPlan,
    local_sync: &LocalSync,
) -> Result<(std::collections::HashMap<usize, u8>, usize), CacheError> {
    use crate::block::block_map::{phase_of_raw, raw_of_phase};
    use glidefs_kernels::flushing_file::{Recopy, recopy_verdict};
    let flushing_path = config.flushing_path();
    let flushing_file = SyncFile::open(&flushing_path, false, config.device_size)?;
    // The boundary: the durable rotation marker; a `.meta` written during the rotation by a release without the marker; else nothing
    // says which writes the flushing file holds, and recovery refuses.
    let boundary = match WriteCache::<Initializing>::read_rotation_boundary(config)? {
        Some(r) => r,
        None if rotation_seq > 0 => rotation_seq,
        None => return Err(CacheError::RotationBoundaryLost(flushing_path)),
    };
    let num_blocks = config.num_blocks();
    let mut wal_latest: std::collections::HashMap<usize, u64> = std::collections::HashMap::new();
    for e in wal {
        let idx = e.block_index as usize;
        if idx < num_blocks {
            let slot = wal_latest.entry(idx).or_insert(0);
            *slot = (*slot).max(e.sequence);
        }
    }
    let blocks: std::collections::BTreeSet<usize> = meta_phases.keys().chain(wal_latest.keys()).copied().collect();
    let mut settled = std::collections::HashMap::with_capacity(blocks.len());
    let (mut copied, mut kept) = (0usize, 0usize);
    let mut buf = vec![0u8; config.block_size];
    for idx in blocks {
        let meta = phase_of_raw(meta_phases.get(&idx).copied().unwrap_or(SparseBlockState::NOT_PRESENT));
        let latest = wal_latest.get(&idx).copied();
        let phase = recovered_phase(meta, latest.is_some());
        settled.insert(idx, raw_of_phase(phase));
        // The kernel decides: copy the block's bytes from the flushing file, or keep the active file's (a write after the rotation).
        match recopy_verdict(phase, latest, meta, meta_seq, boundary) {
            Recopy::Skip => {}
            Recopy::KeepActive => kept += 1,
            Recopy::CopyFromFlushing => {
                let offset = idx as u64 * config.block_size as u64;
                let valid_bytes = std::cmp::min(config.block_size as u64, config.device_size.saturating_sub(offset)) as usize;
                if valid_bytes > 0 {
                    flushing_file.read_exact_at(&mut buf[..valid_bytes], offset)?;
                    data_file.write_all_at(&buf[..valid_bytes], offset)?;
                    copied += 1;
                }
            }
        }
    }
    drop(flushing_file);
    // The copied blocks are the only copy of data the guest was told is durable: sync them and the directory, then unlink.
    super::inner::finish_copy_back(plan, data_file, &config.cache_dir, &flushing_path, local_sync)?;
    info!(recovered_blocks = copied, skipped_blocks = kept, wal_listed_blocks = wal_latest.len(), "flush recovery complete");
    Ok((settled, copied))
}

impl WriteCache<Initializing> {
    /// Open or create a write cache.
    ///
    /// Returns a cache in `Recovering` state. Call `finish_recovery()` to
    /// transition to `Active` state before serving I/O.
    ///
    /// # Arguments
    /// * `config` - Cache configuration
    #[instrument(skip(config), fields(device = %config.device_name))]
    pub fn open(config: WriteCacheConfig) -> Result<WriteCache<Recovering>, CacheError> {
        config.validate()?;

        // Ensure cache directory exists
        std::fs::create_dir_all(&config.cache_dir)?;

        // A losing opener must not resize the cache, replay stale state
        // or replace the active writer's WAL.
        let wal_path = config.wal_path();
        let in_successor_passive_mode = super::inner::successor_passive();
        let lease = checked_wal(&wal_path, WalLease::acquire(&wal_path, in_successor_passive_mode))?;
        // The temporaries a crash left (`local_tmp::sweep_strays`): only under a cold open's exclusive lease, never a passive successor's.
        crate::block::local_tmp::sweep_strays(&config.cache_dir, &config.device_name, lease.held())?;

        // Open or create data file for positional I/O (pread/pwrite)
        let data_path = config.data_path();
        let data_file = super::inner::SyncFile::open(&data_path, true, config.device_size)?;
        let (local_sync, trust) = Self::open_trust_of(&config, in_successor_passive_mode)?;

        // Load block states (or create fresh)
        let num_blocks = config.num_blocks();
        let (state_map, persisted_max_seq, rotation_seq) =
            CacheInner::load_metadata(&config)?;
        let present_count = state_map.count_present();
        let held_token = Self::read_held_token(&config)?;

        let export_name = config.device_name.clone();


        // Replay WAL entries after persisted sequence. When recovering from
        // a mid-flush crash (rotation_seq > 0), replay from the rotation point
        // to capture post-rotation writes — these blocks have authoritative data
        // in the active file (even zeros). Safe: already-DIRTY blocks from the
        // metadata are skipped (idempotent state transitions).
        let wal_min_seq = glidefs_kernels::durability::replay_floor(persisted_max_seq, rotation_seq);
        // While the machine has kept running (a restart, or a handoff successor beside its predecessor) the page cache holds every write, so
        // every record marks. After a power loss only records below a durable marker mark their blocks.
        // The `.meta`'s phases before the WAL marks anything: recovery's copy-or-keep choice reads them (`flushing_file::recopy_verdict`).
        // A stat that fails is an error, never "no flushing file": its blocks would be flushed again from a slot that does not hold them.
        let flushing_exists = config.flushing_path().try_exists()?;
        let meta_phases: std::collections::HashMap<usize, u8> = if flushing_exists {
            state_map.iter_present().collect()
        } else {
            std::collections::HashMap::new()
        };
        let replay = Self::replay_as_opened(&wal_path, wal_min_seq, trust, in_successor_passive_mode)?;
        if !replay.entries.is_empty() {
            info!(entries = replay.entries.len(), min_seq = wal_min_seq + 1, "replaying WAL entries");
        }
        // Torn tail records dropped: the counted warning.
        let recovery_warning_count: u64 = replay.torn_tails + replay.untrusted_records;
        let wal_entries = &replay.entries;
        // Every intact record counts, trusted or not: the sequence counter restarts above all of them.
        let max_wal_seq_seen = replay.max_seq_seen;

        // One decision for the whole recovery (`durability::recover_plan`): refuse a corrupt WAL, copy back and sync before unlinking the
        // flushing file, the sequence counter's start.
        let plan = match glidefs_kernels::durability::recover_plan(glidefs_kernels::durability::RecoverFacts {
            flushing_exists,
            passive: in_successor_passive_mode,
            wal_corrupt: replay.corrupt_records > 0,
            wal_torn: replay.torn_tails > 0,
            trust,
            persisted_max_seq,
            wal_max_seq: max_wal_seq_seen,
        }) {
            glidefs_kernels::durability::Recover::Go(plan) => plan,
            glidefs_kernels::durability::Recover::Refuse if replay.corrupt_records > 0 => {
                return Err(crate::block::local_record::damaged(&wal_path, CORRUPT_RECORD));
            }
            glidefs_kernels::durability::Recover::Refuse => {
                return Err(CacheError::Io(std::io::Error::other(format!(
                    "refusing to open (an acknowledged write may be lost): the WAL has {} bad record(s) a completed sync covered and {} it did not; \
                     trust {trust:?}",
                    replay.corrupt_records, replay.torn_tails
                ))));
            }
        };

        // Apply WAL entries: mark blocks dirty in SparseStateMap.
        // WAL stores metadata only — block data lives on the SSD cache file
        // (which was pwrite'd before the WAL entry was appended).
        for entry in wal_entries {
            let block_index = entry.block_index as usize;

            // Mark block as dirty in state_map
            if block_index < num_blocks {
                let old = state_map.get(block_index);
                if old != SparseBlockState::DIRTY {
                    // The kernel gives the phase (NOT_PRESENT included: no CLEAN on the way): a write the WAL names after the `.meta` makes
                    // the block DIRTY (`flushing_file::recovered_phase`, `marked`).
                    let current = state_map.get(block_index);
                    let target = crate::block::block_map::raw_of_phase(recovered_phase(
                        crate::block::block_map::phase_of_raw(current),
                        true,
                    ));
                    if current != target {
                        let _ = state_map.cas(block_index, current, target);
                    }
                }
            }
        }

        // Initialize sequence counter
        let sequence = SequenceNumber::new(plan.initial_seq());

        // Rewrite the WAL with only valid entries to remove any torn tail.
        //
        // A crash can leave a partial/corrupt entry at the end of the WAL.
        // replay() stops at the first corruption, but Wal::open() appends
        // after the corruption. On the NEXT recovery, replay stops at the
        // old corruption and misses all entries written in the previous
        // session. Rewriting ensures a clean WAL for future appends.
        //
        // Uses atomic write (temp → fsync → rename) so a crash during
        // rewrite leaves the original WAL intact rather than truncated.
        //
        // **CRITICAL — skip in handoff successor mode**: the rename()
        // creates a new inode. The predecessor's still-open WAL fd
        // points to the OLD inode (renames don't touch open fds), so
        // predecessor's subsequent appends go to an unreachable file.
        // Successor's `replay_wal_tail` reads the NEW inode and misses
        // those appends. Manifests as "verify: bad magic header 0" in
        // fio under sequential / multi-export stress.
        // Predecessor's WAL is canonical until handoff completes; the
        // successor uses the existing inode as-is and lets the
        // predecessor's flush_scheduler / our own post-takeover
        // checkpoint handle WAL hygiene.
        if plan.rewrite_wal() {
            use crate::block::wal::serialize_entry;
            use std::io::Write as IoWrite;
            // The header, then the entries as records no sync is witnessed to cover (they are
            // durable already: synced below, with the rename).
            let mut records = Vec::new();
            for entry in wal_entries {
                serialize_entry(&mut records, entry.block_index, entry.sequence);
            }
            // The kept entries are the ones recovery trusts (below a durable marker, or all of them with no power lost), and
            // their data is made durable now: the rewrite carries a marker over them, so a crash before the next checkpoint trusts them again.
            if let Some(kept_max) = wal_entries.iter().map(|e| e.sequence).max() {
                data_file.sync_all(&local_sync, SyncOf::Data)?;
                // The entries from before a rotation have their data in the flushing file.
                if plan.sync_rotated_before_rewrite() {
                    super::inner::SyncFile::open(&config.flushing_path(), false, config.device_size)?.sync_all(&local_sync, SyncOf::Rotated)?;
                }
                serialize_entry(&mut records, crate::block::wal::MARKER_BLOCK, kept_max + 1);
            }
            crate::block::wal::seal_records_without_witness(&mut records);
            let mut buf = crate::block::wal::WAL_HEADER.to_vec();
            buf.extend_from_slice(&records);
            let tmp_path = wal_path.with_extension("wal.tmp");
            let mut tmp_file = std::fs::File::create(&tmp_path)?;
            tmp_file.write_all(&buf)?;
            tmp_file.sync_all()?;
            drop(tmp_file);
            std::fs::rename(&tmp_path, &wal_path)?;
            // Fsync parent directory so the rename is durable across power loss.
            if let Some(parent) = wal_path.parent() {
                match std::fs::File::open(parent) {
                    Ok(dir) => {
                        if let Err(e) = dir.sync_all() {
                            warn!(error = %e, "dir fsync after WAL rename failed — durability weakened");
                        }
                    }
                    Err(e) => {
                        warn!(error = %e, "failed to open parent dir for WAL fsync — durability weakened");
                    }
                }
            }
        }

        let wal = checked_wal(&wal_path, lease.open())?;

        let block_size = config.block_size;
        let (zbb, zbh) = shared_zero_block(block_size);
        let rotation_file = Self::open_rotation_file(&config)?;

        // Crash recovery: if a flushing file exists, we crashed mid-flush.
        //
        // rotate_and_snapshot() CAS'd all DIRTY blocks to SYNCING before
        // renaming the active file to flushing. Post-rotation guest writes
        // CAS SYNCING→DIRTY and generate WAL entries. load_metadata()
        // preserves the SYNCING/DIRTY distinction so we can use it here:
        //
        //   SYNCING = pre-rotation data, lives in the flushing file
        //   DIRTY   = post-rotation write, lives in the active file
        //
        // When the metadata is from BEFORE the rotation (rotation_seq == 0
        // but flushing file exists), all blocks appear as DIRTY. In that
        // case, WAL entries (seq > persisted_max_seq) identify post-rotation
        // writes; other DIRTY blocks are pre-rotation and need recovery
        // from the flushing file.
        // Copies from the flushing file not covered by a data-file sync (the cache's `copied_epoch` starts here).
        let recovery_copied = 0u64;
        if !plan.copy_back() && flushing_exists {
            // **Handoff successor passive mode**: the flushing file
            // belongs to the still-running predecessor's in-flight
            // S3 upload. We must NOT recover from it here — recovery
            // would:
            //   1. pwrite old block data from the flushing file back
            //      to the active data file, overwriting any new
            //      writes the predecessor has applied since rotation
            //      (visible to fio as "verify: bad magic header 0"),
            //   2. CAS SYNCING→DIRTY in our state_map while the
            //      predecessor's state_map still shows SYNCING,
            //   3. remove the flushing file path while the
            //      predecessor's open fd still depends on the inode
            //      for its in-flight upload.
            //
            // Leave the flushing file alone. After cutover the
            // successor calls `recover_pending_flush_file` (in
            // `run_server_as_successor`) which re-checks the file:
            // if the predecessor finished its flush before exiting,
            // the file is gone and we have nothing to do; if not,
            // we recover normally.
            info!(
                rotation_seq,
                "found flushing file — deferring recovery until after handoff cutover (passive mode)"
            );
        } else {
            if plan.copy_back() {
                info!(rotation_seq, "found flushing file — recovering from interrupted flush");
                copy_back_flushing(&config, &meta_phases, persisted_max_seq, rotation_seq, wal_entries, &data_file, &plan, &local_sync)?;
            }
            // Convert SYNCING → DIRTY: a block still to be flushed is flushed again from the active file (`flushing_file::recovered_phase`).
            for (idx, state) in state_map.iter_present().collect::<Vec<_>>() {
                if state == SparseBlockState::SYNCING {
                    let target = crate::block::block_map::raw_of_phase(recovered_phase(crate::block::block_map::phase_of_raw(state), false));
                    let _ = state_map.cas(idx, SparseBlockState::SYNCING, target);
                }
            }
        }

        // Transition CLEAN blocks to NOT_PRESENT. A CLEAN block's pwrite may
        // not have landed before crash. Leaving it DIRTY would risk flushing
        // zeros to S3 (overwriting valid data). Making it NP forces reads to
        // go through S3, which is safe.
        for (idx, state) in state_map.iter_present().collect::<Vec<_>>() {
            if state == SparseBlockState::CLEAN {
                let target = crate::block::block_map::raw_of_phase(recovered_phase(crate::block::block_map::phase_of_raw(state), false));
                let _ = state_map.cas(idx, SparseBlockState::CLEAN, target);
            }
        }

        // Every block's phase is settled: nothing is left in the slot of one that is not present (`cache_slot`), before anything is served.
        super::inner::empty_absent_slots(&data_file, &state_map, config.block_size as u64, config.device_size, in_successor_passive_mode)?;

        // The counters are the blocks' final phases, counted once recovery has settled every block: never deltas carried through the steps
        // above (a demoted CLEAN block, a WAL entry over a SYNCING block), which left the dirty counter below the DIRTY blocks, at 0 over
        // some, so the scheduler skipped them and a detach reported drained.
        let final_phases: Vec<u8> = state_map.iter_present().map(|(_, s)| s).collect();
        let counts = glidefs_kernels::block_counters::recount(&final_phases);
        drop(final_phases);
        let dirty_count = counts.dirty;

        // NOTE: DIRTY blocks may have ssd_active=0 after crash recovery
        // (rotation cleared ssd_active, flushing file was dropped before
        // recovery could copy data back). These blocks are left DIRTY so
        // the flush scheduler eventually processes them. The flush path's
        // compute_flush_batch handles zero blocks correctly (they become
        // zero-block tombstones via is_zero_block detection).
        //
        // The write-path models identified this scenario. The zero-block tombstone mechanism ensures S3 data
        // is not silently overwritten with zeros — the tombstone preserves
        // "newest wins" semantics for forks.

        // After the recovery's own syncs: an earlier failure keeps the latch set. A passive successor records nothing until its takeover.
        local_sync.reopen(trust);
        if in_successor_passive_mode {
            local_sync.share();
        } else {
            local_sync.record_open()?;
        }

        let inner = Arc::new(CacheInner {
            local_sync,
            published_ahead: AtomicBool::new(false),
            renewed: AtomicBool::new(false),
            config,
            // Default codec: zstd-1, or GLIDEFS_COMPRESSION_LEVEL if set. bless
            // overrides to a high level via WriteCache::set_compression_level.
            compression_level: std::sync::atomic::AtomicI32::new(
                crate::block::block_map::env_default_compression_level(),
            ),
            readahead_window_bytes: std::sync::atomic::AtomicU32::new(
                super::inner::DEFAULT_READAHEAD_WINDOW_BYTES,
            ),
            data_file: Arc::new(parking_lot::RwLock::new(data_file)),
            sync_turn: parking_lot::RwLock::new(()),
            flushing_file: parking_lot::Mutex::new(None),
            state_map,
            promote_claim: super::inner::PromoteClaimBitmap::new(),
            clean_owners: parking_lot::Mutex::new(std::collections::HashMap::new()),
            zc_pins: parking_lot::Mutex::new(std::collections::HashMap::new()),
            next_owner: AtomicU64::new(1),
            num_blocks,
            dirty_block_count: AtomicU64::new(counts.dirty),
            syncing_block_count: AtomicU64::new(counts.syncing),
            #[cfg(test)]
            copy_fault: parking_lot::Mutex::new(Vec::new()),
            #[cfg(test)]
            write_fault: parking_lot::Mutex::new(None),
            #[cfg(test)]
            beside_landing: parking_lot::Mutex::new(None),
            #[cfg(test)]
            punch_fault: AtomicBool::new(false),
            #[cfg(test)]
            disk_full: AtomicBool::new(false),
            slot_unemptied: AtomicBool::new(false),
            restamp: tokio::sync::watch::Sender::new(None),
            sequence,
            wal,
            export_name,
            zero_block_hash: zbh,
            zero_block_bytes: zbb,
            recovery_warnings: AtomicU64::new(recovery_warning_count),
            // The successor opens only after HELLO_ACK. Each cache must
            // start passive before create_export launches its scheduler,
            // or a rotation can separate it from the predecessor's file.
            handoff_phase: std::sync::atomic::AtomicU8::new(
                if super::inner::successor_passive()
                {
                    super::inner::HandoffPhase::Warming as u8
                } else {
                    super::inner::HandoffPhase::Idle as u8
                },
            ),

            flush_lock: crate::block::cut_hold::CutLock::new(),
            head: parking_lot::Mutex::new(None),
            manifest_published_epoch: std::sync::atomic::AtomicU64::new(0),
            current_generation: parking_lot::Mutex::new(held_token.0),
            current_lease_revision: parking_lot::Mutex::new(held_token.1),
            pack_slot: parking_lot::Mutex::new(None),
            head_rollbacks: parking_lot::Mutex::new(None),
            staged_keys: parking_lot::Mutex::new(std::collections::HashMap::new()),
            chunk_packs: std::sync::atomic::AtomicBool::new(false),
            fenced: std::sync::atomic::AtomicBool::new(false),
            attached: std::sync::atomic::AtomicBool::new(false),
            newer_owner: std::sync::atomic::AtomicBool::new(false),
            stranded_counted: std::sync::atomic::AtomicBool::new(false),
            flush_gate: {
                let gate = crate::handoff::gate::WriteGate::flush();
                // A successor warming beside the predecessor flushes nothing until its takeover is done (`thaw_flushes`).
                if super::inner::successor_passive() {
                    gate.freeze();
                }
                gate
            },
            page_crcs: dashmap::DashMap::new(),
            kept_baselines: parking_lot::Mutex::new(None),
            pages_per_block: block_size / 4096,
            flushing_active: AtomicBool::new(false),
            evicted_epoch: AtomicU64::new(0),
            unlogged_appends: std::sync::atomic::AtomicUsize::new(0),
            rotation_file,
            checkpointed_epoch: AtomicU64::new(0),
            copied_epoch: AtomicU64::new(recovery_copied),
            synced_epoch: AtomicU64::new(0),
            rotation_seq: AtomicU64::new(0),
            ckpt_skips: std::sync::atomic::AtomicU32::new(0),
            rotated_synced: AtomicBool::new(false),
            // The data file, the WAL and its rewrite were created or renamed while opening: durable once the first FLUSH (or checkpoint) syncs
            // the directory.
            dir_epoch: AtomicU64::new(1),
            dir_synced_epoch: AtomicU64::new(0),
            unlink_dir_sync_failures: AtomicU64::new(0),
            rotation_dir_sync_failures: AtomicU64::new(0),
            flush_group: parking_lot::Mutex::new(glidefs_kernels::durability::GroupState::new()),
            flush_group_cv: parking_lot::Condvar::new(),
            #[cfg(test)]
            meta_write_fails: AtomicBool::new(false),
            #[cfg(test)]
            dir_sync_fails: AtomicBool::new(false),
            ckpt_lock: parking_lot::Mutex::new(()),
            #[cfg(feature = "test-utils")]
            flush_sync: parking_lot::Mutex::new(None),
            #[cfg(feature = "test-utils")]
            promote_sync: parking_lot::Mutex::new(None),
            #[cfg(feature = "test-utils")]
            read_sync: parking_lot::Mutex::new(None),
        });

        info!(
            dirty_blocks = dirty_count,
            present_blocks = present_count,
            recovery_warnings = recovery_warning_count,
            "cache opened, transitioning to Recovering"
        );

        Ok(WriteCache {
            inner,
            _state: PhantomData,
        })
    }

    /// What happened to the machine since this export's files were written decides what of them is believed (`durability::open_trust`).
    fn open_trust_of(config: &WriteCacheConfig, passive: bool) -> Result<(LocalSync, Trust), CacheError> {
        let local_sync = LocalSync::new(&config.device_name, config.boot_path());
        let (opened_this_boot, sync_failed_this_boot) = local_sync.this_boot()?;
        Ok((local_sync, open_trust(passive, opened_this_boot, sync_failed_this_boot)))
    }

    /// The WAL's replay as an open under `trust` judges it: [`Self::open`] recovers it and [`Self::owed_blocks`] counts it.
    fn replay_as_opened(wal_path: &std::path::Path, min_sequence: u64, trust: Trust, passive: bool) -> Result<crate::block::wal::Replay, CacheError> {
        // With no power lost and no predecessor appending, no write of the WAL was cut: a complete bad record is damage.
        let whole = !passive && trust == Trust::PageCache;
        Wal::replay_outcome(wal_path, min_sequence, trust == Trust::DurableOnly, whole)
    }

    /// The fencing token this export held when the process last ran (`WriteCacheConfig::token_path`), `0/0` when none was ever granted.
    /// A restarted writer is the same writer: it recovers its token, so its syncs are stamped when the store still carries it and refused
    /// when a newer holder took the volume. A file that cannot be read or does not check is an error, never `0/0`.
    pub(crate) fn read_held_token(config: &WriteCacheConfig) -> Result<(u64, u64), CacheError> {
        // Mutation: the restarted writer starts at `0/0` (main before this fix).
        if cfg!(feature = "mut_restart_forgets_token") {
            return Ok((0, 0));
        }
        const WHAT: &str = "the held token";
        let path = config.token_path();
        let Some(b) = crate::block::local_record::read(&path, Some(16), WHAT)? else { return Ok((0, 0)) };
        let b: [u8; 16] = b.try_into().map_err(|_| crate::block::local_record::damaged(&path, WHAT))?;
        Ok((u64::from_le_bytes(b[..8].try_into().expect("8 bytes")), u64::from_le_bytes(b[8..].try_into().expect("8 bytes"))))
    }

    /// The rotation marker's boundary, if the file holds one (`local_record::slot`): none for no file, or one a crash left unwritten. A file
    /// that cannot be read or does not check is an error, never "no marker" (recovery would then run without the previous run's boundary).
    pub(super) fn read_rotation_boundary(config: &WriteCacheConfig) -> Result<Option<u64>, CacheError> {
        let path = config.rotation_path();
        let bytes = match std::fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        const WHAT: &str = "the rotation boundary";
        if glidefs_kernels::local_record::older_release(bytes.len() as u64, 8, bytes.iter().all(|&b| b == 0)) {
            return Err(crate::block::local_record::damaged(&path, WHAT));
        }
        let held = crate::block::local_record::slot(&bytes, 0, 8, &path, WHAT)?;
        Ok(held.and_then(|b| b.first_chunk::<8>()).map(|b| u64::from_le_bytes(*b)))
    }

    /// Open (creating, with the directory synced) the rotation marker file.
    fn open_rotation_file(config: &WriteCacheConfig) -> Result<std::fs::File, CacheError> {
        let path = config.rotation_path();
        let existed = path.exists();
        let f = std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&path)?;
        if !existed {
            // The marker's directory entry is durable before it is trusted: an unsynced one is lost with the crash that needs it.
            std::fs::File::open(&config.cache_dir)?.sync_all()?;
        }
        Ok(f)
    }

    /// `name`'s `.meta` as [`Self::open`] would load it, sized from the file itself, and the config it names. `None`: there is no `.meta`.
    #[allow(clippy::type_complexity)]
    fn persisted(cache_dir: &std::path::Path, name: &str) -> Result<(WriteCacheConfig, Option<(SparseStateMap, u64, u64)>), CacheError> {
        let mut config = WriteCacheConfig { cache_dir: cache_dir.to_path_buf(), device_name: name.to_string(), device_size: 0, block_size: 0 };
        let Some(meta) = CacheInner::read_metadata(&config.metadata_path())? else { return Ok((config, None)) };
        // magic, version, device size, block size (`CacheInner::load_metadata`, which checks them).
        let header = meta.get(..28).ok_or_else(CacheError::invalid_metadata)?;
        config.device_size = u64::from_le_bytes(header[12..20].try_into().expect("8 bytes"));
        config.block_size = usize::try_from(u64::from_le_bytes(header[20..28].try_into().expect("8 bytes"))).map_err(|_| CacheError::invalid_metadata())?;
        config.validate()?;
        let loaded = CacheInner::load_metadata(&config)?;
        Ok((config, Some(loaded)))
    }

    /// The blocks of `name` whose only copy may be in `cache_dir`, counted as [`Self::open`] would count them and reading only: the blocks the
    /// `.meta` lists dirty or syncing, those the WAL marks above it, and one for a flush file (a flush that did not finish). Every size comes
    /// from the files. An error means nothing can be said: a `.meta` or WAL that does not read, or a WAL with a corrupt record.
    pub(crate) fn owed_blocks(cache_dir: &std::path::Path, name: &str) -> Result<u64, CacheError> {
        use glidefs_kernels::flush_kernel::Phase;
        let (config, meta) = Self::persisted(cache_dir, name)?;
        let mut owed = std::collections::HashSet::new();
        let (mut persisted_max_seq, mut rotation_seq) = (0, 0);
        if let Some((map, max_seq, rotation)) = meta {
            (persisted_max_seq, rotation_seq) = (max_seq, rotation);
            owed.extend(map.iter_present().filter(|(_, st)| matches!(crate::block::block_map::phase_of_raw(*st), Phase::Dirty | Phase::Syncing)).map(|(i, _)| i as u64));
        }
        let floor = glidefs_kernels::durability::replay_floor(persisted_max_seq, rotation_seq);
        // Judged as `open` judges it: after a crash of the process alone the page cache holds every write, so every record counts.
        let (_, trust) = Self::open_trust_of(&config, false)?;
        let replay = Self::replay_as_opened(&config.wal_path(), floor, trust, false)?;
        if replay.corrupt_records > 0 {
            return Err(crate::block::local_record::damaged(&config.wal_path(), CORRUPT_RECORD));
        }
        owed.extend(replay.entries.iter().map(|e| e.block_index));
        let flushing = config.flushing_path().try_exists()?;
        Ok(owed.len() as u64 + u64::from(flushing))
    }

    /// Whether [`Self::open`] would refuse to recover `name`'s WAL (`durability::recover_plan`), reading only: this node cannot publish what the
    /// directory holds until the refusal goes. A `.meta`, WAL or boot record that does not read is an error.
    pub(crate) fn recovery_refused(cache_dir: &std::path::Path, name: &str) -> Result<bool, CacheError> {
        use glidefs_kernels::durability::{RecoverFacts, Recover, recover_plan, replay_floor};
        let (config, meta) = Self::persisted(cache_dir, name)?;
        let (persisted_max_seq, rotation_seq) = meta.map_or((0, 0), |(_, max_seq, rotation)| (max_seq, rotation));
        let (opened_this_boot, sync_failed_this_boot) = LocalSync::new(name, config.boot_path()).this_boot()?;
        let trust = open_trust(false, opened_this_boot, sync_failed_this_boot);
        let replay = Wal::replay_outcome(&config.wal_path(), replay_floor(persisted_max_seq, rotation_seq), trust == Trust::DurableOnly, trust == Trust::PageCache)?;
        let plan = recover_plan(RecoverFacts {
            flushing_exists: config.flushing_path().try_exists()?,
            passive: false,
            wal_corrupt: replay.corrupt_records > 0,
            wal_torn: replay.torn_tails > 0,
            trust,
            persisted_max_seq,
            wal_max_seq: replay.max_seq_seen,
        });
        Ok(matches!(plan, Recover::Refuse))
    }

    /// What an earlier export left in `config`'s directory, and the kernel's verdict on opening a fresh cache over it.
    fn refuse_stale_state(config: &WriteCacheConfig) -> Result<(), CacheError> {
        use glidefs_kernels::flushing_file::{Fresh, MetaFact, Presence, fresh_open_verdict};
        // The entries the WAL holds (not its length: the file may carry a header), counted by the replay itself; a WAL that cannot be read is
        // a refusal.
        let wal_entries = Wal::replay(&config.wal_path(), 0)?.len() as u64;
        let flushing = if config.flushing_path().try_exists()? { Presence::Present } else { Presence::Absent };
        let meta = if !config.metadata_path().try_exists()? {
            MetaFact::Absent
        } else {
            match CacheInner::load_metadata(config) {
                Ok((map, _, _)) => {
                    let listed = map.iter_present().any(|(_, st)| {
                        matches!(
                            crate::block::block_map::phase_of_raw(st),
                            glidefs_kernels::flush_kernel::Phase::Dirty | glidefs_kernels::flush_kernel::Phase::Syncing
                        )
                    });
                    if listed { MetaFact::Lists } else { MetaFact::Clear }
                }
                Err(_) => MetaFact::Unreadable,
            }
        };
        let (what, path) = match fresh_open_verdict(wal_entries, meta, flushing) {
            Fresh::Proceed => return Ok(()),
            Fresh::RefuseFlushing => ("flushing file", config.flushing_path()),
            Fresh::RefuseWal => ("WAL entries", config.wal_path()),
            Fresh::RefuseMeta => ("unflushed block states", config.metadata_path()),
        };
        Err(CacheError::StaleCacheState { what, path })
    }

    /// Create a fresh write cache in Active state (for forks).
    ///
    /// Unlike `open()`, this skips WAL replay and goes directly to Active.
    /// The local cache starts empty (all blocks NOT_PRESENT). Reads resolve
    /// through VolumeManifest + ChunkMetaCache for remote data.
    pub fn open_fresh_active(config: WriteCacheConfig) -> Result<WriteCache<Active>, CacheError> {
        config.validate()?;
        std::fs::create_dir_all(&config.cache_dir)?;

        let wal_path = config.wal_path();
        let lease = checked_wal(&wal_path, WalLease::acquire(&wal_path, false))?;
        crate::block::local_tmp::sweep_strays(&config.cache_dir, &config.device_name, lease.held())?;

        // A fresh cache replays nothing, so an earlier export's unflushed state in this directory (a flushing file, a WAL with entries, a
        // `.meta` listing SYNCING or DIRTY blocks, or one that cannot be read) would be replayed by the next `open()` as DIRTY over stale
        // cache bytes. Refuse and touch nothing (`flushing_file::fresh_open_verdict`).
        Self::refuse_stale_state(&config)?;
        // A fresh volume holds no token: one left by an earlier export of this name is not its.
        match std::fs::remove_file(config.token_path()) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(CacheError::Io(e)),
        }

        // A record an earlier export of this name left is not this volume's.
        match std::fs::remove_file(config.boot_path()) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(CacheError::Io(e)),
            _ => {}
        }
        let local_sync = LocalSync::new(&config.device_name, config.boot_path());
        if !super::inner::successor_passive() {
            local_sync.record_open()?;
        }
        let data_file =
            super::inner::SyncFile::open(&config.data_path(), true, config.device_size)?;
        let num_blocks = config.num_blocks();
        let state_map = SparseStateMap::new(num_blocks);
        // A data file left by an earlier export of this name holds nothing for this one: every block is not present (`cache_slot`).
        super::inner::empty_absent_slots(&data_file, &state_map, config.block_size as u64, config.device_size, super::inner::successor_passive())?;
        let block_size = config.block_size;
        let sequence = SequenceNumber::new(0);
        let wal = checked_wal(&wal_path, lease.open())?;
        let export_name = config.device_name.clone();
        let (zbb, zbh) = shared_zero_block(block_size);
        let rotation_file = Self::open_rotation_file(&config)?;

        let inner = Arc::new(CacheInner {
            local_sync,
            published_ahead: AtomicBool::new(false),
            renewed: AtomicBool::new(true),
            config,
            // Default codec: zstd-1, or GLIDEFS_COMPRESSION_LEVEL if set. bless
            // overrides to a high level via WriteCache::set_compression_level.
            compression_level: std::sync::atomic::AtomicI32::new(
                crate::block::block_map::env_default_compression_level(),
            ),
            readahead_window_bytes: std::sync::atomic::AtomicU32::new(
                super::inner::DEFAULT_READAHEAD_WINDOW_BYTES,
            ),
            data_file: Arc::new(parking_lot::RwLock::new(data_file)),
            sync_turn: parking_lot::RwLock::new(()),
            flushing_file: parking_lot::Mutex::new(None),
            state_map,
            promote_claim: super::inner::PromoteClaimBitmap::new(),
            clean_owners: parking_lot::Mutex::new(std::collections::HashMap::new()),
            zc_pins: parking_lot::Mutex::new(std::collections::HashMap::new()),
            next_owner: AtomicU64::new(1),
            num_blocks,
            dirty_block_count: AtomicU64::new(0),
            syncing_block_count: AtomicU64::new(0),
            #[cfg(test)]
            copy_fault: parking_lot::Mutex::new(Vec::new()),
            #[cfg(test)]
            write_fault: parking_lot::Mutex::new(None),
            #[cfg(test)]
            beside_landing: parking_lot::Mutex::new(None),
            #[cfg(test)]
            punch_fault: AtomicBool::new(false),
            #[cfg(test)]
            disk_full: AtomicBool::new(false),
            slot_unemptied: AtomicBool::new(false),
            restamp: tokio::sync::watch::Sender::new(None),
            sequence,
            wal,
            export_name,
            zero_block_hash: zbh,
            zero_block_bytes: zbb,
            recovery_warnings: AtomicU64::new(0),
            // Default to `Warming` if the process-global successor-passive flag
            // is set in the env. See the matching block in `open` for
            // the full rationale.
            handoff_phase: std::sync::atomic::AtomicU8::new(
                if super::inner::successor_passive()
                {
                    super::inner::HandoffPhase::Warming as u8
                } else {
                    super::inner::HandoffPhase::Idle as u8
                },
            ),

            flush_lock: crate::block::cut_hold::CutLock::new(),
            head: parking_lot::Mutex::new(None),
            manifest_published_epoch: std::sync::atomic::AtomicU64::new(0),
            current_generation: parking_lot::Mutex::new(0),
            current_lease_revision: parking_lot::Mutex::new(0),
            pack_slot: parking_lot::Mutex::new(None),
            head_rollbacks: parking_lot::Mutex::new(None),
            staged_keys: parking_lot::Mutex::new(std::collections::HashMap::new()),
            chunk_packs: std::sync::atomic::AtomicBool::new(false),
            fenced: std::sync::atomic::AtomicBool::new(false),
            attached: std::sync::atomic::AtomicBool::new(false),
            newer_owner: std::sync::atomic::AtomicBool::new(false),
            stranded_counted: std::sync::atomic::AtomicBool::new(false),
            flush_gate: {
                let gate = crate::handoff::gate::WriteGate::flush();
                // A successor warming beside the predecessor flushes nothing until its takeover is done (`thaw_flushes`).
                if super::inner::successor_passive() {
                    gate.freeze();
                }
                gate
            },
            page_crcs: dashmap::DashMap::new(),
            kept_baselines: parking_lot::Mutex::new(None),
            pages_per_block: block_size / 4096,
            flushing_active: AtomicBool::new(false),
            evicted_epoch: AtomicU64::new(0),
            unlogged_appends: std::sync::atomic::AtomicUsize::new(0),
            rotation_file,
            checkpointed_epoch: AtomicU64::new(0),
            copied_epoch: AtomicU64::new(0),
            synced_epoch: AtomicU64::new(0),
            rotation_seq: AtomicU64::new(0),
            ckpt_skips: std::sync::atomic::AtomicU32::new(0),
            rotated_synced: AtomicBool::new(false),
            // The data file, the WAL and its rewrite were created or renamed while opening: durable once the first FLUSH (or checkpoint) syncs
            // the directory.
            dir_epoch: AtomicU64::new(1),
            dir_synced_epoch: AtomicU64::new(0),
            unlink_dir_sync_failures: AtomicU64::new(0),
            rotation_dir_sync_failures: AtomicU64::new(0),
            flush_group: parking_lot::Mutex::new(glidefs_kernels::durability::GroupState::new()),
            flush_group_cv: parking_lot::Condvar::new(),
            #[cfg(test)]
            meta_write_fails: AtomicBool::new(false),
            #[cfg(test)]
            dir_sync_fails: AtomicBool::new(false),
            ckpt_lock: parking_lot::Mutex::new(()),
            #[cfg(feature = "test-utils")]
            flush_sync: parking_lot::Mutex::new(None),
            #[cfg(feature = "test-utils")]
            promote_sync: parking_lot::Mutex::new(None),
            #[cfg(feature = "test-utils")]
            read_sync: parking_lot::Mutex::new(None),
        });

        info!("cache opened fresh for fork, directly Active");

        Ok(WriteCache {
            inner,
            _state: PhantomData,
        })
    }

}

#[cfg(test)]
mod failloud_tests {
    use super::*;

    fn config(dir: &std::path::Path) -> WriteCacheConfig {
        WriteCacheConfig { cache_dir: dir.to_path_buf(), device_name: "rot".to_string(), device_size: 1024 * 1024, block_size: 4096 }
    }

    /// No marker, and an empty one, hold no boundary; a marker that cannot be read is an error, never "no marker": recovery would then run
    /// without the previous run's boundary.
    #[test]
    fn an_unreadable_rotation_marker_is_an_error_not_an_absent_one() {
        let dir = tempfile::TempDir::new().unwrap();
        let c = config(dir.path());
        assert_eq!(WriteCache::<Initializing>::read_rotation_boundary(&c).unwrap(), None, "no file");
        std::fs::write(c.rotation_path(), b"").unwrap();
        assert_eq!(WriteCache::<Initializing>::read_rotation_boundary(&c).unwrap(), None, "created empty, not yet written");
        std::fs::write(c.rotation_path(), crate::block::local_record::seal(&7u64.to_le_bytes())).unwrap();
        assert_eq!(WriteCache::<Initializing>::read_rotation_boundary(&c).unwrap(), Some(7));
        std::fs::remove_file(c.rotation_path()).unwrap();
        std::fs::create_dir(c.rotation_path()).unwrap(); // reading a directory: EISDIR, a read that fails
        assert!(WriteCache::<Initializing>::read_rotation_boundary(&c).is_err(), "an unreadable marker is not an absent one");
    }
}
