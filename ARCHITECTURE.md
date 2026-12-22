# GlideFS Architecture

Takes block I/O commands (read/write/flush/write_zeroes) from a Linux kernel block device (`/dev/nbdN` or `/dev/ublkbN`), serves reads from a tiered cache (local SSD → in-memory Foyer → SSD Foyer → S3), buffers writes to local SSD (~5µs), and asynchronously uploads dirty blocks to S3 as compressed (zstd by default; legacy LZ4 packs still read via codec auto-detection), content-addressed packs. Transport-agnostic: NBD (default, cross-platform) and ublk (Linux 6.0+, io_uring-based, opt-in via `--features ublk`).

## Data Flow

### Write Path (~5µs hot, ~50ms cold backfill)

```
Guest VM
    │ WRITE (NBD or ublk)
    ▼
Transport ──► ExportRouter ──► BlockHandler
                                    │
                              ┌─────┤ admission: `durability::write_admit`, one function on every
                              │     │ path (async, NBD, trim, write-zeroes, ZC pre-write AND ZC commit)
                              │     ├── degraded or fenced?    → EIO
                              │     ├── readonly?              → EPERM
                              │     ├── offset > device_size?  → EINVAL
                              │     └── SSD >95% + new blocks? → ENOSPC
                              │
                              ▼ OK
                         BlockHandler::backfill_and_write()
                              │
                    ┌─────────┼─────────────────────────────────┐
                    ▼                                           ▼
              all blocks PRESENT?                    sub-block to NOT_PRESENT block?
                    │ yes                                        │
                    ▼                                    fetch full 128KB from
              WriteCache::write()                     foyer/S3 (resolve_block_for_backfill)
              (fast 4KB pwrite)                              │
                                                       overlay guest data in memory
                                                             │
                                                       WriteCache::write(full 128KB)
                              │
                         WriteCache::write()
                              │
                  ┌───────────┼───────────┐
                  ▼           ▼           ▼
             set_present   pwrite()   transition_to_dirty
            (SparseStateMap)(local SSD) (CAS on SparseStateMap)
                              │
                         WAL append(block_index, seq)
                              │
                          return OK     ◄── ~5µs (hot) / ~50ms (cold backfill)
```

**Backfill on write**: Sub-block writes (e.g., 4KB ext4 blocks into 128KB cache blocks) to NOT_PRESENT blocks fetch the complete block from foyer/S3, overlay the guest data in memory, and write the full 128KB. This ensures every block on SSD is always complete — no partial data, no holes. Once a block is DIRTY, subsequent sub-block writes are fast 4KB pwrites (no backfill until the block is evicted). Cost: one S3 fetch per block per eviction cycle, amortized across all sub-block writes while DIRTY.

**A block that is not present has no bytes in the cache file** (`kernels/src/cache_slot.rs`). A sub-block write to a block the store has no image of is not backfilled: the rest of its slot is taken to be zero, so anything left there would come back with that write. Every way into `NOT_PRESENT` keeps the slot empty:

- **Cold open** (`cache_slot::reopen_slot`, `init.rs`): after recovery has settled every block and before anything is served, each block not present is punched out of the data file (an unflushed write no durable record covers, a CLEAN claim that did not survive). Only what the file holds is walked (`SEEK_DATA`/`SEEK_HOLE`). A fresh cache over an earlier export's data file does the same. A punch that fails fails the open. A passive handoff successor punches nothing: its predecessor is writing the file. A punch lost in a power cut is redone by the next open, since a block counts as present again only after a data-file sync, which persists the punch too.
- **A data write that fails** (`cache_slot::failed_write_slot`; guest writes, materialized backfills and prefetches, the promote's copy, the ublk zero-copy write): the range it asked for is punched out of every block that is not DIRTY, before the block's claim is given back. Only that range, so a writer beside it in the block loses nothing. If the punch fails, the cache refuses every further write until a restart (`glidefs_slot_punch_failures_total`).
- **Eviction** needs nothing: the rotation that precedes it starts a new, empty data file, and a block written there afterwards is DIRTY, which is never evicted without another rotation.
- **Trim and write-zeroes** leave the block present; **a failed backfill fetch** wrote nothing; **a grow** extends the file with a hole.

Hash computation is **deferred to flush time**. The write path does zero hash or CRC work —
it only claims the blocks (set_present), writes data, marks them dirty, and appends to the WAL.
BLAKE3 is computed at flush time when the block is read from SSD anyway.

### Read Path (tiered, ~100ns to ~300ms)

```
Guest VM
    │ READ (NBD or ublk)
    ▼
WriteCache ──► is_present(block_idx)?
                      │
              ┌── YES ──► SSD pread    ~5µs  (hot path: dirty or clean-SSD)
              │           (SYNCING blocks → flushing file during flush)
              │
              └── NO (not yet written / fork from S3)
                      │
                      ├── VolumeManifest: block_idx → chunk_idx → [pack_id, ...]
                      │   (if no packs for chunk → block never written → return zeros)
                      │
                      ├── PackIndexCache: newest-first lookup by chunk_offset
                      │   ├── hit (index cached) → (hash, pack_offset, comp_length)
                      │   └── miss → parallel prefetch ALL pack indices for chunk from S3
                      │
                      ├── Tier 1: CleanCache memory (Foyer)           ~100ns
                      │           ├─ hit → return
                      │           └─ miss ▼
                      │
                      ├── Tier 2: CleanCache SSD (Foyer)              ~100µs
                      │           ├─ hit → return
                      │           └─ miss ▼
                      │
                      └── Tier 3: S3 range GET                        50-300ms
                                  ├── circuit breaker OPEN? → EIO immediately (no S3 call)
                                  └── ContentStore::get_chunk_block(chunk_idx, pack_id, offset, comp_length)
                                      ├── S3 error → EIO to guest (block stays NOT_PRESENT; next read retries)
                                      ├── BLAKE3 mismatch → HashMismatch error → EIO to guest
                                      └── OK → decompress (zstd or legacy LZ4, auto-detected) → verify BLAKE3 → insert CleanCache → return
```

Multi-block reads fan out with `futures::future::try_join_all()`. Sequential access (3+ consecutive chunk accesses) triggers prefetch of the next pack boundary to hide S3 latency. (`readahead.rs`)

**Parallel prefetch on cache miss**: On the first cache miss for a chunk, ALL pack indices for that chunk are fetched in parallel (up to N concurrent S3 range-reads). This collapses N sequential round-trips into 1 parallel batch (~50ms). (`write_cache/read.rs:resolve_block`)

### Background Sync (S3 upload)

```
FlushScheduler (event-driven: Notify from write path when dirty_count ≥ 500)
    │
    ▼
Phase 1 — Claim: CAS DIRTY→SYNCING for each dirty block (atomic snapshot)
    │           └─ Concurrent guest writes CAS SYNCING→DIRTY (blocks re-dirtied)
    ▼
Partition claimed (SYNCING) blocks by chunk (block_index / blocks_per_chunk)
    │
    ▼
Warm PackIndexCache for all affected chunks (cold start: fetch pack indices from S3)
    │
    ▼
For each chunk (one pack per chunk per flush cycle):
    ├── Build (hash, chunk_offset, compressed) triples via rayon parallel:
    │   ├── pread block from SSD
    │   ├── CRC32 verify from SparseCrcMap (if available)
    │   ├── Skip zero blocks (well-known hash sentinel)
    │   ├── BLAKE3-128 hash → compress (zstd by default; per-cache level)
    │   └── Collect into Vec<(hash, chunk_offset, compressed)>
    ├── WriteCache::name_pack(cid) → PackSlot::name → pack_window::may_name_exec   (slot = V_own.published + 1, token = the held token)
    ├── ContentStore::put_volume_pack() → p/{h}/{vol}/{inc}/{tok}/{seq}.{cid}   (no marker, no claim: the slot rule keeps the key)
    │   (a bless/OCI `chunks/` pack goes through ContentStore::stream_chunk_pack(); its upload steps are:)
    │   ├── WriteMultipart::new(put_multipart_opts(...))   ← streaming S3 upload
    │   ├── Write 16-byte header
    │   ├── For each block: writer.put(Bytes::from(compressed))  ← freed immediately
    │   ├── Write the index checksum (16 bytes) and the block index (N × 28 bytes, sorted by chunk_offset)
    │   ├── Write 8-byte GLIX trailer
    │   └── writer.finish()  ──► S3 at the pack's key (PackRef::key, built by key_grammar::build)
    ├── PackIndexCache::insert_entries(pack_ref, entries)
    └── VolumeManifest::append_pack(chunk_idx, pack_ref)
    │   (manifest now has [old_packs..., new_pack_id])
    │
    ▼
Phase 3 — Release:
    CAS SYNCING→NOT_PRESENT (evict from SSD)
        ├── Insert decompressed blocks into CleanCache (S3-FIFO probationary queue)
        ├── Copy failed/skipped blocks from flushing file to active file
        └── unlink("{name}.flushing")
    │
    ▼
Inline compaction: if chunk.packs.len() > threshold (default 16)
                    OR dead-block ratio > 50% (superseded entries across packs):
    └── compact_chunk(): merge N delta packs → 1 base pack
        ├── Load all pack indices from PackIndexCache (or S3 on miss)
        ├── Build merged block map: newest entry wins per chunk_offset
        ├── Fetch live blocks: S3 range-reads (the clean cache holds uncompressed blocks and is not read)
        ├── ContentStore::stream_chunk_pack() → stream new base pack to S3
        ├── VolumeManifest::replace_packs(chunk_idx, [new_pack_id])
        └── Old pack_ids removed from manifest → GC collects them eventually
    │
    ▼
Atomic commit: `HeadHandle::commit` the VolumeManifest (binary GLVM) into the volume's head (`h/{h}/{vol}`): one conditional PUT at the head version this writer holds (`V_own`). A superseded writer's commit is refused (`head_kernel::step_owned`: the head's token is above its own) and the cache latches `Fenced`; an unanswered commit is settled by a re-read before the next pack is named (`HeadHandle` `resolve`)
```

Each pack is self-describing — the block index is a footer (trailer → index entries), enabling suffix-only reads without a full object fetch.

## Concepts & Terminology

| Term | Definition | NOT |
|------|-----------|-----|
| Transport | The kernel-to-userspace block I/O channel: NBD (TCP/Unix socket, cross-platform) or ublk (io_uring, Linux 6.0+) | Not the storage layer — both transports use the same `BlockHandler` |
| BlockHandler | Transport-agnostic I/O handler: read/write/flush/write_zeroes/cache. TRIM/discard is not advertised — content after discard is undefined per the block protocol, so there is nothing to persist. | Not protocol-specific — knows nothing about NBD or ublk wire formats |
| Export | A virtual block device served over a transport, with its own cache and S3 prefix | Not a filesystem — raw blocks only |
| Block | Fixed-size unit of data (default 128 KB to match ZFS recordsize) | Not variable-sized |
| Volume Chunk | 128 MiB range of blocks (1,024 blocks of 128 KB = 1 ext4 block group). The unit of pack scoping, compaction, and metadata management. | Not a 128 KB block — "chunk" means 128 MiB range. Aligns with ext4 block groups, bounding database scatter to 2–3 chunks per flush |
| Pack | GLPK S3 object containing compressed blocks scoped to one volume chunk (zstd by default; legacy LZ4 packs still read via per-block codec auto-detection). Footer-indexed: header + block data + footer (checksum, index, GLIX trailer). | Not cross-chunk |
| PackRef | A manifest's name for a pack (`block/pack_ref.rs`): `Chunk(id)` is a base or layer pack at `chunks/{idx:04}/{id:016x}.pack` (written by bless and the OCI importer, shared by every fork of the base), `Vol{vol, inc, tok, seq, cid}` is a volume's own pack at `p/{h}/{vol}/{inc}/{tok}/{seq}.{cid}` (layout v5.1 s1, s3). The `(vol, inc, tok)` triple is interned, so a ref is `Copy`; the GLVM manifest stores the triples once in a source table (flag bit 2, `FLAG_SOURCES`) and each ref as `source, seq (varint), cid`. A manifest that names only `chunks/` packs keeps the plain `[u64]` form. `PackSlot` (V_own's `inc` and `published`) names a flush's packs at `published + 1`, decided by `pack_window::may_name_exec`; a flush with no slot fails (`CacheError::NoPackSlot`). When the head's CAS answers `SlotLost` (exactly one foreign commit on the attach version, s4.3) `WriteCache::restage_after_slot_lost` rebuilds the in-memory manifest from the stored head, moves the `PackSlot` to the adopted head, asks `manifest_publish::restage_plan` which Dirty or Syncing blocks to upload again (each block's key is the pack it was last uploaded in and no commit has named: `CacheInner::staged_keys`, cleared when a commit lands), and fails the pass with `CacheError::SlotLost { restage }` (a retry, not a fence, and never retried in place: the manifest no longer names the pass's blocks). The failed pass gives back exactly the blocks of `restage` (`flush_dirty_inner` requeues the plan and nothing else; a block the stored head names stays as the pass left it and the next pass's flushing-file recovery settles it), so eviction still needs a head that names the block, and the next pass names its packs at the slot after the foreign commit. A stored manifest that cannot be read ends in `CacheError::SlotLostUnreadable`: the writer is fenced, nothing retries in place. The model's `Adder` (`models/src/v51.rs`) calls the same `restage_plan` after a refused commit. `head::key_of` and `manifest_s3_key` build their keys with `key_grammar::build` (`pack_ref::rel_key`). The old collector scans `VolumeManifest::chunk_packs()` (the `Chunk` refs only); `p/` GC is `gc_pass` (W5). | Not the content id: that is `PackId` (`u64`, `content_pack_id`, a BLAKE3 over `pack_layout::cid_domain` (the GLPK magic and format version) and then each block's `(chunk_offset, hash, comp_length, bytes)`; `pack_layout::thm_cids_of_different_format_versions_never_collide`, `mut_cid_no_domain`), the `{cid}` of both key forms. The small path (`assemble_pack`) and the multipart path (`stream_pack_to_writer`) build their header, index and trailer from the same `pack_header` / `pack_entries` / `pack_footer`, which call `pack_layout::{header, entry, trailer}` (each `ensures` its bytes equal the spec; `mut_pack_trailer_diverges`; the paths' composition is pinned by the byte test, not a lemma), so a key's bytes do not depend on the path that wrote it (tests `the_small_and_the_multipart_path_write_the_same_object`, `upload_pack_writes_the_assembled_bytes_on_both_paths`). Collision-safe: birthday bound ~4.3 billion within one slot of one volume | Not a UUID. Collision-safe: birthday bound ~4.3 billion per chunk, and chunks see hundreds of IDs over their lifetime |
| VolumeManifest (GLVM) | Binary file mapping `chunk_idx → [pack_id, ...]`. Sparse: only written chunks appear. The root of an export's metadata. CRC32-protected. | Not the full block index — pack IDs point to self-describing packs that contain the block-level index |
| ChunkEntry | `Vec<PackId>` for one chunk, ordered oldest-to-newest. After compaction: single entry. | Not block-level index — that lives in each pack's embedded index |
| PackIndexCache | Two-tier Foyer HybridCache (64 MB memory + 2 GB SSD) keyed by `PackRef::cache_key` (128-bit BLAKE3 of the key text) `→ Vec<PackIndexEntry>`. SSD tier stores entries extent-encoded + zstd-compressed (~17 bytes/entry vs 28 raw). 2 GB holds ~117M entries = index coverage for ~7.5 TB of block data. Enables block-level resolution without S3 round-trips. | Not the block data itself — only the index entries. Not per-export — shared cache keyed by PackId. Lifecycle: the SSD tier is one file (`foyer_pack_index_v3/pack_index.cache`, one fd at any capacity; foyer's directory device held one fd per 16 MiB block, 128 at 2 GB). The cache owns the 2-thread runtime its foyer tasks run on; `Drop` closes the cache (flushing the SSD tier) and shuts that runtime down, because foyer's flusher/reclaimer tasks keep each other alive and otherwise hold the fd for the life of the process. Tested by `tests/pack_index_cache_fds.rs` |
| Pack Accumulation | Each flush `append_pack`s a new pack_id to the chunk's list. Overwriting the same block creates a new pack; the old pack still exists in S3 until compaction removes it from the manifest and GC deletes it. | Not immediate deletion of old data — compaction + GC handles that |
| Compaction | Inline merge of N delta packs → 1 base pack after flush. Triggered by pack count > 16 or dead-block ratio > 50%. Old pack_ids removed from manifest; GC deletes the S3 objects. | NOT inline pack deletion — compaction only updates the manifest. GC handles the S3 DELETE |
| Block State Map | Per-block state (NotPresent / Clean / Dirty / Syncing). Lock-free sparse page table with 2-bit packed `AtomicU8`. | Not the data itself — no hashes stored per-block |
| Drain | Flush all dirty blocks to S3 so the export can be stopped or migrated | Not a delete — S3 data is preserved |
| Clean Cache | Read-through Foyer HybridCache (memory + SSD tiers) for blocks fetched from S3 | Not the write cache (dirty blocks on local SSD) |
| Circuit Breaker | Lock-free S3 failure detector that fast-fails requests during outages | Not a retry mechanism — it prevents retries |
| Bless | CLI command that converts a raw disk image into a content-addressed base image in S3 | Not a runtime operation — offline image preparation |
| Snapshot | An explicit, versioned copy of an export's VolumeManifest stored at a stable S3 key. Never overwritten by background syncs. Pinned in S3 until explicitly deleted. | Not the same as a background `sync_manifest` — background syncs update `manifests/{name}` and do NOT create versioned snapshot keys |
| Fork | A new export whose VolumeManifest is copied from a parent's. The fork starts with an empty local SparseStateMap; unwritten blocks resolve through VolumeManifest → PackIndexCache → S3. | Not a full copy — parent pack files are never duplicated |
| Snapshot Sequence | A monotonic counter (`u64`) that increments on every flush. | Not a timestamp — purely an ordering counter |
| Manifest Tag | A named alias for a VolumeManifest, stored at `manifests/{tag}`. NOT a create source and has no `index/images` entry: `from: image:<n>` resolves only a base (`bases/` manifest; any other entry is refused 400, `resolve_source`), so a retried create meets the manifest it first met. | Not a snapshot sequence — not versioned; overwriting updates the pointer. A tag equal to the export's own name is its live manifest: it is replaced If-Match on the version the writer holds and the cache holds the ETag the store returns |
| File Rotation | After flush, blocks are evicted (SYNCING→NOT_PRESENT) and the flushing file is deleted. Local SSD is a bounded write-back buffer. Reads for evicted blocks go through CleanCache → S3. | Not optional — this is the only storage mode. CLEAN state exists only transiently during migration from older metadata |

## S3 Object Layout

```
{db_path}/
├── exports/{s3_prefix}/                         ← ContentStore root (shared by exports + bless)
│   ├── h/{h}/{export_name}                      ← the volume's HEAD register (v5.1 s2): fence token, life, definition and the VolumeManifest GLVM (chunk_idx → [pack_ids]): inline on S3 and, on DynamoDB, up to 8 KB (`ddb_meta::INLINE_MAX`); above that the head names a spill (the `m/` object below). `{h}` = 4 hex of blake3(name). The ONLY place a volume's manifest lives
│   ├── manifests/{tag_name}                     ← Named manifest tag (same format, arbitrary name)
│   ├── manifests/bases/{image_name}             ← Blessed base image VolumeManifest (glidefs bless): the publish/claim object and the collector's root. A create never reads it: the manifest is also inline in the base's `index/images/{name}.json` entry
│   ├── snapshots/{export_name}/{sequence:020}   ← Versioned VolumeManifest (zero-padded sequence)
│   ├── snapshot-owners/{export_name}/{owner}/{sequence:020}  ← empty marker: the owner's cut (written before the manifest)
│   ├── m/{h}/{vol}/{inc}/{tok}/{seq:020}.{cid:016x}  ← a DynamoDB volume's manifest over 8 KB (the head's spill, layout v5.1 s2): PUT create-only BEFORE the head CAS that names it; a lost CAS leaves an orphan that `gc_pass` collects like a pack. The head object holds this key's text where an inline head holds the manifest (a seize moves `tok`, so the key cannot be re-derived). Never written on S3
│   ├── p/{h}/{vol}/{inc}/{tok}/{seq:020}.{cid:016x}  ← a volume's GLPK pack (layout v5.1; written by flush and compaction)
│   └── chunks/{chunk_idx:04}/
│       └── {pack_id:016x}.pack                 ← base/layer GLPK pack (bless and OCI import only; self-describing: header+index+data)
└── index/                                       ← Logical→physical resolution (name-keyed, prefix-independent)
    ├── images/{image_name}.json                 ← image:<name>    → {pool, manifest}
    └── snapshots/{volume}@{seq}.json            ← snapshot:<id>   → {pool, volume, sequence, parent}
```

(There is no name-keyed index: the definition is the volume's head (`head.def`, T4.1), and a name is never mapped to a pool. The pool is the caller's `{pool, inc}`; a `volume:<name>` source carries its own record, `from_pool` and `from_inc`.)

Chunk directories use 4-digit zero-padded indices (`chunks/0000/`, `chunks/0001/`, ...). A 1 TB device has 8,192 chunks (128 MiB each). A compacted chunk has exactly 1 pack file; an uncompacted chunk may have up to `DEFAULT_COMPACTION_THRESHOLD` (16) packs.

**Manifest size by scenario:**

| Scenario | GLVM size |
|----------|-------------|
| 100 GiB, 10% written, compacted | ~1.2 KB |
| 1 TB, 50% written, compacted | ~57 KB |
| 1 TB, 50% written, 4 packs/chunk | ~155 KB |
| 1 TB, 100% written, 4 packs/chunk | ~311 KB |

## Core Mechanism: Write-Behind Cache

GlideFS decouples write latency from S3 round-trip time. Writes land on local SSD immediately; a background scheduler uploads dirty blocks to S3 as content-addressed packs.

### Lock-Free Hot Path

The write path avoids all locks. Three techniques make this possible:

1. **Positional I/O** (`pread`/`pwrite`): The `SyncFile` wrapper uses POSIX positional I/O, which is atomic per-syscall and doesn't use the file position pointer. No locking needed for concurrent block reads and writes. (`write_cache/inner.rs:SyncFile`)

2. **Sparse state map** (CAS + sparse page table): `SparseStateMap` stores per-block state in a two-level page table with 2-bit packing — 4 entries per `AtomicU8`, 16,384 entries per 4KB page. Pages are allocated on first write via CAS — empty exports use ~4KB for the directory. State transitions (`set_present`, `transition_to_dirty`, `transition_dirty_to_syncing`, `transition_syncing_to_not_present`) are CAS-on-byte loops with no global lock. (`block_map.rs:SparseStateMap`)

3. **Sparse CRC map** (AtomicU32 page table): `SparseCrcMap` tracks CRC32 checksums for dirty blocks using the same two-level page table pattern as `SparseStateMap` — 1,024 `AtomicU32` entries per 4KB page, lazily allocated. Checkpoint computes CRC32s; flush verifies them to detect SSD corruption. Lock-free: stores, loads, and CAS operations on `AtomicU32` with no shard locks. (`block_map.rs:SparseCrcMap`)

4. **Sequence numbers**: A monotonic `AtomicU64` counter (`SequenceNumber`) provides WAL ordering. Each write bumps the sequence; the max sequence is persisted in `block_states` metadata so it survives crash recovery. (`block_map.rs:SequenceNumber`)

### Content Addressing

Every block is identified by its BLAKE3-128 hash (16 bytes, truncated from 256-bit), computed at flush time (not on the write path). This enables:

- **Within-batch deduplication**: During flush, zero blocks and within-batch duplicates are deduplicated (seen_hashes set). Two blocks at different `chunk_offsets` with the same hash each get their own index entry — required for the read path to resolve them by position.
- **Integrity verification**: Read path verifies the hash after S3 fetch and decompression (codec auto-detected: zstd or legacy LZ4).
- **Sparse manifests**: VolumeManifest only stores chunks that have been written — a 500 GB export with 2 GB of data has a tiny manifest.

The well-known hash of a 128 KB zero block (`zero_block_hash()`) lets the flush path skip blocks that are all-zeros — they're deduplicated without storage or S3 interaction. (`block_map.rs`)

### Pack Accumulation vs Compaction

Each flush cycle produces one delta pack per dirty chunk and appends its ID to the manifest. Overwriting the same block does NOT remove the old pack — both the old and new packs exist in S3. Only compaction removes stale packs from the manifest.

**Why accumulate instead of in-place update?** S3 objects are immutable. "Updating" a pack requires creating a new pack, uploading it, and atomically swapping the manifest. Accumulating packs amortizes this cost: compaction runs infrequently rather than on every flush.

**Compaction triggers** (two-pass evaluation after each flush):
1. **Pack count**: chunk has more than `DEFAULT_COMPACTION_THRESHOLD` (16) packs
2. **Dead-block ratio**: >50% of entries across a chunk's packs are superseded by newer entries (catches heavy overwrites on few-pack chunks)

**Compaction algorithm** (`compact_chunk()`; every decision is `compaction_kernel`, see "Store writes proven in `kernels/`"):
1. Merge all pack indices — newest entry wins per `chunk_offset` (`plan`); zero blocks are kept as tombstones without a fetch; an empty merge uploads nothing and only removes the packs
2. Fetch live blocks with S3 range-reads (the clean cache is not consulted: it holds uncompressed blocks); each block's hash is verified (`hash_matches`) because the result may become the only copy
3. Stream to a single GLPK base pack via `stream_chunk_pack()`
4. Upload completes — index and trailer appended by the streaming writer (no manifest names the result yet; a crash leaves an orphan for GC)
5. `replace_packs_cas(chunk_idx, old_pack_ids, [new_pack_id])` (`swap_packs`) — CAS-replaces old pack_ids in the in-memory manifest, detecting a diverged list; packs appended since stay named
6. The flush scheduler then syncs the manifest (3 attempts, then the next flush or compaction retries). Until that PUT lands the stored manifest still names the old packs, so a crash restarts from a manifest that names every live block. The packs the swapped list no longer names are `released` and logged; the collector, not compaction, decides whether any is deleted.

Old packs are NOT deleted inline. After `replace_packs`, the old pack_ids are absent from the live manifest. GC identifies them as dead and deletes them after the grace period. This design keeps the flush path simple (no snapshot scanning inline) and leverages GC's existing safety mechanisms (grace period, max-delete cap, snapshot pinning). (`write_cache/compact.rs`)

### Circuit Breaker (S3 Resilience)

A lock-free circuit breaker protects against S3 outages. All mutable state is packed into a single `AtomicU64` — state transitions use compare-and-swap, no multi-variable coordination.

```
                failure_threshold reached
    ┌─────────┐ ──────────────────────────► ┌────────┐
    │ Closed  │                             │  Open  │
    └─────────┘ ◄────────────────────────── └────────┘
         ▲        success in half-open           │
         │                                       │ reset_timeout elapsed
         │        ┌─────────────┐                │
         └─────── │  Half-Open  │ ◄──────────────┘
           success└─────────────┘
                        │ failure
                        ▼
                   back to Open
```

| From | Event | To | Default |
|------|-------|----|---------|
| Closed | N consecutive connectivity failures | Open | N = 5 |
| Open | Reset timeout elapsed | Half-Open | 30s |
| Half-Open | Probe request succeeds (×3) | Closed | 3 probes |
| Half-Open | Any probe fails | Open | — |

Two failure policies: **Consecutive** (N failures in a row) and **Windowed** (N failures within a time window). Only connectivity errors count — business logic errors (404, etc.) don't trip the breaker. (`circuit_breaker.rs`)

## Deduplication Model

Dedup happens in three places, at three different granularities, and they don't behave the same way. Knowing which is which explains what actually shares storage and what doesn't.

| Tier | Addressed by | Granularity | What it dedups |
|------|--------------|-------------|----------------|
| **Lineage (CoW)** | manifest reference | block (pack-id list) | A fork/snapshot inherits the parent's manifest and shares the parent's packs (same `s3_prefix`). This is the **primary** cross-volume dedup — but only *along ancestry*. |
| **Host clean cache** | **content** (BLAKE3-128) | 128 KiB block | Host-global, shared across all exports. Two *unrelated* volumes that read a byte-identical block resolve to **one resident copy** in RAM/SSD. No lineage, no opt-in. |
| **S3 packs** | **position** (chunk + offset) | pack | A pack lays blocks out in `chunk_offset` order. Dedup is limited to: zero blocks (skipped), cross-flush re-writes of the *same (offset, content)* (`blocks_cross_deduped`), identical *whole* packs within a prefix (`head_chunk_pack`), and OCI `--layered` (whole layers by digest, global `layers/{digest}`). |

### The addressing asymmetry (and why it's deliberate)

**S3 is position-addressed; the host cache is content-addressed.** That is a design choice matched to each tier's access pattern, not an inconsistency:

- **S3 (cold, bulk):** consecutive logical blocks sit contiguous in a pack, so a multi-block read is **one ranged GET** and a flush is **one PUT**. S3 bills per request, so locality and batching dominate cost. Content-addressing each block would scatter consecutive blocks by hash → N random GETs, N× requests, no batching.
- **Host cache (hot, random-access):** there is no locality concern in RAM, and memory is scarce, so **dedup is density**. Content-addressing is the right primitive.

Content-addressing and range-read locality are fundamentally opposed (this is the same tension that rules out content-defined chunking here). So each tier picks the axis that matters for it.

### Consequences (the things this implies)

- **Cross-lineage content overlap is *not* deduped in S3** — only the host clean cache (per-host, content-addressed) and OCI `--layered` (whole shared base layers) catch it. Two independently-blessed images in different prefixes store their shared bytes twice in S3.
- **Within a rootfs, identical content at different offsets is stored once per offset in S3** (position-addressed). Zeros (skipped) and hardlinks (shared extents) — the bulk of intra-image duplication — are already neutralized; what remains is non-hardlinked identical files, usually small. The host cache dedups all of it on read regardless.
- **`WriterOption::AlignData` helps the cache, not intra-rootfs S3.** Aligning a file to the block grid makes it produce identical *block hashes* at stable offsets, which the content-addressed cache exploits and which lets *whole packs* match across deterministic re-blesses. It does **not** dedup those blocks within a rootfs in S3, because packs are position-addressed.
- **More S3 dedup is only available at pack/layer granularity** (`--layered`, or a future global content-addressed pack store), never sub-pack block dedup — that would break range reads. A global pack store's cost is GC: pack liveness is O(all manifests), whereas layer liveness is O(images) — which is why `--layered` exists and finer-grained global dedup doesn't.

### Compression

Blocks are compressed independently at flush time via `block_map::compress_block(data, level)`. The default is **zstd-1** for runtime exports (~LZ4 compress cost, ~23% smaller) and **zstd-19** for `bless` (offline, write-once/read-many; ~37% smaller, and zstd decode is ~level-independent so the most-read data pays only at build time). `GLIDEFS_COMPRESSION_LEVEL` overrides the default; `0` pins legacy LZ4.

The read path (`decompress_block`) detects the codec per block by sniffing the zstd frame magic, so **legacy LZ4 packs remain readable forever** — there was no on-disk format change. A pack may even hold both codecs (compaction reuses each block's original compressed bytes). `content_pack_id` mixes the compressed bytes, so a zstd pack simply gets a new id; cross-flush dedup keys on the *uncompressed* BLAKE3 hash and is codec-independent. Compression is orthogonal to dedup — it shrinks stored/transferred bytes without changing what shares.

## File Rotation & Eviction

Local SSD is a bounded write-back buffer, not a persistent cache. After each flush to S3, blocks are evicted (SYNCING→NOT_PRESENT) and the flushing file is deleted. SSD footprint per export: `(dirty + syncing) × block_size` — only blocks modified since the last flush consume local space.

### File Rotation

Two files, deterministic naming. Writes accumulate in the active file. At flush time, the active file becomes the flushing file (atomic rename), a new sparse active file is created, and the flush reads from the flushing file. Direct `block_idx × block_size` addressing preserved throughout.

```
Normal:        {name}.cache          ← active, receives all writes
During flush:  {name}.cache          ← new active (sparse, receives new writes)
               {name}.flushing       ← old active (immutable, being uploaded)
After flush:   {name}.cache          ← active
               (flushing deleted)
```

**Rotation sequence** (inside `flush_dirty_inner`, under `flush_lock`):

1. Acquire `data_file` **write lock** (blocks all pwrite/pread)
2. `flushing_active.store(true)` — signals ublk to stop using io_uring registered fd
3. `rename("{name}.cache", "{name}.flushing")` — crash recovery boundary
4. Create new sparse `SyncFile` at `"{name}.cache"` (set_len to device_size)
5. CAS DIRTY→SYNCING for all dirty blocks (snapshot under the lock)
6. Swap `data_file` handle (new active file goes into the RwLock)
7. Store old handle in `flushing_file: Mutex<Option<Arc<SyncFile>>>`
8. Release write lock (~15µs total hold time)
9. `compute_flush_batch` reads from `flushing_file` (rayon parallel: pread + CRC32 + BLAKE3 + compress)
10. Stream GLPK v3 packs to S3
11. Finalize: CAS SYNCING→NOT_PRESENT (evict), copy skipped blocks flushing→active
12. Checkpoint (`.meta` + WAL), then ask `flushing_file::unlink_verdict`; on `Unlink`: `flushing_active.store(false)`, drop flushing_file, `unlink("{name}.flushing")`

**The flushing file's unlink** (`flushing_file::unlink_verdict`, executed by `WriteCache::retire_flushing_file`, the only place the running cache unlinks it): the file is the way back for a block a flush claimed (SYNCING: its bytes are only there) and for an eviction the `.meta` on disk does not yet show (recovery re-flushes a block the `.meta` lists as SYNCING or DIRTY, so without the file it would flush zeros over the store's data). It goes only when `syncing_block_count == 0`, `checkpointed_epoch >= evicted_epoch` and `synced_epoch >= copied_epoch`: `evicted_epoch` counts SYNCING→NOT_PRESENT evictions (`CacheInner::evict_synced`), `checkpointed_epoch` is the eviction count read before the snapshot of the last durable `save_block_states`; `copied_epoch` counts copies from the flushing file to the active file (a promote, a failed flush's give-back, a skipped block, recovery's copy-back: all in the page cache until synced) and `synced_epoch` is the count read before the last `fsync` of the active file (`CacheInner::sync_data`; `retire_flushing_file` syncs, then asks again). Recovery (`init.rs`) copies per `flushing_file::recopy_verdict`, syncs the active file, and only then unlinks (and syncs the directory); a crash anywhere re-runs it over the same file. The Verus model (`flushing_file::Fl`) includes power loss (memory and unsynced bytes are lost, an unlink may be undone) and recovery, repeated: `thm_f_every_block_is_recoverable`. A router abort of a flush task (`forget_export`, purge teardown) stops the flush at an await point, and each await point is a separate model event, so the state it leaves is in the invariant; if the cache is dropped it is a crash. A purge removes the export's cache, flushing file, `.meta`, WAL and lockfile (`router.rs` `remove_local_files`), so a create after a delete finds nothing and `open_fresh_active` admits it; only an earlier export's unflushed state is refused. The unlink is a directory change counted in `dir_epoch`: a directory fsync that fails after it is retried by every FLUSH, which fails until it succeeds, as for a rotation (`mut_unlink_dir_sync_forgiven`). Every path asks: the end of a flush, the start of the next (which retries a failed checkpoint before it refuses a cycle with `rotation_blocked`), `sync_manifest`, the failed-flush release, the empty-snapshot cleanup, and takeover recovery. A cycle that cannot retire the file flushes nothing; it never rotates over it. A skipped block (CRC mismatch) is re-dirtied only after its bytes were copied from the flushing file to the active file (`flushing_file::skipped_block`); with no flushing file, or a failed copy, it stays SYNCING for the next cycle's retry.

**CRC baselines and zero-copy**: USER_COPY writes record per-page CRC32C baselines at pwrite time; ublk zero-copy writes never see the bytes, so `commit_after_zc_write_with` invalidates (zeroes) any older baseline for the touched pages instead. A flush that skips any block for CRC mismatch is not a complete cut: `snapshot()` and `flush_to_s3()` re-flush (up to 3 passes) while skips are explained by a write race, and return `CacheError::FlushSkippedBlocks` publishing nothing if skips persist or any skip is unexplained (possible cache-file corruption).

**SSD footprint**: With 128KB blocks, 500 blocks_per_pack, 5s flush interval: ~64MB active + ~64MB flushing = ~128MB per export during flush. Outside flush: just dirty blocks since last flush.

### Read Path After Eviction

Evicted blocks (NOT_PRESENT) resolve through the standard cold path: VolumeManifest → PackIndexCache → CleanCache → S3. The flush path warms CleanCache with decompressed block data during upload, so the first read after eviction typically hits the S3-FIFO probationary queue (~100ns) rather than making an S3 round-trip.

### Crash Recovery

If a crash occurs mid-flush, the flushing file persists on disk. On startup:

1. `load_metadata()` converts SYNCING→DIRTY (conservative)
2. If `{name}.flushing` exists: copy all DIRTY block data from flushing file to active file
3. fsync the active file and the cache directory, then delete the flushing file (`durability::recover_plan`: the copies are the only copy once the source goes, so they are durable first; the same tail runs in `release_flushing_file`, `recover_pending_flush_file` and the orphan removal in `flush_dirty_inner`)

**Invariant**: after recovery, no flushing file exists. All blocks are DIRTY (in active) or NOT_PRESENT (in S3). The slot of every NOT_PRESENT block is a hole (see "Backfill on write").

### What an acknowledged FLUSH makes durable

The contract is FLUSH and FUA only: a write is acknowledged with its data and WAL entry in the page cache (there is no `wal_sync` option). A guest FLUSH, or a write with FUA (decoded by `durability::decode_io` on every transport, ZC included), makes every earlier acknowledged write durable. `WriteCache::flush` executes `durability::flush_plan`, under the rotation gate (the data-file read lock), so no rotation moves acknowledged writes between the plan and its syncs:

**A failed sync** (`block/local_sync.rs`, `durability::SyncLatch`). Linux reports a write-back error once per open file and marks the pages clean, so the next `fsync` succeeds without having written them. Every sync of the data file, the rotated file and the WAL goes through `LocalSync::sync` (`SyncFile::sync_all` and `Wal::sync` take it), which latches the first failure for as long as the cache is open; a success waits for the syncs running beside it before it reads the latch, because one of them may have consumed the error. From then on every FLUSH and FUA write answers EIO, no marker is appended, no checkpoint writes `.meta` or truncates the WAL, and an error is logged and `glidefs_local_sync_failed` is 1. Reads and unflushed writes keep working. Only opening the cache anew clears it.

Saving the data: a drain, snapshot or detach uploads from the cache (each block still checked against its CRC) and publishes. It has **one rotation left**: retiring the flushing file needs a checkpoint. So the background flush stops rotating, a pass with nothing DIRTY or SYNCING is complete without rotating (`durability::nothing_to_flush`), and a detach that drained everything removes the WAL, `.meta` and data files, which are older than the store, before it clears the writer mark (`WriteCache::discard_unsynced_state`). **What still needs a restart of glidefs** (stop and start; a handoff is refused because its freeze FLUSH fails): a flushing file already present when the sync failed with blocks still DIRTY, a failed upload in that one pass, or writes made after it. The new open clears the latch and recovers from the files. It reads them through the page cache, so without a power loss in between it cannot tell which of those bytes reached the disk.

**Group commit.** `WriteCache::flush` numbers its flushes (one runs at a time) and answers a caller with the first flush that began after the caller arrived (`durability::group_need`, `group_verdict`: the flush already running never answers it; a failed flush answers its callers with the error, and a later success answers any it covers, unless a sync of the data files or the WAL failed: see **A failed sync**). Concurrent FUA writes, guest FLUSHes and handoff flushes therefore share fsyncs. A copy-path FUA write waits on the blocking pool, not a runtime thread. On the zero-copy path `ZcTarget::after_write` returns `ZcAck::SyncThen` for a FUA write (the commit and WAL append are done, the sync is owed); the worker batches the ones whose CQEs it reaped in one pass behind one `sync_owed` (an off-thread `flush`; the worker must never block on the rotation gate, whose queued writer waits for guards that drop on the worker) and acknowledges each through `durability::owed_ack` (a failed sync is `-EIO`). A batch is the same as a FLUSH issued after its writes, which the theorem already covers: no model change. Measured on m5d.2xlarge (write-through instance NVMe, no volatile cache, so no device flush to save): fio `randwrite_4k_dsync` copy 13k to 49k iops; zero-copy 55k to 58k, which is the drive's rated 4 KiB random write rate (57k), so a durable 4 KiB write cannot go faster there.

- the active file, always;
- the rotated (flushing) file, once per rotation (`rotated_synced`): writes acknowledged before the rotation live there and the rotation does not sync it;
- the WAL, always;
- the cache directory while any change of it is unsynced (`dir_epoch > dir_synced_epoch`): a rotation's rename and new file, a metadata snapshot's rename are durable only after a directory fsync. A failed directory fsync leaves the epoch pending, so every FLUSH retries it and fails until it succeeds.

`checkpoint()` takes `flush_lock` (a flush that checkpoints itself, and `sync_manifest_locked`, call `checkpoint_locked`), so a snapshot is never taken in the middle of a rotation, upload or eviction and the model's atomic Checkpoint step is the code's; a write racing the snapshot is the model's `quiet = false` Checkpoint followed by a Write. It truncates the WAL only when `durability::checkpoint_verdict` says so: the snapshot is saved, its rename is covered by a directory fsync, nothing was appended since, no handoff runs. A failed directory fsync keeps the WAL and the checkpoint returns an error.

`durability.rs` proves, over every write with no bound (Write, Flush, Rotate, UploadDone, Checkpoint, Crash, Recover; the environment: fsync covers its file only, a directory change is durable after a directory fsync, unsynced bytes may be absent or torn), that a write covered by an acknowledged FLUSH, or written with FUA, is in the recovered image and stays so through further crashes. The model composes the kernel fns' specs; `scripts/verify-kernels.sh --features mut_d1_today ...` (one mutant per past behaviour) goes red. Checkpoints are atomic in the model: the concurrent snapshot window is the `seq_counter`/`truncate_if` rule below.

#### A durable mark over data that is not durable (H-2)

A write takes its sequence number after its data landed, so a WAL entry can be made durable (by the WAL sync of a FLUSH whose data syncs began before the write) while its data is not. After a crash the block is marked DIRTY over zeros where the store holds an older, durable value, and the next flush uploads the zeros. Two durable marks need the same guard, and neither costs an extra fsync per FLUSH:

- **WAL records.** `WriteCache::flush` reads the sequence counter before its data syncs, syncs the active (and a rotated) file, appends one marker record (`trusted_below = counter + 1`, `Wal::append_marker`, decided by `durability::flush_marker`: nothing when an earlier marker covers it) and syncs the WAL. Every record with a smaller sequence had its data written before those syncs, so it is durable once the marker is. After a power loss `durability::replay_action` lets a record mark its block DIRTY only below the highest durable marker; a record above it is counted (`recovery_warnings`) and ignored, so the block stays as the metadata says (NOT_PRESENT reads the store). A handoff's tail replay has no power loss between the writes and the replay, so every record marks. A marker names no block; the WAL rewrite on recovery appends a marker over the entries it keeps (it syncs the data file first); emptying the WAL forgets the markers. Cost: one 36-byte append per FLUSH that has new records, no fsync. An unflushed write survives a process crash only if a later FLUSH or checkpoint covered it (the contract is FLUSH and FUA).
- **Metadata snapshots.** `save_block_states` collects the blocks it names, then syncs the data files (`durability::checkpoint_data_plan`: the active file, and the rotated file once), then writes the metadata, so every named block's data is durable when its mark is. Cost: one data-file fsync per checkpoint (every ~5s while dirty). Under the WAL guard the data file is taken with a bound (`try_read_for`): a queued rotation or materialization writer would otherwise wait on appenders that wait on the guard; a contended checkpoint fails and retries.

The model (`durability::Vol`) splits a FLUSH into `FlushData` (reads the counter, syncs) and `FlushWal` (marker and WAL sync), with writes, rotations, checkpoints and crashes between them; its invariant says every mark recovery acts on (a named block, a replayed record, a block below a flush's bound) has durable data. `mut_h2_today` (a record marks after a power loss though no marker covers it) and `mut_d9_today` (a snapshot names blocks before syncing their data) are red.

**The rotation boundary** (`flushing_file::recopy_verdict`, harness H-1): before every rotation's rename (and only once every directory change is covered by a directory fsync: `flushing_file::rotate_verdict` returns `SyncDirFirst` while `dir_epoch > dir_synced_epoch`, so a lost unlink of the previous flushing file cannot sit beside the new marker (finding F1); the sync runs under the same lock, and when it fails the rotation does not run: counted in `glidefs_rotation_dir_sync_failures_total` and returned, the next flush retries it), `rotate_data_file_inner` writes the sequence of the newest write in the active file to `{name}.rotation` and syncs it (one `fdatasync` under the data-file write lock per rotation). Recovery with a flushing file on disk reads it and decides per block: a block whose newest WAL record is at or below the boundary (or, with no record, whose `.meta` predates the boundary or lists it SYNCING) is copied from the flushing file; one with a newer record keeps the active file's bytes. A promote that turns a SYNCING block DIRTY writes its WAL record itself (the write path's own `transition_to_dirty` then sees DIRTY and logs nothing), and a failed flush's give-back syncs its copies before re-dirtying. No boundary (marker missing, `.meta` without one) refuses with `CacheError::RotationBoundaryLost`.

**Recovery fails closed** (`flushing_file`): a WAL that cannot be opened (other than `Locked`) or read (an I/O error, not a short last record) is a typed refusal (`CacheError::WalUnreadable`, `Wal::replay` returns the error) and the file stays on disk. A fresh cache (`open_fresh_active`, forks and bless) refuses a directory holding an earlier export's unflushed state: a flushing file, a WAL with entries, or a `.meta` that lists SYNCING or DIRTY blocks or cannot be read (`CacheError::StaleCacheState`). After a handoff, a missing flushing file is not read as "the predecessor's flush completed": `recover_pending_flush_file` reads the `.meta` on disk, evicting a SYNCING block only if it shows the eviction checkpointed (`flushing_file::absent_flushing`) and re-dirtying the rest.

#### What it does not make durable: the cache device, and the writer mark (bug 22)

An acknowledged FLUSH is durable on the local cache device only; publication to the store is asynchronous (`handler.rs` flush path). The default contract is therefore: **FLUSH/FUA is as durable as the cache device, and the loss of the cache directory (node or SSD loss) is the loss of every acknowledged write the store does not yet hold.** Recovering such a volume from its last published head is a **rollback**: a visible, operator-initiated event, never a silent open. (An empty cache over an older head would otherwise read zeros where the guest acknowledged data: `glidenfs verify/linux/persistent.md`, crash-fresh.)

The head carries the fact, not the cache (`head_kernel::Head::{mark, mark_since, rollbacks}`, fmt 3, written by the head's own CAS; no second object):

- **Set.** An attach that opens a writer sets `mark` to a fresh attach id in the seize's own CAS (`FreshEvent::Seize { mark }`, `HeadRegister::attach_marked`); `mark_since` is the head version it was set at. Every writer attach on an existing head goes through the verdict and sets the mark: the router's open (`WriteCache::attach_head_marked`) and every other (`WriteCache::seize_marked`: the in-place fork, the create retry that finds its own head, the handoff successor). The id is first made durable in the cache directory (`{name}.attach`, temp file, sync, rename, directory sync, `persist_attach_id`), so a head that holds a mark always has a directory that can own it. An equal-token re-attach that carries a new mark writes (one CAS more than the seize it would have made); one that carries none, or its own, writes nothing.
- **Decide.** `cache_loss::attach_verdict(mark, local)`, called by the router's attach (`WriteCache::attach_go_on`, through `cache_loss::attach_go`) before anything is opened: no mark is `Proceed` (the attach sets its own), a mark equal to the directory's id is `Replay` (the normal `open()` replays the WAL; the head is not written again), any other mark, an absent directory included, is `CacheError::CacheLost { attach_id, since_version }`: a typed refusal (409 `cache_lost:` on the create/attach routes), counted in `glidefs_failloud_total{kind="cache_lost"}` (`GlidefsFailLoudLeak`, page), with nothing opened or written. Proven in Verus with no bound: a cache never proceeds over a mark (`thm_an_empty_cache_never_proceeds_over_a_mark`), replays only its own (`thm_a_cache_replays_only_its_own_mark`), and the clear that the DETACH teardown makes (the export quiesced, then drained clean) lets a later fresh attach proceed (`lemma_a_delivered_drain_clears_the_mark_in_rank_steps` and `lemma_a_delivered_drain_lets_a_fresh_attach_proceed`: the ranking `drain_rank` is the writes the environment still has to deliver up to the writer's clear and every write before it lowers it by one; `run_k` runs the environment's write sequence (a refused write changes nothing); the named fairness axiom DRAIN-DELIVERED (`drain_delivered`) is a predicate on that sequence and a `requires` of the lemma: the writer's clear is in it and no write before it supersedes the writer; the bound is `k >= drain_rank`, after which the head holds no mark at some step; proved by induction over `k`, the kernel's `Clear` derived `Ok` at the clear from the writer still standing, never assumed, and nothing assumed of the writes after it; `lemma_only_a_proceeding_attach_raises_the_mark_rank` and `lemma_an_owner_write_keeps_the_mark_rank` say nothing else moves the rank), as does a rollback. A head is BORN with its writer mark (bug 23): the create's own CAS carries the id the cache directory persisted first (`WriteCache::birth_mark`, `head_kernel::create`), so a cache lost in the volume's first session is refused like any later one. The re-PUT of an attached export (`enforce_attach_fence_on`), the in-place fork, the create retry and the handoff successor all decide through the same verdict (`WriteCache::decide_attach`), and the fork-into-a-new-name create retry does too (bug 26, `WriteCache::seize_marked`). The type system keeps it so: `HeadRegister::attach_marked`, the only fn that writes a seize in production, takes a decider that returns an `AttachGo`, called on EVERY read the seize is conditioned on (the caller's first read and each re-read after a lost CAS, so a `Replay` decided on a head that has since moved to a foreign mark is decided again and refused `CacheLost`, never seized over with mark `0`; `mut_attach_verdict_on_first_read`), and `cache_loss::attach_go(mark, local, id)` mints it only over the observed facts (the read head's mark, this directory's id): it decides the verdict inside and takes no `Verdict`, so a caller cannot hand one in (`performer-types.txt` lists `Verdict` for `AttachGo`: `MINT-ECHO` fails a mint that branches on one), and `attach_head_marked` decides through `decide_attach`, never from a verdict handed in. The only literal go-ahead is `attach_go_keeping_the_mark`, compiled only with the kernels' `test-utils` feature (`TESTUTILS-PROD`), and `gate-sites.py` (`LITERAL-MINT`) fails a call to it outside test code; `gate-sites.py` fails a fn that builds `FreshEvent::Seize` without one (`head_seize`).
- **Clear.** The teardown that drains clean clears it (`FreshEvent::Clear`, `HeadHandle::clear_mark`, from `close_export` after the handler is closed and nothing is dirty, syncing or unpublished): detach, sleep and shutdown. Every clear takes a `cache_loss::ClearGo` (`WriteCache::clear_writer_mark`), minted only by `clear_go` (the teardown; `may_clear_mark`) or `clear_go_failed_create` (a failed create's unwind, `Router::cleanup_failed_create`: quiesced, nothing owed, not superseded, manifest not ahead of the store: `thm_a_failed_create_never_clears_an_unpublished_mark`, red under `mut_failed_create_clears_ahead`; completeness `lemma_a_quiesced_clean_failed_create_may_clear`; a manifest ahead keeps mark and files for the retry). `quiesced` is a `Quiesced` the router builds only by closing the handler (`quiesce`), not a literal. A clear the store refuses is owed like a failed final manifest sync: the detach is not reported and the retry clears again. A superseded writer clears nothing (the clear is fenced; the mark is the new owner's). A live `drain_export` never clears: a guest may write again.
- **Hand over.** A handoff successor opens the same cache directory (the same attach id) and its head attach decides through the same verdict (`takeover_exports` calls `seize_marked`): `Replay`, so it carries no new mark and the mark stays in the one CAS the handoff already makes. A successor whose directory does not own the head's mark fails the takeover (`Fetch::Failed`, the predecessor revives). The handoff model (`models/src/handoff.rs`) takes the verdict, the seize and the drain from the kernels: an attach sets the mark, a drain clears it, a lost directory is refused (`h2_a_lost_cache_is_refused_never_served_empty`).
- **A drain alone does not clear (bug 29).** `POST /drain`, a resize's drain and `drain_all` publish what is dirty and leave the export attached and writable; a write acked after them is covered by no head write, so the head cannot say a later fresh cache lost nothing, and the mark stands (`cache_loss::may_clear_mark` needs `quiesced`: `thm_a_drain_of_a_writable_export_never_clears`, red under `mut_drain_alone_clears_mark`; test `bug_repro_a_drain_without_detach_keeps_the_mark_because_the_export_can_still_write`). Only the detach teardown, which closes the handler first and then drains clean, clears it (`a_detach_clears_the_mark_so_a_fresh_cache_proceeds`; completeness `lemma_a_quiesced_clean_drain_may_clear`). A caller that drains and then loses the host with the export still attached (a failed tag between drain and delete) therefore finds the mark standing: the refusal is the safe answer, and the way out is to detach (not drain) the export before leaving it, or `POST /rollback` when the host is already gone.
- **Accept the loss.** `POST /api/exports/{name}/rollback?pool=&inc=` (`ExportRouter::rollback_export`, `HeadRegister::rollback`, `FreshEvent::Rollback`) clears the mark by CAS and counts the acceptance in `rollbacks` (the volume's identity for a consumer that must not trust older state: it is in the reply and in `GET /api/heads`). Idempotent (a head with no mark answers `rolled_back: false`); refused `still_attached` for an export attached on the node. The rollback also raises the head's token by one (`thm_a_rollback_fences_the_prior_writer`, red under `mut_rollback_no_fence`): a writer still live on another node holds the old token, so its next commit or clear is `Fenced` and can never publish over the rollback; the local `still_attached` check is only the fast answer. The next placement attaches at a token at least that high (a new lease revision does).

A new volume (a blank create, a fork into a new name) is born with its writer's mark (bug 23), so a cache lost in its first session is detected. The CLI tools that build a cache (`open_fresh_active`: `push`, `bless`, `boot_profile`, the OCI boot capture) read no head and set no mark. `mut_cache_loss_today` is main before the mark: the open path reads no mark and sets none (no `.attach`). It is red in Verus, in the router tests (`a_fresh_cache_over_an_undrained_head_is_refused_until_the_operator_rolls_back`, `an_in_place_fork_on_a_fresh_cache_over_a_foreign_mark_is_refused`, `seize_marked_refuses_an_empty_cache_over_a_foreign_mark`), in the handoff test `a_successor_with_an_empty_cache_over_a_foreign_mark_fails_the_takeover` and in the handoff model.

**Head fmt 3, and upgrading a volume.** A head of any other fmt (2: written before the mark existed) is refused at decode with `head::Error::LegacyHead { fmt, want }`, counted in `glidefs_head_fmt_refused_total{fmt}` (alert `GlidefsLegacyHead`, page) and never served: decoding it as "no mark" would reopen bug 22, because a fmt-2 head cannot say whether a writer's acknowledged writes are published. The clean break is deliberate (no dual decode). To upgrade an existing volume: drain it on the old binary (detach it, so every acknowledged write is published and no writer holds it), then rewrite its head on the new binary. No command in this tree rewrites a legacy head yet, and the new binary cannot roll one back (it cannot decode it).

**Clean-read integrity** (`flushing_file::clean_read_verdict`): the clean cache is keyed by content hash, and a hit on the cold read path (`cache::verified_hit`) is served only if its bytes hash (BLAKE3-128) to the key; otherwise the entry is dropped and the block is fetched from the store. Cost: one BLAKE3 over the block per clean-cache hit (the flush hashes each block once at insert; there was no check on read).

### ublk Interaction

The io_uring registered fd (captured at device startup) becomes stale after rotation. `flushing_active: AtomicBool` causes `resolve_read_plan` to skip the `LocalSsd` fast path during flush, falling back to pread via `data_file.read()` (correct fd). Outside flush, zero overhead.

## Block State Machine

Stored in `SparseStateMap` — a sparse page table with 2-bit packed `AtomicU8` values (4 entries per byte), fully lock-free. Encoding: `NotPresent=0, Clean=1, Dirty=2, Syncing=3`. NotPresent=0 means unallocated pages (and zero bytes within allocated pages) are implicitly "never written" with no memory cost.

```
NotPresent ──[write]──► Dirty ──[flush claim]──► Syncing ──[upload OK]──► NotPresent
     ▲                     ▲                         │                    (evict from SSD)
     │                     └──────[write]────────────┘ (CAS SYNCING→DIRTY)
```

The flush path uses **SYNCING-based CAS**: a dirty block is atomically claimed (`CAS DIRTY→SYNCING`) before CPU work begins. After upload, `CAS SYNCING→NOT_PRESENT` evicts it from local SSD. If a guest write lands during the flush, `transition_to_dirty()` CAS-loops `SYNCING→DIRTY` — the flush's final CAS then fails, and the block stays Dirty for the next cycle.

| From | Event | To | Encoding | Notes |
|------|-------|----|----------|-------|
| NotPresent | Guest write | Dirty | 0 → 1 → 2 | `set_present` (CAS 0→1) + SSD pwrite + `transition_to_dirty` (CAS 1→2) + WAL append |
| Clean | Guest write | Dirty | 1 → 2 | Legacy: CLEAN blocks migrated to NOT_PRESENT on startup; this transition only during migration window |
| Dirty | Flush claim | Syncing | 2 → 3 | `transition_dirty_to_syncing()` — atomic snapshot of dirty block |
| Syncing | Concurrent guest write | Dirty | 3 → 2 | `transition_to_dirty()` CAS loop; flush's SYNCING→NOT_PRESENT will fail |
| Syncing | Upload success, no concurrent write | NotPresent | 3 → 0 | `transition_syncing_to_not_present()` — evict from SSD |
| Syncing | Upload success, concurrent write | Dirty | — | Final CAS fails; block stays dirty (re-flushed next cycle) |
| Any | Crash recovery load | Dirty | — | `load_metadata()` converts Syncing→Dirty on startup |

Presence is derived: `is_present = state != 0`. This eliminates a separate `present_chunks` bitmap. (`block_map.rs:SparseStateMap`)

## Fork Path

Forking a VM copies the VolumeManifest — a compact binary blob mapping chunk indices to pack ID lists. That's 2 S3 operations (GET parent manifest, PUT fork manifest), both before the fork can serve I/O. No block data is copied, no local metadata is duplicated.

```
router.create_export(config, fork_from="parent-vm")
    │
    ├── cut_for_fork("parent-vm")                  ← (a live volume only, CT 3.5) GET its head (Creating: SourceNotLive; not held here: SourceNotHeld), then a cut
    │                                                (`snapshot_export`): the fork continues as a fork of that snapshot, and the cut is deleted when the fork ends
    ├── snapshot: its manifest object (never cached); a base: its manifest came with the `image:` entry (`resolve_source` -> `BaseCache::image`:
    │                                                one GET of `index/images/{name}.json` conditional on the cached ETag, 304: cached decode, `cache_kernel::serve`; no read of `manifests/bases/`), the boot-set likewise (T1.9)
    ├── VolumeManifest::deserialize()              ← parse binary GLVM
    ├── WriteCache::open_fresh_active(config)      ← empty SparseStateMap (all NotPresent)
    ├── HeadRegister::create("fork-vm", tok, life, def, manifest)   ← create-only PUT h/{h}/fork-vm; `create_kernel::step` picks `life`:
    │                                                a base fork is born Live (no recheck, no second PUT); snapshot/tag: Creating (a fork of a live volume is a snapshot fork)
    ├── source recheck (copy_verdict)              ← (Creating only) the source is still the version the fork read, else roll the child back
    │       (a snapshot fork reads the source volume's head in the same step: a Purging head refuses, no head is a wiped volume's snapshot, never assumed live: `copy_verdict::fork_source_read`; +1 GET, no PUT/COPY)
    └── HeadHandle::live()                         ← (Creating only) Creating → Live (one conditional PUT)
    │
    ▼
The fork's head is DURABLE before create_export returns (and so before
the device is registered). It is the only thing that
resolves the fork's unwritten blocks. A crash between the create and `live()`
leaves a `Creating` head whose `def` is the fork's own definition: the retry
finds it by that definition and completes (recheck, then `live()`); a different
definition is another writer's volume and is refused (409). A failed fork deletes
only a `Creating` head of its own incarnation (`create_kernel::rollback_plan`).
Later flushes, drains and snapshots commit through `HeadHandle::commit`
(`head_kernel::step_owned`: the head's version is the writer's `V_own`).
    │
    ▼
Fork is live:
  - Writes: set_present + pwrite to fork's local SSD; flushed as new GLPK packs
  - Reads for blocks never written by the fork (is_present = false):
      VolumeManifest lookup (pack_ids) → PackIndexCache → S3 range GET from parent's packs
```

**Content sharing via PackIndexCache**: The cache is keyed by `PackId`. A fork that hasn't modified a chunk shares the same pack_ids as the parent — those pack indices load once into the cache and are shared across all forks on the host. 180 forks from the same base image load each chunk's pack index once.

**Backfill on write, not in-memory overlay**: Forks don't need a `ForkedBlockMap`. Reads fall through to S3 via VolumeManifest. Sub-block writes to unwritten blocks backfill the full block from the parent's packs (foyer/S3), overlay the guest data, and write a complete 128KB block to local SSD. This eliminates sparse holes and partial data — every block on SSD is always complete.

## Snapshots

A snapshot is an explicit, versioned copy of an export's VolumeManifest stored at a stable S3 key. Unlike background syncs (which continuously overwrite `manifests/{name}`), snapshots accumulate and are never overwritten by the background flush path.

### Snapshot vs Sync

```
background sync_manifest() →  h/{h}/{name}               ← the head: always the current state, overwritten
explicit snapshot()        →  snapshots/{name}/{seq:020}  ← immutable, accumulates, never touched by sync
```

Zero-padding the sequence to 20 digits (`{seq:020}`) ensures S3 LIST returns results in lexicographic = numeric order without sorting.

### Store writes proven in `kernels/`

* **The per-volume head register** (`kernels/src/head_kernel.rs`, Verus, no bound; **called by production**: `src/head.rs` (`HeadRegister` / `HeadHandle`) runs it for the router's attach, the write cache's flush commit, create/fork, resize, handoff takeover and purge; its `kernels/AHEAD.toml` entry is gone): the one linearizable object that holds a volume's mutable state (metastore DESIGN-v5.1 s2). `Head` = `fmt`, `vol`, `inc` (minted by `create` from its own draw, never from the command; fixed for life), `ver` (+1 on every write), `tok` (the composite fence token of `fence_kernel::compose_token`, never the generation alone; it orders holders and is not a holder identity; `u128::MAX` is the purge claim), `life` (`Creating` -> `Live` -> `Purging`, terminal), `def`, `published` (the slot of the last commit), `cut_hw`, `indexed` and `manifest`; there is no reserved window. The predecessor of a write is typed (F2): a `Fresh` is any decoded read (`decode` makes it) and takes only `step_fresh` (seize, claim, resize), none of which owns the manifest or `published`; an `Owned` is a version this writer wrote or adopted, has a private field and NO public constructor: it is made only inside the module, by `attach` (a read of a `HeadStore` the writer adopts), `write` (its own CAS applied, or an ambiguous one re-read as landed) and an `on_conflict` adoption, and takes `step_owned` (commit, cut, live; its predecessor trait is sealed). A step returns a `Checked`, the only thing the store accepts, carrying the version its CAS is conditioned on, so a commit on a fresh read does not typecheck. Resize checks the fence but never raises the token; a claim needs a `Live` head and names the incarnation it was issued for (`HeadRegister::claim(name, expected_inc)` passes `FreshEvent::Claim { inc: expected_inc }`; a head of another incarnation is `Refused(WrongIncarnation)`, nothing written, so a redelivered purge of i1 cannot claim and delete a re-created i2; `mut_claim_ignores_inc`); a cut makes its own commit (`cut_hw = published'`, merged by max). A commit names its packs only at the slot `published + 1`, under its held token (`may_name`, strict); a spill is named only once its content is stored. `on_conflict(stored, bytes, inc, held, V_own, V_a)` classifies a re-read (adopt, gone, fenced, rebase and `SlotLost` only at `held == stored`, `SlotLost` for exactly one foreign commit on `V_a` with nothing written since the attach, `LivePeer` for every other equal-token move and for a held token above the stored one: halt loudly, proven complete by `thm_any_other_equal_token_move_is_a_live_peer`; held 0 below the stored token halts) and returns the adopted `Owned` only for adopt, rebase and `SlotLost`; `reread` cures `WrongIncarnation`; `delete_owned` and `delete_fresh` (the purge's last step) are conditional on the writer's version and the expected incarnation, a token not below the stored one, and only a `Purging` or nothing-to-clean head. The codec's validator (`decode`) refuses trailing bytes, a bad CRC, an unknown tag and a `life`/`tok` mismatch. Unbounded theorems: counters monotone along any chain, `inc` fixed, unowned fields kept, a write on a fresh read never moves the chain, an `Owned` is minted only by adoption, a commit names only pending keys, a passed slot is never named, pending fails closed on a higher token, `Purging` terminal, every cut owns its commit, codec round-trip, one `SlotLost` per attach, and a liveness lemma per refusal. 30 mutants, each red in Verus and in `kernels/tests/` (the F2 type facts by trybuild compile-fail cases in `tests/ui`). A call-site walk (`head/tests.rs::owned_is_minted_only_at_the_designed_sites`) pins where an `Owned` is minted: `HeadRegister::create`, `attach_on` and `resume_claim` (a `Purging` head of the purge's own incarnation, sealed in `Claim`; `resume_claim(name, expected_inc)` refuses another incarnation or a live head with `WrongIncarnation`. Today the router passes the head's own incarnation, so that refusal is a guard the model and unit tests exercise; a purge command carrying the caller's incarnation arrives with the purge redesign). A flush of N dirty chunks is N pack PUTs and one head CAS, counted at the store (`write_cache/tests.rs::a_flush_of_n_chunks_is_n_pack_puts_and_one_head_cas`). A `LivePeer` halts the writer and counts `glidefs_same_token_live_peer_total{volume}` (`head::live_peer_halt`, the kernel's `head_ending_of` decides it is loud; alert `GlidefsSameTokenLivePeer`).
* **The v5.1 collector's scan** (`kernels/src/gc_pass.rs`, K9, Verus; `glidefs gc` calls it for `p/` and `m/`: `cli/gc/pass.rs`, below; its set type `kernels/src/key_map.rs` is the same): `gc_pass::step(&mut Gc, Obs) -> Next` (the free entry production and the models call; it runs `Gc::step`) is one pass as a state machine with no I/O (a snapshot's objects stay live until its tomb or its incarnation's tomb is in the pass's `s/` listing, then go only after every record open at first sight has ended, s9.4, design row 5.6): the caller answers each request (HEAD/GET, one LIST page, create-only PUT, bulk DELETE of up to 1000 keys) and feeds the answer back. A pass checks `store.pair`, deletes the stale own records of earlier boots at process start, PUTs its own record create-only (s9.2), lists `p/` and `m/` (the candidates), then reads every root in the order heads (`h/`), snapshots (`s/`), manifests, so a child committed before a later scan is seen by it; it GETs its own record again, lists every open record (`gc.pass/`) and only then decides. It has no verdict on a LIST or GET error, an undecodable root (unless the operator quarantined it), a lost own record, the total-wipe guard (`gc_pass::total_wipe`: no head yet packs or snapshots, unless `pool_drained`; `run_gc`'s `reconcile_prefix` calls the same fn today, first, before every phase of the pool (the Creating reaper, the packs, the oci blobs): the input is the register's `h/` listing (`HeadRegister::names`), the pool's packs and snapshots as listed, and `pool_drained` from `--pool-drained <pool>` (DESIGN-v5.1 s9.2, honoured only while the listing is empty). A refused pool deletes nothing, counts `Total-wipe refusals`, and stops the run's layer and snapshot-index sweeps; the run exits non-zero; `mut_gc_total_wipe_unguarded`; a register or listing that cannot be read is a refusal too) or a protocol error: it deletes its own record and reports `NoVerdict`; it never deletes data without a verdict. A pack goes iff `pack_window::dead_exec` over the names and heads this pass read, no operator quarantine holds its volume, and (`Gc.margin` on, s5.2's two consecutive complete passes) the last pass of this process was complete and found it dead too (`prev`; a pass with no verdict clears it, a restart starts with none; liveness partner `thm_a_pack_dead_in_two_passes_goes`: a pack dead over what a pass read and also in `prev` is licensed with the margin on, no bound, under the axiom that passes keep running, and `on_del_rec` hands a complete pass's `dead_now` to `prev`; `mut_pack_margin_never_goes` is red in Verus on it and in `kernels/tests/gc_pass.rs`. NOT proven: that `dead_now` holds exactly the packs found dead (the link from the exec loop to `prev` is a test, not a Verus fact); `licensed`/`del_inv` carry it, `mut_pass_margin_ignored` is red in Verus and in `kernels/tests/gc_pass.rs`). A snapshot goes only when it is persistent in this pass's `s/` LIST (its tomb, or its incarnation's tomb), and no pass record that was open when it was first seen persistent is open now (s9.4: `a_gen`/`a_gens` hold the open set; object first, then its tomb after the store confirmed the object gone); an orphan tomb (its snapshot is not listed) goes; an incarnation tomb goes only in a pass whose `s/` LIST shows no key under that incarnation (`inc_groups`). The proof (`licensed`, `del_inv`): every `Next::Delete` the pass emits is licensed by what this pass read (`dead_f`, `snap_f`, `tomb_f`, `inc_f`) and by the own-record recheck; the specs take fields, not the whole `Gc`, because a quantifier over a whole struct is lost at every write to an unrelated field. NOT proven (say it on day one): that `rec_checked` means a record was read (it is a flag the pass sets: `mut_pass_decides_without_own_record` is red in a test, not in Verus), the lexical key arithmetic (`key[..len-21]` is the snapshot's incarnation) beyond what `key_grammar` proves, and that the caller runs passes often enough for the A(S) rule (the ETag memo is the caller's, `pass::Memo`). A head that names a spill is read raw (`HeadRegister::read_raw`) and its `m/` is a root read of its own (`Dec::Spill`); an `m/` the head names that is gone is `ddb_meta::after_404` (s9.6): `Lost` only if the head re-read still names it, and a lost spill is no verdict, so nothing is deleted. The pass counts the packs and spills no root names that it did not delete (`Report.pending_unnamed`, `pending_unnamed_bytes`), and `gc_pass::gauge` (over `gauge_reported`) hands the metrics-file writer its counts only for a run whose every pool had a verdict (`thm_a_gauge_is_never_reported_for_a_pool_without_a_verdict`; `mut_gauge_reported_without_a_verdict`). The DDB spill rows are modelled (`models/src/v51.rs` `Spiller`, `SpillReader`: P9, P10, P11). The model (`models/src/v51.rs`, `models/tests/gc_pass_v51.rs`) drives this `Gc` itself with writers, a cutter, a forker and a purger, and checks P1 (no pack a committed root names is missing) over every interleaving of one pass; its writer and cutter CAS steps are raw store operations (they do not call `head_kernel`). `key_map`: a bucketed map with a proven polynomial hash (no `HashMap` assumption): `insert` changes only the key named (`mut_keymap_insert_drops`). Mutants (each red in `kernels/tests/gc_pass.rs`, the first four also in Verus): `mut_dead_ignores_named`, `mut_snapshot_removed_while_record_open`, `mut_tomb_before_object`, `mut_inc_tomb_with_snapshots_left`, `mut_pass_decides_without_own_record`.
* **A published snapshot is never replaced** (`snapshot_put`, driven by `ContentStore::put_snapshot`): the PUT is create-only. A key already holding the same bytes is an idempotent retry (acknowledged with the stored object's ETag); other bytes are `ContentStoreError::SnapshotConflict` and the store keeps what it held.
* **A purge reports done only when nothing remains** (`purge_tally`, folded by `ContentStore::delete_all_snapshots`): a failed listing, a failed delete or a refused key makes it `ContentStoreError::PurgeIncomplete`; `purge_s3_state` keeps the export definition, so the retry runs again.
* **A chunk's live-block count is the merged view's** (`live_after`, called by `pack_index_cache::live_blocks_after` from the flush and the backfill): the offsets whose newest entry (existing, then new) is live, exact for every input including a block the new entries zero twice; `None` only past `u32::MAX` (the flush records it unknown for the backfill).
* **Compaction's decisions are one kernel** (`kernels/src/compaction_kernel.rs`, called by `write_cache/compact.rs` and `VolumeManifest::replace_packs_cas`): `trigger`, `dead_exceeds` and `dead_entries` pick the chunks; `merge_newest` and `plan` pick the entries; `hash_matches` admits a fetched block; `swap_packs` is the manifest compare-and-swap; `released` lists the packs of the old list the swapped list no longer names. Proven with no bound: the winners of a merge are exactly the newest entry of each `chunk_offset` (zero blocks are kept as tombstones, an empty merge builds no pack); a swap leaves the result then every pack appended since, and refuses only a list that no longer starts with the packs read; `dead_entries` is the count of entries a newer entry of the same offset supersedes; `released` is exactly the old list minus the swapped list (the result can carry an old pack's content id, which then stays named). Liveness partners: an over-threshold chunk is always compacted, an aged one is evaluated after `cooldown - idle_age` cycles (axiom: each unwritten cycle raises the age by one), a swap of a fresh snapshot always applies and an append never refuses one (axiom: one compaction of a chunk in flight). NOT proven here: when a pack may be deleted. Compaction deletes nothing; the collector decides from every root (manifests, snapshots, fork children, tags), so a pack in `released` can still be named elsewhere. The dead-ratio threshold crosses into the kernel as millionths (`0.5` is `500_000`); the comparison is exact integer arithmetic where it was `f32`, which differs only for thresholds off the millionths grid.
* **A purge lists only keys the gate admits** (`purge_tally::purge_prefix`, called by `ContentStore::purge_prefix`): the listing prefix is built only when the store's base is `{db}/exports/{pool}` with a one-segment pool (`create_export` rejects an empty or `/`-containing `s3_prefix`), so every key listed is a snapshot or owner-marker key, never a pack's (`thm_a_listed_key_is_never_refused`).
* **Startup probes both conditional writes** (`store_probe`, driven by `storage_compatibility::check_once`; axiom `E-s3-cond`: the store enforces `If-None-Match` and `If-Match`): a create-only write over an existing object and an update at a stale ETag must both be rejected, and an update at the current ETag applied; on S3, where the sweeps rely on `If-Match` DELETE (axiom `E-s3-cond-delete`), a delete at a stale ETag must be rejected and one at the current ETag applied (`ProbeState::NeedDeleteStale`, `NeedDeleteMatch`; mutant `mut_probe_skips_conditional_delete`). On S3, where the packs are multipart objects (clause C1-mp, DESIGN-v5.1 s3.4), a completion with `If-None-Match: *` over an absent key must create the object and a second over it must be refused (`NeedMpCreate`, `NeedMpDuplicate`; `S3Delete::complete_create_only` runs the same create-only uploader as the packs (below) with one part and aborts an upload that did not complete; mutants `mut_probe_skips_c1mp`, `mut_probe_c1mp_duplicate_unprobed`, `mut_multipart_unconditional`); the refusal names the clause the probe reached. The object client re-sends a write after a 5xx, so a write that landed can come back rejected, and a broken store can apply a write and answer 412: every rejected write on the scratch key (`store_probe::reads_back`: the create-only, stale and matching writes; a rejected delete or completion is believed, `thm_a_rejected_delete_or_completion_needs_no_readback`) is therefore checked against the scratch key (`storage_compatibility::read_scratch`, then `store_probe::after_rejection`): the key shows the write's body -> the store applied it (a create-only or stale write -> unsupported; the matching update -> accepted), else rejected (`thm_a_write_is_accepted_iff_the_key_shows_it_applied`, `thm_an_applied_create_or_stale_write_is_unsupported`, `thm_a_landed_update_whose_response_was_lost_passes`; red under `mut_probe_landed_match_rejected`, `mut_probe_applied_write_rejected`, `mut_probe_foreign_match_accepted`). A key that is gone (another node's cleanup) retries the probe on a fresh key; a read that fails is read again at most `attempts::Site::ProbeReread` times; a definite refusal (403) or a read that outlasts the bound ends startup at once (`Step::Unverifiable`, `CheckFailure::Unverifiable`, the read's own error logged: `thm_an_unreadable_scratch_key_refuses_at_once`, `thm_a_failing_reread_gives_up_after_its_bound`; red under `mut_probe_unreadable_retries`, `mut_probe_reread_unbounded`). A store that ignores `If-Match` (on a write or a delete) or `If-None-Match` (on a completion) fails startup at once, so no multipart flush runs against it; one that does not answer is waited out. The `MetaStore` probe (`metastore/probe.rs`) covers C1-C5, C7 and C8 on the configured metadata backend.
* **Every bounded retry takes its bound and its verdict from one kernel** (`attempts`, Verus; called by `publish_manifest`'s rebase, the attach seize and the purge claim in `router.rs`, both drain loops, `zc_prepare_write`'s handoff cut, `hold_blob`'s bound and the NBD connect): a site names its `Site`, counts its failed tries, and `next_try(site, failed, retryable)` says `Again` only while `failed < bound(site)` and the failure is one a retry cures, else `GiveUp` and the caller returns its error (`ManifestRaced`, `HolderUnreadable`, `DrainIncomplete`, `EIO`). `lemma_a_failing_loop_gives_up_after_exactly_its_bound` is the liveness partner (ranking `bound - failed`), and the drain's wait (`backoff_after`: 100 ms doubling to 5 s) keeps its 100 passes under 510 s. The sites at `gc.rs` (collector lease, claim sweep) are `gc_liveness`'s.
* **A published manifest releases only the markers of packs it names** (`marker_release`, called by `ContentStore::end_publish`): a pending-publish marker leaves the list only when the manifest names its pack and the store confirmed the delete; an unnamed or unconfirmed one stays for the next publish (`lemma_a_marker_is_retired_only_if_named_and_deleted`).

### The store contract

What GlideFS assumes of its object store is written once, as a pure model, and tested against every backend: `glidefs/tests/store_contract/` (`spec.rs` the clauses, `fault_store.rs` an in-memory store with seeded 503s, delays and timeouts before or after the apply plus one mutant store per clause, `checker.rs` a linearizability checker, `suite.rs` the entry point `conformance`), with the clause-to-call-site-to-kernel table in `docs/STORE_CONTRACT.md`. CI runs the in-memory leg with the glidefs tests; the live legs (S3 Standard and DynamoDB; `-- --ignored`) run on our own AWS lane, never in GitHub (no AWS credential lives there), under a hard request budget: `scripts/store-contract-aws.sh` runs the S3 leg on a pooled builder under its instance role and writes `~/.cache/tmp/pgfs/store-contract/<sha9>.pass` for a release gate to require; the DynamoDB leg runs by hand from the homelab host. A new backend implements `ContractStore` and passes the same suite. It changes no runtime behaviour. The production `MetaStore` (`src/metastore/`) runs the same suite through `MetaBackend` (`meta_tests.rs`: `SuiteCfg::metastore` sends only its five operations; the object store's ranged read, overwrite and multipart create stay with `ObjectBackend`), over the fault store in CI and on S3 Standard in the live legs of `meta_tests.rs`, under the same request budget.

### Snapshot Lifecycle

```
Control Plane
    │
    │  POST /api/exports/{name}/snapshot
    ▼
ExportRouter::snapshot_export()
    │
    ▼
WriteCache::snapshot()
    ├── 1. flush_dirty_inner()          flush all dirty blocks → S3 packs
    ├── 2. HeadHandle::commit()         replace the version held of the head h/{h}/{name} (current state)
    ├── 3. put_snapshot()               write s/{h}/{vol}/{inc}/{seq}
    ├── 4. recheck                      fresh head GET + `copy_verdict::cut_recheck` (`cut_plan::Next::Recheck`)
    │       ├── Commit  → PUT D/ix/{vol}/{inc}/{seq}  (the cut is reported persisted)
    │       └── Refuse  → PUT s/.../{seq}.tomb, the cut fails (`CutRefused`)
    └── 5. checkpoint()                 persist block_states + max_seq, truncate WAL if nothing was dirtied meanwhile
```

The index entry is part of the cut and follows its recheck; a snapshot with no entry is never reported. A failed index PUT (past its bound) tombs the snapshot like a refusal. A cut's parent lineage is the held head's definition (`HeadHandle::current`, `ExportRouter::held_source`: a definition's `source` is never repointed), so a cut's one read of the head is its recheck.

### GC and Snapshot Packs

After compaction, old pack_ids are removed from the live manifest via `replace_packs`. If a snapshot was taken before compaction, that snapshot's manifest still references the old pack_ids. GC reads every snapshot, then every manifest, and decides each listed pack with `gc_liveness::gc_action` (see "Garbage Collection" below): a pack any snapshot or manifest names is kept and its dead mark voided.

**Deleting a snapshot unpins its exclusive packs** — packs not referenced by any other snapshot or the current manifest become orphaned and eligible for GC after the grace period. Snapshot lifecycle is managed by the orchestrator, not GC.

### Fork from Snapshot

```
PUT /api/exports/fork-vm
    { "from": "snapshot:prod-vm@42", "size_gb": 10 }      ← logical: no pool, no manifest, no sequence
    │
    ▼
resolve_source(Snapshot("prod-vm@42"))                   ← GET index/snapshots/prod-vm@42.json
    → ResolvedSource { pool: "prod-vm", manifest_name: "prod-vm", snapshot_sequence: 42 }
    │
    ▼
router.create_export(config{s3_prefix="prod-vm"}, readonly=false, manifest_name=Some("prod-vm"), snapshot_sequence=Some(42))
    │
    ├── content_store.get_snapshot("prod-vm", 42)   ← GET snapshots/prod-vm/00000000000000000042
    ├── VolumeManifest::deserialize()
    ├── HeadRegister::create("fork-vm", ...)         ← PUT h/{h}/fork-vm  (in prod-vm's pool, CoW)
    └── WriteCache::open_fresh_active(config)        ← empty local block map
```

### Snapshot Invariants

| Invariant | Mechanism |
|-----------|-----------|
| Background sync never creates snapshot keys | `sync_manifest()` only commits to the head `h/{h}/{name}` |
| Snapshots accumulate | Each snapshot has unique `{seq:020}` key; deleted only by the orchestrator via `DELETE /api/exports/{name}/snapshots/{seq}` |
| Fork reads parent blocks | VolumeManifest → PackIndexCache → S3 range GET on parent's pack files |
| Snapshot deletion is idempotent | S3 NotFound on delete returns Ok |
| What the guest wrote is read back after a detach and reattach, a stop and start, a sleep and wake; an interrupted attach leaves no export without its device; a disk forked from a snapshot disk outlives it; a snapshot holds every write acknowledged before its cut and is fetchable from the store on any node; a clone of a snapshot outlives its source | Proven in Verus (`kernels/`): `flush_kernel` is every block's phase step (`SparseStateMap::transition_to_dirty`, `transition_dirty_to_syncing`, `evict_synced`, the post-takeover demotion): a block leaves SYNCING for NOT_PRESENT only when the manifest in the store names what the flush uploaded (`flush_dirty_body`'s `manifest_covers`), and over every block of a volume the invariant `inv` gives: a read returns the last write, and a drained volume (no dirty or syncing block, `detach_kernel::drained_spec`) reattached on any node reads the store at the last write. `attach_kernel::attach_fate` decides what an attach that ends keeps (proven over every interleaving of save, register, client-gone at each await point, finish and the spawned unwind) (`create_or_attach_volume`'s `AttachGuard` runs it on drop through `drop_fate`: the definition saved and, for ublk, the device registered, else the export is unwound; a `register_device` still running at the drop is not a device and may finish or fail after the teardown, and no export is left without its device either way). `pack_liveness::pack_verdict` is the collector's verdict (`cli::gc::reconcile_prefix`): a pack any manifest names is kept, so a purge (it deletes the disk's manifest, snapshots, snapshot index, own image-index entry and definition, and a refused promote's own base `manifests/bases/{name}` is deleted through the same gate, a literal-word shape; each object it deletes first passes `purge_gate::purge_gate`, which refuses a pack's, spill's, chunk's or snapshot object's key, as read by the one key grammar `key_grammar` (one parser and builder for every key family: `thm_key_grammar_disjoint`, `thm_the_keys_a_purge_deletes_are_not_packs_or_snapshots`, `thm_the_legacy_purge_keys_are_not_refused`)) of a snapshot disk leaves every pack its child names. The cuts of one export are serialised: every step of an owned cut (owner check, flush, marker, manifest) takes the `cut_hold::CutHold` minted from the export's `flush_lock` guard (`thm_cuts_of_an_export_never_interleave`), and a closed tag's marker is removed only at `CLOSED_MARKER_KEEP_SECS`, which covers a late cut's write landing (`a_removed_closed_marker_has_no_late_cut_to_stop`, under AX-s3-sigv4-skew, AX-s3-whole-body and FA-clock-sync). A flush whose upload and SSD copy-back both failed keeps the stranded blocks SYNCING in the flushing file (`Event::Stranded`, `CacheError::FlushStranded`); every later flush retries the copy before it rotates. A cut publishes its manifest only after a flush pass that skipped no block and did rotate (`cut_publish::pass_verdict`, called by `flush_until_no_skips`; a pass that returned before rotating, `FlushStats::rotation_blocked`, fails the cut with `CacheError::FlushBlocked`), so the snapshot holds a write at least as new as every one acknowledged before the cut (`thm_a_published_cut_holds_every_write_acked_before_it`). The order of a cut's writes is decided by one kernel, `cut_plan::step` (Verus; `WriteCache::snapshot_owned` is its perform loop and the v5.1 model's `Cutter` calls the same fn): flush, then the W-cut commit (always, its own: `thm_every_cut_has_its_own_commit`), then the owner marker (owned cut), then the snapshot PUT, then report. No marker or snapshot is put before the head applied that commit with `cut_hw >= slot >= 1` (`thm_no_guarded_put_before_its_cut_commit`; a commit that is not a cut ends the cut with `CacheError::CutNotCommitted`, nothing written), every object is named by the commit's slot, never the WAL counter (`thm_a_cuts_slot_is_its_commits_published`), an owned cut past `OWNED_CUT_REQUEST_BOUND_SECS` writes nothing (`thm_an_expired_cut_writes_nothing`), a failing snapshot PUT is sent again `attempts::Site::CutSnapshotPut` times and then tombed before the cut ends `snapshot_persisted: false` (the abandoned request may still land, after the collector deleted a pack it names, and an owned retry would answer it as persisted: a snapshot under its tomb is no root and is not answered, `Phase::Abandon`, `thm_a_given_up_snapshot_put_is_tombed_before_the_cut_ends`, red under `mut_cut_plan_gives_up_untombed`; an owned cut that expires after a failed PUT is tombed likewise; a tomb that cannot be written is `CacheError::CutTombOwed`, counted and alerted. The collector may remove that tomb and an abandoned request still in flight land after it, and a cut can crash between its snapshot PUT and its index entry: so an owned retry answers a snapshot with no index entry (`ContentStore::snapshot_indexed`) only if its recheck commits (`cut_plan::retry_plan`, `WriteCache::retry_answers`: the snapshot's manifest id and the fresh head through `copy_verdict::cut_recheck`); a refused one is tombed and the retry cuts again, a head that cannot be read fails the retry; red under `mut_cut_plan_retry_answers_unchecked`, models `a_cut_put_that_lands_after_the_cut_gave_up_and_its_tomb_was_collected_loses_no_pack`, `a_cut_that_crashed_before_its_index_entry_loses_no_pack`), and a refused cut whose take-back is owed is `CacheError::CutUnfenced`, never persisted (`thm_an_owed_take_back_is_never_reported_persisted`). Every refusal has its liveness partner (`lemma_a_cut_ends`, `lemma_a_cut_commit_proceeds`, `lemma_an_unexpired_cut_is_never_expired`, `lemma_a_snapshot_put_retries_until_its_bound`). Keys, the recheck, the index entry and purge are unchanged (P7b). A snapshot is reported persisted only when its manifest and its index entry are both in the store (`snapshot_objects::snapshot_reported`, called by `snapshot_export_owned_inner`; an unsaved index entry makes the response `snapshot_persisted: false` and the owner's retry saves it), and then a fork from `snapshot:<id>` on any node reads its index entry and its manifest only as `content_store::StoreObject`s, which only a store GET or an acknowledged PUT (`PutAcked`) can build (`fork_entry`, `fork_manifest`; the base cache holds only `StoreObject`s; compile-fail `glidefs/tests/store_object.rs`), and what it reads is fetchable (`thm_a_reported_snapshot_is_fetchable_in_every_run`), and a block a node does not hold locally (`NOT_PRESENT`, every block of a fresh attach) is never read from its local file (`read_locate::local_candidate`, called by `locate_block`): a block the manifest's pack index names with data is the clean cache's copy of its hash or a fetch from the store, never zeros (`read_locate::cold_location`, `thm_a_block_a_node_lacks_and_the_manifest_names_is_read_from_the_store`), and the clone it makes keeps the snapshot's manifest and every pack it names after the source is purged and the collector runs (`thm_a_clone_holds_the_snapshots_files_after_its_source_is_gone`). **A manifest replaces only the version its writer read** (`manifest_publish`, theorem M; axioms E-s3-cond: a conditional PUT is applied atomically, E-s3-lost: a PUT can land and its response be lost). Every writer of `manifests/{name}` (the flush, the attach fence's seize, `publish_tag`, a fork's first put, `glidefs bless`, `promote-base`) goes through `ContentStore::publish_manifest` or `replace_manifest` (HEAD, then publish over that version); the writer holds what it last read as `ManifestSeen` (`WriteCache::manifest_seen`: absent, at an ETag, or present with no ETag). `publish_mode` picks create-only for absent, `If-Match` for an ETag and a refusal (`ManifestUnversioned`) for an object the backend named no version of: nothing is a plain overwrite. A refused PUT is decided by a re-read (`on_conflict`): the store holds the bytes just sent (the PUT landed, the response was lost) -> adopt its ETag; the object is gone -> `ManifestGone` (a purged volume is never recreated by a late flush); a strictly newer token -> `Fenced`; other bytes under the writer's own non-zero token (its earlier PUT landed with the reply lost, and the next pass has newer bytes) -> `Rebase`: take the store's ETag and PUT again (`lemma_a_lost_response_then_newer_bytes_is_rebased_not_fenced`; bounded, then `ManifestRaced`, a retry); another writer's version (a lower or no token) -> `PreconditionFailed`, nothing replaced. A PUT that errors with neither success nor a refusal (a 503, a timeout, a reset) may have landed too: `publish_manifest` re-reads and `manifest_publish::on_ambiguous` decides by the bytes (the store holds exactly what was sent -> `Landed`, the writer holds the store's version and the caller owns the object; anything else, or a re-read that fails too, surfaces the original error; `thm_an_errored_put_lands_only_as_the_bytes_it_sent`, `lemma_an_errored_put_that_landed_is_owned`, red under `mut_ambiguous_not_landed`). Every other store write is safe under an error after its effect: deletes treat 404 as done; a snapshot manifest PUT retried with the same bytes is an `Ack` (`snapshot_put`), and its cut's owner retry answers the same sequence; definition and index PUTs are re-read (HEAD, then create-or-If-Match), and a guarded PUT that failed re-reads the key unless the error is definite (403: `manifest_publish::reread_after`) and `json_fate` decides by the bytes: the key holds the bytes sent -> Ok (the client's re-send after a 5xx met its own landed write, or a 5xx that landed); another writer's bytes under a refusal -> `PreconditionFailed`; a refusal with the key absent -> `DeletedDuringPut` (S3 answers a create-only PUT with a 409 when a concurrent DELETE won: reported as that, never re-created); an error with nothing proving it landed -> the original error (`thm_a_json_put_is_done_only_when_the_key_holds_its_bytes`, red under `mut_json_foreign_refusal_done`, `mut_json_deleted_is_conflict`, `mut_json_definite_rereads`, `mut_ambiguous_not_landed`); packs are unnamed until a manifest names them and the collector reclaims them; markers are plain idempotent PUTs. What a refused publish does to the writer's work is one rule (`manifest_publish::ending_of`, shared by the router's drain and the flush scheduler): only a newer token or a purged manifest `Abandon`s (the drain ends and drops its dirty blocks, `thm_only_a_foreign_newer_token_or_a_purge_abandons`); a conflict or an unversioned backend `Halt`s (the dirty blocks stay on the SSD and the drain reports itself incomplete) (`thm_a_versioned_publish_replaces_only_the_version_its_writer_read`, `thm_a_first_put_never_replaces`, `thm_a_publish_over_an_unversioned_object_is_refused`, `lemma_a_lost_response_is_adopted_not_wedged`, over every writer of the key; a conflict also latches `fenced`, so writes that can never commit stop being acked, and `lemma_a_refused_writer_exits_by_re_attaching` is its way out). A flush that failed its manifest PUT leaves the in-memory manifest ahead of the stored one; the next flush PUTs before it evicts any block (`manifest_cover::needs_put`, `thm_an_evicted_block_is_named_by_the_stored_manifest`). A manifest decodes only through `manifest_decode` (strictly ascending chunk entries, no trailing bytes, a chunk size the format holds). A resize claims its export's name from before the drain until it ends, success or failure (`export_lifecycle::lifecycle_gate`, `claim_for_resize`'s guard): create, attach, detach, purge and promote of that name answer `Resizing` meanwhile, so none runs between the remove and the recreate (`thm_no_operation_runs_inside_a_resize`, `lemma_a_resize_that_ends_releases_its_claim`). A tag naming another defined export is refused; `promote-base` is create-only; the export definition and the image and snapshot index entries are written create-or-If-Match (`put_json_guarded`) and a definition is never repointed. A base's manifest and boot-set are the only objects a node caches (`base_cache::BaseCache`, bounded by bytes, S3-FIFO); a fork reads each with one GET carrying `If-None-Match: <cached ETag>` and the store decides: 304 serves the cached bytes, a 200 replaces them (`cache_kernel::serve`: `thm_a_cached_object_is_used_only_when_the_store_said_not_modified`, `thm_only_a_base_body_is_cached`), so the cache never answers without the store being asked and has no TTL or invalidation. A snapshot, a tag and a volume's manifest are read from the store on every fork (a snapshot fork is 6 GETs). The source read of every fork is therefore the store's answer at that moment, and the recheck after the child head is created is the check: the child commits only if the source is still at the version it copied (`fork_source_verdict`, `copy_verdict::copy_verdict`); else the child is deleted and the fork fails (`RouterError::ForkSourceChanged`), so the fork linearizes at that recheck (it returns from `create_export` before the definition is saved): a re-bless or purge after it is ordered after the fork, including one before the definition PUT, and the child keeps every pack its manifest names (`gc_liveness`'s `ForkRecheck` Commit transition sets the committed child; `thm_g_no_named_pack_is_deleted`). A fork of a base needs no recheck (a base is immutable by name): `create_kernel::step(Req::Base, ..)` births the child head `Live` in one create-only PUT, and a blank create is born `Live` by the same kernel (`Req::Blank`; `a_blank_create_is_born_live_through_step`, red under `mut_blank_bypasses_step`). A pack index is decoded only through `pack_index::admit`: ascending chunk offsets, data laid end to end from the header, within a `u32` (`thm_an_admitted_index_is_ordered_and_tiles_the_data`; `lemma_a_written_index_is_admitted` is the completeness partner). |
| An owned cut is idempotent and always listed by its owner | `snapshot_owned` (`write_cache/flush.rs`): marker before manifest; the retry check runs under `flush_lock` (a retry that overlaps its first cut waits and answers it), decided by `glidefs_kernels::snapshot_owner::retry_answer` (highest manifested sequence of the owner; a bare marker never answers); `list_snapshots_owned` lists the export's markers and `owned_sequences` keeps the owner's. Proven in Verus (`kernels/`, `scripts/verify-kernels.sh`, CI job `verus`): the listing is exactly the tagged cuts, a retried cut returns the same sequence, the owner state holds its invariant from the empty export through cuts, crashed cuts and deletes, and the write counter (`SequenceNumber`, `seq_counter`) never decreases or wraps (it orders this node's WAL and names no store object: a cut's sequence is the `published` of its own W-cut commit, `commit_cut` then `head_kernel::cut_slot`, so a relocated volume needs no seed and a cut with no dirty block still takes its own slot; `thm_a_cuts_slot_is_its_commits_published`, red under `mut_cut_names_by_wal_counter`, glidefs test `a_relocated_volume_cuts_above_every_earlier_slot`); the attach fence (`block::fence`, `fence_kernel`) refuses a token of an older placement generation whatever its lease revision and admits one that caught up, and its holder after an attach is the higher token (`attach_seize`: of two racing attaches only the higher holds); the head is the one place a volume's token is held (the manifest body's `generation` field is only a base's bless stamp), a commit under a token below it is refused and latches the cache fenced (`head_kernel::step_owned`), so the stored token never falls, and a lost `If-Match` race against a higher stored token latches whatever the held token, `0/0` included (`fence_latch`); an attach installs its token in the cache only after its stamp's CAS won (`attach_install`), and durably first (`WriteCache::install_held_token`: `<name>.token`, written and synced before the grant is reported), so a writer restarted by kill -9 recovers the token the store carries (`read_held_token`) and its commits are admitted, or refused when a newer holder took the volume; a handoff successor reads each volume's head and holds the predecessor's token only when the head carries it, serves that volume fenced when the head's token is higher (the rest of the handoff goes on) and refuses the handoff when it is lower or the head cannot be read (`adopt_seed`); a graceful handoff admits one writer and issues no PUT after PREDS_DEAD (`handoff_phase`, `handoff/gate.rs`, the write gate and the flush gate), and the successor adopts an export only with a current cache and manifest (`takeover_verdict`); a detach is reported only when a successful drain pass left no block dirty, claimed or syncing and the final manifest sync held (`detach_kernel`, called by `drain_until_clean`, `drain_export`, `teardown_export` and `remove_export`); `remove_export` drains and runs the final manifest sync before the export leaves the map (`leaves_the_map`), so a detach that cannot finish is retried against the same export; a restart mid-detach re-opens it from the node's device map (`discover_local_exports`) and WAL replay (`write_cache/init.rs`), so the owed flush still happens. The check's place under `flush_lock` is pinned by `owned_cut_check_sits_under_flush_lock`. Export lifecycle (`export_lifecycle`, Verus): `cleanup_failed_create` deletes an export's local files only when the cache owes the store nothing (`unwind_removes_local_files`: no dirty and no syncing block), because `create_export` may have just replayed a WAL of acked writes and the unwind skips the drain (`thm_d_recovery_data_is_never_deleted_before_it_is_durable`; a kept WAL is replayed by the retry); a create that made a new volume (no definition before it) and fails its attach unwinds through `unwind_failed_create`, which also purges what the create wrote to the store (the manifest at `exports/{pool}/manifests/{name}`, the definition save or a later step failed). The decision is `attach_kernel::unwind_purge` (`thm_an_unwind_deletes_only_what_the_attach_made`; liveness partner `lemma_an_unwind_of_a_new_unsaved_volume_deletes`, a ranking on the number of undecided unwinds under FA-unsaved-purge: instd's purge of a failed create's name repeats and every store read and delete eventually answers; red under `mut_unwind_keeps_manifest`): delete only a volume with no definition before the attach and none at the purge (re-read), whose purge was claimed (`admit_mutation_in`: the token admitted AND the manifest carries this attempt's writer nonce, replaced by the Purging record with an If-Match PUT; an unreadable fact is `Retry`, never a delete; red under `mut_unwind_ignores_identity`). The attempt is in memory (`begin_unsaved`: no store round trip on the create's path); it stamps its random nonce on the export's manifest before the seize (`stamp_writer`), so every manifest it PUTs carries it; a fork child's manifest PUT by `create_export` itself is covered by the fork's own rollback. An unwind that fails, a guard whose spawned task never runs, a drop with no runtime or a process that dies leaves the manifest with no definition; the purge instd sends for a failed create deletes it (`purge_absent_export`). A live same-token re-attach is never purged: its manifest carries its own nonce, and the claim is If-Match on the manifest read with the identity check. The window left is between the definition re-read and `delete_manifest` (object_store has no conditional delete): the claim closes it, because every writer of the manifest key is conditional, so after the claim no attach is granted and the DELETE removes our own Purging record. Failures are counted (`glidefs_unsaved_unwind_failures_total`) (`a_create_whose_definition_save_fails_leaves_no_object`, `a_failed_unwind_purge_is_counted_and_left_to_the_purge_of_the_name`, `an_unwind_never_purges_a_volume_defined_since_the_attach_began`, `an_unwind_never_purges_a_live_same_token_attach`)); the OCI bless and `drain_export` share one drain loop (`Router::drain_cache`) ended by the detach's kernel (`bless_drained` calls `detach_kernel::drained`), so a base is published only after a pass that claimed nothing and left nothing dirty or syncing (`thm_a_published_base_has_every_block`); `teardown_export` waits (up to 5 s) for the last other reference to the cache to drop, then unwraps it and saves its metadata; it owes one block when the metadata was not saved or a reference is still held (`owed_after_close`), so `detach_reported` never reports it (a holder could write after the volume reattaches elsewhere). **A detach that owes keeps its cache** (`detach_handoff`, Verus): the export leaves the map, and a teardown that owes (a holder of the cache after the wait: a handoff clone, a snapshot, a bless; blocks the store lacks) is recorded `Stranded` in `Router::detaching` with its cache, handler closed and scheduler gone; the name is `Closing` while a teardown runs. `detach_handoff::entry` decides every request on the name: a detach of a live export drains, of a stranded one resumes the close of the retained cache (drain, then unwrap and save), of a closing one is refused (`RouterError::Detaching`), of an absent one reports; a create or attach is refused while the cache is closing or stranded; a purge drops a stranded record. `may_close` closes (consumes) the cache only when nothing is owed, `teardown_end` records the outcome, and the teardown runs in a spawned task that records it whatever becomes of the request (a client that disconnects cannot leave the name stuck). `thm_a_detach_never_releases_a_volume_a_handoff_holds`: in every interleaving of writes, handoff clones and freezes, flush passes, detach, purge and create requests, a released name has no holder and no unflushed block, and no detach is reported before; `lemma_an_owed_detach_completes` is the liveness under the named axiom FA-handoff-ends (a handoff ends, its clones drop and its flush gate reopens, and a retry runs in a gap). On origin/main the export had already left the map when the teardown owed, so the retry answered `Ok(())` ("doesn't exist") with a holder alive and blocks unflushed; that is fixed. A drain pass a handoff refuses (`CacheError::HandoffInProgress`) ends the drain at once, owed (`DrainEnd::Held`, `detach_handoff::drain_err`), instead of 100 passes of backoff (a SIGTERM during a handoff freeze spun about 8 minutes). Through the API a detach never meets a handoff's clones: `DELETE` holds the export-set lock shared (`export_set_changing`) and the handoff takes it exclusive from HELLO to its end (`fence_export_set`; released on every exit but success, where the process exits), so a detach waits at the lock and an in-flight one makes the handoff abort after 30 s. What guarantees the last reference drops: the teardown closes the handler first (`BlockHandler::close`, step 4), which ends every NBD session holding it (`request_reader_loop` selects on `handler.closed()`); a ublk device's `unregister` joins its worker threads (`ublk/device.rs`); the flush supervisor is awaited (aborted on purge) and the boot-prefetch task aborted before the wait; an in-flight API, snapshot or bless call is bounded and ends inside the wait, else the detach is owed and retried; a snapshot entry's parent and a resize's `source` come from `recorded_source` (`lineage_record`): a definition read that failed refuses with its own error instead of recording "no lineage" What guarantees the last reference drops: the teardown closes the handler first (`BlockHandler::close`, step 4), which ends every NBD session holding it (`request_reader_loop` selects on `handler.closed()`); a ublk device's `unregister` joins its worker threads (`ublk/device.rs`); the flush supervisor is awaited (aborted on purge) and the boot-prefetch task aborted before the wait; an in-flight API, snapshot or bless call is bounded and ends inside the wait, else the detach is owed and retried; a snapshot entry's parent and a resize's `source` come from `recorded_source` (`lineage_record`): a definition read that failed refuses with its own error instead of recording "no lineage" What guarantees the last reference drops: the teardown closes the handler first (`BlockHandler::close`, step 4), which ends every NBD session holding it (`request_reader_loop` selects on `handler.closed()`); a ublk device's `unregister` joins its worker threads (`ublk/device.rs`); the flush supervisor is awaited (aborted on purge) and the boot-prefetch task aborted before the wait; an in-flight API, snapshot or bless call is bounded and ends inside the wait, else the detach is owed and retried; a snapshot entry's parent and a resize's `source` come from `recorded_source` (`lineage_record`): a definition read that failed refuses with its own error instead of recording "no lineage" |
in
| A device I/O reports what happened, and a device is bound to the export it serves | Proven in Verus (`kernels/`): `completion_kernel` is every device completion: the ublk ZC worker folds each chunk CQE into an `Io` (`on_chunk`: a negative or short chunk keeps the first error, only a chunk that moved all its bytes adds to `done`) and reports `finish` (success only when every chunk moved every byte and they cover the request; `zc.rs::finalize`, chunk index in the CQE user data), the USER_COPY `pread`/`pwrite` reports `copy_result` (`device.rs::io_task_user_copy`), an NBD read reply is `read_reply` (an error reply carries no payload: the Linux client does not read one; a short read is EIO; `server.rs`), a ZC worker that stops for any cause but a requested shutdown (ring error, panic caught by `catch_unwind`) hands `exit_result` to every queue's `done`, so the export is marked degraded (`run_zero_copy`), and an NBD session is joined after its kernel disconnect and aborted only once it outlives the drain budget (`session_stop`, `nbd/mod.rs::stop_session`). `ublk_ctrl_kernel`: `add_device` recovers a parked device only if it carries glidefs's ownership mark (`ublksrv_flags`), QUIESCED and its run-dir JSON records this export (`add_verdict`), the startup scan leaves unmarked devices alone (`glidefs_ublk_scan_skipped_unowned_total`), skips `LIVE` or already-registered ones, recovers a QUIESCED one it can place, and reclaims (stop, then delete) every other glidefs-owned device, `DEAD` or `QUIESCED`, that no export holds, counting each (`glidefs_ublk_scan_reclaimed_total`, failures `glidefs_ublk_scan_reclaim_failures_total`) (`scan_verdict`); the sweep re-reads each device right before STOP/DEL and deletes it only if it is still marked, DEAD or QUIESCED and not being built by this process (`reclaim_verdict`, `glidefs_ublk_scan_reclaim_changed_total`), under a per-device-id claim (`ublk::try_claim_id`) a register also takes from its probe to its end, so the sweep never STOPs a device a register is recovering, and a control command's `-EBUSY` is never success (`ctrl_verdict`; `START_USER_RECOVERY` waits it out under a budget). The run dir is mode 0755 and its JSON is written to a temp file and renamed. `backfill_kernel`: a partial write skips the store's prior image only when every pack index is cached and none names the block (`needs_backfill`, one observation per pack, shared by `backfill_blocks_in_range` and `backfill_and_write`), and a write fails rather than go on past a block another writer is still materializing (`clean_wait`). Every CLEAN block is made through a `write_cache::claim::ClaimSet` and nowhere else (the NOT_PRESENT to CLEAN CAS takes a `ClaimCap` only that module can build, `SparseStateMap::cas` refuses a CLEAN target, a load never makes CLEAN: registered compile_fail doctests); the set records an owner id with each CLEAN and on drop (return, cancelled future, unwinding panic) gives each block back only if it is still the live owner (`claim_kernel::release_verdict`) unless it settled as committed (`zc_write_fate` for a ZC write, `cache_write_fate` for `write`/`zero_range`), so no result leaves a block CLEAN (`thm_a_zc_write_never_leaves_its_block_clean`, `thm_a_cache_write_never_leaves_its_block_clean`) and a stale claim never knocks a later one back; a ZC write's set rides in its keepalive (`ZcWriteHold`, with the gate) until `finalize` drops it on success, failure and abort. So the CLEAN wait (`backfill_kernel::clean_wait`, no deadline) ends under E-ublk (the device completes or aborts every I/O), E-S3 (every store request returns or times out) and that a panic unwinds (under `panic = abort` the process ends and a restart loads no CLEAN block). A read plan names no position in the data file (`ChunkSource` has no `LocalSsd`), so it stays valid under the rotation gate taken after it is resolved |
| A write's phases happen in order, every DIRTY block is nameable by recovery, and same-block writes do not interleave | Proven in Verus (`kernels/`): `write_order`: a write is Promote, then the data lands, then the block is marked DIRTY and its WAL record appended, then it is acknowledged; the types make that order a fact (`write_cache/order.rs`: `Promoted`, `Landed` and `Committed` are zero-sized tokens built only there, each consumed by the next; `wal_append_and_mark_dirty` takes a `Landed`; the zero-copy path carries its `Promoted` in `ZcWriteHold` until the kernel's data write completes; registered compile_fail doctests). Over any number of writers and the flush's rotation, eviction, give-back (SYNCING to DIRTY, no record), checkpoint snapshot and WAL truncate: a DIRTY block has its data written; every DIRTY or SYNCING block is in the `.meta`, has a record appended, or has a standing obligation; a block with an acknowledged write is in the `.meta` or has a record; a rotation never splits a write (`thm_x_*`). A write that finds its block already DIRTY appends its own record unless no obligation stands (`append_needed`; `CacheInner::unlogged_appends` counts the writers that entered before their marking CAS and have not settled their append, and a failed append leaves its increment standing, `obligation_after`), so every later write covers a block whose record may be owed or whose append failed; the zero-copy path takes no block lock. `write_guard`: `BlockHandler::lock_write_range` takes a range's shards by calling `next_shard` (the lowest shard of the range at or above the last taken, no sort or allocation; `lemma_x_range_shards_are_the_cyclic_interval`: they are exactly the shards of its blocks), so writers sharing a block share a lock (`thm_x_two_writers_inside_a_block_are_one`) and, over any number of writers and ranges, the wait-for graph has no cycle (`thm_x_no_wait_cycle`: the shard a waiter awaits is held by a writer that awaits a higher one) and some live writer can always step (`lemma_x_a_a_live_system_has_a_writer_that_can_step`, FA-lock-progress). `preimage`: the promote-claim map's slot is `claim_step` (a claim is granted only to a free slot; a guest write that makes the block present invalidates the token, the slot stays held; a release removes it only for its token; a steal replaces a materialization's), a materialization is claim, then fetch under the claim, then land: each step is the kernel's `mat_step` applied by `MaterializationClaim::advance` (a step out of order is refused with `MaterializationOrder`), and `write_materialized` lands a fetched pre-image only if the claim's token is still live and the block still CLEAN (`preimage_lands`, both read under the claim map's lock, with the data-file write lock held). Over any number of blocks, pages, writers, backfills, promotes and flushes (rotation, upload, eviction, finish): a page's content is at least every version a guest write acknowledged on it (`thm_x_a_committed_write_is_never_lost`) and a landing pre-image is the store's content and no older than any acknowledged write (`thm_x_a_stale_preimage_never_lands`). A promote is not one step: `CacheInner::promote_syncing_blocks` takes the kernel's `promote` decisions one at a time (`read_verdict` of the state read, `claim_attempt` of the slot, `after_wait` of a parked promoter, `recheck_verdict` of the state re-read under the claim, `copy_verdict` of the flushing file's bytes) and the model takes the same decisions for the same steps, over pages, with a sub-block write landing one page and relying on the promote or the backfill for the rest. So a promote copies no stale zero of a NOT_PRESENT block (an earlier flush evicted it, its data is in the store: a sub-block write is refused, `BlockEvicted`, a full-block one writes the block whole), a waiter reads the state again and never assumes the holder promoted (a holder that found stale zeros promoted nothing), a claim won on a stale state copies nothing (a sibling may have promoted AND written since the read), a NOT_PRESENT copy lands only under its live claim, inside the claim map's lock (a bypassing `mark_present` invalidates the claim first), a promoter that finds on a re-read a CLEAN block that is another writer's refuses it, and a promoter takes a materialization's claim over (its landing needs a CLEAN block and the promoter's is not one, so waiting for it would park a writer inside the gate behind a landing that needs the gate empty). An eviction takes a `Drained` (the data-file write lock) and `promote::evict_admitted` reads it (`is_locked_exclusive`): with a writer inside the gate a SYNCING block would flip to NOT_PRESENT under a promoter's claim, a bypassing full-block write would land its data, and the promoter's copy would roll it back (`mut_x14_evict_without_drain` is red in the proof). A zero-copy write never loses a block to the flusher: `zc_prepare_write` pins its range (`WriteCache::zc_pin`, `CacheInner::zc_pins`) before its first state read and until its promote has landed under the gate, and `evict_admitted(write_locked, covered, pinned)` refuses a pinned block (`pinned ==> !r`; `mut_zc1_evict_ignores_pin` is red in the proof and in `zc_prepare_write_never_loses_to_the_flusher`): the block stays SYNCING, its flushing file stays (the not-covered path), and the write's promote copies it back. A block can therefore be refused (promote returns `BlockEvicted`) at most once per write, either by an eviction before the pin was seen or by a sibling's held promote slot (a materialization of the same block in flight), and the refusal loop is bounded by the write's deadline, not a count (`attempts::zc_refused_next(waited, deadline)`: `waited < deadline ==> Again`; a refusal is a sibling's and a block can meet any number of siblings, so a count of refusals EIO'd writes that had lost nothing; `mut_zc2_refusal_gives_up_at_once`), each counted on its own (`glidefs_zc_refused_held_total`, `glidefs_zc_refused_evicted_total`); past the bound the write fails with EIO, an ERROR log and `glidefs_zc_prepare_gave_up_total` (expected 0). A refusal over a held slot is followed by the wait for that slot (`backfill_kernel::slot_wait`, woken by the slot's release through `PromoteClaimBitmap::released_async`, not a spin), because retrying at once was refused again 9 us later and spent the bound against a fetch that takes milliseconds (the cause of the CI EIO in `fio_verify_random_cold_wake`). A refusal with NO slot held (an eviction) has nothing to wake on, so it pauses (`attempts::zc_evict_pause_ms`: 4 ms per refusal up to 64 ms, never past the write's remaining deadline; positive while deadline remains) instead of re-backfilling in a hot loop until the deadline (`mut_zc7_evict_refusal_spins` is red in the proof, in `an_evicted_zero_copy_write_pauses_within_its_deadline` and in `an_evicted_zc_write_pauses_between_refusals`). That wait has its own deadline of 10 s over the whole write (`ZC_SLOT_WAIT_DEADLINE_MS`, a third of the guest block layer's 30 s blk-mq request timeout, which nothing in this repo overrides; the host's ublk device resets its timer while the daemon lives, `ublk_drv.c` `ublk_timeout`): past it the write fails with EIO, an ERROR log and `glidefs_zc_slot_wait_timeouts_total` (expected 0), and its pin drops; `slot_wait`'s ranking is the remaining deadline (`lemma_a_slot_wait_ends`, under the clock axiom; `mut_zc3_slot_wait_proceeds` and `mut_zc4_slot_wait_ignores_deadline` are red). The wait for a block a sibling's claim holds `CLEAN` (`backfill_kernel::clean_wait`, in `backfill_blocks_in_range` and `backfill_and_write`, one helper `wait_out_clean_block`) has the same verdict and deadline: past it the write fails with EIO, an ERROR log and `glidefs_clean_wait_timeouts_total` (expected 0), never completing over the claimant's half-filled block; before it was bounded only by the claimant's store fetch, up to the object store's 300 s request timeout (`mut_zc5_clean_wait_ignores_deadline`, and `mut_zc6_clean_wait_proceeds_at_deadline`, which goes on past the CLEAN block at the deadline, are red). The deadline is the WRITE's, not each wait's: `write`, `zc_prepare_write` and the trim/zero paths take one start instant and every slot wait, CLEAN wait and fetch of every attempt and block spends the same 10 s. A backfill fetch that holds a claim runs under what is left of that deadline (`fetch_within`): past it the fetch is dropped, the claim given back (`unclaim`), and the write fails EIO with `glidefs_backfill_fetch_timeouts_total` (expected 0), so no claim outlives its write's deadline (a claim is held by a `ClaimSet` that releases on every exit, so only a bug leaves one unsettled, and that shows as `glidefs_clean_wait_timeouts_total` on every later writer of the block). A multi-block write that fails EIO may have landed some of its blocks; a block device may complete a failed write partly, and the guest sees the EIO. The pin is a drop guard (`ZcPin`) held by `zc_prepare_write`'s frame: every exit (return, `?`, a dropped or cancelled future, an unwind) releases it, and it is unpinned once the hold is built (the gate the hold carries keeps the flusher out from then on; `a_dropped_zc_prepare_releases_its_pin`). Pins are bounded by the writes in flight: at most queue depth times the blocks one request covers entries in `zc_pins`, each live only from a request's start to its gate. What a pin holds back is one eviction per pinned block per flush cycle: the block stays SYNCING and its flushing file stays on the SSD until the write's promote copies it back or the next flush's stranded path does, so SSD pressure grows by at most the pinned blocks' share of one flushing file for one write's prepare, and the guest's own memory pressure is untouched (a pin holds no memory but its map entry). The pin is a count per block (`promote::pin_up`/`pin_down`/`is_pinned`, the functions production and the model both call), so two overlapping writes keep a block pinned until both drop. The `preimage` model carries `pin` as that count (`Ev::Pin`/`Ev::Unpin`, free at any step; `thm_x_a_two_overlapping_pins_hold_the_block_until_both_drop`) and its `Ev::Evict` takes the same `evict_spec(.., pin)`: `thm_x_a_a_pinned_block_is_never_evicted` is red under `mut_zc1_evict_ignores_pin`. The landing's, rotation's and eviction's waits for the gate end by a ranking over the writers inside, a promoter included (`lemma_x_a_the_gate_empties_in_remaining_steps`: a promoter's next step lowers its remaining steps unless its claim parks behind another promoter, which is inside the gate (`p17`) and descends; FA-rwlock-fair and FA-writer-progress). Axioms: AX-rwlock (the data-file write lock is granted when no reader holds it), AX-mutex (a held shard lock excludes the others, and the claim map's lock excludes every other step on the map), AX-token-width (a claim token does not wrap), and two writes that overlap on a page are the guest's race (the later version wins); a sub-block write on a CLEAN block it does not own waits for the commit before the gate (`backfill_kernel::clean_wait`). The checkpoint guard is `durability::checkpoint_spec`, not an axiom. |
| Non-purge remove preserves snapshots | `remove_export(name, purge=false)` does not call `delete_all_snapshots()` |
| Snapshot on empty export succeeds | Returns sequence=0 and an empty VolumeManifest |

(`write_cache/flush.rs:snapshot`, `content_store.rs`, `tests/integration/snapshots.rs`)

**One claim per name.** `create_export` claims its name (`claim_for_create`, `detach_handoff::entry` with `Op::Create`) after the idempotent and cap checks and holds it, `Closing`, until the export is in the map or the create fails (a `ClosingMark` drops on every exit). A purge of a name nothing serves holds it the same way for its whole sweep (`claim_export` returns `Claim::Absent(Some((mark, held)))`; `held` is the `detach_handoff::SweepHeld` that `detach_handoff::hold` mints for a claim that leaves the name `Closing`, and the sweep `purge_swept` (local files, then `purge_s3_state`) takes it, so a sweep never runs under a claim that did not hold the name). So a purge cannot see a name absent while a create has its cache files open, a create cannot start under a purge's sweep, and a second concurrent create of one name is refused (`RouterError::Detaching`), each decided by the one kernel `entry`. A create or purge refused this way is retried by its caller.

## Device Lifecycle (Typestate)

Compile-time enforcement via Rust's typestate pattern. `WriteCache<S>` is generic over a sealed state marker; only `WriteCache<Active>` exposes read/write/flush methods.

```
WriteCache<Initializing>
         │
         │  load local cache, scan WAL
         ▼
WriteCache<Recovering>
         │
         │  verify dirty blocks readable from SSD, compute CRC32 baselines
         ▼
WriteCache<Active>
         │
         │  serve I/O (read/write/flush)
         │  drain triggered
         ▼
WriteCache<Draining>
         │
         │  final flush to S3, no new writes
         ▼
      shutdown
```

(`state.rs`, `write_cache/mod.rs`)

**Removing a device.** An export leaves the router's map only once the kernel device that serves it is gone (`device_teardown::leaves_after_device`, `ExportRouter::remove_export`): a device that could not be removed keeps the export (handler open, cache kept) and the call returns the error, so the retry removes the device again; a closed handler under a live device would fail the guest's I/O and leak the device. A kernel nbd device whose disconnect failed (other than "already gone") keeps its record, session ended, so the retry disconnects again; a ublk device whose unregister failed (handed to the background teardown) is remembered by number and the retry is answered only once the kernel says the device is gone. A ublk device the server already took is unregistered even when the device-map write failed (the write error is returned after), and a retry that finds nothing taken succeeds. The unwind of a failed create (`cleanup_failed_create`) has already taken the export out of the map: a device or an owed teardown it leaves is counted (`glidefs_cleanup_failures_total`) and logged at ERROR. A failed background bless is counted (`glidefs_bless_failures_total`), and a pressure flush that fails or cannot publish its manifest counts the export's flush error.

## Wire Formats

### Pack Format (GLPK)

Self-describing S3 object. Each pack is scoped to one volume chunk. The block index is a **footer** — enabling streaming writes (blocks stream to S3 as they're produced; index is appended at the end) and suffix-only reads when fetching the index.

```
┌─────────────────────────── Pack ───────────────────────────┐
│ Header (16 bytes)                                          │
│   magic: "GLPK"  version: u16  block_count: u16            │
│   chunk_size: u32 LE  _reserved: [u8; 4]                   │
├────────────────────────────────────────────────────────────┤
│ Block Data (immediately after header)                      │
│   [compressed blocks (zstd default; legacy LZ4 reads too)] │
│   Offsets in index are absolute from pack start            │
├────────────────────────────────────────────────────────────┤
│ Index checksum (16 bytes)                                  │
│   BLAKE3-128 of the index and the trailer                  │
├────────────────────────────────────────────────────────────┤
│ Block Index (28 bytes × block_count)                       │
│   [hash:16][chunk_offset:u32 LE][offset:u32 LE][comp_length:u32 LE]
│   Sorted by chunk_offset for binary search                 │
├────────────────────────────────────────────────────────────┤
│ Trailer (8 bytes)                                          │
│   block_count: u16 LE  version: u16 = 4    magic: "GLIX"   │
└────────────────────────────────────────────────────────────┘
```

- `hash`: BLAKE3-128 of the uncompressed block (16 bytes)
- `chunk_offset`: block's position within its chunk (0–1023 for 128 MiB / 128 KB)
- `offset`: absolute byte offset from start of pack to the compressed block data
- `comp_length`: compressed size in bytes

S3 key: `chunks/{chunk_idx:04}/{pack_id:016x}.pack` (`content_store.rs:stream_chunk_pack`)

**Streaming upload**: `ContentStore::stream_chunk_pack()` uses `object_store::WriteMultipart` — blocks are written to the multipart upload as they're produced. Only ~5 MB (one multipart part) is buffered at a time; each block `Vec<u8>` is freed immediately after `writer.put()`. Index (~28 KB) and trailer (8 bytes) are written last. (`pack.rs:stream_pack_to_writer`)

**Every multipart completion is create-only** (CT 2.6, clause C1-mp, DESIGN-v5.1 s3.4): `object_store` 0.12's multipart completion is unconditional (`aws/mod.rs:441` hardcodes `CompleteMultipartMode::Overwrite`; `PutMultipartOptions` has no mode), so on S3 the stores built by `parse_object_store` are `S3CreateOnly`, whose `put_multipart_opts` returns an `S3CreateOnlyUpload`: parts are signed PUTs and `complete` sends `If-None-Match: *`. A 412 (or a 200 whose body is `PreconditionFailed`) is `Error::AlreadyExists`; `BoundedMultipart::finish` aborts the upload (counted in `glidefs_multipart_abort_total`), and `upload_pack` verifies with a HEAD and `pack_put::after_exists`: present at the pack's size is a dedup hit, absent restreams (bounded by `attempts::Site::PackCreate`), anything else is an error and the object is never replaced. The store probe sends its one-part upload through the same code (`complete_create_only`). There is no unconditional multipart path; part PUTs are single attempts (a failed part fails and aborts the upload). Mutant `mut_multipart_unconditional` drops the header; red in `the_multipart_completion_is_create_only` (probe) and `the_multipart_completion_is_create_only_on_the_pack_path`.

| Failure | Outcome |
|---|---|
| key holds the same-size object (412) | upload aborted, HEAD, dedup hit, `Ok` |
| key holds another object (412) | upload aborted, error, object untouched |
| 412 and the HEAD finds the key gone | upload aborted, pack streamed again, bounded |
| a part, the final flush or the completion fails | upload aborted (retried abort, then counted `abandoned`), error |
| 501 / any other completion answer | upload aborted, error (no fallback) |
| dropped or cancelled mid-upload | `Drop` aborts on the runtime (counted) |

**A multipart upload is completed or aborted on every end** (`glidefs_kernels::multipart_abort`, axiom `E-s3-mpu`: an upload that was created and not completed holds billed parts that no listing shows). `BoundedMultipart` (not `WriteMultipart`) owns the upload: `finish` aborts after a failed part, a failed final flush or a failed `complete` (which may or may not have landed); `abort` is the awaited abort for a caller whose stream failed first (`upload_pack`); `Drop` aborts a writer dropped in any other phase (a cancelled future, a panic, an early return) on the runtime, after cancelling the in-flight parts so none lands after the abort. `needs_abort(phase)` decides which phases still hold parts and `abort_next(attempt, reply)` decides each abort's end: an acknowledged abort, or "no such upload", is done; a failed one is retried (100 ms doubling, at most `MAX_ABORT_ATTEMPTS` = 5 requests) and then given up on, counted and logged at ERROR. `GET /metrics` shows `glidefs_multipart_abort_total{result="aborted|retried|abandoned|unscheduled"}`: a non-zero `abandoned` or `unscheduled` means an upload may still hold billed parts, which only the bucket's `AbortIncompleteMultipartUpload` rule (beyond `infra/modules/checkpoint-storage`: whole bucket, 1 day) then reclaims. Drop-spawned aborts are registered: graceful shutdown (`server.rs`) calls `pack::drain_drop_aborts` (10 s bound), and any abort cut off or still pending is counted `result="shutdown_pending"` and logged at ERROR. glidefs writes packs to `glidefs_s3_bucket` (`ansible/roles/glidefs/templates/glidefs.toml.j2:13`; `beyond-checkpoints-<env>`, `ansible/inventory/*/group_vars`), the `infra/modules/checkpoint-storage` bucket. A process killed mid-upload (no graceful shutdown) leaves its upload to that rule alone.

**Fetching the pack index**: `ContentStore::get_pack_index()` suffix-reads 16 KB and, for a pack whose footer is longer (`count × 28 + 24`), reads exactly the footer. `parse_pack_index` is the only parser of an index: it checks the `GLIX` magic, then believes nothing before `pack_index::footer_verdict` has matched the version and the stored checksum against the bytes read, then admits each entry (`pack_index::admit`). A healthy read is one request. (`content_store.rs:get_pack_index`, `pack.rs:parse_pack_index`)

### Bytes from the store are checked before they are believed

Nothing read from the store decides anything before it has matched a check made by its writer.

| Object | Check | Where | On mismatch |
|---|---|---|---|
| Pack footer (index, trailer) | BLAKE3-128 stored in the footer, format version, entry order | `pack.rs:parse_pack_index` | read once more, then `PackIndexRefused` naming the key; never cached |
| Pack block data | BLAKE3-128 named by the verified index | `write_cache/read.rs`, `compact.rs` | the pack's cached index is dropped and the read made once more, then `HashMismatch` / `DecompressFailed` |
| Head (S3 and DynamoDB) | CRC32C over the fields; BLAKE3-128 ids of the definition, inline manifest and `m/` spill | `head.rs:decode`, `resolve` | refused (`Corrupt`) |
| Volume, base, snapshot and layer manifest | CRC32C | `volume_manifest.rs:deserialize` | refused |

`glidefs_store_damaged_total{object="pack_index"|"block"}` counts refused replies, healed ones included. The pack header is written but no reader decides anything by it. **Not covered** (no checksum): the JSON objects (image index entries, snapshot index entries, image and layer descriptors, boot-set metadata, run specs), the boot-set block list (a prefetch hint), collector leases, base claims and the promoted base's trailer. Nor does the pack checksum bind an index to its key: a store that answers with another pack's whole footer is caught only by the block hashes of the blocks that footer names.

### VolumeManifest (GLVM)

Compact binary format mapping chunk indices to ordered pack ID lists. CRC32-protected. A volume's manifest is the inline body of its head (`h/{h}/{export_name}`); a base, tag or snapshot is its own object (`manifests/bases/{image}`, `manifests/{tag}`, `snapshots/...`).

```
Header (32 bytes):
  magic:        [u8; 4]  = b"GLVM"
  version:      u16 LE   = 5
  chunk_count:  u32 LE   (number of sparse chunk entries)
  chunk_size:   u32 LE   (bytes per chunk, 134217728 = 128 MiB)
  block_size:   u32 LE   (131072 = 128 KB)
  device_size:  u64 LE
  flags:        u8       (bit 0: live-block counts trailer present; bit 1: writer nonce trailer present)
  reserved:     [u8; 5]

Chunk entries (chunk_count entries, sorted by chunk_idx):
  chunk_idx:    u32 LE
  pack_count:   u16 LE   (1–65535, typically 1–16 before compaction, 1 after)
  packs:        [u64 LE; pack_count]  (pack IDs, ordered oldest-to-newest)

Trailers, in order (each present per version): prefetch_len, fence
(generation / lease_revision), then live-block counts:
  live_blocks:  [u32 LE; chunk_count]  (chunk entry order; u32::MAX = unknown)
  writer:       u128 LE  (only when flags bit 1: a random nonce a create/fork stamps; absent = none)

CRC32 trailer: 4 bytes
```

Sparse: only chunks with written data appear. Absent chunk = all-zero / unwritten.

**Stored bytes (what is billed).** `live_blocks` is the number of blocks in the chunk whose newest pack-index entry per `chunk_offset` has `comp_length > 0` (`comp_length == 0` is a zero tombstone). The export's `stored_bytes` (`GET /api/exports`, `glidefs_stored_bytes`) is `Σ live_blocks × block_size`: the data actually stored, base image included. Deduplication and compression are GlideFS's saving and do not reduce it. The sum is O(chunks) over the in-memory manifest; reading it does no I/O.

- **Flush** recomputes the touched chunk's count *absolutely* from the merged view of its existing pack indexes plus the new pack's entries, so overwrite, data→zero and zero→data are all exact and any drift self-heals. An index missing from the cache is fetched from S3; if that fails the flush fails and retries like any flush that hits an S3 error. A known count is never dropped.
- **Compaction** never changes the count: it rewrites packs, not content. `replace_packs_cas` leaves `live_blocks` alone, so a flush that races it stays correct.
- **Never partial.** `VolumeManifest::stored_bytes()` is `None` while any chunk's count is unknown, and the export API never returns a smaller sum. Counts are unknown only for manifests written before counts existed. A background task after export open (`live_count.rs`, not on the attach path) computes them from the pack indexes; if an API read arrives first it computes the unknown chunks itself, and if that fails `stored_bytes` is omitted from the response (and the gauge withheld). All of this is capped process-wide at `MAX_CONCURRENT_CHUNKS` chunk computations (8, each fetching its indexes one at a time), so many unknown exports cannot stampede S3; flush is never throttled by it. Forks clone the base manifest's counts, so inherited chunks count in full.
- Readers that predate the trailer stop before it and ignore it.

`VolumeManifest::all_pack_ids()` returns `HashSet<(u32, PackId)>` — GC uses the composite `(chunk_idx, pack_id)` key, not pack_id alone, since the same 64-bit value can theoretically appear in different chunks. (`volume_manifest.rs`)

### WAL lock release and spawns

The WAL's two lockfiles are `flock`s, and a `flock` lives as long as any descriptor of its open file description does. A thread that spawns a child copies the whole descriptor table at `fork`, and the copy closes only at the child's `exec`: a lock released (its descriptor closed) in that window stays held by the child, and the next `try_lock` of the same file loses with `WouldBlock` (a cold open, a handoff successor's takeover or a purge refused for no reason; the WAL tests flaked at `--test-threads=8`, whichever test forked at that moment). `spawn_gate` orders the two: every spawn in the library goes through `spawn_gated` / `status_gated` / `output_gated` (the gate's read side, held across the `spawn` call, which returns only after the `exec`), and a lockfile is a `LockFd` whose close takes the write side. So a release returns with the lock free, and a spawn that starts after it copies a table without the descriptor. `mut_wal_release_ungated` closes without the gate (`spawn_gate::tests::a_lock_released_during_a_spawn_is_free_when_the_release_returns` goes red). A new spawn must use the gated methods: `clippy.toml` bans `Command::{spawn,status,output}` (std and tokio) and `libc::fork`, `glidefs`'s lib, `main` and `boot_profile` `#![deny(clippy::disallowed_methods)]` it, and `spawn_gate.rs` is the one file that allows it (the sandbox's PID 1 forks through `spawn_gate::fork_gated`: it is a fresh exec that holds no `LockFd`, so the race cannot arise there, and the gate is taken anyway). A planted `Command::status()` fails `cargo clippy -p glidefs --lib`.

### WAL Entry Format

Append-only on local SSD. Metadata only — block data lives in the cache file.

```
[magic:u32][session:u32][block_index:u64][sequence:u64][syncs_started:u32][syncs_done:u32][crc32:u32]   (36 bytes per record, CRC over the first 32)
```

A WAL file has a version in its header (`GLWAL\0v2`, written when the file is created and kept by every truncate, which cuts to the header): `durability::wal_format` decides from the file's length and header. A file without it and with at least one byte is the previous release's (V1: 20-byte records `[block_index:u64][sequence:u64][crc32:u32]`, no header): it is read with that release's decoder and verdict, unchanged (a bad record is skipped, nothing counted), and rewritten as V2 by the first append (temp file, synced, renamed, descriptor swapped) or by the next truncate, or by recovery's own rewrite on a cold boot; a handoff successor replaying the previous release's predecessor therefore recovers too. A header that cannot be READ (an I/O error) fails the open (`Wal::probe_header_with`); it is never read as the previous release's format, whose rewrite would drop every record of a V2 file (`mut_wal_header_read_error_is_v1`). The rows below are stated for V2 records.

V2 records are 36 bytes: `[magic:u32][session:u32][block_index:u64][sequence:u64][syncs_started:u32][syncs_done:u32][crc32:u32]` (CRC over the first 32). `syncs_started` and `syncs_done` are the WAL syncs begun and completed when the record was appended (`Wal::append_batch` samples them under its read guard; `Wal::sync` counts itself as begun under the write guard, so no sync begins between a record's sample and its append), and `session` names the `Wal` open that appended it. Under E-fsync a record covered by a completed sync is intact, so a covered bad record exists only if that axiom fails; a power loss tears unsynced records anywhere in the unsynced tail, so a bad record is not refused for being in the middle. `durability::wal_record_verdict` refuses (counted in `wal::CORRUPT_RECORDS`) exactly when the witness shows a completed WAL sync covered the bad record, i.e. a later intact record of the session of the first intact record after it has `syncs_done` greater than that record's `syncs_started` (more syncs completed than had started, so one began after the bad record was appended: `lemma_a_sync_completed_by_a_later_record_started_after_an_earlier_one`). Every other bad record, short or failing its CRC, is dropped and counted (`recovery_warnings`, the Tally's `torn_tails`), and the intact records after it are kept. A bad record's own counters are never read. A read error other than a short record aborts the open.

- A writer marks its block DIRTY *before* it takes a sequence number (`write.rs`), so every entry with `seq <= s` belongs to a block that is DIRTY in any snapshot taken after `s` was read.
- `save_block_states` reads `s = sequence.current()` *before* serializing the state map and persists that `s` as `max_sequence`. Reading it afterwards persisted a sequence newer than the state, and `Wal::replay(min_sequence)` then dropped the entry of a block dirtied in between.
- `checkpoint()` truncates with `Wal::truncate_if(sequence.current() == s)` under the WAL's exclusive guard. If a block was dirtied during the snapshot the truncate is skipped and the next checkpoint takes it. After `CKPT_MAX_SKIPS` (2) skips, the next checkpoint holds the guard across the snapshot (`exclusive_then_truncate`), so appends wait one metadata fsync and the WAL stays bounded.
- Checkpoints are serialized by `CacheInner::ckpt_lock`, held from snapshot through truncate (also by `save_metadata`). Callers overlap (flush scheduler, `flush_to_s3`, `snapshot`); an older snapshot renamed over a newer one after the newer one truncated the WAL would lose the mark. The handoff phase is re-checked under the WAL guard just before the truncate. `set_handoff_phase` also takes `ckpt_lock` (on the blocking pool), so when it returns no checkpoint that began under the old phase is still in flight: a truncate cannot race a handoff and erase WAL entries the successor's tail replay needs.
- Without this, a write acknowledged while a checkpoint ran recovered as NOT_PRESENT: reads went to S3 (stale) and the flush never uploaded it. (`wal.rs`, `write_cache/flush.rs:checkpoint`)

## Garbage Collection (`glidefs gc`)

Pack IDs are read directly from binary manifests via `VolumeManifest::all_pack_ids()` — no extra S3 fetches beyond the manifests themselves.

Theorem G (`kernels/src/gc_liveness.rs`, proven in Verus, no clock): with every root class read in ONE atomic observation, no pack is deleted while any manifest, snapshot, committed fork child or in-flight publish names it, for any grace (`--grace-period 0` included) and any number of collectors interleaved in any way (the model is a map from collector token to pass; a collector's decision to delete and its DELETE are separate events); a pack nothing names, with no blocking marker, is deleted within two passes. G does NOT model what production does to read a class: LIST it, then GET each object over time, while forks, cuts, tags and promotes land new roots and the roots they copied from drop the pack or go (a fork child is never a source, nothing cuts, a snapshot delete is not an event). What closes it is the scan order and the pass record (`kernels/src/gc_scan.rs`, proven in Verus, `thm_no_named_pack_is_collected`): the second scan reads the heads, then the snapshots, then the manifests (`scan_after`), under a pass record of the `gc_pass` family (`P/gc.pass/{collector}/{boot}/{token | 2^63}`, written create-only before the heads are listed, read back before any delete, deleted after the deletes), so a snapshot tombed during the scan is not removed until the record ends (`gc_pass` `A(S)`). It needs five things, each held in production: O1 the record (`PassRecord`, `glidefs/src/cli/gc.rs`); O2 no copy from a tag or a head to a head (CT 3.5: a tag is a cut and a pointer, a fork of a volume is a cut and a fork of that snapshot); O3 a base is never dropped while a head or snapshot names it (G9); O4 no publish while a pass stands (Theorem G: the claims and markers); O5 a cut lands its snapshot under its head's flush lock, after the head committed the packs it names. There is no copy epoch and no manifest re-LIST; the order reads the head before the snapshot it was cut into, so no head can drop a pack between a cut's landing and the pass reading it. The old order (heads last) is the mutant `mut_scan_heads_last`, red in Verus and in `kernels/tests/gc_scan.rs`.

```
Writer (ContentStore::stream_chunk_pack), for every pack it uploads (fresh, dedup hit, multipart):
  1. PUT the marker  chunks/{c}/{pack}.pack.{hex(volume)}@{gen}.{lease}.mk      (before the first byte of the pack)
     Create-only (`object_owner::marker_put_fate`): the key names the owner, so "already exists" is the upload's own marker (held, never deleted:
     `mut_marker_exists_taken_back`); a PUT that failed may have landed and is taken back at once (`mut_marker_put_failed_forgotten`).
  2. upload the pack, then LIST {pack}.pack.claim.*: gc_liveness::upload_verdict: any claim on the key -> the key is retired for
     this writer: its marker is removed and the same bytes go under a fresh id (PackId + attempt * golden), which the caller names;
     `attempts::bound(Site::PackId)` (8) ids at most, then `PackClaimed` (every marker removed)
     The single-PUT pack is create-only, and `AlreadyExists` is not proof the pack is stored: S3 answers 409 ConditionalRequestConflict to a create
     that overlaps another operation on the key, and the client maps it to `AlreadyExists`. `upload_pack` HEADs the key and `pack_put::after_exists`
     decides: present at the pack's size is a dedup hit; absent is created again, at most `attempts::Site::PackCreate` (3) times; another size,
     a HEAD that fails, or the creates running out is an error (logged at error, the marker released as for any failed upload). Mutants:
     `mut_alreadyexists_is_present`, `mut_absent_after_conflict_is_ok`. The multipart pack's completion is create-only too (`If-None-Match: *`, CT 2.6): an `AlreadyExists` from `finish` takes the same HEAD -> `after_exists` path, restreaming when the key is absent.
  2b. no claim: HEAD the pack (gc_liveness::head_verdict). A collector that claimed the key before our marker was down may have
     deleted the pack and dropped its claim between our upload and the listing, so a free listing alone does not say the pack is
     there. Present: commit (a claim made after the listing lists our marker). Gone: upload again with the marker still down, up to
     attempts::Site::PackReupload (3) uploads, then fail loud (ContentStoreError::PackMissing, warn per absence, marker removed).
     Cost: one HEAD per pack upload that finds no claim (a pack is one PUT or a multipart, plus one claims LIST, plus this HEAD).
     Red under mut_skip_post_claim_head (Verus ev_whead; test a_pack_deleted_between_its_upload_and_its_claims_listing_is_uploaded_again).
  3. the manifest naming the pack is PUT (flush, compaction's sync, bless, layer store): only then the marker is removed
     (begin_publish before the manifest is serialized, end_publish after the PUT, only for packs the manifest names)
     A marker whose upload failed (the pack PUT, the claim listing, a retired key) is deleted at once; a delete the store did not
     confirm leaves the marker OWED (`object_owner::marker_fate`, `ContentStore::release_marker`): it stays in `stranded_markers`, is
     logged at error level and deleted again by the next `end_publish`, never forgotten (`mut_marker_forgets_failed`); the process total is the gauge `glidefs_owed_markers`. The list is in memory:
     a crash with a marker owed leaves it standing, and `gc_liveness::marker_reclaimable` frees it only when a newer token holds the volume
     or the volume is gone.

Collector, per export prefix, one pass (it takes a token from the collector lease `{prefix}/gc.lease`, advanced by a
conditional PUT and seeded from the clock, so tokens never repeat):
  List     every *.pack and *.pack.*.mk under chunks/
  Scan 1   snapshots, then manifests (gc_liveness::scan_after): picks the unnamed packs; gc_liveness::gc_action decides
           Hold (a root unreadable) | Keep (named; revive voids the dead mark) | Mark | Wait | Claim
  Claim    PUT {pack}.pack.claim.{token}: the collector's OWN key, so it never contends with another collector. The claim,
           marker-listing and dead-marker-delete steps of different packs share nothing and run `CLAIM_CONCURRENCY` (16) wide;
           each step still starts only if the lease window allows it (gc_liveness::may_act)
  Markers  list the pack's markers; a marker whose holder cannot publish (its manifest carries a newer fence token, or the holder
           is a volume with no manifest whose definition HEAD answered 404; gc_liveness::marker_reclaimable) is removed (one bulk DELETE per pack, `delete_reclaimable_markers`), any other
           blocks. The holder's kind is the kernel's call (gc_liveness::holder_of, from the name the marker carries): a volume (an
           admitted export name, has a head), a base (`bases/{name}`) or a bless scratch cache (`bless-oci-{name}`,
           `bless-erofs-{name}`); a base and a scratch have no definition, so no manifest there is "not published yet", never "gone",
           and their marker blocks until the manifest carries a newer token. A scratch holds its bless's own token
           (`gc_liveness::scratch_token`: the `bless-lease/bases/{name}` counter), so two blesses of a name never share a marker key; its
           markers are released by its publish (the packs the manifest names), then by its own end (`ContentStore::end_scratch`,
           `gc_liveness::scratch_end_releases`: whatever its store still holds, pending or owed), and after a crash by the collector once
           the bless is dead (`gc_liveness::marker_reclaimable_at`: a scratch marker with no manifest is reclaimed when its token is
           `SCRATCH_MARKER_TTL_MS` (24 h) + `REAP_MARGIN_MS` old; a bless holds no head and publishes no scratch manifest, and its token is
           never renewed, so `bless_may_publish` refuses to publish a base past the TTL, and `ContentStore::publish_base_as` asks `scratch_marker_expired` again immediately before the PUT and runs the PUT under `SCRATCH_PUBLISH_BUDGET` (half of `REAP_MARGIN_MS`; abandoned loudly, counted `bless_expired`, mutants `mut_bless_publish_ungated` and `mut_bless_publish_unbounded`). Those bound how long a bless works; they do not decide what lands, because a dropped future does not cancel an in-flight request. What decides it is the bless's CLAIM on its base name (`promote_base`, proven in Verus): before it uploads anything the bless PUTs a claim at `manifests/bases/{name}` (`ContentStore::claim_base`, create-only, `base_trailer::claim_bytes(scratch token)`; not a manifest: `get_manifest`, `get_base_object` and the HEADs answer "no base" for it, the collector reads it as a root naming nothing), and publishes its base `If-Match` on that claim (`bless_put`: a scratch writes only as `IfMatchClaim` over its own claim, never create-only, `thm_a_scratch_publish_writes_only_over_its_own_claim`; a name whose claim is gone is `Refused`; after the collector's reap no slot lets that scratch write, `thm_a_reaped_scratch_cannot_write_the_name`). The collector deletes the claim, `If-Match` on the version it read, BEFORE it reclaims the scratch's marker (`markers_block` with `reap`, `ContentStore::drop_base_claim`, `promote_base::reap_verdict`; the delete is S3's `If-Match` DELETE, which `ContentStore::new` takes as an argument: the daemon, the collector and every CLI pass `S3Delete` and refuse a store without one at start, tests pass `test_cond_delete`; there is no default and no cfg split: only the claim of the scratch's own token, never a base), and `end_scratch` drops it before it releases the markers; a claim that cannot be deleted keeps the marker and the pack (counted `base_claims_failed`). A PUT that lands after the claim is deleted is refused by the store (axiom `E-s3-cond`, the conditional write is atomic), however late it lands: safety no longer rests on a clock or on a PUT's latency, only on that axiom. A crashed bless's claim is reaped by the same instant its markers are (`gc_liveness::claim_reapable`, `lemma_a_scratch_marker_is_reclaimed_exactly_when_its_claim_is_reapable`), by a sweep when it uploaded nothing (`reap_stale_base_claims_at`) or by `glidefs gc --abandon-bless`; until then the name is held (`BaseClaimed`, `RouterError::BaseConflict`), a base needs no claim (a rerun of a published bless is a no-op). What remains clock-dependent is liveness only: a collector whose clock runs ahead reaps a live bless's claim, and that bless fails visibly at its publish (`bless_expired`) and reruns. `models/tests/gc_reap_scratch.rs` runs the bless against the collector on a model clock with a PUT that lands at any later instant: the trace the #304 model found ends with the late PUT refused, the pack deleted and no base naming it; red under `mut_bless_put_plain` (a plain PUT, Verus and test)
           or by `glidefs gc --abandon-bless {base}` (which fails before deleting anything while a collector lease stands: its deletes take `gc_liveness::Quiet`, minted by `Quiet::after_leases` only when every `gc.lease` is past its expiry by the reap margin, and minted AGAIN from a fresh read of every lease before each group of deletes (a lease is a fence, not a lock, so a collector that takes one inside a group is seen at the next, not excluded: the window is one group; see `abandon_bless_markers` for what a collector inside it can lose); every collector delete likewise takes a `gc_liveness::Reclaim` minted from the kernel's verdict on that key). A holder's stamp is read where it is kept (`gc_liveness::stamp_source`: a volume's head,
           a base's manifest, none for a scratch). The report counts what still blocks (`Markers held by an unpublished
           base or scratch`, `Markers with an unknown holder name`). Any other name shape is Unknown and blocks. The definition is tri-state (gc_liveness::Def: Found | Absent | Unknown): only a 404 is Absent, any other HEAD
           error (503, timeout, reset) is Unknown, never reclaims, and is counted (`Markers blocked unknown` in the GC report)
  Record   PUT the pass record (create-only; an ambiguous PUT is read back): a record that did not begin the pass keeps every claimed pack
  Scan 2   the heads, then the snapshots, then the manifests (gc_scan::scan_after), after the claim and the marker listing; then read the own
           record back: gone or unreadable -> every claimed pack is kept
  Delete   gc_liveness::delete_decision per pack: Delete only if the own claim stands, no marker blocks, no root names the pack,
           every root was read and the record stood. The Delete decisions are then sent together: gc_liveness::batch_keys picks exactly the packs decided
           Delete (Verus: the output is the Delete decisions in order, no Release key, none dropped), one S3 DeleteObjects request per
           1000 keys (`ContentStore::delete_decided_packs`), with per-key results. the batches (at most 1000 keys, one request each) go one
           after another and gc_liveness::may_act is read before each is sent: past the lease window every Delete in it is Released
           and nothing is sent. A pack the store did not confirm gone (a 404
           is gone) stays in the store, is counted (`Pack deletes failed`), logged at error and never counted as deleted; the next
           pass reclaims it under a fresh claim. Then the collector drops its own claims in one more bulk request
           (`clear_own_claims`; gc_liveness::claim_removable: only the owner removes a claim). The claim key ends in the pass's
           token and `claim_pack` returned Ok only after it created that key with the token as its body (or read the same body from
           a retried PUT), so the owner is known without a GET. A claim the store did not confirm gone stays for good (the next pass
           has a new token) and is counted (`Claims undeleted`). A pack whose DELETE failed or is unconfirmed (a per-key error, a
           timeout, a 5xx) KEEPS its claim (`Claims kept`): the request may still land, and the claim stands until the DELETE has
           definitely finished, so no writer reuses the key meanwhile. The rule is the kernel `gc_liveness::claim_fate` (Verus:
           a cleared claim has no DELETE open): only a confirmed DELETE, or one never sent (decided Release, past the lease window,
           or the circuit breaker open: `Deletes not sent`, nothing in flight), clears it. Keys the store has not confirmed gone are
           held in `ContentStore::unconfirmed_deletes` (observability only: never retried blindly, a late retry could delete a re-uploaded pack).
           A claim an EARLIER pass left (kept above, or a crashed pass's) is removed by a later pass (`clear_stale_claims`, one bulk DELETE,
           `Stale claims removed`) only when `gc_liveness::stale_claim_reapable` allows: its pack is gone (this pass's DELETE was
           confirmed, or the start-of-pass listing no longer had the pack) AND its pass can no longer act (the token's time, `token >> 16`,
           plus the lease TTL and the clock margin has passed, so no decision of that pass is open). A claim on a pack that stands stays.
           Claims are found by the pass's own chunk listing (no extra requests). Verus: `thm_a_claim_on_a_standing_pack_is_never_reaped`,
           `thm_a_claim_of_a_pass_that_may_act_is_never_reaped`; liveness `lemma_a_stale_claim_of_a_gone_pack_is_reaped`.
           Per reclaimed pack: PUT claim + LIST markers + 2/1000 bulk DELETEs (it was PUT, LIST, GET, DELETE, DELETE, one pack at
           a time). The batch is only a grouping of decisions already made: a collector's decision and its DELETE are separate
           events in the model, so Theorem G is unchanged.
```

The lease is `{token} {expires_ms}` (a 15-minute TTL), taken only when a pack is to be claimed (`lease_needed`: its CREATE would resurrect a prefix a purge removed after the pass listed it). The token is `max(last + 1, now_ms << 16)` (`next_token`, Verus `thm_a_token_after_a_deletion_exceeds_every_earlier_token`, axiom `T-rate`: under 2^16 tokens a millisecond), so it rises while the lease stands and also exceeds every token issued before a lease that was deleted: tokens never repeat, so no pass's `clear_own_claim` removes another's claim. A pass starts each claim and each delete only if it ends (60 s budget) before its lease expires (`may_act`); otherwise it skips it (`claims_expired`, warn) and the pack waits for the next pass. A prefix that holds nothing but `gc.lease` and the copy epoch (a pass deleted the last pack, or a purge stranded it) loses both once the lease expired plus a 5-minute margin (`lone_lease_reapable`, `thm_a_lease_a_pass_may_act_on_is_never_reaped`: any `--grace-period`, `0` included): one LIST of at most two keys, only for a prefix with no chunk objects. Until then it is counted (`leases_waiting`). The delete is unconditional (`object_store` has no conditional delete), which is safe: one that races a pass that took the lease since removes a lease whose token the next one still exceeds (clock seed). A create writes its definition or first object before anything else, so a prefix a create has begun lists more than the lease and keeps it. A failed list, read or delete is counted (`leases_unreaped`), logged at error, and retried next pass. An older version's `{token}`-only lease has expired.

**A corrupt lease.** A `gc.lease` (also `gc.layers.lease`, `gc.oci.lease`, `bless-lease/bases/{name}`) that is empty or garbled is never read as expired: nothing is known of who holds it, so no pass takes it (`acquire_lease` fails with `CorruptLease`, writing nothing), the abandon refuses, and the lone-lease reaper leaves it (`corrupt_leases`). That prefix fails alone: the run logs it at error (`corrupt_lease=true`), counts it (`prefix_failures`, `corrupt_leases`, printed in the report), writes `glidefs_gc_prefix_failures` and `glidefs_gc_corrupt_leases` to `{--metrics-file stem}.failures.prom` (written when non-zero, and once more as zeros if an earlier run left the file, so the alert clears), and exits non-zero after every other prefix has collected and its state delta persisted (`gc_orchestrate`; `mut_gc_prefix_failure_aborts_run`). Operator action: confirm no `glidefs gc` and no bless runs, `aws s3 rm` the named `.../gc.lease` object (the next pass takes a fresh one; tokens stay unique because the next token is seeded from the clock), rerun. **Rollout (clean break, no shim):** an older version wrote `{token}` alone, which reads as expired, so a pass of that version still running would hold a lease this version treats as past. Stop `glidefs gc` (the cron) before upgrading and start it only on the new version; an old-version pass and a new one must not overlap.

Why it holds: a writer's marker is down before it lists the claims, a collector's claim is down before it lists the markers, so one sees the other (a writer that proceeded has its marker listed, a writer that did not uses a fresh id); a publish that finished and released its marker before the listing is in a manifest the second scan reads. No collector ever removes another's claim, so a collector that is paused (or crashed) between its claim and its delete still holds the key: no writer revives it meanwhile, and its late delete finds nothing named. Claims of different collectors are different keys: they never make a collector lose, release or wait, so concurrent collectors need no coordination and the collector lease serves only to make tokens unique (clock-seeded, so they stay unique even if the lease object is deleted; safety reads the tokens' uniqueness, never the lease object). A claim a crashed collector leaves retires its pack key (writers use a fresh id) and costs one small object; it blocks no collector, and its pack is reclaimed like any unnamed pack by the next collector pass (`lemma_a_pack_claimed_by_a_dead_collector_is_reclaimed`): the only residual is one claim tombstone per pack claimed by a collector that crashed mid-pass. It is never cleared by anyone else: the rule "the current lease holder clears a superseded token's claim after it has itself deleted the pack" is unsafe with a plain DELETE (a collector paused after its decision still holds an unchecked delete, and the cleared key is revived under it: the proof is red on it, `mut_clears_stale_claim`); it would need a conditional DELETE. The leak is bounded by one object per pack of each crashed pass (at most `--max-deletes`). A layer's path is its digest (`layer_store.rs:46`, shared by every image that uses the layer, `layer_store.rs:16`, and read from the descriptor's digests, e.g. `bin/boot_profile.rs:249`), so a layer key has no fresh id: a layer claim a crashed collector left stops that layer's bless until `glidefs gc --abandon-bless <image>` (operator-driven; it also removes the bless's layer markers and, asserting no collector is running, the layer claims). Axiom `E-fence`: a publisher superseded by a newer holder, or whose volume is purged, cannot publish a manifest. If S3's conditional `DeleteObject` (If-Match on the ETag) is available it could replace nothing here: safety does not depend on it (the `object_store` crate has no conditional delete, and not every provider has one). A manifest that vanishes between listing and read is deleted, not unreadable; a volume whose first manifest is still in flight has its packs' markers, and a marker is never reclaimed as "gone" while the volume's definition exists (bases and bless scratch caches have none: theirs are reclaimed by a later bless's higher token, by a scratch's own end, or by the operator). A bless takes a fence token from `bless-lease/bases/{name}` and stamps it into the base manifest's generation: once a later bless of the base publishes, a crashed bless's markers are reclaimable. A bless that crashed and is never retried (and whose base is never removed) keeps its markers until `glidefs gc --abandon-bless <base>` (operator-driven: it asserts no bless of that base is running; it removes that base's markers, the layer claims under `layer-claims/` and the bless's own base claim (`If-Match`), no pack; before every group of deletes it reads every collector lease (each prefix's `gc.lease` and `gc.oci.lease`, and `gc.layers.lease`: the layer collector holds no pack `gc.lease`, so a live layer collector's claim stood deletable until BUG 30; and the base's own `bless-lease/bases/{base}`, BUG 31b: a bless inside its lease holds the claim this drops; `Quiet::after_leases` takes a `LeaseSet` with one field per kind, so a kind left out does not compile) and refuses unless each is past its expiry by the reap margin; a collector that takes its lease inside a group's window can have a layer claim deleted from under it, and only the operator's assertion that no bless runs beyond its lease keeps the layer's key from being revived: a bless running past its un-renewed lease is not seen). The layer and blob passes fence every claim and delete on the lease they took (`lease_window_open`, `gc_liveness::may_act`, as the pack path does; BUG 31): a pass that has run past its lease's end leaves the rest to the next pass, counted in `claims_expired`.

**Dead marks** (`{ts}@{written}`, the write time of the pack object they were made of) only order the grace tuning; a kept pack's mark is void whichever root names it.

**Forks** (`ExportRouter::create_export`): the fork reads its source (a snapshot, a base or a volume manifest, with its ETag), PUTs the child manifest, then HEADs the source; `copy_verdict::copy_verdict` (`Phase::Recheck`, over the fresh source read `fork_source_read`) commits only if the source is found at the version read, else the child manifest is deleted and the fork fails. The same verdict decides a promote's recheck and, with `cut_recheck` (published and manifest unchanged, never the head version), a cut's; today's layout has no tomb or head object for a snapshot's source, so the read carries the facts it cannot express and the metastore wiring reads them fresh (design v5.1 s6.2). Every refusal has a liveness lemma: it is exactly its cause, and the read with the cause cured commits (`lemma_a_source_gone_*`, `lemma_a_source_tombed_*`, `lemma_a_head_of_another_inc_*`, `lemma_a_head_purging_*`, `lemma_a_inc_tombed_*`, `lemma_a_cut_refusal_is_exactly_its_cause`). With the scan order (snapshots first, manifests last) a child committed before the manifest scan is seen by it, and a source gone before the snapshot scan was gone before the recheck.

**A created child is live only after its recheck** (`create_kernel`, design v5.1 s6, K4): `create_kernel::step` is a create's whole transition (read the source, put the child, recheck, go live, or roll back), `creating_on_attach` is what a reader of a head does (`Serve` only a Live head; complete or roll back a `Creating` one by the same recheck; `Gone` for Purging) and `rollback_plan` deletes only a `Creating` head of the incarnation the attempt minted. A fork into a new name creates the child's head `Creating` (`HeadRegister::create`, create-only), rechecks its source (`copy_verdict`) and goes `Live` (`HeadHandle::live`); a refusal is `rollback_fork_child`. The retry of a create whose head landed finds it by its `def` (the export's definition bytes; `create_kernel::retry_of`, `mut_create_retry_adopts_other`): the same definition is its own head (a `Live` one is served, a `Creating` one is completed), another definition is another writer's volume and is refused (409). A tokened fork creates the head AT the caller's token, so the attach that follows stamps nothing: two head PUTs (`Creating`, then `Live`). The order of those store transitions is fixed (`Creating` PUT, source recheck, `Live` PUT), but the `Live` PUT does not wait for the attach's local io: `create_or_attach_volume` calls `ExportRouter::create_export_deferred`, which returns the fork's `PendingLive` (the head still `Creating`, its name in `going_live`), then runs the `Live` PUT in one `tokio::join!` with the definition save and the device registration, so the PUT hides behind the io (about 26 ms at r200: stage 02's `create_export` was 39 ms without the PUT and 77 ms with it in series). The answer is success only for a head acknowledged `Live`: `attach_kernel::attach_fate(needs_device, registered, saved, live)` keeps an export only when all of them hold (`thm_a_kept_export_is_saved_and_live`, `lemma_a_whole_attach_is_kept`; mutant `mut_attach_answers_before_live`), and the guard's drop asks `drop_fate` with the same `live`. A `Live` PUT that fails (or a client that goes away before it is acknowledged) unwinds the export through `unwind_unsaved` like any failed attach: the unwind is told the definition it saved beside the PUT is its own (`unwind_failed_create_with(.., saved_here)`: `unwind_purge` would keep a volume defined since the attach began, and a retry would then re-attach a head still `Creating`), so the purge deletes it with the rest; the device and the map entry go, and `purge_head` deletes the head whether it is `Creating` or `Live` (the PUT may have landed). It is counted (`glidefs_create_live_failures_total`) and answered 503. While the `Live` PUT is unacknowledged the name is in `going_live` (`LiveHold`, released when the attach ends or its spawned unwind has run): every request that names the export (the re-PUT, DELETE, GET, drain, snapshot, tag, promote) is answered 503 (`going_live_response`; the PUT reads the map first and the hold second, since the create inserts the hold before the export is visible and drops it after the `Live` ack), so no guest can reach, and nothing can purge, a volume whose head is still `Creating`. A fork also reads only an acknowledged source: the source read itself refuses a `Creating` head (`read_head_manifest` for a volume source, the owning volume's head for a snapshot source, one more GET on a snapshot fork: `RouterError::SourceNotLive`, 503), so no check-then-read window lies between a held-name check and the copy. The PUT handler runs the create in a spawned task, so a client going away does not cancel it; every route that carries a held volume name is gated (`volume_name_of`: the one segment position per route; a pool prefix or snapshot sequence equal to a held name is not it), and `ExportRouter::after_map_lookup` is a test-only seam between the PUT's map read and hold read. With no runtime on the dropping thread (reached only while a runtime is torn down, since the guard lives in the create's spawned task), the guard unwinds synchronously on a private runtime and then releases the name; if even that cannot be built the hold is leaked on purpose and counted. `AttachGuard::drop` is reached only by a task abort, shutdown or panic, and then unwinds as the live-failure path does (the definition counts as the unwind's own only if its save completed: `saved_seen`) and is counted in the same metric. The PUT line `PUT /api/exports timing` carries `head_create_ms`, `recheck_ms` and `live_ms`. A create whose put found a head at the name (`Put::Exists`) is not put again: `Adopt`, and the head found is decided by `creating_on_attach` (`lemma_a_an_existing_head_is_adopted_and_decided`; mutant `mut_exists_retries_put`). `step` `requires inv(req, ph)`: a phase is legal only with the witness its request needs, and every phase `step` returns satisfies it, so a caller that starts at `Ph::Start` and feeds back the phase it was given is always legal. `thm_a_child_is_live_only_after_its_recheck`, `thm_a_creating_head_is_never_served`, `thm_a_rollback_deletes_only_its_own_incarnation`; mutants `mut_child_live_before_recheck`, `mut_attach_serves_creating`, `mut_rollback_ignores_inc`. A fork writes nothing for the collector's copy epoch: its child is a new head, which the collector's re-LIST of the heads finds and reads (Theorem H, `gc_hop::relist_next`), so the create path pays no extra request. A head opened on an existing one calls `ContentStore::opened_on_head(true)` (the holder may have died between a cut and its epoch bump).

**A failed fork removes the head it created** (`ExportRouter::rollback_fork_child`, decisions `create_kernel::rollback_plan` and `object_owner::child_rollback`): a head is a GC root, so a child that stays pins every pack it names for ever, and no definition names it (the definition is saved after `create_export`). Every failure between the create and the end of the recheck re-reads the child's head and deletes it (`HeadRegister::delete_clean`, an `If-Match` DELETE) only if it is still `Creating` and of this attempt's incarnation; a head that is `Live`, or another writer's, is left. A rollback that cannot delete or cannot read is `ForkRollbackFailed`, counted, and owed to the next create of the name. The owed list is in memory only: a restart forgets it, so the head stays a root pinning its packs. The collector reclaims it (`cli/gc.rs` `reap_stale_creating_heads_at`, before the root scan of each pass): a head still `Creating` after `CREATING_REAP_MS` (a lease plus the clock margin; `gc_liveness::creating_head_reapable`, mutant `mut_creating_reaped_early`), counted from the run that first saw it at this `(inc, ver)`: the store keeps no write time and `glidefs gc` is one run per process, so the first sight is kept in the state file (`GcState::creating_seen`; `gc_liveness::creating_first_seen` and `creating_age`, liveness `lemma_a_recorded_head_is_reaped_by_a_later_run` under the axiom that the collector keeps running with the same state file, `mut_creating_seen_forgotten`; before 12-19 the memory was in-process, so no head was ever old enough) is deleted by `HeadRegister::reap_creating`, conditional on the incarnation and version judged; a create goes `Live` or is rolled back within seconds, so a stale one is a dead create. **Safety does not rest on the margin**: a fork slower than that (its head reaped while it runs) fails at its `Live` write (`HeadHandle::live`, a PUT conditional on the head's etag, on a head that is gone: `NotFound`/`Gone`) and rolls back: it never commits, no root names its packs, and the failure is visible (`models/tests/gc_reap_scratch.rs`, `v51::slow_fork_reaped`; P6 holds a head younger than the margin is never reaped). The margin is the environment axiom `create_within_margin`, which only keeps that visible failure from a create that was merely slow: a live create goes `Live` or is rolled back within `CREATING_REAP_MS` of the collector's first sight, and the reaping collector's clock reads no more than `REAP_MARGIN_MS` ahead of the one that first saw the head.

**The collector's root scan reads heads** (legacy `glidefs gc`, `cli/gc.rs::scan_heads`): it lists `h/` and keeps every pack a head's manifest names; a head that does not decode makes the pass incomplete, so it keeps every pack. A marker's holder token is read from the volume's head. This scan is the `chunks/` collector's (s9.5: base and layer packs, markers, claims and the lease stay); a volume's `p/` packs are collected by the `gc_pass` pass (next paragraph).

**The `p/` pass in production** (`cli/gc/pass.rs`, DESIGN-v5.1 s5 and s9.2): `reconcile_prefix` runs the total-wipe guard, then the `chunks/` collector, `pass::collect` for the pool, and the oci blobs. `collect` makes `PASSES_PER_RUN` (2) passes of one `gc_pass::Gc` with the margin on (s5.2: a pack goes only in a pass whose predecessor in this process was complete and found it dead too; `Gc::new` is always `Margin::On`, and `Margin::Off` exists only under the kernels feature `gc_one_pass`, which production does not enable: `mut_gc_new_without_margin`, `mut_gc_pass_margin_off`), under the configured `--collector-id` and a fresh 128-bit boot nonce, and stops at the first pass with no verdict. `run_pass` is `obs = Start; loop { next = step(obs); obs = perform(next) }`; `Io::perform` does exactly the request `next` names: `PutCreate` is a create-only PUT of the pass record (body = its own key), a LIST is one drained stream (an error is `ListErr`, never a short page; `h/` is the head register's listing, so it is the daemon's `[metastore]` on S3 or DynamoDB), `h/` GETs go through `HeadRegister::read` (`Dec::Head`: the head's inc, tok, published and every `p/` key of its manifest), `s/` and `manifests/` GETs decode a `VolumeManifest` (a sidecar names nothing; an object no decoder reads is `Undecodable`), a DELETE is one `delete_stream` per `Next::Delete` (S3 `DeleteObjects`, the kernel sends at most 1000 keys, so one request per 1000; a key is gone when the store returned it or answered 404, every other key of the request is failed). **Requests per pass** (the pool's own keys; the register's reads are on top): `LIST pages + GETs of changed roots + 1 own-record GET + 1 create-only PUT + sum over delete stages of ceil(keys / 1000)` (the own record's delete is a stage of 1 key); a LIST page is 1000 keys on S3. A *changed root* is an `s/` or `manifests/` object whose LIST ETag is not the one the run's last pass filed it under (`pass::Memo`, kept for the passes of one `collect`, the ETag taken from the GET that read the bytes, entries not listed by a pass dropped): a pass over a pool that did not change makes 0 root GETs (`a_second_pass_over_an_unchanged_pool_reads_no_root_it_read_before`, a counting store; `mut_gc_pass_memo_off`, `mut_gc_pass_memo_ignores_change`). Heads are not memoed: the register's `h/` listing is keys only (no version), so every head is read each pass. 2500 dead packs are 3 requests (`packs_are_deleted_in_bulk_requests_of_at_most_a_thousand`). `--dry-run` answers every data DELETE as done and sends none; `--max-deletes` caps the keys sent (the rest are counted as failed and left for the next run); `--quarantine KEY` is s5.4's operator input. A pass with no verdict makes the run exit non-zero. **Old-layout snapshots**: a pool that still holds a `snapshots/{name}/{seq}` object has a root class the pass cannot read (those objects name `p/` packs and have no `s/` key), so the `s/` LIST is answered `ListErr` (checked at that LIST, after every head was read) and the pool has no verdict until W4 moves snapshots to `s/` (counted `old-layout snapshots in the pool`); `mut_gc_pass_legacy_snapshots_unchecked`. Tests `cli/gc/pass_tests.rs` go through `reconcile_prefix`/`collect` over an in-memory store and the register; mutants `mut_gc_pass_margin_off`, `mut_gc_pass_dry_run_deletes`, `mut_gc_pass_budget_ignored`, `mut_gc_pass_base_unread`, `mut_gc_pass_legacy_snapshots_unchecked`, `mut_gc_pass_list_error_is_empty`. A DynamoDB pool (`MetaStore::backend() == dynamodb`) starts each pass with `Obs::StartDdb`, and the kernel's `Next::PairCheck` is answered by `MetaStore::pairing` (`DdbMetaStore::check_pair`: a fresh DescribeTable and both sentinel copies, `ddb_meta::pair_verdict`); a table restored under the same name has no verdict and deletes nothing (`mut_gc_pass_pair_is_paired`). **Spills** (DynamoDB, s2 and s9.6): `HeadRegister::with_objects` gives the register the pool's object store; `HeadRegister::read` GETs a spilled head's `m/` and checks it against the id the head names (`Spills::resolve`), while `read_raw` leaves it unread and the pass reads it as its own step. A 404 re-reads the head (`after_404`: `Reread` follows a head that moved, `Lost` becomes `head::Error::LineageLost`, which a wake answers as `RouterError::LineageLost`, `Retry` is `Store(Ambiguous)`, `Purged` is no head). **Metrics**: `--metrics-file PATH` writes a Prometheus textfile (`glidefs_gc_pending_unnamed_packs`, `glidefs_gc_pending_unnamed_pack_bytes`; no label, the spec's `{state}` names no values) atomically (a tmp file in the same directory, then a rename) when every pool's last pass had a verdict; with no verdict the file is removed, and a failed write fails the run.

**A cleanup the store would not take is owed, journaled and replayed** (`ExportRouter::owe` / `settle_owed`, `block/owed.rs`, decisions `object_owner::owed_attempts` and `owed_fate`): the unwind of a failed create (`unwind_failed_create`, the attach guard's no-runtime drop) and a purge that began and failed with a store error (`purge_export`) record `{name, pool, token, attempt nonce}` in memory and in one fsynced file per name under `{cache_dir}/owed/` (written only on failure, never on the create or delete path that succeeds; a restart resumes the entries, an unparsable one is counted and left for an operator). `server.rs` runs a pass every 30 s: a name that is live in this process is not attempted (`owed_attempts`: a re-attached volume is its owner's) and its entry leaves the books; any other entry replays the operation that failed (`decide_unsaved`: re-reads the definition and claims the manifest by its nonce; `purge_export`: admitted by its token, a newer holder's `Fenced` ends it) and leaves the books only when it finished (`owed_fate`: `Failed` stays). Every obligation is its own entry (`Cleanup::key`: name, kind, token, attempt nonce), so a purge of one generation and an unwind of a later attempt of the same name are both owed (`mut_owed_keyed_by_name`); a failed replay waits before the next (`owed_backoff`: doubles from 1 s to 5 min, jittered); a journal file whose nonce is not a number is unreadable, counted and left for an operator (`mut_owed_bad_nonce_is_zero`). Liveness holds under FA-owed-store (the store eventually accepts a retried delete). Metrics: gauge `glidefs_owed_cleanups`, gauge `glidefs_owed_oldest_age_seconds` (alert: above 3600), counter `glidefs_owed_attempts_total`, counter `glidefs_owed_journal_failures_total` (a journal write or removal failed: a restart would lose or replay the entry). Mutants `mut_owed_forgets_failed`, `mut_owed_sweeps_live` (Verus and glidefs tests `a_failed_unwind_is_owed_and_a_later_pass_finishes_it`, `a_failed_purge_is_owed_and_a_later_pass_finishes_it`, `the_owed_pass_leaves_a_live_name_alone`). Not covered: a process killed between a create's manifest PUT and its unwind (no entry was written; the purge instd sends for the name deletes it).

**Layers** (`reconcile_layers`): the same protocol at layer granularity: a layered bless writes `layer-pending/{hex}/{image}.{owner}.mk` (one fresh `Owner` per bless, so two blesses of one name hold two markers) before it stores or reuses a layer and lists `layer-claims/{hex}/*` (a claim fails the bless, to be rerun: a layer's path is its digest, so it has no fresh id); it removes its own markers (only a `Release` the verdict minted, naming its owner, removes one) after the image descriptor is written or the bless fails. Markers of the older `{image}.mk` form stand until the operator's `abandon_bless_markers` removes them (one-time cleanup after an upgrade). The collector claims a dead layer under its own token key, lists its markers, reads the descriptors again, and deletes through `delete_decision`.

**OCI blobs** (`reconcile_oci_blobs`, `oci::blob_pool`, `kernels/src/oci_blobs.rs`): the same protocol on an export's `oci/` tree. A blob under `oci/blobs/sha256/{hex}` is named by the config digest and every layer digest of any manifest under `oci/manifests/` (`oci_blobs::manifest_digests` builds the list, `blob_named` asks it); an unreadable or non-manifest object makes the scan incomplete and nothing is deleted. `oci-distribution`'s publish writes `oci/pending/{hex}/{tag}.{owner}.mk` (one fresh `Owner` per publish) before it uploads or reuses a blob, lists `oci/claims/{hex}/*` (a claim fails the publish, to be rerun) and removes the markers once both manifests are written or the publish fails. The collector marks an unnamed blob dead (`gc-state.json`, key `oci/{prefix path}/{hex}`), and after the grace claims it under its own token key, lists the markers, reads the manifests again and deletes through `blob_delete` (`gc_liveness::delete_decision`). `thm_a_named_blob_is_never_claimed_or_deleted` and `lemma_an_unnamed_blob_is_reclaimed_within_two_passes` are proven; the interleaving with a publisher is theorem G itself: its state machine takes a `Kind` (`Pack` or `Blob`, whose one root class is the OCI manifests, `scan_after`), production's blob steps call `upload_verdict` (`hold_blob_for_publish`), `scan_after(Kind::Blob, ..)` (`blob_pool::scan_manifests`) and `delete_decision` in the model's order, and `thm_g_no_named_blob_is_deleted` covers blobs (`test_gc_reclaims_unnamed_oci_blobs_and_keeps_named_ones` runs the path). A publisher that crashed keeps its markers until `glidefs gc --abandon-bless <tag>`. A by-digest manifest stays a root for ever, so a republished tag's old layers stay while it does.

**A promote is planned, rechecked and indexed create-only** (`promote_plan::step`, called by `ExportRouter::promote_snapshot_to_base`; design v5.1 s6.6): read the snapshot (`copy_verdict` `First`), PUT `bases/{name}` create-only, recheck the snapshot (`copy_verdict` `Recheck`, a HEAD of its object), and only then write the image-index entry; a base is indexed only after its recheck committed (`thm_a_base_is_indexed_only_after_its_recheck`). A base found at the name with another manifest is `BaseConflict`; the same manifest and indexed is `AlreadyThere`; the same manifest, unindexed and carrying this attempt's nonce resumes at the recheck; unindexed with another attempt's nonce, or none (a bless), is `Held` (409): never indexed and never deleted. The base is the snapshot's manifest plus a trailer `nonce(16, a u128 big-endian) | "GLBASE\0\1"` (`base_trailer`; the manifest decoder refuses trailing bytes, so `ContentStore::get_manifest` takes it off and `get_base_object` returns the nonce). The nonce is `pick_nonce(request_id.map(|_| derived), derived, fresh)` (`promote_plan`) with `derived = blake3("promote" || pool || n || request_id)[..16]` (`base_trailer::derived_nonce`): the API's optional `request_id` makes a retry after a crash find its own base; without one the nonce is fresh and a crash leaves a held base for an operator; `owner_of` reads whose nonce a base found carries. The source's inc is not in the trailer yet (the snapshot key has no inc until W4). The index write is `promote_plan::index_plan`, shared by `index_image` for tags and bases: create-only; an entry never changes kind and a base entry is never replaced (`thm_an_index_entry_never_changes_kind`), so a promote to a name a tag holds is a 409 and the tag's entry stands. A refused recheck or index write names a delete-if of the base this attempt wrote, and the router executes it: `ContentStore::delete_base_if` through the store's `If-Match` DELETE at the ETag of this attempt's PUT (or the one read back with our nonce). Only if that DELETE cannot run (no conditional DELETE, an ambiguous reply) does the base stay, unindexed (unreachable by any fork, still a GC root), logged and counted (`glidefs_unindexed_bases_total`), and a retry with the same request id resumes. The retry loops are bounded by the kernel: a refused or ambiguous PUT, an absent base, an ambiguous index write and an entry read as absent each spend one of `TRIES` rounds (`thm_a_every_retry_spends_a_try`, `lemma_a_every_retry_loop_ends_in_the_next_round_or_exhausted`) and the attempt then ends `Outcome::Exhausted`: an error, with a base this attempt wrote left unindexed and counted (a retry with the same request id resumes it). The delete executes only the kernel's `Guard::IfEtag`; any other guard is refused. `step` `requires inv(ph)`: a phase is legal only as `start()` or as a phase `step` returned. Mutants `mut_promote_indexes_before_recheck`, `mut_promote_rollback_ignores_etag`, `mut_existing_base_indexed_unchecked`, `mut_index_refusal_keeps_base`, `mut_tag_replaces_base_entry`, `mut_promote_nonce_random`, `mut_promote_retries_forever`; glidefs tests `a_promote_never_replaces_a_tags_index_entry` (red before this change: `index_image` overwrote the tag's entry), `a_refused_promote_deletes_its_own_base`, `a_promote_never_indexes_or_deletes_another_attempts_base`, `a_refused_promote_without_a_conditional_delete_counts_its_base`, `a_promoted_base_carries_its_attempts_nonce_and_is_deleted_only_at_its_version`.

**A bless never replaces another writer's base** (`promote_base::bless_verdict`, called by `ContentStore::publish_base`, which the HTTP bless and every CLI bless (`run_bless`, `run_bless_oci`, `run_bless_oci_erofs`) call): a bless of an image (a scratch) takes the name when it starts (`ContentStore::claim_base`: a claim into a free name, create-only; another bless's claim is `BaseClaimed`, a base needs no claim) and publishes minutes later. At publish it reads the name (`promote_base::bless_put`): its own claim is replaced `If-Match` (the scratch's PUT is never create-only, so a PUT that lands after the collector reaped the claim is refused: see the scratch paragraph above), a bless with no scratch (`run_bless`) PUTs create-only into a free name, the same content (the fence stamp, generation and lease, is not content) is a no-op, any other content (another node's bless, a promote) is `RouterError::BaseConflict` / a CLI error and the base is left as it was (`thm_a_bless_never_replaces_another_base`). To change a base, bless under a new name or delete the base first; no caller needs a replace (`bless.sh` names bases by content digest, so re-running it is the no-op).

**Bases are never deleted, by design** (`manifests/bases/{name}`, its sidecars `.boot-set`, `.boot-set.meta`, `.runspec`, and `index/images/{name}.json`): no endpoint, no CLI and no kernel deletes a base, and that is the decision, not a gap. A base is a published, content-named image (`bless.sh` names it by digest; the bless never replaces a taken name) and its manifest is what keeps the packs it advertises alive; deleting it is an operator retiring an image, which would need its own gate (the image-index entry first, then the manifest, then the sidecars, as `purge_index` orders a snapshot) and a rule for forks in flight (the fork's source recheck already covers a source that vanishes). Until that exists the cost of keeping is bounded and named: one small manifest, up to three small sidecars and one index entry per base name, plus the packs the manifest pins, all of which the image still serves. A sidecar is written only through `manifest_names::sidecar_key` (an admitted base name: no path, no sidecar-shaped or scratch name; `ContentStore::put_sidecar` takes the `SidecarKey`, `mut_sidecar_key_any_name`). The sidecars cannot be orphaned by a failed bless: every writer puts them after `publish_base` returned (`cli/bless.rs` `run_bless_oci`: `publish_base` then `put_boot_set`, `record_profile_sidecars`; the same in `run_bless_oci_erofs`, and `profile_runner` writes `.boot-set` for a base that exists), and a re-bless of the same name is a no-op, so a name has one set. `manifest_names::manifest_sidecar` keeps them from being read as roots. A base removed by hand leaves its sidecars and index entry (small, not roots).

**Costs**: +1 PUT and +1 LIST (claims) per uploaded pack, one bulk DELETE (S3 multi-delete, up to 1000 keys) per manifest publish, +1 HEAD per fork, one lease PUT per pass, a second scan of the roots when packs are claimed; memory O(listed packs); every snapshot is read each pass.

**Grace period**: dead packs are not deleted at first sight. GC records the dead mark in a local JSON state file (`gc-state.json`, fsynced with its directory) and a pack is eligible once the grace has passed since the mark; a lost state file only restarts the marks.

**Snapshot lifecycle**: GC never creates or deletes snapshots. Snapshot retention is the orchestrator's responsibility — `DELETE /api/exports/{name}/snapshots/{seq}`. Once a snapshot is deleted, its exclusive packs become orphaned and eligible for GC after the grace period.

**Safety controls**: `--dry-run` reports without deleting. `--max-deletes` caps deletions per run (default 100,000). Corrupt or unreadable manifests or snapshots make the pass incomplete: `gc_action` returns `Hold` for every pack — no packs deleted when uncertain. (`cli/gc.rs`)

## Background Subsystems

### Scrubber (Integrity Verification)

Rate-limited background task that re-hashes blocks in the CleanCache against their content address. On mismatch (bit rot, memory corruption), evicts the block — the next read re-fetches from S3, which is the authoritative source.

- Rate-limited: `scrubber_blocks_per_second` (default 0 = disabled)
- 60s sleep between full passes
- Prometheus counters: `blocks_checked`, `blocks_evicted`

(`scrubber.rs`)

### Sequential Readahead

Ring buffer (4 entries) tracks recent chunk accesses. When 3+ consecutive chunks are read (boot, large file copy), triggers prefetch of the next pack boundary. This hides S3 latency for sequential workloads. (`readahead.rs`)

### Boot Prefetch on Fork Open

When a fork is created from a base manifest, the router spawns one background task (stored in `ExportState`, aborted on teardown) that warms the export in two bounded tiers (never pulling the whole image):

1. **Index warm** — fetches this export's pack indices from its **own VolumeManifest** (the real chunk indices via `all_pack_ids`/`chunks.keys()`). One fetch per pack, so even a lazily-read tail block costs one S3 GET (data) instead of two (index + data). Same mechanism as startup `prefetch_chunk_metas`.
2. **Data warm (the boot set)** — if the base was profiled, warms its *precise boot working set* so the guest's first reads are cache hits: an EROFS base carries a contiguous `prefetch_len` region (one range GET); a non-EROFS base carries a `bases/{name}.boot-set` sidecar (precise, coalesced, parallel — zero over-fetch). Bounded, so the lazy tail still demand-faults; the readahead window backstops anything the warm hasn't reached. Forks inherit by base name — profile once per base. Only a fork of a base asks for the sidecar: a fork of a snapshot or a volume names its source volume, no base, and reads none (it had asked for `bases/{volume}.boot-set`, always a 404). See `glidefs/src/oci/ARCHITECTURE.md` → "Boot-set profiling". (`router.rs:create_export`, `write_cache/read.rs:prefetch_chunks`/`prefetch_data_range`/`prefetch_data_blocks`)

The legacy `.hot-set` (every non-zero block fed to a chunk-index API — a no-op past chunk 0, see `volume_manifest::block_index_is_not_chunk_index`) was removed; the boot set replaces it with a *bounded, profiled* working set that doesn't negate lazy loading.

## Data Integrity

Every layer has a verification mechanism. The goal: corruption is detected before it reaches the guest or S3.

### Verification Chain

| Layer | What's Protected | Hash/Check | When Verified | On Failure |
|-------|-----------------|------------|---------------|------------|
| S3 packs | Block data in transit/at rest | BLAKE3-128 | Read path: after S3 fetch + decompress (zstd/LZ4) | `HashMismatch` error |
| Clean cache (Foyer) | Cached blocks on SSD/memory | BLAKE3-128 | Background scrubber | Evict from cache → re-fetch from S3 |
| VolumeManifest | Chunk pack list root | CRC32 trailer | On deserialization | Reject manifest |
| GLPK pack footer | Block index + trailer | BLAKE3-128 in the footer | Every index read from S3 (`parse_pack_index`) | Read again, then refused |
| WAL entries | Per-entry metadata | CRC32 trailer | On replay (crash recovery) | Stop replay, discard torn tail |
| Block state metadata (.meta) | Per-block state + sequence | CRC32 trailer | On load (open/recovery) | Reject file (`InvalidMetadata`) |
| Dirty blocks (SSD) | Block data between write and flush | CRC32 in `SparseCrcMap` | Flush time: before BLAKE3 computation | Skip block (stays dirty), do NOT launder to S3 |

### Dirty Block CRC32

CRC32 is stored in `crc_map: SparseCrcMap` on `CacheInner` — a lock-free two-level page table with `AtomicU32` leaves (1,024 entries per 4KB page, lazily allocated). At checkpoint time (every ~5s), dirty blocks without a CRC get one computed. At flush time, the CRC is verified before BLAKE3 is computed. SYNCING state provides unambiguous discrimination:

- CRC mismatch + state == SYNCING → real SSD corruption → skip block
- CRC mismatch + state != SYNCING → concurrent write re-dirtied the block → stale CRC, not corruption

(`write_cache/flush.rs:compute_dirty_crc32s`, `write_cache/flush.rs:compute_flush_batch`)

### What Is NOT Verified

| Gap | Why Acceptable |
|-----|---------------|
| Dirty block reads (guest reads dirty data from SSD) | Read path returns raw pread data — no checksum. Checkpoint runs every ~5s; the window is small. |
| SSD data file between flush cycles | Once a block is flushed, it's evicted from SSD (NOT_PRESENT). Reads go through CleanCache or S3. Only dirty blocks (not yet flushed) are on SSD. |
| PackIndexCache SSD files | Derived data — rebuildable from S3 pack objects. Foyer corruption falls back to S3 on cache miss. |

## CLI Commands

| Command | Purpose |
|---------|---------|
| `glidefs init [path]` | Generate a default `glidefs.toml` config file |
| `glidefs run -c glidefs.toml` | Start the block server (NBD + optional ublk) with HTTP management API |
| `glidefs bless --image disk.raw --name ubuntu-22.04 --s3-prefix bases -c glidefs.toml` | Convert a raw disk image into a content-addressed base image in S3 |
| `glidefs gc -c glidefs.toml --collector-id ID [--dry-run] [--grace-period 24h] [--max-deletes 100000] [--state-file gc-state.json] [--pool-drained POOL] [--quarantine KEY] [--metrics-file PATH]` | Delete orphaned packs in S3 (`p/` by the `gc_pass` pass, `chunks/` by the claim collector), and snapshot index entries whose manifest is gone |
| `glidefs fsck -c glidefs.toml [--contents] [--json]` | Read-only check that every live name's data is there and intact, and a list of what nothing needs |

### `glidefs fsck`

`glidefs::fsck::check` reads the database and changes nothing. It starts from the on-store layout, not from the collector's liveness code (`gc_liveness`, `pack_liveness`, `cli/gc.rs`), so a mistake there cannot hide itself; it shares only the decoders and key builders of the formats (the module doc lists them). Roots: heads (and a spilled head's `m/`), snapshots neither tombed nor purged, snapshot-index entries, base and tag manifests, image-index entries (a base's inline manifest too), image descriptors and their layers, and OCI manifests. For each, every object it needs is there; every pack's index lies inside the pack; with `--contents`, every block and blob hashes to what names it, and every pack to its name.

| Finding | Meaning | Exit |
|---|---|---|
| `Missing` | a root needs an object that is not there (the root is read again first: what went with its root is not damage) | 1 |
| `Corrupt` | a needed object is not what names it | 1 |
| `Unreadable` | the store did not give an object, or it is a format this release does not read: the check is incomplete | 1 |
| `Unreachable` | no root needs it: garbage until the collector's grace passes, or a key the layout does not know (`family` = `unknown`). Two families are not garbage: `pending-pack` / `pending-spill`, which the volume's writer may still name (the slot rule), and `creating-head`, a head whose create has not finished (a head, so also a root) | 0 |

One leftover reads as `Missing`: an index entry of a live volume whose snapshot is gone, which a snapshot delete leaves when it dies between its tomb and its index delete and the collector then removes the tombed object and the tomb. The entry still resolves `snapshot:<id>`; the retried delete removes it.

### Bless Pipeline

`glidefs bless` reads a raw disk image sequentially, processes one 128 MiB volume chunk at a time (streaming — never accumulates the full image). For each chunk: deduplicates 128 KB blocks by hash, then `stream_chunk_pack()` uploads the chunk as a GLPK pack via `WriteMultipart` — the previous chunk's upload runs concurrently with the next chunk's disk reads (one upload in flight at a time). Builds a GLVM VolumeManifest from the uploaded pack IDs. Output: VolumeManifest at `exports/{s3_prefix}/manifests/bases/{name}`. (Index warming on fork comes from this manifest; a raw `--image` bless writes no boot-set sidecar — raw VM disks have no OCI entrypoint to profile. The boot-set data warm is produced for OCI bases by `--profile` / `glidefs profile`; see `glidefs/src/oci/ARCHITECTURE.md` → "Boot-set profiling".) `bless --oci` ingests OCI layers into **ext4** (writable bases); `bless --oci --erofs` instead emits a read-only **EROFS** rootfs for the overlay/immutable case. (`cli/bless.rs`)

Bless decisions (area O, `kernels/src/oci_layer.rs`, `kernels/src/manifest_names.rs`, Verus-proven, called by production): every OCI bless (the router's, the CLI's ext4 and EROFS) resolves the tag once and passes the `ResolvedImage` to `pull_image`, so the device size, uuid, config and the bytes written come from one manifest; it publishes its base only after `ExportRouter::drain_for_bless`, which ends by `export_lifecycle::bless_drained` (nothing claimed, dirty or syncing). The scratch cache's manifest `manifests/bless-{oci,erofs}-{name}` is deleted on every exit of the bless (it is no root once the base is published, and a failed bless must not pin its packs; a delete that fails is counted and fails a bless that succeeded, `failloud::settle`), and `key_grammar::vol_name_admitted` (called by the CLI bless's `check_base_name` and by `validate_export_name`, which share one rule, and which also refuses a name equal to a key family's first segment: `h`, `m`, `p`, `s`, `so`, `manifests`, `index`, `chunks`, `ix`, `gc.pass`, `gc.lease`, `store.pair`; `mut_family_name_forgets_ix`) admits no name that ends in a sidecar suffix (`.boot-set`, `.boot-set.meta`, `.runspec`, `.hot-set`: the collector and `list_all_manifests` skip those as non-manifests through one filter, `content_store::is_manifest_sidecar` = `manifest_names::manifest_sidecar`) or starts with a scratch prefix. The `--profile` run unpacks untrusted layers: `oci_layer::layer_entry` classifies each entry (a `..` component, an absolute directory part, an empty, `.`, `..` or reserved `.wh..wh.*` whiteout name is refused), `oci_layer::confined` checks the resolved parent is inside the scratch root, and the scratch root is removed only when `oci_layer::tree_removable` holds over `/proc/self/mountinfo` (a `/dev` `/proc` `/sys` bind a killed run left is detached first, never removed through).

## Management API

HTTP REST API for orchestrators (scale-to-zero, live migration). (`api.rs`)

| Endpoint | Method | Purpose |
|----------|--------|---------|
| `/api/exports/{name}` | `PUT` | Create, fork, re-attach, or resize a volume (idempotent). Every name route carries `pool` and `inc` (PUT also `intent`, `holder`, `class`) in the query; a stale `inc` is 409 `stale_record`, a missing one 400 (P6b; contract in the lane's CONTRACT.md). `/api/resolve` is gone. `glidefs orphan --list` / `--purge NAME --pool P --ver V` is the operator path for never-written heads. Body is fully logical — no `s3_prefix`/`manifest_name`/`snapshot_sequence`. To fork, set `from` to `"image:<name>"`, `"volume:<name>"`, or `"snapshot:<id>"`; GlideFS resolves it to a pool + manifest and places the new volume in the source's pool for CoW. Omit `from` for a blank volume. A fork of `snapshot:<id>` into the name of the volume the snapshot was cut from (restore in place) is refused with **409** (`RouterError::RestoreInPlace`, D29): fork it to a new name. `kind: "data_volume"` records the export's kind in its definition (`ExportConfig::kind`); it is sticky: a re-attach keeps the stored kind (`ExportKind::on_reattach`), a resize carries it, and `GET /api/resolve/{name}` answers it, so a caller deleting data volumes by name can refuse an export that is not one. Returns **410 Gone** (`lineage_lost: …`) when a re-attach finds a forked volume whose manifest is lost: do not retry, delete (`?purge=true`) and re-fork. The create runs in a task of its own that finishes even if the client's connection closes (a dropped handler between `create_export` and `register_device` used to leave an export with no block device). A PUT of a ublk export already attached on this node with no device (a process killed mid-create) registers one before it answers, so the retry heals it; a failed registration (here, after a resize, and on create) is a 507 `ublk_capacity` or a 500 naming the device, never a 200 with `device` null (an NBD export is also served over TCP, so a missing /dev/nbdN is tolerated). |
| `/api/heads?pool=&node=` | `GET` | The heads of `pool` that `node` (decimal u64) holds: `{heads: [{name, inc, ver, life, holder, class, written}]}` (the wire shape `the_heads_response_wire_shape_is_pinned` pins; instd parses exactly this). One LIST of the pool's head store plus one GET per head, no index; a store failure is 503 `retry_later`. instd's GC and reconcile read it. |
| `/api/images/{name}` | `GET` | Resolve a blessed image's location (`{name, pool, manifest}`) from the logical image index. |
| `/api/exports/{name}` | `GET` | Get export info (size, readonly, transport, device path). Builds that one export's row (`get_export_info`), never the list's: the cost does not grow with the exports on the node. `GET /api/exports` takes each device server's lock once for all exports (`get_device_paths`), not once per export, so a list waits behind a create at most once |
| `/api/exports/{name}` | `DELETE` | Remove export. `?purge=true` also deletes local cache, all S3 snapshots and their index entries, the export's own image-index entry when its head is `indexed` (`purge_gate::image_entry_goes`; a base registered under the name stays; a head that is not `indexed` has none, and a purge reads none) and, last, the head (the definition), and needs the caller's fence token (`?generation=&lease_revision=`, absent = 0): **409 Conflict** (`… (fenced)`) when the store's holder token is higher (`export_lifecycle::mutation_gate`, read from the volume's head in the store, not the node's copy), **503** when it cannot be read. A purge of a name with no definition (a create failed before it saved one) reads the pool a blank create uses, the name, and when a manifest stands there it is admitted against that manifest's token and claimed like any purge, and the manifest and its snapshots go (`read_holder`, `purge_absent_export`; decision `object_owner::orphan_purge`, mutant `mut_orphan_purge_skips_pool` red in Verus and glidefs); a fork's child lives in its source's pool and is removed by the failed fork itself. A purge first *claims* the volume: it stamps the Purging record, token `(u64::MAX, u64::MAX)`, with a conditional PUT (If-Match on the ETag it read, or create-if-absent when no manifest exists), then deletes. The attach fence refuses every later attach (all tokens are below it) and a promote refuses it, so no attach is granted after the claim; a claim that loses a race re-reads and is refused (newer token) or retries; an interrupted purge resumes against its own record. |
| `/api/exports` | `GET` | List all active exports. Each carries `stored_bytes` (non-zero blocks × block_size; see VolumeManifest), omitted when it cannot be computed exactly |
| `/api/exports/{name}/snapshot` | `POST` | Flush dirty blocks → S3, upload versioned manifest, and register the snapshot in the logical index. Optional body `{"tag":"name"}` also publishes a named alias. Optional `{"owner":"<tag>"}` (export-name charset) stores the cut under an owner: its marker is written before the manifest, and a retry with the same owner answers the sequence the first cut persisted (no second cut), so a caller that lost the answer, or crashed before recording it, can still list and delete what it cut. Returns `{snapshot_id, sequence, manifest_etag}` — fork from it via `from: "snapshot:<snapshot_id>"`. |
| `/api/exports/{name}/snapshots` | `GET` | List snapshot sequences in ascending order |
| `/api/exports/{name}/snapshot-owners/{owner}/close` | `POST` | Close an owner tag (idempotent): under `flush_lock`, so every cut of the tag ahead of it has landed and is listed, and a later cut under it that cut nothing is refused `409 owner_closed:`. After it returns the tag's listing only shrinks (`snapshot_owner::a_closed_tags_listing_is_final`), so a caller that dropped what the tag listed has fenced out a timed-out cut still in flight. The closed marker (`snapshot-owners/{export}/{owner}/closed`) is removed when older than the owned-cut request bound plus a store write's slack (900 s + 1560 s) or with its export. The slack is derived, not measured: a write is signed once (object_store 0.12.5 signs before its retry loop) within one request timeout of its gate, S3 applies a request only within 15 minutes plus clock skew of its signing and only with the whole body, and the client stops sending at its timeout (300 s; a store config with a longer `request_timeout_secs` is refused at startup). Pinned by `parse_object_store::slack_tests`. An owned cut writes its marker and manifest only while its request is younger than the bound, checked under `flush_lock` before each write (`snapshot_owner::cut_may_write`), so no cut that began before the close can still write once the marker is removable (`a_removed_closed_marker_has_no_late_cut_to_stop`). |
| `/api/exports/{name}/snapshot-owners/{owner}` | `GET` | List only the sequences cut under that owner tag (a marker counts even when its manifest was never written; `DELETE .../snapshots/{seq}` removes the manifest, then the sequence's markers). A separate route so a daemon without it answers 404, never every sequence |
| `/api/exports/{name}/snapshots/{seq}` | `GET` | A snapshot's `stored_bytes`, sized from the snapshot's own manifest (exact or omitted; same rules and process-wide cap as an export's). Resolves the location from the durable name index, so it works after the export is released. 404 when the snapshot does not exist. |
| `/api/exports/{name}/snapshots/{seq}` | `DELETE` | Delete a specific snapshot (idempotent) |
| `/api/exports/{name}/tag` | `POST` | Publish current manifest under a named alias without re-flushing. Body: `{"tag":"name"}`. |
| `/api/manifests/{s3_prefix}/{name}` | `HEAD` | Check manifest existence (200/404). No data transfer, no running export required. |
| (fence on a fork) | | A fork copies its source's manifest, but a fork into a **new** name starts unfenced: `create_export` clears `generation` and `lease_revision` when the source manifest name differs from the new name, so the caller's own token stamps it at attach and a child placed below its source's generation is granted. A fork into the **same** name (a parked volume reconstituted from its own manifest) keeps the stamp, and a lower token is still refused (409). |
| `/api/exports/{name}/drain` | `POST` | Flush all dirty blocks to S3 (no versioned snapshot). Returns **409 Conflict** (`superseded: …`) when a newer fence token owns the volume (an evacuated source, a partitioned predecessor): nothing is written and nothing is retried; release the export with a retaining `DELETE` (no `?purge`), which abandons its teardown drain instead of retrying it. |
| `/api/exports/{name}/rollback?pool=&inc=` | `POST` | Accept a cache loss (bug 22): the volume's head holds a writer mark whose cache is gone (an attach was refused `409 cache_lost:`). Clears the mark by CAS and counts it (`rollbacks`); the next attach opens from the last published head. Idempotent (`rolled_back: false` when no mark). `409 still_attached` for an export attached on this node. |
| `/api/exports/{name}/promote` | `POST` | Toggle readonly → read-write. Takes the same `?generation=&lease_revision=` token and the same 409 / 503 as a purge. |
| `/api/exports/{name}/promote-base` | `POST` | Publish a snapshot's manifest under `bases/{base_name}` (no data re-upload) and register it in the image index. Body: `{"base_name":"...","sequence":N,"request_id":"..."}` (`request_id` optional: a stable id lets a retry after a crash find its own base). Idempotent; the promoted base is forkable (`from: "image:<base_name>"`) and profileable like a blessed one. |
| `/api/profile/{s3_prefix}/{name}` | `POST` | Start a background boot-set profile of `bases/{name}` (202). Body (all optional): `{"cmd","seed_paths","fs_type","runs","timeout_secs","force","untrusted","max_blocks"}`. `seed_paths` are faulted under the tracer before the entrypoint. 503 when the server has no `[profile]` config. |
| `/api/profile/{s3_prefix}/{name}` | `GET` | Profile status: `{"state":"running"}` in-flight; `{"state":"complete"}` when `.boot-set.meta` exists; 404 when neither (never profiled, or last attempt failed). |
| `/api/exports/{name}/metrics` | `GET` | Per-export metrics snapshot (JSON) |
| `/metrics` | `GET` | Prometheus scrape endpoint (all exports) |
| `/health` | `GET` | Liveness probe (always 200) |
| `/health/ready` | `GET` | Readiness probe (200 if all exports healthy) |
| `/api/version` | `GET` | `{"layout": "v5.2", "release": <crate version>}`: the store layout this build implements; instd checks it at start (`require_layout`) and refuses to run against another |

### Export Persistence & Discovery

An export's definition is its head's (`head.def`): the create writes it with the head, a resize rewrites it, and no object of its own exists (`export.json` is gone, with `save_export`, `load_export`, `discover_exports` and `resolve_export`). A node does not look a name up in the store: it records the pool of every export it serves in `{cache_dir}/{name}.pool` (temporary file, fsync, rename, directory fsync, written before the export is served, removed with the volume's other local files). On startup, `discover_local_exports()` reads this node's device maps, takes each name's pool from its record and loads the definition from the head there, 32-wide parallel; a name with no head at the recorded pool (a purged volume) recovers nothing (warned); a name with NO pool record is an error, not a purge: it is withheld with `pool_record_missing:`, counted (`glidefs_pool_record_missing_total`) and logged at ERROR, and its pool is never guessed from the name (`mut_boot_guesses_pool`). A blank create with no `pool` names the pool after the volume (a create-time default, `config.rs`; the name is then recorded in `{name}.pool`). Then `create_export()` recovers each from local WAL 16-wide parallel. No S3 writes on the recovery path. The head's definition records the size the create asked for; the cache opens at the larger of that and the persisted manifest's size, so a fork (at least as large as its base whatever `size_gb` asked for) cannot fail the restore with "Cannot shrink device". Recovery loads each export's own `manifests/{name}` (forks persist theirs at creation, see Fork Path) and replays the WAL on top; a volume with a recorded `source` (a fork) whose manifest is missing is **refused** with `RouterError::LineageLost` rather than started empty — at boot it is logged and left out of the router, and a later `PUT /api/exports/{name}` returns **410 Gone** with body `lineage_lost: …`. Blank volumes (no `source`) may legitimately have no manifest before their first flush and still recover from the WAL. Boot decides per export (`export_lifecycle::boot_fate`, `Router::boot_recover`): an export serves only when `create_export` succeeded (its definition is its head, so there is nothing else to save). Otherwise it is *withheld*: out of the router (its local files kept while they hold acked writes), not served, recorded with its typed error (`GET /api/exports/{name}` answers **410** `lineage_lost: …` for a lost lineage, **503** `recovery_failed: …` for any other failure), and retried every 30 s while any is withheld (`retry_withheld`; a successful `PUT` also clears it). A mapped export whose definition cannot be read is withheld the same way; a static export whose definition cannot be saved is withheld, not served unsaved. One export's failure never takes another down. A device map that is corrupt or unreadable lists exports the node cannot name: it is logged, and the exports it lists are not recovered until it is readable (open: not yet withheld by name). Proof: `tests/integration/fork_recovery.rs`; Verus `export_lifecycle::thm_an_export_serves_only_after_it_was_recovered`, ranking `lemma_a_recovering_attempt_lowers_the_withheld_count` under FA-supervisor-retry. (`router.rs:save_export`, `router.rs:discover_exports`, `router.rs:discover_local_exports`, `cli/server.rs`)

A purge removes the export's local files (`remove_local_files`: only the files `local_files::own_file` names, each as an `OwnFile` token the remover takes: `LOCAL_FILE_EXTS` (cache, flushing, meta, WAL and its lockfile and two rewrite temporaries, rotation, token and its temporary, pool record and its temporary) and every `{name}.meta.tmp.{digits}` checkpoint temporary; not the opt-in write trace, which is an operator's diagnostic directory) before it deletes any store state and is reported only with every file gone (`export_lifecycle::local_files_done`): a file that stays fails the purge with the definition still in place, and the retry (the name is now absent, `purge_absent_export`) removes what is left. Open (GAPS B12, glidefs-create-purge-same-name-race): a create and a purge of the same name are not mutually excluded, so a purge can report done while a create goes live. The failed-create unwind and the handoff forget cannot return the error: they log ERROR and count `glidefs_local_file_remove_failures_total`. A cold open (`WriteCache::open`, `open_fresh_active`) first removes the temporaries a crash left (`{name}.meta.tmp.{id}`, `{name}.wal.tmp`, `{name}.wal.v2tmp`): `local_tmp::sweep_strays` takes an `OwnFile` from `local_files::stray_tmp`, which `boot_sweep::removes` (Verus, `thm_a_sweep_removes_only_a_stray_under_an_exclusive_lease`) grants only to a stray temporary under an exclusive WAL lease (`WalLease::held`: a cold open took both lockfiles); a passive successor sweeps nothing, since the predecessor may be mid-write. A checkpoint that fails after creating its `meta.tmp.{id}` removes it (`save_block_states`); a temporary that cannot be removed is counted and the sweep removes it at the next open. The retired `foyer_pack_index_v2` directory and the readiness probe file are licensed by a stat (`local_files::retired_dir`, `probe_file`): only a retired directory that is there is removed, and a probe never overwrites a file it did not create.

### Logical Naming & Resolution (GlideFS owns the logical→physical mapping)

Callers address everything by **stable logical name** and never supply a physical
`s3_prefix` or `manifest_name`. GlideFS owns three durable, name-keyed, prefix-independent
indexes — read on every resolve so **any node** can locate data from a name alone (the
basis for dead-node recovery: kill the node holding a mapping, the bytes stay addressable).

| Index | Key | S3 location | Resolves a… | Written by |
|-------|-----|-------------|-------------|------------|
| **Volume** | volume name + the caller's pool | the head `{db_path}/exports/{pool}/h/{h}/{name}` | `volume:<name>` + `from_pool`/`from_inc` → `(pool, head)`; the fork cuts it (`cut_for_fork`, CT 3.5) | the create, a resize (`head.def`) |
| **Image** | image name | `{db_path}/index/images/{name}.json` | `image:<name>` → `(pool, bases/{name})`; the entry stores its `kind` (`base` or `tag`, CT 3.12) and a read or write of an entry whose kind is not its manifest's (`bases/` prefix) is refused (`ImageEntry::check`); an entry with no `kind` is not read; a Base entry carries its base's manifest inline (`base_manifest`, base64, no trailer: a create is one GET of the entry, T1.9) and one without it is refused (a release before this one wrote none: the wipe re-blesses) | bless (HTTP + `glidefs bless` CLI) and `promote-base` (`index_image` / `registry::index_image_entry`) |
| **Snapshot** | `{volume}@{seq}` | `{db_path}/index/snapshots/{id}.json` | `snapshot:<id>` → `(pool, volume, sequence)` | `snapshot_export` (`save_snapshot_entry`) |

A create/fork request carries a logical `from` ref (`FromRef`, `block/registry.rs`); the
router's `resolve_source()` turns it into the physical coordinates the existing fork
machinery needs, and **places the new volume in the source's pool so CoW pack sharing
works**. The physical S3 layout is unchanged — only the *addressing* moved from the caller
into GlideFS. Lineage (`ExportConfig::source`, and a snapshot entry's `parent`) records the
`from` ref so GlideFS, not the caller, owns the parent/child graph.

**Snapshot index lifetime.** The entry is read once, by `resolve_source()`, when a fork is
created; a running child never consults it. An entry exists only while its snapshot manifest
does: a cut writes the manifest, then the entry; a delete (`delete_export_snapshot`) and a purge
delete the entry, then the manifest (`purge_index`, proven: no crash point strands an entry
without a manifest). `remove_export(purge=true)` therefore finds a volume's entries through the
`snapshots/{name}/` listing `delete_all_snapshots` already makes, one entry per listed sequence
(`purge_index::index_to_delete`), and never LISTs the shared `index/snapshots/` prefix (that LIST
was throttled by S3 at ~150 creates/s on one node). Only a purge of a name whose definition is
already gone (the pool is unknown) still lists `index/snapshots/{name}@` (export names cannot
contain `@`). Purge order is manifest, snapshot manifests with their index entries, the image
entry, and last the export definition, which is the retry handle: a purge that fails part-way
leaves it, so the next purge reruns every step. `glidefs gc` sweeps `index/snapshots/` off every hot path (`reconcile_snapshot_index`): an entry whose manifest the store answers is absent, and which is older than the grace period, is deleted through `purge_gate` under the shared delete budget (`purge_index::sweep_orphan`, proven: never an entry whose manifest exists or could not be read), and only while the entry is still the version the sweep read: the DELETE is S3's own conditional `DeleteObject` with `If-Match` (`parse_object_store::S3Delete`, signed with the store's credentials because `object_store` 0.12 has no such call; instd's `state_backup::S3Delete` is the same and can reuse this one). A 412 is a newer writer (a purge and recreate restarts a name's sequences, so a new cut can write the same key after the read): the entry is left; a 404 is gone. A store with no conditional DELETE (anything but S3) fails closed: the entry is left for the next pass. Tests `the_conditional_delete_leaves_a_replaced_object` (a fake S3 answering 412 on a stale ETag; red under `mut_sweep_ignores_version`, which sends no `If-Match`) and, live and outside the gate, `if_match_delete_against_real_s3` (`BEYOND_S3_TEST_BUCKET`, run with `-- --ignored`). That reclaims the entries an older delete order stranded (manifest deleted, crash before the entry), which no purge lists. A new
volume's definition costs no request of its own: it rides in the head the create writes.

Re-attach: a `PUT` for a volume not held locally consults the volume index first; if it
exists, GlideFS adopts the persisted pool + geometry and attaches the real data instead of
creating a fresh empty volume at the wrong pool. (`router.rs:resolve_export`,
`router.rs:resolve_source`, `api.rs:create_or_attach_volume`.)

The create path's serial store round trips are its latency. A create reads the source (`resolve_source`; a GET only for a `from` that is not blank, and a `volume:` source reads its head once to check `from_inc`) and writes the child head create-only. There is no read of the name: a head found at the name is decided by `create_kernel::retry_of` (T4.2): its own (same definition and the same holder, Creating or Live: `mut_create_adopts_other_holder`) is adopted and answers the head's `{pool, inc}` (200); the same definition under a purge is `503 retry_later:` with `Retry-After: 1`; another definition, or the same definition from another holder, is `409 name_exists:`. A re-attach is `intent=attach` with `{pool, inc}`: one head read answers the record check and the definition. The create and the attach fence decide on that same read (`Intake::head` into `attach_on`'s `first`), so an attach of an existing head is one GET; the seize's CAS names that read's version, so a head that moved since is a refused CAS and the attach reads again and decides again (`an_attach_decided_on_a_stale_read_is_never_applied_over_a_newer_head`, red under `mut_seize_unconditioned`, in Verus, in a kernels test and in the Stateright model `an_attach_on_a_stale_read_never_lowers_the_token`: the `Attacher` actor decides on its own read with `attach_seize` and `head_kernel::step_fresh`, and P15 is that a head's token never lowers). A fork's serial chain is GET (source), PUT child head `Creating`, HEAD recheck of the source, PUT head `Live`: the source manifest comes from the node's cache with no HEAD before the PUT, because the recheck is the check (see the proof row above). Request counts of one fork (test `s3_requests_of_a_fork_and_of_its_purge`): GET 2, HEAD 1, PUT 2, LIST 0, where the `export.json` design took GET 3, HEAD 1, PUT 3. A purge no longer deletes a definition object (one DELETE fewer). (`api.rs:create_or_attach_volume`.)

**Remaining physical surface (build-time admin only).** A few endpoints still take a
`{s3_prefix}` path segment — `HEAD /api/manifests/{s3_prefix}/{name}` and
`POST|GET /api/profile/{s3_prefix}/{name}`. These are image-authoring/admin operations, not
the volume create/fork data path; the orchestrator's runtime volume lifecycle uses logical
names exclusively.

## Observability

Per-export Prometheus metrics exposed at `/metrics`. Latency histograms are sampled 1:64 to reduce mutex contention at high IOPS. (`metrics.rs`)

| Metric | Type | What It Tells You |
|--------|------|-------------------|
| `glidefs_guest_write_ops_total` | Counter | Guest write IOPS |
| `glidefs_guest_bytes_written_total` | Counter | Guest write throughput |
| `glidefs_guest_read_ops_total` | Counter | Guest read IOPS |
| `glidefs_guest_bytes_read_total` | Counter | Guest read throughput |
| `glidefs_s3_batches_written_total` | Counter | Pack upload rate |
| `glidefs_s3_bytes_read_total` | Counter | Bytes fetched from S3 (compressed, on cache miss) |
| `glidefs_s3_read_ops_total` | Counter | S3 GET operations (individual block fetches) |
| `glidefs_cache_hits_total` | Counter | Reads served from CleanCache (Foyer memory/SSD) |
| `glidefs_cache_misses_total` | Counter | Reads that required S3 fetch |
| `glidefs_cache_hit_rate` | Gauge | `cache_hits / (hits + misses)` — read cache effectiveness |
| `glidefs_write_amplification` | Gauge | S3 bytes / guest bytes (should be ~1.0) |
| `glidefs_coalesce_ratio` | Gauge | Guest writes per S3 batch (higher = better batching) |
| `glidefs_dirty_blocks` | Gauge | Blocks waiting for S3 sync |
| `glidefs_stored_bytes` | Gauge | Non-zero blocks × block_size per export (the billed storage figure) |
| `glidefs_syncing_blocks` | Gauge | Blocks currently uploading |
| `glidefs_read_latency_seconds` | Histogram | End-to-end block read latency |
| `glidefs_write_latency_seconds` | Histogram | End-to-end block write latency |
| `glidefs_s3_fetch_latency_seconds` | Histogram | S3 GET latency (cache misses) |
| `glidefs_s3_put_latency_seconds` | Histogram | S3 PUT latency (pack uploads) |
| `glidefs_s3_put_errors_total` | Counter | S3 upload failures |
| `glidefs_s3_get_errors_total` | Counter | S3 fetch failures |
| `glidefs_flush_errors_total` | Counter | Failed flush cycles |
| `glidefs_pressure_flush_timeouts_total` | Counter | Pressure flushes abandoned after their 30 s budget while the SSD was under pressure; the capacity monitor runs the next one on its next poll (`mut_pressure_timeout_uncounted`) |
| `glidefs_unlink_dir_sync_failures_total` | Counter | Directory fsyncs that failed after the flushing file was unlinked; every FLUSH retries it and fails until it succeeds |
| `glidefs_profile_cgroup_failures_total` | Counter | Profiling cgroup limit writes, kills and removals that failed: a run without its limits, or with processes the kill did not reach (`mut_cgroup_failure_uncounted`) |
| `glidefs_handoff_ctl_socket_failures_total` | Counter | Handoff control socket listeners that exited with an error: no handoff can be requested of this daemon while it is down (`mut_handoff_ctl_failure_uncounted`) |
| `glidefs_checkpoint_errors_total` | Counter | Local checkpoints that failed in the flush scheduler: the WAL is kept and the next cycle retries (`mut_checkpoint_failure_uncounted`) |
| `glidefs_flush_blocks_cas_failed_total` | Counter | Blocks left dirty per flush due to concurrent writes (flush starvation indicator) |
| `glidefs_failloud_total{kind}` | Counter | An effect failed and left something behind (`failloud.rs`): `scratch_manifest`, `pending_marker`, `oci_marker`, `sidecar`, `pack_index_cache`, `probe_object`, `host_mount`, `bless_expired` (a bless ran past the scratch-marker TTL and its publish was refused), `head_commit_lost` (a volume head commit did not land while the head stood unmoved: a store outage; the flush retries with backoff), `cache_lost` (an attach was refused: the head's writer mark is not this cache directory's; nothing was opened, see "What it does not make durable"). Alert on any increase: `deploy/prometheus/glidefs-failloud.rules.yml` |

Histogram buckets: `<100µs`, `<1ms`, `<10ms`, `<100ms`, `<1s`, `>=1s`.

### Fail loud: no swallowed effect

An operation either happened or failed visibly and was cleaned up; a cleanup that fails is never dropped. `failloud::settle` is the one rule for "an operation, then its cleanup": the operation's error stands, and a cleanup that failed after a success fails the operation (the retry is idempotent). Every failed cleanup and every disk-cache read error is counted by kind (`failloud::record`) and logged with the key it left. Sites: the bless scratch manifest (router and CLI), the base's `.runspec` / `.boot-set.meta` sidecars (a bless whose sidecar does not land fails; running it again writes them), pending-publish and OCI/layer markers, the compatibility probe's objects. A manifest the store cannot decode is refused before its publish (`Undecodable`), and a rotation marker that cannot be read refuses the cache open instead of reading as "no marker". The remaining `let _ =` / `.ok()` sites are allowlisted with the reason in `docs/failloud-allowlist.md`.

## Configuration

| Setting | Default | What It Controls at Runtime |
|---------|---------|----------------------------|
| `blocks_per_pack` | 500 | Dirty block count that triggers a flush cycle. 0 = manual mode (only drain/snapshot flush). Higher values reduce S3 PUTs but increase dirty data at risk. |
| `block_size` | 128 KB | Fixed block size (4 KB–1 MB, power of 2). Matches ZFS recordsize. Smaller blocks reduce write amplification for random I/O. |
| `max_s3_uploads` | 128 | Global semaphore cap on concurrent S3 PUT operations across all exports. 0 = unlimited. |
| `max_s3_downloads` | 512 | Global semaphore cap on concurrent S3 GET operations across all exports. 0 = unlimited. |
| `scrubber_blocks_per_second` | 0 (disabled) | Rate limit for background CleanCache hash verification. Set to 1000+ for continuous integrity checking. |
| `nbd_dead_conn_timeout` | 30 s | Seconds the kernel NBD driver queues I/O when the socket disconnects. Enables hot reload without client timeouts. 0 disables. |
| `shutdown_timeout_secs` | 30 s | Graceful shutdown window: all exports are drained to S3 within this period. Exports exceeding it log a warning and exit with dirty blocks. |
| `connect_timeout_secs` | 10 s | S3 TCP connection timeout. |
| `request_timeout_secs` | 300 s | S3 request timeout. Set high to accommodate large pack uploads (~60 MB). Head writes and every DynamoDB request are bounded at 10 s instead. |
| `clean_cache_size_gb` | 10 GB | Foyer HybridCache SSD tier size for decompressed blocks fetched from S3. |
| `api_address` | `127.0.0.1:8080` | HTTP management API bind address. No authentication — restrict via bind address or firewall. |

**Capacity monitor thresholds** (not user-configurable):

| Threshold | Value | What Happens |
|-----------|-------|-------------|
| SSD warn | 80% | Warning logged + metric emitted |
| SSD escalate | 90% | Pressure-flush: dirtiest exports flushed to S3 every 5s until utilization drops below 80% |
| SSD reject | 95% | Writes to **new** blocks rejected with ENOSPC. Overwrites to existing blocks still allowed. |

**Compaction thresholds** (not user-configurable):

| Trigger | Value | Effect |
|---------|-------|--------|
| Pack count | >16 packs per chunk | Merge all delta packs into one base pack |
| Dead-block ratio | >50% superseded entries | Same merge, even if pack count is low |

(`config.rs`, `capacity_monitor.rs`, `write_cache/compact.rs`)

## Trust Boundaries

**What the system verifies (rejects if invalid):**

- Block data integrity: BLAKE3-128 verified on every S3 fetch + decompress (zstd/LZ4)
- Manifest integrity: CRC32 trailer verified on every deserialization
- WAL integrity: CRC32 per entry, replay stops at first corrupt entry
- Dirty block integrity: CRC32 verified at flush time before uploading to S3
- Export name format: 1–128 chars, alphanumeric/hyphen/underscore/dot only
- Device bounds: writes beyond device_size rejected
- SSD capacity: writes to new blocks rejected above 95% utilization

**What passes through unchecked:**

- Management API authentication: **none**. Any caller that can reach the API socket can create/delete exports, trigger snapshots, drain data, and resize devices. The default bind address (`127.0.0.1:8080`) limits exposure to localhost.
- Management API authorization: no per-export access control. A single API token controls all exports.
- S3 credentials: trusted from config. No credential rotation or expiry handling.
- Block data on the write path: guest writes are stored verbatim — no validation of content.
- Inter-export isolation: exports share global S3 semaphores and SSD capacity. One export's heavy writes can pressure-flush another's dirty blocks.

**Why these boundaries are where they are:**

- The management API is designed for trusted orchestrators (e.g., a VM control plane) on the same host or private network. Authentication is the orchestrator's responsibility — GlideFS is a storage backend, not a user-facing service.
- Block data validation on writes would add latency to the hot path (~5µs) for no safety benefit — the guest is the authority on its own data. Integrity verification happens at flush time (BLAKE3) and read time (BLAKE3 + CRC32).

(`api.rs`, `handler.rs`, `content_store.rs`)

## Failure Modes

| Failure | What Actually Happens | Recovery |
|---------|----------------------|---------|
| S3 PUT fails during flush | Blocks stay SYNCING in flushing file. Exponential backoff (1s → 30s max). Manifest sync skipped. Checkpoint still runs (prevents WAL growth). | Retry on next checkpoint fire (5s interval, demand-driven) or next flush trigger. Blocks are not lost — WAL + SSD preserve them. |
| S3 GET fails during read | Guest receives EIO. Block stays NOT_PRESENT. No retry in read path. | Next read attempt retries S3. Circuit breaker opens after 5 consecutive failures → fast-fail for 30s. |
| A crash between a snapshot manifest's delete and its index entry's (the order before `purge_index`) | The entry `index/snapshots/{volume}@{sequence}.json` outlives its manifest; no purge lists it (a purge finds entries through the manifest listing). `glidefs gc` lists the index prefix, reads each entry (GET) and HEADs its manifest (reads bounded to 8 in flight), and deletes the entry only when the HEAD says absent and the entry is older than `--grace-period`; an entry it cannot read or HEAD, or that does not name its own key, stays and is logged. Counted in the GC report (`Index entries checked`, `Orphan index entries`, `Orphan entries deleted`); `--dry-run` deletes nothing | Run `glidefs gc`; a pass cut short by the delete budget resumes on the next |
| Manifest PUT fails after pack upload | Packs are orphaned in S3 (uploaded but not referenced). `manifest_pending` flag set. | Retry on next checkpoint fire (5s interval, active while manifest pending). On drain/snapshot: 3 retries with exponential backoff. GC grace period (24h) prevents premature deletion of orphaned packs. |
| SSD full (>95%) | New-block writes rejected with ENOSPC. Overwrites succeed. At 90%: pressure-flush dirtiest exports every 5s. | Automatic: pressure-flush frees SSD space. Normal mode resumes when utilization drops below 80%. |
| WAL append fails | Write returns error to guest. Block state changes are not committed. | Guest retries the write. If SSD is the issue, capacity monitor will pressure-flush. |
| Crash mid-flush (flushing file exists) | On restart: `load_metadata()` converts SYNCING→DIRTY. Dirty block data copied from flushing file to active file. Flushing file deleted. | Automatic. All blocks re-flushed on next cycle. Packs uploaded before crash may be orphaned — GC cleans them after grace period. |
| Circuit breaker opens (5 consecutive S3 failures) | All S3 operations fail immediately (no network call). Writes continue to local SSD. Reads for non-local blocks fail with EIO. | Half-open after 30s: 3 probe requests allowed. If any succeed, circuit closes. If all fail, re-open for another 30s. |
| Export discovery fails on startup (S3 unreachable) | Warning logged. Server starts with config-defined exports only. Dynamically-created exports from prior sessions are not restored. | Config-defined exports work locally. Discovery retried on next restart. |
| NBD module not loaded | Netlink family resolution fails with descriptive error. | `modprobe nbd` then retry. |
| Process killed without shutdown | NBD: `nbd_devices.json` persists; kernel devices remain alive for `dead_conn_timeout` (30s). ublk: kernel transitions devices to QUIESCED. | Next process hot-reloads NBD devices via `NBD_CMD_RECONFIGURE`. ublk devices recovered via `recover_quiesced_devices()`; a `DEAD` device (a reservation dropped at shutdown) or an unplaceable one is deleted by the same scan. |

(`flush_scheduler.rs`, `write_cache/read.rs`, `capacity_monitor.rs`, `handler.rs`, `circuit_breaker.rs`)

## Package Structure

### Transport Layer

| File | Purpose |
|------|---------|
| `block/server.rs` | NBD session handler: concurrent request dispatch (sequential socket read → per-request tasks → mpsc writer), `MAX_INFLIGHT_REQUESTS = 256` backpressure |
| `block/protocol.rs` | NBD wire constants and deku structs: magic values, command types, option negotiation, request/reply encoding |
| `block/nbd/` | `NbdDeviceManager`: kernel device lifecycle, socketpair wiring, hot reload via `nbd_devices.json`. See [nbd/ARCHITECTURE.md](block/nbd/ARCHITECTURE.md). |
| `block/ublk/` | `UblkServer` + `QueueExecutor`: io_uring-based block device, custom async executor, zero-copy path. See [ublk/ARCHITECTURE.md](block/ublk/ARCHITECTURE.md). |

### Block Storage Core

| File | Purpose |
|------|---------|
| `block/router.rs` | `ExportRouter`: export lifecycle (create/fork/snapshot/drain/remove), SSD capacity enforcement, S3 semaphores |
| `block/handler.rs` | `BlockHandler`: transport-agnostic read/write/flush/write_zeroes |
| `block/write_cache/mod.rs` | `WriteCache<S>` typestate; `FlushStats`, `SnapshotResult` |
| `block/write_cache/write.rs` | Write path: promote, then `pwrite`, then `transition_to_dirty` + WAL append, in the order the `order.rs` tokens enforce |
| `block/write_cache/order.rs` | `Promoted` → `Landed` → `Committed`: the write phase order as zero-sized tokens |
| `block/write_cache/read.rs` | Read path: `resolve_block` (SSD → PackIndexCache → parallel prefetch → S3); `prefetch_chunk` |
| `block/write_cache/flush.rs` | Flush orchestration: CAS claim, rayon compute, per-chunk GLPK streaming upload, manifest append, inline compaction trigger |
| `block/write_cache/compact.rs` | Inline compaction: merge N delta packs → 1 base pack via `stream_chunk_pack`; `compact_chunk`, `compact_if_needed` |
| `block/write_cache/init.rs` | Cache initialization: `open()` (Initializing→Recovering), `open_fresh_active()` (forks) |
| `block/write_cache/inner.rs` | `CacheInner`: shared state (data file, state map, WAL, sequence, CRC map) |
| `block/write_cache/recovery.rs` | Crash recovery: Syncing→Dirty on startup |
| `block/state.rs` | Typestate marker structs: `Initializing`, `Recovering`, `Active`, `Draining` (compile-time I/O gating) |
| `block/flush_scheduler.rs` | Per-export flush scheduling: event-driven (dirty count threshold), demand-driven checkpoint (5s interval, only active when dirty/manifest pending — idle exports consume zero timer resources) |
| `block/wal.rs` | Append-only WAL with CRC32 per entry; O_APPEND for lock-free concurrent appends; RwLock for truncation |

### Storage Formats

| File | Purpose |
|------|---------|
| `block/pack.rs` | GLPK format: `stream_pack_to_writer`, `assemble_pack` (tests/bench), `parse_pack_index` (suffix), `PackId = u64`, `PackIndexEntry` |
| `block/volume_manifest.rs` | Binary GLVM: `VolumeManifest`, `ChunkEntry` (packs + `live_blocks`), `append_pack`, `stored_bytes`, `replace_packs`, `all_pack_ids`, CRC32 |
| `block/live_count.rs` | Background backfill of unknown per-chunk live-block counts after export open |
| `block/pack_index_cache.rs` | `PackIndexCache`: Foyer HybridCache keyed by `PackId`; `lookup_block`, `insert_entries`, `known_hashes` |
| `block/content_store.rs` | S3 typed I/O: `stream_chunk_pack` (WriteMultipart), `get_chunk_block`, `get_pack_index` (suffix-read), manifests, snapshots |
| `block/manifest.rs` | S3 key helpers (`manifest_s3_key`, `snapshot_s3_key`) |
| `block/block_map.rs` | `SparseStateMap`, `SparseCrcMap`, `Blake3Hash`, `blake3_128`; block codec: `compress_block`/`decompress_block` (zstd + legacy-LZ4 auto-detect), `zstd_compress`, `lz4_compress`/`lz4_decompress` |
| `block/cache.rs` | `BlockCache` trait (CleanCache) + Foyer implementation |

### Background & Observability

| File | Purpose |
|------|---------|
| `block/scrubber.rs` | Background hash verification for CleanCache entries; evicts mismatches for re-fetch from S3 |
| `block/readahead.rs` | Sequential read detection (ring buffer) and pack index prefetch |
| `block/capacity_monitor.rs` | `statvfs` polling every 5s; warns ≥80%, pressure-flushes dirtiest exports ≥90% |
| `block/write_trace.rs` | Optional binary trace recorder (GLIDETRC format): every write/trim/zero (`GLIDEFS_WRITE_TRACE_DIR`) with µs timestamps, for offline analysis; zero cost when disabled. |
| `block/metrics.rs` | Per-export Prometheus metrics (counters, gauges, histograms) |
| `block/api.rs` | HTTP REST API handlers |
| `block/error.rs` | `NBDError` and `Result` type aliases |
| `block/sync.rs` | Conditional re-exports of `AtomicU8`/`AtomicU64` — loom-instrumented under `--cfg loom`, std otherwise |

### CLI & Top-Level

| File | Purpose |
|------|---------|
| `cli/gc.rs` | GC: list packs, scan snapshots then manifests, decide each pack with `gc_liveness::gc_action`, claim-then-delete through the pack's slot, grace period, max-delete cap |
| `cli/bless.rs` | Base image preparation: raw disk / OCI → GLPK packs + GLVM manifest (ext4, or read-only EROFS with `--erofs`) |
| `circuit_breaker.rs` | Lock-free S3 circuit breaker (`AtomicU64` packed state) |
| `config.rs` | `Settings`, `ExportConfig`, `CacheConfig`, `StorageConfig` |
| `parse_object_store.rs` | S3/GCS/Azure/MinIO backend construction from URL |

## Metadata store (`src/metastore/`)

A per-key linearizable register and a complete listing: the one interface the metadata layouts are written against. **The volume head register (`src/head.rs`, `h/{h}/{vol}`) is its first data-path caller**: attach, flush commit, create/fork, resize, purge and the collector's root scan all go through it. Bases, tags, layers and snapshots are still objects. **One store, one path.** The daemon (`cli/server.rs`) and the collector (`cli/gc.rs::run_gc`) each open the one `Arc<dyn MetaStore>` that `[metastore]` names (`metastore::open`; S3 Standard when absent, DynamoDB with its pairing sentinel and `before_grant` gate) and run its startup probe; they refuse to start when a clause fails. `ExportRouter::with_metastore` hands it to every `ContentStore` the router builds, and `ContentStore::heads()` wraps it in `metastore::Scoped` (keys under `exports/{pool}`, so pools share a table or prefix without sharing a key): attach, commit, create/fork, resize, handoff, purge and the collector's root scan all read and write heads there, on every backend, and never the object store. A `ContentStore` built without a metadata store has no head register (`heads()` errors); only unit tests get an object-store stand-in at `{pool}/h/...`. The S3 default keeps heads under `{db}/metastore/exports/{pool}/h/`. Heads are listed through the register (`HeadRegister::names`), so the collector's scan and its stale-`Creating` reaper work on DynamoDB; the store keeps no write time, so the reaper ages a `Creating` head from when this process first read it at that (inc, ver): late, never early (`mut_heads_in_object_store`, test `heads_land_in_the_metastore_and_never_in_the_object_store`).

```
MetaStore: create(key, v) | put_if(key, etag, v) | delete_if(key, etag) | get(key) | list(prefix)
every call: Ok(reply) | Err(Ambiguous)  (Err(Refused): not applied and cannot be: value over the backend's own cap `MetaStore::max_value_bytes()` (object backend: 1.1 MiB, `OBJECT_MAX_VALUE_BYTES`; the head's inline manifest must fit, DynamoDB keeps its 400 KB limit and spills), invalid key)
```

Backend, chosen by `MetaStoreConfig` (`backend = "s3"`, the default; `backend = "dynamodb"` with `table`, `pool`, `region`). S3 Express is dropped (D17). The trait carries two per-backend hooks: `max_value_bytes()` (every value limit is per backend, C13) and `before_grant()` (every GRANT asks the backend to validate its identity before any write; S3: nothing; `HeadRegister::grant` (a create's: the PUT of a fork asks for it beside its source read, `Intake::grant`, and `create_granted` spends it, so the table check overlaps the S3 read instead of following it), `attach_on` and `HeadHandle::resolve` call it, mutants `mut_create_ungated`, `mut_resolve_ungated`; a commit by a writer that already holds a head is not a grant and stays ungated: its CAS names the exact version and incarnation it holds).

* `dynamo::DdbMetaStore`: DynamoDB, the durable fallback (DESIGN-v5.1 s10), on the table `scripts/ddb-table/up.sh` makes (on-demand, hash key `pk` only, PITR on, deletion protection on, SSE on, TTL off; the same script, another name, is production). An item is `pk` (the key under the pool namespace), `v` (binary), `inc` (16 bytes, minted by the create: D19) and `ver` (the condition counter). The etag is `{inc:032x}.{ver}`; a conditional put and delete name BOTH `ver` and `inc` (D18: a purge and re-create restarts `ver` at 1 under a new incarnation, so a stale holder is refused even at an equal `ver`; `ddb_meta::cond`, mutant `mut_ddb_condition_drops_inc`). Every read is `ConsistentRead` (`mut_ddb_eventual_read`); LIST is a consistent paginated Scan to the end, an error on any page is no listing (`mut_ddb_list_stops_at_first_page`); a refused condition returns the old item (`ALL_OLD`), so no re-read is needed; one attempt per call, and every request (writes, reads, each Scan page, DescribeTable) is bounded at 10 s (`metastore::HEAD_WRITE_TIMEOUT`, the S3 head write's bound) whatever `request_timeout_secs` says: an unanswered read fails its attach or startup probe step visibly after 10 s, nothing retries it below the caller (mutant `mut_head_write_unbounded`; test `an_unanswered_dynamodb_head_request_is_ambiguous_at_ten_seconds`); a throttle, 5xx, timeout, transport error or a missing table is `Ambiguous` (`ddb_meta::answer`, `mut_ddb_table_missing_is_absent`). The value limit is the 400 KB item (`ddb_meta::fits`: key + value + attributes, `mut_ddb_limit_ignores_key`); a layout spills past its inline bound (`head_kernel::Manifest::Spill`; the `m/` object is an S3 object). **Pairing** (D21 DIS-1, D22 CE-H/CE-I): `P/store.pair` (in the S3 MetaStore) and the item `{pool}/__pair__` both record `{E, TableId, backend}`; `connect` also refuses to start over any S3 head (`ddb_meta::start_verdict`, CE-I, counted in `glidefs_metastore_pair_refused_total`; `mut_start_ignores_s3_heads`; test `a_start_over_s3_heads_is_refused_and_counted`): `MetaStore::any_head`, which the object store answers with one LIST page for `h/`, one delimiter LIST of `exports/`'s pools and one LIST page per pool, each stopped at its first key, once per start; `connect` and every GC pass require `ddb_meta::pair_verdict == Paired` (both copies, one `E`, backend `ddb`, the table's CURRENT TableId: a restore is a new table with a new TableId; `mut_pair_ignores_table_identity`, `mut_pair_ignores_backend`); a failed read is `Unknown` (waited out), never latched. The first pairing is the operator act `glidefs metastore pair -c <config>` (`cli/metastore.rs` -> `DdbMetaStore::pair`; the daemon never pairs; DESIGN-v5.1 s10 "operator tool, once"), one write at a time under `ddb_meta::pair_plan`: only over a pool with NO head on either side (the table's namespace and the S3 metastore's `h/` and `exports/*/h/`; an S3-era pool's volumes would be orphaned, CE-I); neither sentinel, then `PutS3` (the S3 copy, fresh `E`), then `PutItem` (the item takes its bytes); both present and matching is a no-op; the S3 copy alone naming the live TableId (a crash between the two writes) is completed with its own `E`; anything else is refused and nothing is written, in particular an item with no S3 copy (a table paired to another store). The item is never planned before the S3 copy exists (postcondition `PutItem ==> s3 is Is`, `mut_pair_item_first`; `mut_pair_completes_foreign`; tests `a_fresh_pair_writes_both_sentinels_and_serves`, `a_repeated_pair_is_a_no_op`, `a_pair_is_refused_for_a_table_or_store_paired_to_another`, `a_crash_between_the_two_sentinels_is_completed_by_a_re_run`, `s3_heads_refuse_the_pairing_and_the_repair`). The re-pair is `glidefs metastore pair --repair` (`DdbMetaStore::repair`, `ddb_meta::repair_plan`): it rewrites both copies (FA-operator: a restored table, or the way out of an item with no S3 copy), refuses an S3 side that holds heads, an unreadable or other-backend sentinel and a pool with no sentinel, and leaves a matching pair alone (`mut_repair_over_s3_heads`; test `the_repair_is_the_way_out_of_an_item_with_no_s3_copy`). **CE-D1 (a process that runs across a same-name restore)**: the TableId is a safety input. `before_grant` is single-flight: a grant waits for a DescribeTable that BEGAN after it was asked for (`ddb_meta::Gate`, `mut_gate_reuses_stale_validation`); a mismatch latches every later grant until the operator re-pairs; a missing table or failed DescribeTable fails the validation (`Ambiguous`, retried). The table clauses of the startup probe (`ddb_meta::table_verdict`): ACTIVE, TTL disabled (D4: no TTL roots), deletion protection on (`mut_ddb_probe_skips_ttl`, `mut_ddb_probe_skips_protection`). An `m/` that 404s is `ddb_meta::after_404` (lost only if the current head still names it, `mut_m404_is_lineage_lost`); `gc_pass` runs it as phase-1 steps (`Ph::Spill`, `Ph::Reread`) and takes the pair check as `Obs::StartDdb` / `Next::PairCheck` / `Obs::PairVerdict`. The contract suite runs on this production store over `MemDdb` in CI (`tests/store_contract/ddb_tests.rs`) and on the standing table in `live_dynamodb_conforms` (at most 1,200 requests, `live::BUDGET`).
* `objects::ObjectMetaStore`: S3 Standard. `object_store` writes and reads plus `S3Delete` for the `If-Match` DELETE `object_store` lacks, sent over the store's own `HttpClient` (`SharedHttp`, an `HttpConnector` that keeps the client `object_store` builds: one connection pool and one set of client options, timeouts included, for the reads, the writes and the DELETE). Head writes (create, put_if, delete_if) are bounded at 10 s (`metastore::HEAD_WRITE_TIMEOUT`) whatever is configured; reads and LIST keep `request_timeout_secs` and `object_store`'s retries, on a client of their own. A write makes ONE attempt per call (`max_retries` 0): `object_store`'s own retry resends a conditional write after a 5xx, and a write that had landed then answers 412, which would read as "not applied" (mutant `mut_metastore_retries`; test `a_conditional_write_that_applied_then_answered_5xx_is_ambiguous`). A 5xx, timeout or transport error is `Ambiguous`; a 401/403 is `Refused` (the probe exits at once). `object_store` reads both a 412 and a 409 on a create as `AlreadyExists`: the key is read back and the kernel reads it (`refused_create`): present is `AlreadyExists`, absent is `Created::DeletedConcurrently` (a delete won the race; the trait reports the fact and each caller's kernel decides whether to re-create: an inc tomb is, a snapshot must not be), unreadable is `Ambiguous` (mutant `mut_metastore_deleted_is_exists`). What each store answer means (applied, condition failed, absent, or no usable answer = Ambiguous) is the Verus kernel `kernels/src/metastore_reply.rs`, called by every create, put_if and delete_if; mutant `mut_metastore_other_is_rejected`.

Contract clauses (`tests/store_contract/spec.rs` is the pure spec; the conformance suite checks histories of the production backends against it):

| Clause | Call | What the store guarantees |
|---|---|---|
| C1 create-only | `create` | applied iff the key is absent; else `AlreadyExists`, nothing changes |
| C2 if-match | `put_if` | applied iff the key holds the named version; stale or absent: `Precondition` |
| C3 atomic | `create`, `put_if`, `delete_if` | the condition and the write are one step |
| C4 current reads | `get` | the value at the call's linearization point, or `None` (read your writes, monotonic reads) |
| C5 etag names content | `get`, writes | the etag a write returns is the etag a read shows; on S3 it is the content's (see C15) |
| C15 incarnation | `put_if`, `delete_if` | a stale incarnation's write is refused after a purge and re-create (`stale_incarnation_is_refused`). On S3 an ETag names CONTENT (MD5): identical bytes re-created give the same ETag (ABA), so every layout's values carry an incarnation or generation |
| C7 delete-if-match | `delete_if` | removes iff the version matches; absent is `true`; another version is `false` and left |
| C8 complete list | `list` | a key present throughout the call is in the answer; order NOT assumed; prefix is by whole segment |
| C10 ambiguous | all | a transport error, timeout or 5xx may or may not have applied, at any later time; the client does not retry, so a rejection is never the rejection of its own landed attempt |
| C11/C14 concurrent delete | `create` | a refused create with the key absent is `DeletedConcurrently`, never `AlreadyExists` |

The suite sends only these five operations. Fault-store mutants (`tests/store_contract/fault_store.rs`) break one clause each and the suite must go red on every one. The startup probe (`probe.rs`) runs C1, C2, C3, C4, C5, C7 and C8 sequentially on one fresh key; it cannot show races, which the suite does. Counters: `glidefs_metastore_probe_refused_total{clause}`, `glidefs_metastore_ambiguous_total{backend}`. Live legs (`-- --ignored`) run at low volume by rule (at most 25 histories, 900 calls a backend): never load against S3.

### The volume head in the data path (`src/head.rs`)

One object per volume, `h/{h}/{vol}`, holds the fence token, life, the export definition (`def`, the `ExportConfig` JSON: the only copy) and the inline GLVM manifest. Every decision is a kernel's (`head_kernel`, `fence_kernel::attach_seize`, `create_kernel`, `copy_verdict`); `head.rs` only does the reads and conditional writes the kernels ask for.

* **Attach** (`ExportRouter::enforce_attach_fence`, handoff takeover): `HeadRegister::attach(vol, held)` seizes (token above the stored one, stamped into the head), adopts (equal token, writes nothing) or refuses (`Fenced`). The returned `HeadHandle` is the writer's `V_own`; `WriteCache::set_head` sets the pack slot (`inc`, `published`, `tok`) from it. A cache fenced at its attach holds no head and refuses every write.
* **Flush commit** (`WriteCache::publish_live`): one `HeadHandle::commit` per flush at the version the writer holds; the new `p/` pack refs the manifest names ride with it (`head::new_pack_keys`) so the head's `published` slot advances in the same write. A commit that would change nothing is not written (`head_kernel::commit_needed`, T7.2: not a cut, the manifest `V_own` stores, the token it holds; `HeadHandle::commit` answers the handle's own version, so an idle flush, a clean detach's syncs and a `tag == vol` publish are 0 PUTs; a cut always commits, CE-11; a lower held token is still refused). A detach drains once: `remove_export` drains and syncs before the device goes, and `close_export` skips its own drain while nothing is dirty, syncing or unpublished again (`detach_kernel::drained`). A clean detach of a fenced volume therefore answers 2xx and the next attach meets the fence. A refused or fenced commit latches the cache. An unanswered commit is kept (`State::unresolved`) and settled by a re-read before the next pack is named (`WriteCache::resolve_head`).
* **Resize** is a commit of `def` and manifest together (`HeadHandle::resize`). **Purge** claims the head (`HeadRegister::claim`, or `claim_at` on the head read the purge's admission or its own step just made: the CAS is on that read's etag with no second GET, and a head that moved since is a refused CAS, `Raced`), deletes the volume's snapshots and index entries, deletes the head last (`delete_claimed`), then the definition; a head a crashed purge left `Purging` is resumed (`resume_claim`).
* A cache that writes a base image (bless, OCI import) holds no head: its packs are `chunks/` packs and its manifest is published once by the caller, create-only, as the base.
* The value limit is the backend's: `MetaStore::max_value_bytes()` (object backend 1.1 MiB, `OBJECT_MAX_VALUE_BYTES`). A commit over it is `Refused` before any request (`mut_metastore_cap_ignored`). DynamoDB keeps its 400 KB limit and spills the manifest; that backend is not built, so `head.rs` refuses a spilled manifest today.

## Design Decisions

### Why footer index?

With a header index, all compressed block sizes must be known before writing the first byte — so the entire pack (~30–60 MB) must be buffered in memory before upload. With N concurrent flushes, this scales linearly.

With a footer index, blocks stream to S3 as they're produced via `WriteMultipart`. Only ~5 MB (one multipart part) is buffered at a time; each block `Vec<u8>` is freed immediately after `writer.put()`. The index (≤28 KB) and trailer (8 bytes) are written last.

### Why NBD + ublk instead of just one transport?

NBD is cross-platform and battle-tested — it works on macOS (dev), Linux (prod), and anywhere with a TCP stack. ublk eliminates socket overhead on Linux 6.0+: io_uring shared memory, fixed mmap'd descriptors, native multi-queue. Benchmarks show 2-3x IOPS improvement for random 4K reads.

The storage layer (`BlockHandler`, `WriteCache`, `ContentStore`) is transport-agnostic — both frontends call the same 6 methods. NBD remains the default; ublk is opt-in for production Linux deployments where per-I/O overhead matters.

See [block/nbd/ARCHITECTURE.md](glidefs/src/block/nbd/ARCHITECTURE.md) and [block/ublk/ARCHITECTURE.md](glidefs/src/block/ublk/ARCHITECTURE.md) for transport-specific internals: socketpair wiring, hot reload, netlink protocol, io_uring executor, zero-copy path, and failure modes.

### Why 128 MiB chunks?

128 MiB = 1 ext4 block group. This matters for database workloads:

- PostgreSQL `shared_buffers` default = 128 MB → fits in 1 chunk
- ext4 allocates inodes and bitmaps per block group → heavy metadata scatter is bounded to 1–2 chunks per flush
- 1 TB device = 8,192 chunks → manifest has 8,192 × (4+1+8) = ~107 KB entries fully written (compacted)

We considered 64 MiB (2x more chunks, smaller manifests) but 128 MiB better matches ext4 block group alignment. Cross-chunk packs were analyzed and rejected ($3.60/mo savings for significant reference-tracking complexity).

### Why binary GLVM instead of JSON manifest?

Binary GLVM maps `chunk_idx → [pack_id, ...]` directly, so:

1. **GC reads zero extra objects**: `manifest.all_pack_ids()` returns all live `(chunk_idx, pack_id)` pairs from a single compact blob (~57 KB for 1 TB 50% written)
2. **Forks are instant**: GET parent GLVM + PUT fork GLVM = 2 S3 ops
3. **CRC32 integrity**: Corrupt manifests are detected at deserialization
4. **Compact at scale**: 4 packs/chunk = ~155 KB. Still fits in a single S3 GET.

We considered JSON but it becomes verbose and hard to parse efficiently at thousands of pack entries. Binary is ~2x smaller and an order of magnitude faster to serialize/deserialize.

### Why u64 PackId instead of UUID?

1. **Half the size**: 8 bytes vs 16 bytes per pack ID entry in the manifest
2. **S3 key uniformity**: `{pack_id:016x}` distributes uniformly across S3 prefixes without additional hashing
3. **Collision safety**: Birthday bound ~4.3 billion per chunk. A chunk sees hundreds of pack IDs over its lifetime — nowhere near the bound. GC uses `(chunk_idx, pack_id)` composite keys so the same `u64` in different chunks is not confused.

### Why write-behind instead of write-through?

S3 PUT latency is 50-200ms. Write-through would make snapshots take 5-15 seconds instead of <100ms.

Write-behind trades durability for latency: data between the last FLUSH and the next S3 sync is at risk if the host dies. This is acceptable because:

1. Pack-size flush keeps the dirty window small (flush triggers at 500 dirty blocks = ~64 MB per export)
2. SIGTERM triggers a drain before exit
3. The workload (microVMs) is ephemeral — VMs can be recreated from base images
4. Max dirty data node-wide is bounded: 499 blocks × 128KB × 2000 exports ≈ 122 GB

### Why defer hashing to flush time?

An earlier design computed BLAKE3 on every write. For a 4KB write to a 128KB block:

| Operation | Cost |
|-----------|------|
| pread 128KB from SSD | ~15-25µs |
| blake3(128KB) | ~20-30µs |
| Bytes::copy_from_slice(128KB) | ~5-10µs |
| **Total overhead** | **~50-65µs** |

None of this work is needed until flush time. With deferred hashing, the write path is ~5µs. **Write coalescing is free**: write the same block 100 times before flush, hash it once. Previously: 100 hashes, 99 thrown away.

### Why no inline pack deletion during compaction?

After compaction calls `replace_packs(chunk_idx, [new_pack_id])`, the old pack_ids are no longer in the live manifest. GC will find them as dead on the next run.

We considered inline deletion (delete old packs immediately after `replace_packs`), but rejected it:

1. **Redundant with GC**: GC already handles orphaned packs safely. Inline deletion duplicates that logic with fewer safety mechanisms.
2. **No grace period**: GC has a configurable grace period (default 24h). Inline deletion would immediately delete packs that a recently-uploaded-but-not-yet-visible manifest might reference.
3. **No max-delete cap**: GC limits deletions per run. Inline deletion on a heavily-fragmented volume could issue thousands of DELETE requests synchronously on the flush path.
4. **Snapshot safety**: Old packs may be pinned by snapshots. Safe inline deletion would require checking all snapshot manifests per compaction. GC already does this efficiently with its two-pass streaming algorithm, amortized across all exports.

The insight: compaction's job is to reorganize pack layout and update the manifest. Cleanup is GC's job.

### Why chunk-scoped packs instead of cross-chunk packs?

Cross-chunk packs would allow a single pack to contain blocks from multiple chunks, potentially improving compression ratios and reducing pack count. We analyzed and rejected this:

1. **Reference tracking complexity**: GC must track which chunks reference each pack. With chunk-scoped packs, the composite key is `(chunk_idx, pack_id)` and S3 directory listing is per-chunk. Cross-chunk packs require a separate index mapping pack_id → chunk_ids.
2. **Compaction complexity**: Compaction must read all referenced chunks to decide which blocks to include in the new base pack. Chunk-scoped compaction is embarrassingly parallel; cross-chunk is not.
3. **Savings are small**: Estimated savings at scale: $3.60/mo — not worth the complexity.

### Why content-addressed packs instead of per-block S3 objects?

Per-block storage means one S3 PUT per 128KB write. At 28K IOPS, that's 28K PUTs/second — prohibitively expensive.

Packing multiple blocks per S3 object reduces PUTs by up to 500x. Content addressing (BLAKE3-128 hash) enables within-batch deduplication without coordination — identical blocks in the same flush batch are compressed once and shared across entries.

### Why BLAKE3-128 instead of full BLAKE3-256?

128-bit collision resistance is sufficient for content deduplication (birthday bound: 2^64 operations). 16 bytes fits in two `u64`s and is compact in pack index entries. Halves per-entry metadata cost vs full 256-bit hash.

### Why typestate instead of runtime state checks?

Compile-time prevention of invalid operations. You literally cannot call `write()` on a `WriteCache<Recovering>` — the method doesn't exist for that type parameter. No runtime cost, no forgotten state checks.

### Why a lock-free circuit breaker?

S3 outages shouldn't cascade into mutex contention on the hot path. All circuit breaker state is packed into a single `AtomicU64` — no locks, no multi-variable coordination. CAS loops guarantee consistent state transitions under high concurrency.

We use a consecutive-failure policy (not windowed) by default because S3 outages tend to be total, not partial.

### Why sparse page tables instead of dense arrays?

Dense arrays pre-allocate for all blocks: a 1TB export with 128KB blocks has 8M entries. At 1 byte per block state, that's 8MB per export — manageable. But at 10,000 exports: 80GB just for state. An empty export with a dense array wastes the same memory as a full one.

Sparse page tables allocate on first write. With 2-bit packing (4 entries per `AtomicU8`), each 4KB page holds 16,384 entries. The directory (one pointer per page) costs ~4KB for a 1TB export. An empty export: ~4KB. A fully-written 1TB export: ~2MB. The cost is one extra pointer dereference on the hot path — a branch that predicts correctly almost every time.

### Why explicit versioned snapshots instead of manifest history?

Background syncs continuously overwrite the volume's head `h/{h}/{name}` — there's no history there. Versioned snapshots need stable, immutable S3 keys that accumulate over time without being overwritten.

Each snapshot gets a unique `snapshots/{name}/{seq:020}` key. The sequence is zero-padded so S3 LIST returns results in chronological order. Background sync never writes to the `snapshots/` prefix — it's a separate namespace.

This also means snapshot retention is the orchestrator's responsibility: each versioned key exists until explicitly deleted via the management API. GC streams snapshot manifests to check for pinned packs — packs referenced by any snapshot are preserved, with memory independent of snapshot count.

## Snapshot keys and the purge (P7b, DESIGN-v5.2 T3)

Snapshot objects are inc-keyed: `s/{h}/{vol}/{inc}/{seq}` (manifest), `so/{h}/{vol}/{inc}/{owner}/{seq|closed}` (owner markers) and `D/ix/{vol}/{inc}/{seq}` (index entry), all built by `key_grammar::build` (`manifest.rs`, `registry::snapshot_index_path`). A snapshot id is `{vol}@{inc:032x}@{seq}`; `SnapshotEntry` carries `inc`, and a fork from a snapshot names `(inc, seq)`. A re-created name therefore never meets the old incarnation's objects.

`ExportRouter::purge_s3_state` performs the requests `purge_plan::step` names and decides nothing else. A head with `cut_hw == 0 && !indexed` is purged by ONE conditional DELETE of the head at the version read (no claim, no LIST, no image GET, no inc tomb); `purge_plan::admit_from` admits a held version or a read the same way. An export attached on this node holds its head's version in its `HeadHandle`: `held_purge` runs the lifecycle gate on that token and, for a `Live` clean head, the purge deletes on it (`HeadHandle::delete_held`, `head_kernel::delete_owned`) with no GET at all, so an ephemeral sandbox's purge is one DELETE-if (a head that moved refuses the DELETE and the purge reads and decides again). The pinned ephemeral cycle (`request_budget_ephemeral`, create from a base, boot prefetch, purge never cut) is GET 3, PUT 1, DELETE 1 (the test store adds a HEAD for its emulated conditional DELETE). Otherwise: claim, inc tomb `s/{h}/{vol}/{inc}.purged` (create-only), LIST+delete `ix/{vol}/{inc}/`, LIST+delete `so/{h}/{vol}/{inc}/` (each key through `purge_gate_in`, i.e. `key_grammar::purge_allowed_inc`), the image entry when indexed (read with its ETag, deleted `If-Match` that ETag: a promote's entry registered since is left and the plan reads it again, `Obs::Moved`), the head LAST. A purge deletes no snapshot object and no pack (D13): the collector is the only deleter (it skips `.purged`/`.tomb` markers when scanning `s/`). Until gc_pass honours the tomb, dead snapshots keep their packs alive (a leak, never a loss).

## Snapshot delete and tags (P7d, DESIGN-v5.2-delta T2.2, CT 3.5/4.6/4.8)

**Delete by tomb.** `ExportRouter::delete_export_snapshot` performs the requests `snapshot_delete::step_go` names (`step`'s result, plus the go-ahead the two deletes take: minted from the step's own request, never from an argument), in its order: PUT `s/{h}/{vol}/{inc}/{seq}.tomb` (create-only), DELETE the index entry `D/ix/...`, DELETE the owner markers; the two deletes are performed by fns that take the `snapshot_delete::AfterTomb` go-ahead, which `go_of` mints only for those two requests. It never deletes the snapshot object: the collector is the only object deleter (D13) and removes it, object first and then its tomb, once the tomb is persistent (`gc_pass`). A tombed snapshot is absent to `list_snapshots`, to the owner's retry (`owned_cut_view`) and to a fork (`head_fork_source` also HEADs the tomb). The kernel's order is proved (Verus) and the four `mut_snapshot_delete_*` mutants break it.

**Tags are pointers.** A tag naming another volume's snapshot is `cut + image-index entry`: `tag_export(name, tag)` cuts a snapshot (`snapshot_export(name, Some(tag))`) and, once it is persisted, `point_tag_at` writes `images/{tag}` with kind `tag` and manifest `snap/{snapshot_id}` through `index_image` (`promote_plan::index_plan`: create-only, an entry never changes kind, a base is never replaced). No manifest is copied. A tag is resolvable by name and never a create source (`resolve_source`). A tag whose snapshot is later tombed or purged dangles until it is retagged. A tag equal to the volume's own name stays the live-manifest publish (`publish_self_tag`).

**Base trailer.** A base object ends with `source{vol, inc, seq}` and the attempt nonce (`base_trailer`, magic `GLBASE\0\2`): the snapshot it was promoted from. The source is `promote_plan::trailer_source` of the snapshot the promote read (the incarnation in the snapshot's own key, never `0`, never inferred from a head); `promote_snapshot_to_base` captures that incarnation once, before the read, and refuses the base PUT (an error, nothing written) when the export's incarnation moved since (a purged and re-created export: the manifest in hand is the old one's). Mutants `mut_promote_trailer_source_inc_zero`, `mut_promote_trailer_source_ignores_move`; the model's `Promoter` (`models/src/v51.rs`) drives `promote_plan::step` and checks P13, its `Tagger` checks that a tag never changes an entry's kind (P12).

**Head fmt.** `head_kernel::FMT` is 3 (the writer mark), this release's only fmt: `decode` refuses any other (`mut_head_fmt_unchecked`), `HeadHandle::decode` returns the typed `Error::LegacyHead`, logs it and counts `glidefs_head_fmt_refused_total{fmt}` (page); the upgrade path is in "What it does not make durable".

S3 requests, before to after (n = 1, in-memory store, `request_budget`): a fork of a live volume (`from: "volume:<name>"`) is a cut of the volume and a fork of that snapshot (CT 3.5; `ForkSource::Head` and the head-manifest copy are gone, so no head-to-head hop exists; a name with no head is no source either: a tag is a pointer, so no tag-to-head hop), the cut deleted after: a fork of a live volume is a snapshot fork plus the cut (`request_budget` "fork of a live volume": the numbers there), and a volume this node does not hold is refused 409 `fork_source_not_held` (only the holder cuts); a cut the fork could not delete stays listed and counts `glidefs_fork_cuts_leaked`; a cut with nothing dirty GET 1 to 2 (the recheck's head GET); a tag of a cut volume was one manifest copy and an epoch move, now a cut plus the pointer: GET 4, HEAD 1, PUT 5; a snapshot delete was a manifest DELETE plus marker deletes, now PUT 1 (tomb), LIST 1 (markers), DELETE 1 (index entry) and no object DELETE; a fork from a snapshot HEAD 1 to 2 (the tomb).
