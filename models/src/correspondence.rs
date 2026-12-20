//! Each actor step is the production call it stands for. Every [`Move`](crate::harness::Move) names its [`Site`]; [`info`] says which
//! production line that is. The doc `models/CORRESPONDENCE.md` is generated from this table (`UPDATE_CORRESPONDENCE=1 cargo test -p
//! glidefs-models --test correspondence`), and the test fails when a site's anchor text is gone from its file or a line moved, so the
//! table cannot go stale unseen. A decision site names the kernel function the model calls and production calls.
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Site {
    // collector
    GcListChunks,
    GcScanAfter,
    GcListHeads,
    GcGetHead,
    GcListSnapshots,
    GcGetSnapshot,
    GcListManifests,
    GcGetManifest,
    GcAction,
    GcMarkersList,
    GcMarkerStampGet,
    GcMarkerReclaimable,
    GcClaimPut,
    GcClaimTakeBack,
    GcReclaimMarkerDelete,
    GcDeleteDecision,
    GcDeletePack,
    GcClearClaim,
    GcRecordPut,
    GcRecordGet,
    GcRecordDelete,
    GcClockGet,
    GcBaseClaimGet,
    GcBaseClaimReap,
    WrClockGet,
    Tick,
    // writer
    WrMarkerPut,
    WrPackPut,
    WrPackProbe,
    WrMultipartStart,
    WrMultipartComplete,
    WrClaimsList,
    WrPackHead,
    WrMarkerRelease,
    WrManifestGet,
    WrManifestPut,
    WrBaseClaimPut,
    WrBlessSlotGet,
    WrBlessPut,
    WrMarkerConfirm,
    WrFlushLock,
    // fork
    ForkSourceGet,
    ForkChildPut,
    ForkRecheck,
    ForkRollback,
    // cut
    CutSourceGet,
    CutSnapshotPut,
    CutFlushLock,
    // purge
    PurgeManifest,
    // layout v5.1 (`v51.rs`)
    V51RecordPut,
    V51List,
    V51Get,
    V51Delete,
    V51WriterGet,
    V51WriterCommit,
    V51SpillPut,
    V51SpillGet,
    V51SpillReread,
    V51PairCheck,
    V51AdderGet,
    V51AdderPackPut,
    V51AdderCommit,
    V51CutHead,
    V51CutCommit,
    V51CutSnapshotPut,
    V51CutTomb,
    V51RetrySnapshotHead,
    V51RetryTombHead,
    V51DeleteTomb,
    V51DeleteSnapIx,
    V51TagGet,
    V51TagPut,
    V51PromoteRead,
    V51PromoteBasePut,
    V51PromoteBaseGet,
    V51PromoteIxGet,
    V51PromoteIxPut,
    V51PromoteBaseDelete,
    V51ForkSnapshotGet,
    V51ForkTombGet,
    V51ForkHeadGet,
    V51ForkChildPut,
    V51ForkLive,
    V51ForkRollback,
    V51PurgeGet,
    V51PurgeClaim,
    V51PurgeIncTomb,
    V51PurgeHead,
    V51ReapGet,
    V51ReapDelete,
    V51AttachGet,
    V51AttachSeize,
    // live handoff (`handoff.rs`, rows in `handoff_sites.rs`)
    HoWriteEnter,
    HoWalAppend,
    HoGuestFlush,
    HoPackEnter,
    HoPackCommit,
    HoProcessDies,
    HoPowerLoss,
    HoDiskLoss,
    HoDrain,
    HoColdOpen,
    HoSpawn,
    HoRecvHello,
    HoRecvReady,
    HoEarlyAbort,
    HoCut,
    HoCutTimeout,
    HoFlushSync,
    HoFreezeVerdict,
    HoSendCutover,
    HoCutoverStep,
    HoSendPd,
    HoRecvAlive,
    HoAliveFail,
    HoSendCommit,
    HoReap,
    HoRevive,
    HoFinishReap,
    HoEnd,
    HoExit,
    HoSendHello,
    HoWalClaim,
    HoSendReady,
    HoRecvCutover,
    HoRecvPd,
    HoReplayTail,
    HoTakeoverVerdict,
    HoRecoverDevices,
    HoSendAlive,
    HoRecvCommit,
    HoNoCommit,
    HoSuccessorErr,
    // the write path (`writepath.rs`)
    WpDecodeIo,
    WpAdmit,
    WpReadVerdict,
    WpRecheck,
    WpPromote,
    WpLand,
    WpMark,
    WpAppendNeeded,
    WpAppend,
    WpSettle,
    WpArrive,
    WpVerdict,
    WpStart,
    WpEnd,
    WpFlushPlan,
    WpSyncActive,
    WpSyncRotated,
    WpMarker,
    WpWalSync,
    WpDirSync,
    WpOwedAck,
    WpGetHead,
    WpRotVerdict,
    WpRotSync,
    WpRotMarker,
    WpRename,
    WpClaim,
    WpRotDir,
    WpNeedsPut,
    WpCovered,
    WpEvict,
    WpRequeue,
    WpCkSnapshot,
    WpCkData,
    WpCkRename,
    WpCkDir,
    WpCkEpoch,
    WpCkTruncate,
    WpRetire,
    WpRetireSync,
    WpUnlink,
    WpFloor,
    WpReplay,
    WpRecordVerdict,
    WpReplayAction,
    WpRecoverPlan,
    WpWalMark,
    WpRewrite,
    WpRecopy,
    WpFinishSync,
    WpFinishDir,
    WpFinishUnlink,
    WpCrash,
}

pub struct SiteInfo {
    pub what: &'static str,
    /// Path from the repository root.
    pub file: &'static str,
    /// Text that appears on the production line (the first occurrence in the file is the line).
    pub anchor: &'static str,
}

const GC: &str = "glidefs/src/cli/gc.rs";
const CS: &str = "glidefs/src/block/content_store.rs";
const RT: &str = "glidefs/src/block/router.rs";
const LS: &str = "glidefs/src/block/lease.rs";
const GL: &str = "kernels/src/gc_liveness.rs";
const GP: &str = "kernels/src/gc_pass.rs";
const HK: &str = "kernels/src/head_kernel.rs";
const HD: &str = "glidefs/src/head.rs";
const CV: &str = "kernels/src/copy_verdict.rs";
const CP: &str = "kernels/src/cut_plan.rs";
const RG: &str = "glidefs/src/block/registry.rs";
const FL: &str = "glidefs/src/block/write_cache/flush.rs";

macro_rules! s {
    ($what:expr, $file:expr, $anchor:expr) => {
        SiteInfo { what: $what, file: $file, anchor: $anchor }
    };
}

pub fn info(s: Site) -> SiteInfo {
    use Site::*;
    if let Some(i) = crate::handoff_sites::info(s) {
        return i;
    }
    match s {
        GcListChunks => s!("collector: LIST chunks/ (packs and markers, one listing), pages", GC, "let mut stream = content_store.object_store().list(Some(&chunks_prefix));"),
        GcScanAfter => s!("collector: the next root class to scan, from the kernel (gc_scan::scan_after: heads, snapshots, manifests)", GC, "while let Some(class) = scan_after(prev) {"),
        GcListHeads => s!("collector: LIST the heads (the head register), the first class of a scan", GC, "let names = match heads.names().await {"),
        GcGetHead => s!("collector: GET one listed head (a Creating child head is a root)", GC, "heads.read(&name).await.map_err(|e| anyhow::anyhow!(\"failed to read head {name}: {e}\"))?"),
        GcListSnapshots => s!("collector: LIST snapshots/, pages", GC, ".list(Some(&snap_prefix))"),
        GcGetSnapshot => s!("collector: GET one listed snapshot (16 wide, any order)", GC, "failed to fetch snapshot manifest {}"),
        GcListManifests => s!("collector: LIST manifests/ (bases and self-tags), pages", GC, ".list(Some(&manifests_prefix))"),
        GcGetManifest => s!("collector: GET one listed manifest (16 wide, any order); 404 = vanished, skipped", GC, "manifest disappeared during GC"),
        GcAction => s!("collector: the first-scan decision for a listed pack (gc_liveness::gc_action)", GC, "let action = gc_liveness::gc_action("),
        GcMarkersList => s!("collector: LIST the markers on one pack key (markers_block)", GC, "content_store.list_markers(chunk_idx, pack_id).await?"),
        GcMarkerStampGet => s!("collector: GET the marker holder's volume manifest for its fence stamp", GC, "content_store.get_manifest(&volume).await?"),
        GcMarkerReclaimable => s!("collector: may this marker be removed (gc_liveness::marker_reclaimable_at, through Reclaim::marker)", GC, "Reclaim::marker(key.clone(), stamp, holder, definition, (generation, lease), now_ms())"),
        GcClaimPut => s!("collector: PUT its own claim, create-only", GC, "content_store.claim_pack(chunk_idx, pack_id, token).await"),
        GcClaimTakeBack => s!("collector: a claim PUT that errored may have landed: DELETE it", CS, "self.take_back(&path, \"pack claim\").await;"),
        GcReclaimMarkerDelete => s!("collector: DELETE a reclaimable marker", GC, "content_store.delete_reclaimable_markers("),
        GcDeleteDecision => s!("collector: delete or release after the second scan (gc_liveness::delete_decision, through PackVerdict::decide)", GC, "gc_liveness::PackVerdict::decide(chunk_idx, pack_id, own_claim, blocking, listed.in_manifest, listed.in_snapshot, complete2)"),
        GcDeletePack => s!("collector: DELETE the pack (an error is logged; the own claim goes either way)", GC, "content_store.delete_decided_packs("),
        GcClearClaim => s!("collector: DELETE its own claim", GC, "content_store.clear_own_claims(&own, token).await"),
        GcRecordPut => s!("collector: PUT the pass record (create-only) before the second scan lists the heads (gc_scan::record_begins)", GC, "let end = match store.put_opts(&path, PutPayload::from(path.to_string().into_bytes())"),
        GcRecordGet => s!("collector: read the own pass record: back after an ambiguous PUT, and before any delete (gc_scan::record_begins, record_stands)", GC, "glidefs_kernels::gc_scan::record_stands(Self::read_back("),
        GcRecordDelete => s!("collector: DELETE the pass record once the deletes are done", CS, "let owed = self.delete_or_owe(path, \"chunks pass record\").await;"),
        GcBaseClaimGet => s!("collector: GET the base name of a scratch whose marker is reclaimable, before reclaiming it (promote_base::reap_verdict)", CS, "match reap_verdict(slot_of(&existing, &[]), token) {"),
        GcBaseClaimReap => s!("collector: DELETE the scratch's claim on its base name, If-Match the version read, BEFORE its markers go", CS, "if self.delete_base_if(cd.as_ref(), name, glidefs_kernels::promote_plan::Guard::IfEtag, &etag).await? {"),
        GcClockGet => s!("collector: read the wall clock for a scratch marker's reclaim decision (gc_liveness::marker_reclaimable_at)", GC, "pub(crate) use crate::block::lease::now_ms;"),
        WrClockGet => s!("bless: read the wall clock and ask the kernel whether the scratch's token is expired, before the base is published (bless_may_publish_at)", RT, "Self::bless_may_publish_at(name, cache.held_token().0, crate::block::lease::now_ms())"),
        Tick => s!("the wall clock advances (no production line: time passes; the reads are `now_ms()`)", LS, "fn now_ms"),
        WrMarkerPut => s!("writer: PUT the pending-publish marker before the first byte of the pack", CS, "let marker = self.put_marker(chunk_idx, id, owner).await?;"),
        WrPackPut => s!("writer: PUT the pack, create-only", CS, "let result = self.object_store.put_opts(path, payload.clone(), opts.clone()).await;"),
        WrPackProbe => s!("writer: \"already exists\": HEAD the key, then pack_put::after_exists decides (stored, create again, fail)", CS, "match after_exists(probe, failed) {"),
        WrMultipartStart => s!("writer: a large pack starts a multipart upload (nothing visible)", CS, ".put_multipart_opts(path, PutMultipartOptions::default())"),
        WrMultipartComplete => s!("writer: the multipart completion is the step that makes the pack appear", CS, "let finish_result = writer.finish().await;"),
        WrClaimsList => s!("writer: LIST the claims standing on the pack key", CS, "let claim = match self.claims_standing(chunk_idx, id).await {"),
        WrPackHead => s!("writer: HEAD the pack after the claims listing; gc_liveness::head_verdict decides (commit, upload again, give up)", CS, "match head_verdict(present, absent) {"),
        WrMarkerRelease => s!("writer: DELETE its marker (a failed upload, a claimed key)", CS, "async fn release_marker(&self, marker: ObjectPath) {"),
        WrManifestGet => s!("writer: GET the head manifest it last wrote or adopted (model: the stored head)", CS, "pub async fn get_manifest_object("),
        WrManifestPut => s!("writer: PUT the manifest naming the pack, If-Match the version read", CS, "pub async fn put_manifest(&self, name: &str, data: Vec<u8>, expected_etag: Option<&str>)"),
        WrBaseClaimPut => s!("bless: PUT its claim on the base name, create-only, before it uploads anything (promote_base::claim_verdict)", CS, "Claim::Create => match self.publish_manifest(name, super::base_trailer::claim_bytes(token)"),
        WrBlessSlotGet => s!("bless: GET what the base name holds (a claim or a base) before the publish; promote_base::bless_put decides", CS, "pub async fn get_bless_slot("),
        WrBlessPut => s!("bless: PUT the base If-Match the claim it holds (promote_base::Put::IfMatchClaim); the store refuses it once the claim is deleted", CS, "Put::IfMatchClaim => Some(ManifestSeen::read(true, etag))"),
        WrMarkerConfirm => s!("writer: the markers go once the manifest naming the pack is published", CS, "PublishTicket { keys: std::mem::take(&mut *self.pending_markers.lock())"),
        WrFlushLock => s!("writer: the manifest commit runs under the volume's flush lock", FL, "pub async fn sync_manifest("),
        ForkSourceGet => s!("fork: GET the source manifest or snapshot, remembering its version", RT, "let fork_source = match snapshot_sequence {"),
        ForkChildPut => s!("fork: PUT the child manifest (create-only), naming the source's packs", RT, "heads.create(&name, tok, born_life, def.clone()"),
        ForkRecheck => s!("fork: read the source again (HEAD; model: GET)", RT, "content_store.head_fork_source(fork_source).await"),
        ForkRollback => s!("fork: delete the child it PUT", RT, "async fn rollback_fork_child"),
        CutSourceGet => s!("cut: read the manifest the snapshot copies (model: the stored head)", CS, "pub async fn get_manifest("),
        CutSnapshotPut => s!("cut: PUT the snapshot manifest, create-only; no collector claim is consulted", CS, "pub async fn put_snapshot("),
        CutFlushLock => s!("cut: the cut holds its head's flush lock from its read to the landing of its root", FL, "The cut's one hold of the lock"),
        PurgeManifest => s!("purge: DELETE the volume's manifest (v5.1: its head), first", RT, "async fn purge_s3_state(&self, name: &str, pool: &str, cs: &ContentStore)"),
        V51RecordPut => s!("v5.1 collector: PUT the pass record, create-only (gc_pass `Next::PutCreate`)", GP, "Next::PutCreate { key }"),
        V51List => s!("v5.1 collector: one LIST page of the phase's prefix (gc_pass `Next::List`)", GP, "Next::List { prefix, continuation: None }"),
        V51Get => s!("v5.1 collector: GET or HEAD one key the phase named (gc_pass `Next::Get`)", GP, "Next::Get { key }"),
        V51Delete => s!("v5.1 collector: one key of a bulk delete (gc_pass `Next::Delete`; the model sends each key as its own DELETE)", GP, "Next::Delete { kind: DelKind::Pack, keys }"),
        V51WriterGet => s!("v5.1 writer: GET the head it commits over (Owned head)", HK, "pub async fn attach<S: HeadStore>"),
        V51SpillPut => s!("v5.1 DynamoDB flush: PUT the `m/` of a manifest over 8 KB, create-only, BEFORE the head CAS that names it (a redo is the same key)", HD, "self.spills.write_m(&at, &req.manifest).await?;"),
        V51SpillGet => s!("v5.1 DynamoDB wake: GET the `m/` the head names (a 404 is `after_404`)", HD, "match objects.get(&ObjectPath::from(key.as_str())).await {"),
        V51SpillReread => s!("v5.1 DynamoDB wake: the head read again after the `m/` answered 404; `ddb_meta::after_404` decides (Lost only if it still names the `m/`)", HD, "match after_404(now, tried) {"),
        V51PairCheck => s!("v5.1 DynamoDB collector: the pairing check at the start of every pass (gc_pass `Next::PairCheck`)", GP, "Next::PairCheck"),
        V51WriterCommit => s!("v5.1 writer: the head CAS that drops packs (published + 1)", HK, "pub fn step_owned<P: OwnedPred>"),
        V51AdderGet => s!("v5.1 flush: GET the head after a refused commit; `restage_plan` decides which blocks are uploaded again (SlotLost)", FL, "let restage = restage_plan(&stored_keys, &local);"),
        V51AdderPackPut => s!("v5.1 flush: PUT the pack at slot published + 1, create-only (a refusal is the same bytes)", CS, "pub async fn put_volume_pack("),
        V51AdderCommit => s!("v5.1 flush: the head CAS naming the new pack (`may_name`: published + 1)", FL, "match handle.commit(crate::head::Commit {"),
        V51CutHead => s!("v5.1 cut: GET the head (W-cut's predecessor, then the recheck read)", CV, "pub fn cut_recheck("),
        V51CutCommit => s!("v5.1 cut: W-cut, an empty commit with its own `published`, asked for by `cut_plan::step`", CP, "(Cut { phase: Phase::Commit, wal, ..c }, Next::Commit)"),
        V51CutSnapshotPut => s!("v5.1 cut: PUT s/{h}/{vol}/{inc}/{seq} create-only, naming the cut commit's packs, asked for by `cut_plan::step`; seq is `cut_slot(W-cut published, WAL counter)`", CP, "(Cut { phase: Phase::Snapshot, slot, hw: cut_hw, failed: 0, ..c }, Next::PutSnapshot { slot })"),
        V51CutTomb => s!("v5.1 cut: the tomb of a refused recheck's snapshot, or of a snapshot PUT given up on (`cut_plan::Phase::Abandon`)", CP, "(Phase::Abandon, Obs::Put) => (ended_exec(c)"),
        V51RetrySnapshotHead => s!("v5.1 owned cut retry: HEAD the snapshot at the owner's marker's slot, under the flush lock", FL, "let there = content_store.head_snapshot_etag("),
        V51RetryTombHead => s!("v5.1 owned cut retry: HEAD the tomb of that snapshot; a tombed one is not answered", FL, "there && !content_store.snapshot_tombed("),
        V51DeleteTomb => s!("v5.1 snapshot delete: PUT the snapshot's tomb, create-only, first (the object is never deleted: the collector removes it)", RT, "cs.put_snapshot_tomb(name, inc, sequence)"),
        V51DeleteSnapIx => s!("v5.1 snapshot delete: DELETE the snapshot's index entry D/ix/{vol}/{inc}/{seq} (a missing entry is success), second, only after the tomb landed", RT, "self.object_store.delete(&path).await"),
        V51TagGet => s!("tag: read the image-index entry of the tag's name (registry::index_image_entry: `promote_plan::index_plan` decides what the write is)", RG, "let existing = get_json_object::<ImageEntry>(object_store.as_ref(), &path).await?;"),
        V51TagPut => s!("tag: the entry write `index_plan` named: create-only, or a conditional replace of a tag entry (a tag never replaces a base)", RG, "IxPlan::Create => Ok(put_json_create(object_store.as_ref(), &path, serde_json::to_vec(entry)?).await?),"),
        V51PromoteRead => s!("promote: the source read, first and recheck: the snapshot, its tomb, the head, the incarnation tomb (`promote_plan::step` Ev::Source / Ev::Recheck)", RT, "fork_source_read(version.as_deref(), &present, source_head)"),
        V51PromoteBasePut => s!("promote: PUT the base, create-only, its trailer naming `promote_plan::trailer_source` of the snapshot read", RT, "promote_plan::trailer_source("),
        V51PromoteBaseGet => s!("promote: GET the base at the name after a refused or ambiguous PUT", RT, "get_base_object(&manifest_name)"),
        V51PromoteIxGet => s!("promote: read the entry of the base's name (the found base's index state, the index write's `index_plan`, the read after an ambiguous write)", RT, "Act::ReadIndex =>"),
        V51PromoteIxPut => s!("promote: the base's image-index entry, create-only, after the recheck", RT, "Act::IndexCas =>"),
        V51PromoteBaseDelete => s!("promote: delete the base this attempt wrote, if it is still the version of its PUT", RT, "Act::Delete(o, guard) =>"),
        V51ForkSnapshotGet => s!("v5.1 fork: the source snapshot, first read and recheck (version compared)", CV, "pub fn sameness"),
        V51ForkTombGet => s!("v5.1 fork: the source snapshot's tomb, first read and recheck", CV, "pub struct SourceRead"),
        V51ForkHeadGet => s!("v5.1 fork: the source volume's head, then its incarnation tomb when absent", CV, "pub enum Head"),
        V51ForkChildPut => s!("v5.1 fork: PUT the child head, Creating, create-only, naming the snapshot's packs", CV, "pub fn copy_verdict("),
        V51ForkLive => s!("v5.1 fork: W-live, the child head CAS to Live after a passed recheck", CV, "Head::Present { inc, purging } => {"),
        V51ForkRollback => s!("v5.1 fork: delete the child head it PUT after a refused recheck", CV, "return Verdict::Refuse(Why::SourceChanged);"),
        V51PurgeGet => s!("v5.1 purge: GET the head", HK, "pub fn decode("),
        V51PurgeClaim => s!("v5.1 purge: the claim, a head CAS to Purging (token MAX)", HK, "pub fn step_fresh("),
        V51PurgeIncTomb => s!("v5.1 purge: the incarnation tomb, create-only, before the head goes", GP, "Fam::IncTomb"),
        V51PurgeHead => s!("v5.1 purge: DELETE the head if it is still the claim", HK, "pub fn delete_fresh("),
        V51ReapGet => s!("v5.1 reaper: GET a head old enough to be stale, judge it Creating (gc_liveness `creating_head_reapable`)", GC, "if !gc_liveness::creating_head_reapable(true, age_ms)"),
        V51ReapDelete => s!("v5.1 reaper: DELETE the head at the version judged (HeadRegister::reap_creating)", GC, "match heads.reap_creating(&name, inc, ver).await {"),
        V51AttachGet => s!("attach: the head read the fence decides on (`attach_seize`); `attach_on` may be handed the read the route already made, which only makes it older", HD, "// attach_on: the read the fence decides on"),
        V51AttachSeize => s!("attach: the seize, one CAS on the version of the read the decision was made on (`step_fresh` Seize); a head that moved is a refused CAS and the attach reads again", HD, "// attach_on: the seize is one CAS on the read's version"),
        WpDecodeIo => s!("write path: the descriptor's FUA bit, decoded on the queue's transport (durability::decode_io)", "glidefs/src/block/ublk/device.rs", "let io = glidefs_kernels::durability::decode_io(transport, iod.op_flags);"),
        WpAdmit => s!("write path: the admission of a write and whether it syncs after (durability::write_admit)", "glidefs/src/block/handler.rs", "match write_admit(facts) {"),
        WpReadVerdict => s!("write path: does the write promote the flushing file's copy of its block (promote::read_verdict)", "glidefs/src/block/write_cache/inner.rs", "match promote::read_verdict(ffp, seen, claimed, require_promotion, reread) {"),
        WpRecheck => s!("write path: the promoter holds its claim and goes on only if the block is still in the state it read (promote::recheck_verdict)", "glidefs/src/block/write_cache/inner.rs", "if !promote::recheck_verdict(seen, phase_of_raw(self.state_map.get(idx))) {"),
        WpPromote => s!("write path: copy the flushing file's block into the active file and make it DIRTY, or leave it (promote::copy_verdict)", "glidefs/src/block/write_cache/inner.rs", "let (verdict, locked) = self.promote_claim.with_claim(idx, token, |live| {"),
        WpLand => s!("write path: the data lands in the active file (the pwrite)", "glidefs/src/block/write_cache/write.rs", "let landed = promoted.land(|| {"),
        WpMark => s!("write path: the block is marked DIRTY (flush_kernel::step Write); `fresh` is whether this CAS made it so", "glidefs/src/block/write_cache/write.rs", "let fresh = self.inner.transition_to_dirty(idx);"),
        WpAppendNeeded => s!("write path: does the write owe a WAL record (write_order::append_needed over the obligation counter)", "glidefs/src/block/write_cache/write.rs", "if glidefs_kernels::write_order::append_needed(fresh, in_flight) {"),
        WpAppend => s!("write path: the WAL append (not synced)", "glidefs/src/block/write_cache/write.rs", "self.inner.wal.append_batch(&mut batch).and_then"),
        WpSettle => s!("write path: the obligation is released by a successful append (write_order::obligation_after)", "glidefs/src/block/write_cache/write.rs", "unlogged.settle(appended.is_ok());"),
        WpArrive => s!("FLUSH: a caller arrives at the group commit and takes the number of the flush that covers it (GroupState::arrive)", "glidefs/src/block/write_cache/flush.rs", "let need = st.arrive();"),
        WpVerdict => s!("FLUSH: the group commit's verdict for a caller (GroupState::verdict)", "glidefs/src/block/write_cache/flush.rs", "match st.verdict(need) {"),
        WpStart => s!("FLUSH: the caller that leads starts the next flush (GroupState::start)", "glidefs/src/block/write_cache/flush.rs", "if st.start().is_none() {"),
        WpEnd => s!("FLUSH: the flush ends, with its result (GroupState::end)", "glidefs/src/block/write_cache/flush.rs", "g.lock().end(matches!(r, Ok(Ok(()))));"),
        WpFlushPlan => s!("FLUSH: what the flush syncs (durability::flush_plan), under the rotation gate", "glidefs/src/block/write_cache/flush.rs", "let plan = flush_plan("),
        WpSyncActive => s!("FLUSH: fsync the active data file", "glidefs/src/block/write_cache/flush.rs", "df.sync_all()?;"),
        WpSyncRotated => s!("FLUSH: fsync the rotated file if it holds unsynced acknowledged writes", "glidefs/src/block/write_cache/flush.rs", "rotated.sync_all()?;"),
        WpMarker => s!("FLUSH: append the marker over every record whose data the syncs made durable (durability::flush_marker)", "glidefs/src/block/write_cache/flush.rs", "self.inner.wal.append_marker(next_seq)?;"),
        WpWalSync => s!("FLUSH: fsync the WAL (counted as begun before the fdatasync, as done after)", "glidefs/src/block/write_cache/flush.rs", "self.inner.wal.sync()?;"),
        WpDirSync => s!("FLUSH: fsync the directory when a change of it is unsynced", "glidefs/src/block/write_cache/flush.rs", "self.inner.sync_cache_dir(dir_epoch)?;"),
        WpOwedAck => s!("write path: a write that owes a sync is acknowledged only if the sync was (durability::owed_ack)", "glidefs/ublk-core/src/zc.rs", "glidefs_kernels::durability::owed_ack(res, ok)"),
        WpGetHead => s!("flush cycle: the head is read and any commit that may have landed unanswered is settled before a pack is named", "glidefs/src/block/write_cache/flush.rs", "self.resolve_head().await?;"),
        WpRotVerdict => s!("rotation: under the write lock, the kernel's verdict over the flushing file and the directory epochs (flushing_file::rotate_verdict): refuse, sync the directory first, or rotate", "glidefs/src/block/write_cache/flush.rs", "match rotate_verdict("),
        WpRotSync => s!("rotation: the directory fsync before the marker is rewritten, when a directory change is unsynced; a failure ends the flush (counted, returned)", "glidefs/src/block/write_cache/flush.rs", "if let Err(e) = self.inner.sync_cache_dir(dir_epoch) {"),
        WpRotMarker => s!("rotation: the boundary sequence is written and synced before the rename, under the data-file write lock", "glidefs/src/block/write_cache/flush.rs", "let rotation_seq = self.inner.sequence.current();"),
        WpRename => s!("rotation: the active file is renamed to the flushing file and a new one created", "glidefs/src/block/write_cache/flush.rs", "if let Err(e) = std::fs::rename(&active_path, &flushing_path) {"),
        WpClaim => s!("rotation: every DIRTY block is claimed (DIRTY to SYNCING, flush_kernel::step Claim)", "glidefs/src/block/write_cache/flush.rs", "if self.inner.transition_dirty_to_syncing(idx) {"),
        WpRotDir => s!("rotation: the directory fsync after the rename, best effort", "glidefs/src/block/write_cache/flush.rs", "if let Err(e) = self.inner.sync_cache_dir(rotation_epoch) {"),
        WpNeedsPut => s!("flush cycle: the manifest is PUT when the flush staged a pack (manifest_cover::needs_put)", "glidefs/src/block/write_cache/flush.rs", "let needs_put = glidefs_kernels::manifest_cover::needs_put("),
        WpCovered => s!("flush cycle: blocks are evicted only when no PUT was needed or it landed (manifest_cover::covered)", "glidefs/src/block/write_cache/flush.rs", "let manifest_covers = glidefs_kernels::manifest_cover::covered(needs_put, put_landed);"),
        WpEvict => s!("flush cycle: SYNCING to NOT_PRESENT only when the manifest names the packs (flush_kernel::step Evict)", "glidefs/src/block/write_cache/flush.rs", "if !self.inner.evict_synced(&drained, chunk_index, manifest_covers) {"),
        WpRequeue => s!("failed flush: the blocks still SYNCING are copied back to the active file and given back (flush_kernel::step Requeue)", "glidefs/src/block/write_cache/flush.rs", "let (recovered, stranded) = self.requeue_claimed(&give_back);"),
        WpCkSnapshot => s!("checkpoint: the sequence and the eviction count are read before the state map is", "glidefs/src/block/write_cache/inner.rs", "let covered_seq = self.sequence.current();"),
        WpCkData => s!("checkpoint: the data a snapshot names DIRTY is synced first (durability::checkpoint_data_plan)", "glidefs/src/block/write_cache/inner.rs", "let plan = glidefs_kernels::durability::checkpoint_data_plan("),
        WpCkRename => s!("checkpoint: the `.meta` is renamed into place (a directory change)", "glidefs/src/block/write_cache/inner.rs", "crate::block::local_tmp::commit(&self.config.cache_dir, tmp, path)?;"),
        WpCkDir => s!("checkpoint: the directory fsync after the rename; a failure is logged and the checkpoint goes on", "glidefs/src/block/write_cache/inner.rs", "if let Err(e) = self.sync_cache_dir(rename_epoch) {"),
        WpCkEpoch => s!("checkpoint: the evictions the `.meta` now names", "glidefs/src/block/write_cache/inner.rs", "self.checkpointed_epoch.fetch_max(evicted_at_snapshot, Ordering::AcqRel);"),
        WpCkTruncate => s!("checkpoint: the WAL is emptied only when durability::checkpoint_verdict says Truncate", "glidefs/src/block/write_cache/flush.rs", ".truncate_if(|| verdict(rename_epoch, covered_seq) == Ckpt::Truncate)?;"),
        WpRetire => s!("flush cycle: the kernel's verdict on the flushing file (flushing_file::unlink_verdict)", "glidefs/src/block/write_cache/flush.rs", "let mut verdict = self.flushing_file_verdict();"),
        WpRetireSync => s!("flush cycle: copies from the flushing file are made durable before it goes", "glidefs/src/block/write_cache/flush.rs", "match crate::task::spawn_blocking_named(\"sync-data\", move || inner.sync_data()).await {"),
        WpUnlink => s!("flush cycle: the flushing file is unlinked (a directory change)", "glidefs/src/block/write_cache/flush.rs", "match tokio::fs::remove_file(self.inner.config.flushing_path()).await {"),
        WpFloor => s!("recovery: the WAL sequence from which replay starts (durability::replay_floor)", "glidefs/src/block/write_cache/init.rs", "let wal_min_seq = glidefs_kernels::durability::replay_floor("),
        WpReplay => s!("recovery: the WAL is replayed after a power loss; every record is judged and only those below a durable marker mark their block", "glidefs/src/block/write_cache/init.rs", "let replay = match Wal::replay_outcome(&wal_path, wal_min_seq, !in_successor_passive_mode) {"),
        WpRecordVerdict => s!("recovery: one WAL record's verdict, torn or corrupt (durability::wal_record_verdict)", "glidefs/src/block/wal.rs", "let judged = wal_record_verdict("),
        WpReplayAction => s!("recovery: whether a replayed record marks its block (durability::replay_action)", "glidefs/src/block/wal.rs", "match replay_action(false, rec.entry.sequence, out.trusted_below, power_loss) {"),
        WpRecoverPlan => s!("recovery: the plan (durability::recover_plan): refuse a corrupt WAL, copy back and sync before the unlink", "glidefs/src/block/write_cache/init.rs", "let plan = match glidefs_kernels::durability::recover_plan("),
        WpWalMark => s!("recovery: a block the WAL names after the `.meta` is DIRTY (flushing_file::recovered_phase)", "glidefs/src/block/write_cache/init.rs", "let target = crate::block::block_map::raw_of_phase(recovered_phase("),
        WpRewrite => s!("recovery: the WAL is rewritten with the records recovery trusts, over a marker, once their data is synced", "glidefs/src/block/write_cache/init.rs", "if plan.rewrite_wal() {"),
        WpRecopy => s!("recovery: copy a block from the flushing file or keep the active file's (flushing_file::recopy_verdict)", "glidefs/src/block/write_cache/init.rs", "match recopy_verdict("),
        WpFinishSync => s!("recovery: the copied blocks are synced before the flushing file goes", "glidefs/src/block/write_cache/inner.rs", "if plan.sync_data_before_unlink() {"),
        WpFinishDir => s!("recovery: the directory is synced before the flushing file goes", "glidefs/src/block/write_cache/inner.rs", "if plan.sync_dir_before_unlink() {"),
        WpFinishUnlink => s!("recovery: the flushing file is unlinked", "glidefs/src/block/write_cache/inner.rs", "if plan.unlink() {"),
        WpCrash => s!("power is lost: what an fsync did not cover may be absent or torn (E-powerloss)", "kernels/src/durability.rs", "E-powerloss: bytes not covered by an fsync"),
        // the handoff sites are described by `handoff_sites::info`, answered above
        _ => unreachable!("a site without a row"),
    }
}

impl Site {
    pub fn id(&self) -> String {
        format!("{self:?}")
    }
}

pub const ALL: &[Site] = &{
    use Site::*;
    [
        GcListChunks, GcScanAfter, GcListHeads, GcGetHead, GcListSnapshots, GcGetSnapshot, GcListManifests, GcGetManifest,
        GcAction, GcClockGet, GcBaseClaimGet, GcBaseClaimReap, WrClockGet, Tick, GcMarkersList, GcMarkerStampGet, GcMarkerReclaimable, GcClaimPut, GcClaimTakeBack,
        GcReclaimMarkerDelete, GcDeleteDecision, GcDeletePack, GcClearClaim, GcRecordPut, GcRecordGet, GcRecordDelete, WrMarkerPut, WrPackPut, WrPackProbe, WrMultipartStart,
        WrMultipartComplete, WrClaimsList, WrPackHead, WrMarkerRelease, WrManifestGet, WrManifestPut, WrBaseClaimPut, WrBlessSlotGet, WrBlessPut, WrMarkerConfirm,
        WrFlushLock, ForkSourceGet, ForkChildPut, ForkRecheck, ForkRollback, CutSourceGet, CutSnapshotPut, CutFlushLock, PurgeManifest,
        V51RecordPut, V51List, V51Get, V51Delete, V51WriterGet, V51WriterCommit, V51SpillPut, V51SpillGet, V51SpillReread, V51PairCheck, V51AdderGet, V51AdderPackPut, V51AdderCommit, V51CutHead, V51CutCommit,
        V51CutSnapshotPut, V51CutTomb, V51RetrySnapshotHead, V51RetryTombHead, V51DeleteTomb, V51DeleteSnapIx, V51TagGet, V51TagPut, V51PromoteRead, V51PromoteBasePut, V51PromoteBaseGet, V51PromoteIxGet, V51PromoteIxPut,
        V51PromoteBaseDelete, V51ForkSnapshotGet, V51ForkTombGet, V51ForkHeadGet, V51ForkChildPut, V51ForkLive, V51ForkRollback,
        V51PurgeGet, V51PurgeClaim, V51PurgeIncTomb, V51PurgeHead, V51ReapGet, V51ReapDelete, V51AttachGet, V51AttachSeize,
        HoWriteEnter, HoWalAppend, HoGuestFlush, HoPackEnter, HoPackCommit, HoProcessDies, HoPowerLoss, HoDiskLoss, HoDrain, HoColdOpen, HoSpawn, HoRecvHello, HoRecvReady, HoEarlyAbort, HoCut, HoCutTimeout, HoFlushSync, HoFreezeVerdict, HoSendCutover, HoCutoverStep, HoSendPd, HoRecvAlive, HoAliveFail, HoSendCommit, HoReap, HoRevive, HoFinishReap, HoEnd, HoExit, HoSendHello, HoWalClaim, HoSendReady, HoRecvCutover, HoRecvPd, HoReplayTail, HoTakeoverVerdict, HoRecoverDevices, HoSendAlive, HoRecvCommit, HoNoCommit, HoSuccessorErr,
        WpDecodeIo, WpAdmit, WpReadVerdict, WpRecheck, WpPromote, WpLand, WpMark, WpAppendNeeded, WpAppend, WpSettle, WpArrive, WpVerdict, WpStart, WpEnd, WpFlushPlan, WpSyncActive, WpSyncRotated, WpMarker, WpWalSync, WpDirSync, WpOwedAck, WpGetHead, WpRotVerdict, WpRotSync, WpRotMarker, WpRename, WpClaim, WpRotDir, WpNeedsPut, WpCovered, WpEvict, WpRequeue, WpCkSnapshot, WpCkData, WpCkRename, WpCkDir, WpCkEpoch, WpCkTruncate, WpRetire, WpRetireSync, WpUnlink, WpFloor, WpReplay, WpRecordVerdict, WpReplayAction, WpRecoverPlan, WpWalMark, WpRewrite, WpRecopy, WpFinishSync, WpFinishDir, WpFinishUnlink, WpCrash,
    ]
};

/// The repository root (the models crate is `<root>/models`).
pub fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("..")
}

/// The 1-based line of the first line of `file` that contains `anchor`.
pub fn line_of(file: &str, anchor: &str) -> Option<usize> {
    let text = std::fs::read_to_string(root().join(file)).ok()?;
    text.lines().position(|l| l.contains(anchor)).map(|i| i + 1)
}

/// The generated doc.
pub fn render() -> Result<String, String> {
    let mut out = String::from(
        "# Model correspondence\n\nGenerated by `UPDATE_CORRESPONDENCE=1 cargo test -p glidefs-models --test correspondence`; the test fails when this file\nis stale or an anchor is gone. Each row: a step an actor takes in the models (`models/src/gc.rs`) -> the production call it stands for.\n\n| step | what it stands for | production site |\n|---|---|---|\n",
    );
    for s in ALL {
        let i = info(*s);
        let line = line_of(i.file, i.anchor).ok_or_else(|| format!("{}: anchor `{}` is not in {}", s.id(), i.anchor, i.file))?;
        out.push_str(&format!("| `{}` | {} | `{}:{}` |\n", s.id(), i.what, i.file, line));
    }
    Ok(out)
}
