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
    GcListSnapshots,
    GcGetSnapshot,
    GcListManifests,
    GcGetManifest,
    GcAction,
    GcMarkersList,
    GcMarkerStampGet,
    GcMarkerDefGet,
    GcMarkerReclaimable,
    GcClaimPut,
    GcClaimTakeBack,
    GcReclaimMarkerDelete,
    GcDeleteDecision,
    GcDeletePack,
    GcClearClaim,
    GcEpochGet,
    GcClockGet,
    GcBaseClaimGet,
    GcBaseClaimReap,
    WrClockGet,
    Tick,
    GcRelistList,
    GcReread,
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
    CutEpochPut,
    CutTakeBack,
    // purge
    PurgeManifest,
    PurgeDef,
    // layout v5.1 (`v51.rs`)
    V51RecordPut,
    V51List,
    V51Get,
    V51Delete,
    V51WriterGet,
    V51WriterCommit,
    V51AdderGet,
    V51AdderPackPut,
    V51AdderCommit,
    V51CutHead,
    V51CutCommit,
    V51CutSnapshotPut,
    V51CutTomb,
    V51DeleteTomb,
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
const CV: &str = "kernels/src/copy_verdict.rs";
const CP: &str = "kernels/src/cut_plan.rs";
const RG: &str = "glidefs/src/block/registry.rs";
const FL: &str = "glidefs/src/block/write_cache/flush.rs";

macro_rules! s {
    ($what:expr, $file:expr, $anchor:expr) => {
        SiteInfo {
            what: $what,
            file: $file,
            anchor: $anchor,
        }
    };
}

pub fn info(s: Site) -> SiteInfo {
    use Site::*;
    match s {
        GcListChunks => s!(
            "collector: LIST chunks/ (packs and markers, one listing), pages",
            GC,
            "let mut stream = content_store.object_store().list(Some(&chunks_prefix));"
        ),
        GcScanAfter => s!(
            "collector: the next root class to scan, from the kernel (gc_liveness::scan_after)",
            GC,
            "while let Some(root) = gc_liveness::scan_after(gc_liveness::Kind::Pack, prev) {"
        ),
        GcListSnapshots => s!(
            "collector: LIST snapshots/, pages",
            GC,
            ".list(Some(&snap_prefix))"
        ),
        GcGetSnapshot => s!(
            "collector: GET one listed snapshot (16 wide, any order)",
            GC,
            "failed to fetch snapshot manifest {}"
        ),
        GcListManifests => s!(
            "collector: LIST manifests/, pages",
            GC,
            ".list(Some(&manifests_prefix))"
        ),
        GcGetManifest => s!(
            "collector: GET one listed manifest (16 wide, any order); 404 = vanished, skipped",
            GC,
            "manifest disappeared during GC"
        ),
        GcAction => s!(
            "collector: the first-scan decision for a listed pack (gc_liveness::gc_action)",
            GC,
            "let action = gc_liveness::gc_action("
        ),
        GcMarkersList => s!(
            "collector: LIST the markers on one pack key (markers_block)",
            GC,
            "content_store.list_markers(chunk_idx, pack_id).await?"
        ),
        GcMarkerStampGet => s!(
            "collector: GET the marker holder's volume manifest for its fence stamp",
            GC,
            "content_store.get_manifest(&volume).await?"
        ),
        GcMarkerDefGet => s!(
            "collector: read the holder volume's definition (HEAD; model: GET)",
            GC,
            "definition_of(content_store.object_store().head(&def).await)"
        ),
        GcMarkerReclaimable => s!(
            "collector: may this marker be removed (gc_liveness::marker_reclaimable)",
            GC,
            "marker_reclaimable_at(stamp, holder, definition, (generation, lease), now_ms())"
        ),
        GcClaimPut => s!(
            "collector: PUT its own claim, create-only",
            GC,
            "content_store.claim_pack(chunk_idx, pack_id, token).await"
        ),
        GcClaimTakeBack => s!(
            "collector: a claim PUT that errored may have landed: DELETE it",
            CS,
            "self.take_back(&path, \"pack claim\").await;"
        ),
        GcReclaimMarkerDelete => s!(
            "collector: DELETE a reclaimable marker",
            GC,
            "content_store.delete_reclaimable_markers("
        ),
        GcDeleteDecision => s!(
            "collector: delete or release after the second scan (gc_liveness::delete_decision)",
            GC,
            "gc_liveness::delete_decision(own_claim, blocking, listed.in_manifest, listed.in_snapshot, complete2)"
        ),
        GcDeletePack => s!(
            "collector: DELETE the pack (an error is logged; the own claim goes either way)",
            GC,
            "content_store.delete_decided_packs("
        ),
        GcClearClaim => s!(
            "collector: DELETE its own claim",
            GC,
            "content_store.clear_own_claims(&own, token).await"
        ),
        GcBaseClaimGet => s!(
            "collector: GET the base name of a scratch whose marker is reclaimable, before reclaiming it (promote_base::reap_verdict)",
            CS,
            "match reap_verdict(slot_of(&existing, &[]), token) {"
        ),
        GcBaseClaimReap => s!(
            "collector: DELETE the scratch's claim on its base name, If-Match the version read, BEFORE its markers go",
            CS,
            "if self.delete_base_if(cd.as_ref(), name, glidefs_kernels::promote_plan::Guard::IfEtag, &etag).await? {"
        ),
        GcClockGet => s!(
            "collector: read the wall clock for a scratch marker's reclaim decision (gc_liveness::marker_reclaimable_at)",
            GC,
            "pub(crate) use crate::block::lease::now_ms;"
        ),
        WrClockGet => s!(
            "bless: read the wall clock and ask the kernel whether the scratch's token is expired, before the base is published (bless_may_publish_at)",
            RT,
            "Self::bless_may_publish_at(name, cache.held_token().0, crate::block::lease::now_ms())"
        ),
        Tick => s!(
            "the wall clock advances (no production line: time passes; the reads are `now_ms()`)",
            LS,
            "fn now_ms"
        ),
        GcEpochGet => s!(
            "collector: read the copy epoch (before the second scan's first LIST, and again after its last read)",
            GC,
            "match content_store.copy_epoch().await {"
        ),
        GcRelistList => s!(
            "collector: LIST manifests/ again after the last read (gc_hop::relist_next decides what follows)",
            GC,
            "let listed = match list_manifests(content_store).await {"
        ),
        GcReread => s!(
            "collector: GET a manifest the re-LIST shows and the pass has not read at that version (gc_hop::needs_reread)",
            GC,
            "read_manifest(&store, &location, &name).await.map(|r| (name, r))"
        ),
        WrMarkerPut => s!(
            "writer: PUT the pending-publish marker before the first byte of the pack",
            CS,
            "let marker = self.put_marker(chunk_idx, id, owner).await?;"
        ),
        WrPackPut => s!(
            "writer: PUT the pack, create-only",
            CS,
            "let result = self.object_store.put_opts(path, payload.clone(), opts.clone()).await;"
        ),
        WrPackProbe => s!(
            "writer: \"already exists\": HEAD the key, then pack_put::after_exists decides (stored, create again, fail)",
            CS,
            "match after_exists(probe, failed) {"
        ),
        WrMultipartStart => s!(
            "writer: a large pack starts a multipart upload (nothing visible)",
            CS,
            ".put_multipart_opts(path, PutMultipartOptions::default())"
        ),
        WrMultipartComplete => s!(
            "writer: the multipart completion is the step that makes the pack appear",
            CS,
            "let finish_result = writer.finish().await;"
        ),
        WrClaimsList => s!(
            "writer: LIST the claims standing on the pack key",
            CS,
            "let claim = match self.claims_standing(chunk_idx, id).await {"
        ),
        WrPackHead => s!(
            "writer: HEAD the pack after the claims listing; gc_liveness::head_verdict decides (commit, upload again, give up)",
            CS,
            "match head_verdict(present, absent) {"
        ),
        WrMarkerRelease => s!(
            "writer: DELETE its marker (a failed upload, a claimed key)",
            CS,
            "async fn release_marker(&self, marker: ObjectPath) {"
        ),
        WrManifestGet => s!(
            "writer: GET the head manifest it last wrote or adopted (model: the stored head)",
            CS,
            "pub async fn get_manifest_object("
        ),
        WrManifestPut => s!(
            "writer: PUT the manifest naming the pack, If-Match the version read",
            CS,
            "pub async fn put_manifest(&self, name: &str, data: Vec<u8>, expected_etag: Option<&str>)"
        ),
        WrBaseClaimPut => s!(
            "bless: PUT its claim on the base name, create-only, before it uploads anything (promote_base::claim_verdict)",
            CS,
            "Claim::Create => match self.publish_manifest(name, super::base_trailer::claim_bytes(token)"
        ),
        WrBlessSlotGet => s!(
            "bless: GET what the base name holds (a claim or a base) before the publish; promote_base::bless_put decides",
            CS,
            "pub async fn get_bless_slot("
        ),
        WrBlessPut => s!(
            "bless: PUT the base If-Match the claim it holds (promote_base::Put::IfMatchClaim); the store refuses it once the claim is deleted",
            CS,
            "Put::IfMatchClaim => Some(ManifestSeen::read(true, etag))"
        ),
        WrMarkerConfirm => s!(
            "writer: the markers go once the manifest naming the pack is published",
            CS,
            "PublishTicket { keys: std::mem::take(&mut *self.pending_markers.lock())"
        ),
        WrFlushLock => s!(
            "writer: the manifest commit runs under the volume's flush lock",
            FL,
            "pub async fn sync_manifest("
        ),
        ForkSourceGet => s!(
            "fork: GET the source manifest or snapshot, remembering its version",
            RT,
            "let fork_source = match snapshot_sequence {"
        ),
        ForkChildPut => s!(
            "fork: PUT the child manifest (create-only), naming the source's packs",
            RT,
            "heads.create(&name, tok, born_life, def.clone(), bytes.into(), holder_of(who)?).await"
        ),
        ForkRecheck => s!(
            "fork: read the source again (HEAD; model: GET)",
            RT,
            "content_store.head_fork_source(fork_source).await"
        ),
        ForkRollback => s!(
            "fork: delete the child it PUT",
            RT,
            "async fn rollback_fork_child"
        ),
        CutSourceGet => s!(
            "cut: read the manifest the snapshot copies (model: the stored head)",
            CS,
            "pub async fn get_manifest("
        ),
        CutSnapshotPut => s!(
            "cut: PUT the snapshot manifest, create-only; no collector claim is consulted",
            CS,
            "pub async fn put_snapshot("
        ),
        CutFlushLock => s!(
            "cut: the cut holds its head's flush lock from its read to its epoch bump",
            FL,
            "The cut's one hold of the lock"
        ),
        CutEpochPut => s!(
            "cut: the copy epoch moves once the snapshot has landed, before the lock is released (gc_hop::epoch_token)",
            CS,
            "pub async fn note_copy(&self)"
        ),
        CutTakeBack => s!(
            "cut: a bump that fails takes the landed snapshot back, and the cut is not acknowledged",
            CS,
            "pub async fn take_back_snapshot("
        ),
        PurgeManifest => s!(
            "purge: DELETE the volume's manifest (v5.1: its head), first",
            RT,
            "async fn purge_s3_state(&self, name: &str, pool: &str, cs: &ContentStore)"
        ),
        V51RecordPut => s!(
            "v5.1 collector: PUT the pass record, create-only (gc_pass `Next::PutCreate`)",
            GP,
            "Next::PutCreate { key }"
        ),
        V51List => s!(
            "v5.1 collector: one LIST page of the phase's prefix (gc_pass `Next::List`)",
            GP,
            "Next::List { prefix, continuation: None }"
        ),
        V51Get => s!(
            "v5.1 collector: GET or HEAD one key the phase named (gc_pass `Next::Get`)",
            GP,
            "Next::Get { key }"
        ),
        V51Delete => s!(
            "v5.1 collector: one key of a bulk delete (gc_pass `Next::Delete`; the model sends each key as its own DELETE)",
            GP,
            "Next::Delete { kind: DelKind::Pack, keys }"
        ),
        V51WriterGet => s!(
            "v5.1 writer: GET the head it commits over (Owned head)",
            HK,
            "pub async fn attach<S: HeadStore>"
        ),
        V51WriterCommit => s!(
            "v5.1 writer: the head CAS that drops packs (published + 1)",
            HK,
            "pub fn step_owned<P: OwnedPred>"
        ),
        V51AdderGet => s!(
            "v5.1 flush: GET the head after a refused commit; `restage_plan` decides which blocks are uploaded again (SlotLost)",
            FL,
            "let restage = restage_plan(&stored_keys, &local);"
        ),
        V51AdderPackPut => s!(
            "v5.1 flush: PUT the pack at slot published + 1, create-only (a refusal is the same bytes)",
            CS,
            "pub async fn put_volume_pack("
        ),
        V51AdderCommit => s!(
            "v5.1 flush: the head CAS naming the new pack (`may_name`: published + 1)",
            FL,
            "match handle.commit(crate::head::Commit {"
        ),
        V51CutHead => s!(
            "v5.1 cut: GET the head (W-cut's predecessor, then the recheck read)",
            CV,
            "pub fn cut_recheck("
        ),
        V51CutCommit => s!(
            "v5.1 cut: W-cut, an empty commit with its own `published`, asked for by `cut_plan::step`",
            CP,
            "pub fn step("
        ),
        V51CutSnapshotPut => s!(
            "v5.1 cut: PUT s/{h}/{vol}/{inc}/{seq} create-only, naming the cut commit's packs, asked for by `cut_plan::step`; seq is `cut_slot(W-cut published, WAL counter)`",
            CP,
            "pub fn step("
        ),
        V51CutTomb => s!(
            "v5.1 cut: a refused recheck tombs the snapshot",
            CV,
            "if ver == c.ver { Verdict::Commit } else { Verdict::Refuse(Why::CutHeadMoved) }"
        ),
        V51DeleteTomb => s!(
            "v5.1 snapshot delete: PUT the snapshot's tomb, create-only, first (the object is never deleted: the collector removes it)",
            RT,
            "cs.put_snapshot_tomb(name, inc, sequence)"
        ),
        V51TagGet => s!(
            "tag: read the image-index entry of the tag's name (registry::index_image_entry: `promote_plan::index_plan` decides what the write is)",
            RG,
            "pub async fn index_image_entry("
        ),
        V51TagPut => s!(
            "tag: the entry write `index_plan` named: create-only, or a conditional replace of a tag entry (a tag never replaces a base)",
            RG,
            "pub async fn index_image_entry("
        ),
        V51PromoteRead => s!(
            "promote: the source read, first and recheck: the snapshot, its tomb, the head, the incarnation tomb (`promote_plan::step` Ev::Source / Ev::Recheck)",
            RT,
            "fork_source_read(version.as_deref(), &present, source_head)"
        ),
        V51PromoteBasePut => s!(
            "promote: PUT the base, create-only, its trailer naming `promote_plan::trailer_source` of the snapshot read",
            RT,
            "promote_plan::trailer_source("
        ),
        V51PromoteBaseGet => s!(
            "promote: GET the base at the name after a refused or ambiguous PUT",
            RT,
            "get_base_object(&manifest_name)"
        ),
        V51PromoteIxGet => s!(
            "promote: read the entry of the base's name (the found base's index state, the index write's `index_plan`, the read after an ambiguous write)",
            RT,
            "Act::ReadIndex =>"
        ),
        V51PromoteIxPut => s!(
            "promote: the base's image-index entry, create-only, after the recheck",
            RT,
            "Act::IndexCas =>"
        ),
        V51PromoteBaseDelete => s!(
            "promote: delete the base this attempt wrote, if it is still the version of its PUT",
            RT,
            "Act::Delete(o, guard) =>"
        ),
        V51ForkSnapshotGet => s!(
            "v5.1 fork: the source snapshot, first read and recheck (version compared)",
            CV,
            "pub fn sameness"
        ),
        V51ForkTombGet => s!(
            "v5.1 fork: the source snapshot's tomb, first read and recheck",
            CV,
            "pub struct SourceRead"
        ),
        V51ForkHeadGet => s!(
            "v5.1 fork: the source volume's head, then its incarnation tomb when absent",
            CV,
            "pub enum Head"
        ),
        V51ForkChildPut => s!(
            "v5.1 fork: PUT the child head, Creating, create-only, naming the snapshot's packs",
            CV,
            "pub fn copy_verdict("
        ),
        V51ForkLive => s!(
            "v5.1 fork: W-live, the child head CAS to Live after a passed recheck",
            CV,
            "Head::Present { inc, purging } => {"
        ),
        V51ForkRollback => s!(
            "v5.1 fork: delete the child head it PUT after a refused recheck",
            CV,
            "return Verdict::Refuse(Why::SourceChanged);"
        ),
        V51PurgeGet => s!("v5.1 purge: GET the head", HK, "pub fn decode("),
        V51PurgeClaim => s!(
            "v5.1 purge: the claim, a head CAS to Purging (token MAX)",
            HK,
            "pub fn step_fresh("
        ),
        V51PurgeIncTomb => s!(
            "v5.1 purge: the incarnation tomb, create-only, before the head goes",
            GP,
            "Fam::IncTomb"
        ),
        V51PurgeHead => s!(
            "v5.1 purge: DELETE the head if it is still the claim",
            HK,
            "pub fn delete_fresh("
        ),
        V51ReapGet => s!(
            "v5.1 reaper: GET a head old enough to be stale, judge it Creating (gc_liveness `creating_head_reapable`)",
            GC,
            "if !gc_liveness::creating_head_reapable(true, age_ms)"
        ),
        V51ReapDelete => s!(
            "v5.1 reaper: DELETE the head at the version judged (HeadRegister::reap_creating)",
            GC,
            "match heads.reap_creating(&name, inc, ver).await {"
        ),
        PurgeDef => s!(
            "purge: DELETE the export definition, last (the retry handle)",
            RT,
            "self.delete_export_definition("
        ),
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
        GcListChunks,
        GcScanAfter,
        GcListSnapshots,
        GcGetSnapshot,
        GcListManifests,
        GcGetManifest,
        GcAction,
        GcClockGet,
        GcBaseClaimGet,
        GcBaseClaimReap,
        WrClockGet,
        Tick,
        GcMarkersList,
        GcMarkerStampGet,
        GcMarkerDefGet,
        GcMarkerReclaimable,
        GcClaimPut,
        GcClaimTakeBack,
        GcReclaimMarkerDelete,
        GcDeleteDecision,
        GcDeletePack,
        GcClearClaim,
        GcEpochGet,
        GcRelistList,
        GcReread,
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
        ForkSourceGet,
        ForkChildPut,
        ForkRecheck,
        ForkRollback,
        CutSourceGet,
        CutSnapshotPut,
        CutFlushLock,
        CutEpochPut,
        CutTakeBack,
        PurgeManifest,
        PurgeDef,
        V51RecordPut,
        V51List,
        V51Get,
        V51Delete,
        V51WriterGet,
        V51WriterCommit,
        V51AdderGet,
        V51AdderPackPut,
        V51AdderCommit,
        V51CutHead,
        V51CutCommit,
        V51CutSnapshotPut,
        V51CutTomb,
        V51DeleteTomb,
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
        let line = line_of(i.file, i.anchor)
            .ok_or_else(|| format!("{}: anchor `{}` is not in {}", s.id(), i.anchor, i.file))?;
        out.push_str(&format!(
            "| `{}` | {} | `{}:{}` |\n",
            s.id(),
            i.what,
            i.file,
            line
        ));
    }
    Ok(out)
}
