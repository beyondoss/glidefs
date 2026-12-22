//! The production line of each step of `handoff.rs` (the `Ho*` sites of `correspondence::Site`). One row per production line.
use crate::correspondence::{Site, SiteInfo};

const PR: &str = "glidefs/src/handoff/predecessor.rs";
const CO: &str = "glidefs/src/handoff/coordinator.rs";
const SU: &str = "glidefs/src/handoff/successor.rs";
const GT: &str = "glidefs/src/handoff/gate.rs";
const WL: &str = "glidefs/src/block/wal.rs";
const FL: &str = "glidefs/src/block/write_cache/flush.rs";
const SV: &str = "glidefs/src/cli/server.rs";
const HD: &str = "glidefs/src/head.rs";
const RO: &str = "glidefs/src/block/router.rs";
const AP: &str = "glidefs/src/block/api.rs";
const CR: &str = "glidefs/src/handoff/strategy/crh.rs";

macro_rules! s {
    ($what:expr, $file:expr, $anchor:expr) => {
        Some(SiteInfo { what: $what, file: $file, anchor: $anchor })
    };
}

pub fn info(s: Site) -> Option<SiteInfo> {
    use Site::*;
    match s {
        HoWriteEnter => s!("guest write reaches a daemon: the write gate admits it (handoff_phase::enter) and counts it in flight", GT, "pub fn enter(&self) -> Result<WriteGuard"),
        HoWalAppend => s!("the write completes: its WAL record is appended and the guest is acknowledged (the guard drops: handoff_phase::exit)", WL, "pub fn append_batch(&self, buf: &mut [u8]) -> io::Result<()> {"),
        HoGuestFlush => s!("guest FLUSH: the WAL is fsynced and every write acknowledged so far is durable", WL, "pub fn sync(&self, door: &LocalSync) -> io::Result<()> {"),
        HoPackEnter => s!("a flush cycle (any PUT sequence) enters the cache's flush gate (handoff_phase::flush_enter)", FL, "let _put = self.inner.flush_gate.enter().map_err(|_| CacheError::HandoffInProgress)?;"),
        HoPackCommit => s!("the flush cycle commits the head with a conditional PUT on the etag of the version the writer holds: a stale holder is refused (the store's If-Match, `metastore::Cas::Precondition`; the compare is the store's, not a decision of ours)", HD, "match self.store.put_if(self.key, &etag, bytes).await {"),
        HoProcessDies => s!("environment: a process is killed or crashes at any step; its flocks release and its ublk device quiesces (no production line: the process entry)", SV, "pub async fn run_server_as_successor(socket_path: PathBuf)"),
        HoPowerLoss => s!("environment: a power loss drops every byte not fsynced and every process (no production line: the WAL open recovery runs)", WL, "pub(crate) fn open(self) -> io::Result<Wal> {"),
        HoDiskLoss => s!("environment: the node or its SSD is lost, with every process and every byte not published; the attach id the directory held goes with it (no production line: the cache directory is empty at the next open)", FL, "fn persist_attach_id("),
        HoDrain => s!("a clean detach: the drain published every dirty block, so the head's writer mark is cleared (a later fresh attach proceeds)", FL, "match handle.clear_mark(held).await {"),
        HoColdOpen => s!("a supervisor restart or a wake's create: a cold open needs both lock slots free (wal_lock::claim, Mode::Cold); its attach is the `Att*` steps", WL, "let mode = if passive { Mode::Passive } else { Mode::Cold };"),
        HoWakeRead => s!("the wake's route reads the head before the export is created (`admit_record_def`'s read, handed to the fence attach as `first`)", AP, "let (resolved, admitted) = if intent == Intent::Attach {"),
        HoAttRead => s!("an attach reads the head: each try of `attach_marked` (the first try may use the read the caller made; a lost CAS is read again), and the fence reads again when the cache's handle has passed `first` (`fence_kernel::keep_first_read`)", HD, "// CE-D1: a grant of an existing head is made against the paired table only"),
        HoAttDecide => s!("the verdict and mark over each read the seize is conditioned on (`attach_go`, called on the first read and every re-read), the id persisted before the CAS (`persist_attach_id`); a `CacheLost` refuses", RO, "Ok(cache.decide_attach(h)?)"),
        HoAttCas => s!("the seize: `fence_kernel::attach_seize` (grant with no write, or write), `step_fresh` Seize, one CAS on the read's version; a lost CAS reads again and decides again over the fresh read", HD, "let c = hk::step_fresh(&f, &FreshEvent::Seize { inc: stored.inc"),
        HoForeign => s!("environment: another node's attach lands (a rollback cleared the mark, its seize set its own); no production line of this node's", HD, "/// Attach/seize. `held` is the caller's composite fence token."),
        HoSpawn => s!("the predecessor spawns the successor", PR, "let mut successor = spawn_successor(successor_binary, socket_path, config_path, dry_run)?;"),
        HoRecvHello => s!("P receives HELLO, fences the export set, snapshots its exports (last_wal_seq) and sends HELLO_ACK", PR, "let exports = coord.snapshot().await;"),
        HoRecvReady => s!("P receives READY and starts freeze_all: every handler and flush gate freezes (handoff_phase::freeze)", PR, "tracing::info!(\"handoff: successor READY; freezing handlers\");"),
        HoEarlyAbort => s!("P aborts before the freeze (timeout, dead successor, a refused HELLO or READY): it stays serving", PR, "reason: \"timeout waiting for READY\".into(),"),
        HoCut => s!("freeze_all's cut: both gates cut once nothing is in flight (handoff_phase::cut)", CO, "let writes_cut = handler.cut_for_handoff();"),
        HoCutTimeout => s!("the cut did not finish in CUT_WAIT: the freeze fails and the predecessor serves again", CO, "details: format!(\"writes or flushes still in flight on '{name}' after {}s; handoff not cut"),
        HoFlushSync => s!("freeze_all's FLUSH after the cut: the WAL is synced", CO, "tokio::task::spawn_blocking(move || cache.flush())"),
        HoFreezeVerdict => s!("the FLUSH failed: durability::freeze_verdict decides whether the predecessor may report frozen", CO, "if glidefs_kernels::durability::freeze_verdict(cut_done, flush_done)"),
        HoSendCutover => s!("P sends CUTOVER; a failed send is Failed::CutoverSend", PR, "if let Err(e) = send_one(sock, &HandoffMessage::Cutover).await {"),
        HoCutoverStep => s!("P's cutover step: it drops its ublk server (devices QUIESCED); a failure is Failed::CutoverStep", PR, "if let Err(e) = strategy.predecessor_cutover(&mut cutover_ctx).await {"),
        HoSendPd => s!("P sends PREDS_DEAD; a failed send is Failed::PredsDeadSend", PR, "if let Err(e) = send_one(sock, &HandoffMessage::PredsDead).await {"),
        HoRecvAlive => s!("P receives ALIVE: the handoff succeeded", PR, "let recovered_count = match msg {"),
        HoAliveFail => s!("no ALIVE (timeout, EOF, an abort): Failed::AfterPredsDead", PR, "tracing::error!(\"handoff: timeout waiting for ALIVE\");"),
        HoSendCommit => s!("P received ALIVE and sends COMMIT; a failed send is Failed::CommitSend (reap, revive: the successor holds its gates until COMMIT)", PR, "if let Err(e) = send_one(sock, &HandoffMessage::Commit).await {"),
        HoReap => s!("abort_after_freeze reaps the successor", PR, "let reaped = successor.reap().await;"),
        HoRevive => s!("abort_after_freeze: the verdict (handoff_phase::abort_verdict), the device revival and its outcome (revival_ended: Revived only when the call returned with no device missing) and the gates (gate_after)", PR, "let ended = revival_ended(expected.len() as u64, missing.as_ref().map(|m| m.len() as u64));"),
        HoFinishReap => s!("finish_attempt: a successor that cannot be reaped under the export-set fence is NotServed (handoff_phase::finish_not_served)", PR, "if finish_not_served(reaped, fence.is_some()) {"),
        HoEnd => s!("end_handoff: the caches reopen only where handoff_phase::end_reopens says; a Succeeded or NotServed predecessor exits", PR, "coord.reopen_caches(ended).await;"),
        HoExit => s!("a Succeeded or NotServed predecessor leaves its serve loop to exit (the listener fds go to the successor; a NotServed daemon exits non-zero for the operator): `dispatch_handoff` reports the cutover and the serve loop breaks", SV, "if dispatch_handoff(&router, &config_path, false, &mut handoff_succeeded, &mut not_served).await.0 {"),
        HoSendHello => s!("S sends HELLO", SU, "send_one(&sock, &hello).await.context(\"send HELLO\")?;"),
        HoWalClaim => s!("S opens its WAL passively: the free slot while its parent holds the other (wal_lock::observe, claim)", WL, "let hold = wal_lock::claim(mode, first, second);"),
        HoSendReady => s!("S sends READY", SU, "send_one(&sock, &HandoffMessage::Ready).await.context(\"send READY\")?;"),
        HoRecvCutover => s!("S receives CUTOVER", SU, "HandoffMessage::Cutover => {}"),
        HoRecvPd => s!("S receives PREDS_DEAD", SU, "HandoffMessage::PredsDead => {}"),
        HoReplayTail => s!("S replays the WAL tail P appended since warming", CO, "match tokio::task::spawn_blocking(move || replay_cache.replay_wal_tail()).await {"),
        HoTakeoverVerdict => s!("S reloads the manifest and adopts only on handoff_phase::takeover_verdict (the replay reached last_wal_seq, the manifest is the store's)", CO, "match takeover_verdict(cache.last_persisted_seq(), snap.last_wal_seq, fetch, local_manifest_empty) {"),
        HoRecoverDevices => s!("S holds every gate (handoff_phase::succ_hold, hold_gates), recovers the QUIESCED devices (the guest reaches it, a write waits at the gate) and adopts the recovery only when none is missing (handoff_phase::recover_verdict); else it exits before ALIVE", CR, "if recover_verdict(missing as u64) == Takeover::Refuse {"),
        HoSendAlive => s!("S sends ALIVE; its recovered devices' write gates and its flush gates stay held", SU, "send_one(&sock, &HandoffMessage::Alive { recovered_count })"),
        HoRecvCommit => s!("S receives COMMIT: its gates open (handoff_phase::succ_release) and its caches reopen (reopen_caches_after_commit, server.rs)", SU, "let committed = matches!(commit, Ok(Ok(HandoffMessage::Commit)));"),
        HoNoCommit => s!("no COMMIT (timeout, EOF, an abort): succ_release(false) keeps the gates held and S exits", SU, "return Err(match commit {"),
        HoSuccessorErr => s!("S returns an error at any step before it serves (warming, a refused takeover, a timeout, EOF) and its process exits", SV, ".context(\"handoff successor takeover failed\")?;"),
        _ => None,
    }
}
