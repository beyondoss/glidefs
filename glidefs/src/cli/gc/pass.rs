//! The v5.1 collector's `p/` and `m/` pass in production (DESIGN-v5.1 s5 and s9.2).
//!
//! The pass IS `glidefs_kernels::gc_pass::Gc`: [`run_pass`] is its loop, `obs = Start; loop { next = step(obs); obs = perform(next) }`. [`Io::perform`]
//! does exactly the one request `next` names and decodes the reply with the decoders the daemon already uses (the head codec, `VolumeManifest`); it
//! holds no set, chooses no order and decides nothing. What the pass reads is `h/` (the head register: the daemon's metadata store), `s/` (the
//! snapshot family), `manifests/` (bases and bless scratches), `p/` and the pass records (the pool's object store).
//!
//! Two fail-closed facts live in the plumbing, because they are about what the plumbing can read, not about what is dead:
//!
//! * A pool that holds a key of no family this build knows (`super::unknown_family`) may hold a root class this pass cannot read: the `s/` LIST is
//!   answered `ListErr`, so the pass has no verdict and deletes nothing (counted: `unknown_keys_refused`). `reconcile_prefix` asks before any
//!   phase; the pass asks again at the `s/` LIST, after every head was read (CE-D3), so a root cut after the heads were read is seen.
//! * DELETE is one `delete_stream` per `Next::Delete` (one bulk request per 1000 keys); GETs of `s/` and `manifests/` objects are skipped when the LIST ETag is the memo's (`Memo`).
//! * `--dry-run` answers every data DELETE as done without sending it; the pass's own records are still created and deleted (they are the
//!   collector's bookkeeping, not data), and the `--max-deletes` budget caps the keys a DELETE actually sends (the rest are reported as failed:
//!   a leak until the next run, never a loss).

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use futures::StreamExt;
use glidefs_kernels::ddb_meta::PairVerdict;
use glidefs_kernels::gc_pass::{Dec, DelKind, Gc, HeadRec, Listed, Next, Obs, PutEnd, Reason, Report};
use glidefs_kernels::key_grammar::{Fam, parse};
use object_store::path::Path as ObjectPath;
use object_store::{PutMode, PutOptions, PutPayload};
use tracing::{error, info, warn};

use super::GcStats;
use super::register::{HOLD_EVERY, PoolRegister};
use crate::block::content_store::ContentStore;
use crate::block::pack_ref::PackRef;
use crate::block::volume_manifest::VolumeManifest;
use crate::head::{Error as HeadError, HeadRegister};

/// Passes one run makes per pool: the margin of s5.2 ("two consecutive complete passes of the same collector") needs a pass before the one that
/// deletes. The pass that deletes is the last.
pub(super) const PASSES_PER_RUN: usize = 2;

/// What the last pass of this run read of each `s/` and `manifests/` object, by the ETag its LIST showed: a LIST ETag equal to the memo's skips the
/// GET (the decode is a function of the object's bytes and key alone). It lives for one run of one pool (the passes of one `Gc`); an entry whose key
/// the next LIST did not show is dropped. Heads are not memoed: the register's listing carries no version.
pub(super) type Memo = Mutex<HashMap<Vec<u8>, (String, Dec)>>;

/// Who is collecting: the configured id (stable across restarts, s5.1), this process's boot nonce, and the operator's quarantine (s5.4).
pub(super) struct Collector {
    pub id: String,
    pub boot: u128,
    /// Root keys the operator declared lost (`--quarantine`): full object keys; each pool uses those under its own prefix.
    pub quarantine: Vec<String>,
}

impl Collector {
    /// `id` is a key segment (`gc.pass/{id}/...`): non-empty, no `/`.
    pub(super) fn new(id: &str, quarantine: Vec<String>) -> anyhow::Result<Self> {
        if id.is_empty() || id.contains('/') {
            anyhow::bail!("--collector-id {id:?}: must be non-empty and contain no '/' (it is a key segment of P/gc.pass/{{id}}/)");
        }
        Ok(Self { id: id.to_string(), boot: rand::random::<u128>(), quarantine })
    }
}

/// How one pass ended.
pub(super) enum End {
    Done(Report),
    NoVerdict(Reason),
}

/// The pool's one collector run: `PASSES_PER_RUN` passes of one [`Gc`] (its margin and its A(S) memo live across them), stopping at the first pass
/// that has no verdict. Counts into `stats`. The pool's total-wipe guard has already run (`reconcile_prefix`).
pub(super) async fn collect(
    cs: &ContentStore,
    col: &Collector,
    budget: &AtomicUsize,
    dry_run: bool,
    pool_drained: bool,
    stats: &mut GcStats,
    meter: Option<&PoolRegister>,
) {
    let base = cs.base_path().to_string();
    let heads = match cs.heads() {
        Ok(h) => h,
        Err(e) => {
            error!(prefix = %base, error = %e, "REFUSED: the head register is unavailable: the p/ pass decides nothing");
            stats.pass_no_verdict += 1;
            return;
        }
    };
    let db = base.rsplit_once("/exports/").map_or(base.as_str(), |(d, _)| d).to_string();
    // s5.2: until M3 is green with the one-pass feature, a pack goes only in a pass whose predecessor (this run's first, or an earlier one of this
    // process) was complete and found it dead too: `Gc::new` has that margin on and nothing here can turn it off.
    #[cfg(not(feature = "mut_gc_pass_margin_off"))]
    let mut gc = Gc::new(base.as_bytes(), db.as_bytes(), col.id.as_bytes(), col.boot);
    #[cfg(feature = "mut_gc_pass_margin_off")]
    let mut gc = Gc::new_one_pass(base.as_bytes(), db.as_bytes(), col.id.as_bytes(), col.boot);
    let quarantine: Vec<Vec<u8>> = col.quarantine.iter().filter(|k| k.starts_with(&format!("{base}/"))).map(|k| k.as_bytes().to_vec()).collect();
    let mut buckets = 4096usize;
    let memo = Memo::default();
    // A pool with its heads in a table (DynamoDB, Firestore): the pass starts with the pairing check (s10: "at the start of every GC pass"); an S3 pool with the check that `P/store.pair` is absent.
    let ddb = cs.meta().is_some_and(|m| crate::metastore::is_table(m.backend()));
    for n in 1..=PASSES_PER_RUN {
        let io = Io { cs, heads: &heads, base: &base, dry_run, budget, counts: Default::default(), memo: &memo, listed: Default::default(), sizes: Default::default(), meter };
        let end = run_pass(&mut gc, &io, quarantine.clone(), pool_drained, buckets, ddb).await;
        // Only what this pass listed can be answered from the memo in the next.
        memo.lock().unwrap().retain(|k, _| io.listed.lock().unwrap().contains_key(k));
        if let Some(meter) = meter
            && n < PASSES_PER_RUN
        {
            // The next pass holds its listing and the names the memo keeps of this one's roots.
            let names: usize = memo.lock().unwrap().values().map(|(_, d)| dec_names(d)).sum();
            let keys = io.listed.lock().unwrap().len() + names;
            if let Err(e) = meter.hold(keys).await {
                error!(prefix = %base, error = %e, "the pool's keys could not be charged to the run: no further pass");
                stats.pass_no_verdict += 1;
                return;
            }
        }
        stats.pass_budget_denied += io.counts.budget_denied.load(Ordering::Relaxed);
        stats.unknown_keys_refused += io.counts.unknown_keys.load(Ordering::Relaxed);
        stats.bytes_deleted += io.counts.bytes_deleted.load(Ordering::Relaxed);
        match end {
            End::Done(r) => {
                info!(prefix = %base, pass = n, candidates = r.candidates, heads = r.heads, packs_deleted = r.packs_deleted, delete_failed = r.delete_failed, "p/ pass done");
                stats.passes_done += 1;
                stats.pass_candidates = r.candidates;
                stats.pass_heads += r.heads;
                stats.pass_packs_deleted += r.packs_deleted;
                stats.pass_snapshots_removed += r.snapshots_removed;
                stats.pass_tombs_removed += r.tombs_removed + r.inc_tombs_removed;
                stats.pass_deletes_failed += r.delete_failed;
                stats.pass_snapshots_waiting += r.snapshots_waiting;
                // A gauge of the pool's last completed pass, not a total over passes.
                stats.pass_pending_unnamed = r.pending_unnamed;
                stats.pass_pending_unnamed_bytes = r.pending_unnamed_bytes;
                buckets = (r.candidates / 8).max(4096);
            }
            End::NoVerdict(why) => {
                error!(prefix = %base, pass = n, reason = ?why, "REFUSED: the p/ pass has no verdict: nothing was deleted by it, retried at the next run");
                stats.pass_no_verdict += 1;
                if matches!(why, Reason::OwnRecordLost) {
                    stats.pass_own_record_lost += 1;
                }
                return;
            }
        }
    }
}

/// One pass: the kernel's loop. Everything the pass decides comes out of `gc_pass::step`.
pub(super) async fn run_pass(gc: &mut Gc, io: &Io<'_>, quarantine: Vec<Vec<u8>>, pool_drained: bool, buckets: usize, ddb: bool) -> End {
    let start = if ddb { Obs::StartDdb { quarantine, pool_drained, buckets } } else { Obs::Start { quarantine, pool_drained, buckets } };
    let mut next = glidefs_kernels::gc_pass::step(gc, start);
    loop {
        match next {
            Next::Done { report } => return End::Done(report),
            Next::NoVerdict { reason } => return End::NoVerdict(reason),
            n => next = glidefs_kernels::gc_pass::step(gc, io.perform(n).await),
        }
    }
}

#[derive(Default)]
pub(super) struct Counts {
    pub budget_denied: AtomicUsize,
    pub unknown_keys: AtomicUsize,
    /// GETs of an `s/` or `manifests/` object the memo answered (its LIST ETag was the memo's).
    pub memo_hits: AtomicUsize,
    /// Bytes of the `p/` and `m/` objects a DELETE removed.
    pub bytes_deleted: AtomicU64,
}

/// The one pool's store access for a pass.
pub(super) struct Io<'a> {
    pub cs: &'a ContentStore,
    pub heads: &'a HeadRegister,
    pub base: &'a str,
    pub dry_run: bool,
    pub budget: &'a AtomicUsize,
    pub counts: Counts,
    pub memo: &'a Memo,
    /// The ETag each `s/` and `manifests/` key's LIST showed in this pass (`None`: the store gave none, so the key is always read).
    pub listed: Mutex<HashMap<Vec<u8>, Option<String>>>,
    /// The size each `p/` and `m/` key's LIST showed in this pass.
    pub sizes: Mutex<HashMap<Vec<u8>, u64>>,
    /// The run's count of the keys its pools hold.
    pub meter: Option<&'a PoolRegister>,
}

fn dec_names(d: &Dec) -> usize {
    match d {
        Dec::Snap { names } | Dec::Base { names } => names.len(),
        _ => 0,
    }
}

fn path(key: &[u8]) -> Option<ObjectPath> {
    std::str::from_utf8(key).ok().map(ObjectPath::from)
}

/// The `p/` keys a manifest names (a `chunks/` pack is the `chunks/` collector's).
fn names_of(vm: &VolumeManifest, base: &str) -> Vec<Vec<u8>> {
    vm.all_pack_ids()
        .into_iter()
        .filter(|(_, r)| matches!(r, PackRef::Vol { .. }))
        .map(|(idx, r)| r.key(base, idx).into_bytes())
        .collect()
}

impl Io<'_> {
    /// Exactly the one request `next` names.
    pub(super) async fn perform(&self, next: Next) -> Obs {
        match next {
            n @ Next::PutCreate { .. } => self.put_create(n).await,
            Next::List { prefix, continuation } => {
                // Every listing is one page: the stream is drained, and a stream error is the whole listing's error (never a short answer).
                debug_assert!(continuation.is_none(), "a one-page listing has no continuation");
                self.list(prefix).await
            }
            Next::Get { key } => self.get(key).await,
            Next::Head { key } => self.head(key).await,
            Next::PairCheck => self.pair_check().await,
            n @ Next::Delete { .. } => self.delete(n).await,
            Next::Done { .. } | Next::NoVerdict { .. } => unreachable!("the loop ends at Done and NoVerdict"),
        }
    }

    /// The pairing check of a DynamoDB pool: the backend's `ddb_meta::pair_verdict` over a fresh DescribeTable and both sentinel copies. A pool whose
    /// store has no pairing is not paired (never `Paired` by default).
    async fn pair_check(&self) -> Obs {
        let v = match self.cs.meta() {
            Some(_) if cfg!(feature = "mut_gc_pass_pair_is_paired") => PairVerdict::Paired,
            Some(m) => m.pairing().await.unwrap_or(PairVerdict::Unpaired),
            None => PairVerdict::Unknown,
        };
        Obs::PairVerdict { v }
    }

    /// The pass record: its body is its own key, so a re-GET after an ambiguous PUT can tell it is ours.
    async fn put_create(&self, next: Next) -> Obs {
        let Next::PutCreate { key } = next else { unreachable!("put_create is called with the kernel's PutCreate") };
        let Some(p) = path(&key) else { return Obs::Put { key, end: PutEnd::Err } };
        let end = match self.cs.object_store().put_opts(&p, PutPayload::from(key.clone()), PutOptions::from(PutMode::Create)).await {
            Ok(_) => PutEnd::Applied,
            Err(object_store::Error::AlreadyExists { .. }) => PutEnd::Exists,
            Err(object_store::Error::Precondition { .. }) => PutEnd::Refused,
            // Any other answer may have landed: the kernel reads the key back and begins only if the record is there.
            Err(e) => {
                warn!(key = %p, error = %e, "the pass record PUT is ambiguous");
                PutEnd::Ambiguous
            }
        };
        Obs::Put { key, end }
    }

    async fn list(&self, prefix: Vec<u8>) -> Obs {
        let err = |prefix: Vec<u8>| Obs::ListErr { prefix };
        let h = format!("{}/h/", self.base).into_bytes();
        let s = format!("{}/s/", self.base).into_bytes();
        let keys = if prefix == h {
            // `p/` and `m/` are listed by now, and held while this listing is waited for.
            if let Err(e) = self.charge().await {
                warn!(error = %e, "the pass's keys could not be charged to the run");
                return err(prefix);
            }
            match self.heads.names().await {
                Ok(names) => names
                    .iter()
                    .map(|n| Listed { key: head_key(self.base, n), size: 0, age_secs: 0 })
                    .collect::<Vec<_>>(),
                Err(e) => {
                    warn!(error = %e, "the heads could not be listed");
                    return err(prefix);
                }
            }
        } else {
            if prefix == s {
                match super::unknown_family(&**self.cs.object_store(), self.base).await {
                    Ok(None) => {}
                    Ok(Some(family)) => {
                        self.counts.unknown_keys.fetch_add(1, Ordering::Relaxed);
                        error!(prefix = %self.base, family, "this pool holds keys this build does not know: they may name packs, so the p/ pass has no verdict");
                        return err(prefix);
                    }
                    Err(e) => {
                        warn!(error = %e, "the pool's key families could not be listed");
                        return err(prefix);
                    }
                }
            }
            let Some(p) = path(&prefix) else { return err(prefix) };
            let mut out = Vec::new();
            // Pin time before the first page. A tomb on page two may refer to an absent
            // manifest on page one. A slow LIST must never make that absence look final.
            let list_start = chrono::Utc::now();
            let mut it = self.cs.object_store().list(Some(&p));
            while let Some(m) = it.next().await {
                match m {
                    Ok(m) => {
                        let key = m.location.to_string().into_bytes();
                        self.listed.lock().unwrap().insert(key.clone(), m.e_tag);
                        if key.starts_with(format!("{}/p/", self.base).as_bytes()) || key.starts_with(format!("{}/m/", self.base).as_bytes()) {
                            self.sizes.lock().unwrap().insert(key.clone(), m.size);
                        }
                        let age_secs = if prefix == s && m.last_modified.timestamp() > 0 {
                            u64::try_from((list_start - m.last_modified).num_seconds()).unwrap_or(0)
                        } else {
                            0
                        };
                        out.push(Listed { key, size: m.size, age_secs });
                        if out.len() % HOLD_EVERY == 0
                            && let Err(e) = self.charge().await
                        {
                            warn!(error = %e, "the pass's keys could not be charged to the run");
                            return err(prefix);
                        }
                    }
                    Err(e) => {
                        warn!(prefix = %p, error = %e, "a listing failed");
                        if cfg!(feature = "mut_gc_pass_list_error_is_empty") {
                            break;
                        }
                        return err(prefix);
                    }
                }
            }
            out
        };
        Obs::Page { prefix, keys, next: None }
    }

    /// Charge the run's budget with the keys this pass holds; past it, wait. An error: the run takes no more turns.
    async fn charge(&self) -> crate::metastore::Result<()> {
        let Some(meter) = self.meter else { return Ok(()) };
        let keys = self.listed.lock().unwrap().len();
        meter.hold(keys).await
    }

    async fn head(&self, key: Vec<u8>) -> Obs {
        let Some(p) = path(&key) else { return Obs::GetErr { key } };
        match self.cs.object_store().head(&p).await {
            Ok(_) => Obs::Got { key, dec: Dec::Record },
            Err(object_store::Error::NotFound { .. }) => Obs::NotFound { key },
            Err(e) => {
                warn!(key = %p, error = %e, "a HEAD failed");
                Obs::GetErr { key }
            }
        }
    }

    async fn get(&self, key: Vec<u8>) -> Obs {
        let db = self.base.rsplit_once("/exports/").map_or(self.base, |(d, _)| d);
        let r = parse(self.base.as_bytes(), db.as_bytes(), &key);
        match r.fam {
            Fam::Head => self.get_head(key, r.vol.a, r.vol.b).await,
            Fam::GcPass => self.get_object(key, false, |k: &[u8], b: &[u8]| if b == k { Dec::Record } else { Dec::Undecodable }).await,
            Fam::Snap => {
                let base = self.base.to_string();
                self.get_object(key, true, move |_, b| manifest_dec(b, &base, |names| Dec::Snap { names })).await
            }
            // A DynamoDB head's spilled manifest: its names are roots. Never memoed (it is read only through the head that names it, and a pass
            // that lists no ETag for it must still read it).
            Fam::Spill => {
                let base = self.base.to_string();
                self.get_object(key, false, move |_, b| manifest_dec(b, &base, |names| Dec::Spill { names })).await
            }
            Fam::Manifest => {
                let base = self.base.to_string();
                let sidecar = key.strip_prefix(format!("{}/manifests/", self.base).as_bytes()).is_some_and(glidefs_kernels::manifest_names::manifest_sidecar);
                // A sidecar (`.boot-set`, `.hot-set`, ...) is no manifest: it names no pack.
                self.get_object(key, true, move |_, b| if sidecar || cfg!(feature = "mut_gc_pass_base_unread") { Dec::Base { names: Vec::new() } } else { manifest_dec(b, &base, |names| Dec::Base { names }) }).await
            }
            // Only the families the kernel reads are asked for; anything else is a protocol error the kernel answers with no verdict.
            _ => Obs::GetErr { key },
        }
    }

    /// GET `key` and decode it. `memoed`: the decode is kept under the object's ETag, and a later LIST that shows the same ETag is answered from it.
    async fn get_object(&self, key: Vec<u8>, memoed: bool, dec: impl FnOnce(&[u8], &[u8]) -> Dec) -> Obs {
        let Some(p) = path(&key) else { return Obs::GetErr { key } };
        if memoed && !cfg!(feature = "mut_gc_pass_memo_off") {
            let listed = self.listed.lock().unwrap().get(&key).cloned().flatten();
            if let Some(e) = listed {
                if let Some((me, d)) = self.memo.lock().unwrap().get(&key) {
                    if *me == e || cfg!(feature = "mut_gc_pass_memo_ignores_change") {
                        self.counts.memo_hits.fetch_add(1, Ordering::Relaxed);
                        return Obs::Got { key, dec: d.clone() };
                    }
                }
            }
        }
        match self.cs.object_store().get(&p).await {
            Ok(r) => {
                // The ETag of the bytes read (not the LIST's): a changed object is never filed under its old ETag.
                let etag = r.meta.e_tag.clone();
                match r.bytes().await {
                    Ok(b) => {
                        let dec = dec(&key, &b);
                        if let (true, Some(e)) = (memoed, etag) {
                            self.memo.lock().unwrap().insert(key.clone(), (e, dec.clone()));
                        }
                        Obs::Got { key, dec }
                    }
                    Err(e) => {
                        warn!(key = %p, error = %e, "a GET's body could not be read");
                        Obs::GetErr { key }
                    }
                }
            }
            Err(object_store::Error::NotFound { .. }) => Obs::NotFound { key },
            Err(e) => {
                warn!(key = %p, error = %e, "a GET failed");
                Obs::GetErr { key }
            }
        }
    }

    /// A head through the register (S3 Standard or DynamoDB): its numbers and every `p/` key its manifest names.
    async fn get_head(&self, key: Vec<u8>, a: usize, b: usize) -> Obs {
        let Some(vol) = key.get(a..b).and_then(|v| std::str::from_utf8(v).ok()).map(str::to_string) else { return Obs::GetErr { key } };
        // The head as stored: a spilled head's `m/` is the kernel's next step (`Dec::Head.spill`, then `Fam::Spill`), so a 404 re-reads the head as
        // a `gc_pass` step (s9.2, `ddb_meta::after_404`), never in a side loop here.
        match self.heads.read_raw(&vol).await {
            Ok(None) => Obs::NotFound { key },
            Ok(Some(r)) if HeadRegister::spill_key(&r).is_some() => {
                let h = r.head();
                let rec = HeadRec { inc: h.inc, tok: h.tok, published: h.published };
                Obs::Got { key, dec: Dec::Head { rec, names: Vec::new(), spill: HeadRegister::spill_key(&r).map(String::into_bytes) } }
            }
            Ok(Some(r)) => {
                let h = r.head();
                let rec = HeadRec { inc: h.inc, tok: h.tok, published: h.published };
                match VolumeManifest::deserialize(&r.body.manifest) {
                    Ok(vm) => Obs::Got { key, dec: Dec::Head { rec, names: names_of(&vm, self.base), spill: None } },
                    Err(e) => {
                        warn!(volume = %vol, error = %e, "a head's manifest is undecodable");
                        Obs::Got { key, dec: Dec::Undecodable }
                    }
                }
            }
            Err(HeadError::Corrupt { .. } | HeadError::LegacyHead { .. }) => Obs::Got { key, dec: Dec::Undecodable },
            Err(e) => {
                warn!(volume = %vol, error = %e, "a head could not be read");
                Obs::GetErr { key }
            }
        }
    }

    async fn delete(&self, next: Next) -> Obs {
        let Next::Delete { kind, keys } = next else { unreachable!("delete is called with the kernel's Delete") };
        let data = !matches!(kind, DelKind::Stale | DelKind::Record);
        let mut failed: Vec<Vec<u8>> = Vec::new();
        let mut send: Vec<Vec<u8>> = Vec::new();
        for k in keys {
            if data && !self.dry_run && !cfg!(feature = "mut_gc_pass_budget_ignored") && !take_slot(self.budget) {
                self.counts.budget_denied.fetch_add(1, Ordering::Relaxed);
                failed.push(k);
            } else {
                send.push(k);
            }
        }
        if data && self.dry_run && !cfg!(feature = "mut_gc_pass_dry_run_deletes") {
            info!(kind = ?kind, keys = send.len(), "dry run: not deleted");
            return Obs::Deleted { failed };
        }
        // One bulk request per 1000 keys (S3 `DeleteObjects`; the kernel sends at most 1000 per `Next::Delete`). A key is gone when the store returned
        // it or answered 404; every other key is failed, whatever the stream's errors say about which key they belong to.
        let paths: Vec<Option<ObjectPath>> = send.iter().map(|k| path(k)).collect();
        let input = futures::stream::iter(paths.iter().flatten().map(|p| Ok(p.clone()))).boxed();
        let mut gone: HashSet<String> = HashSet::new();
        let mut results = self.cs.object_store().delete_stream(input);
        while let Some(r) = results.next().await {
            match r {
                Ok(p) => {
                    gone.insert(p.to_string());
                }
                Err(object_store::Error::NotFound { path, .. }) => {
                    gone.insert(path);
                }
                Err(e) => warn!(error = %e, "a bulk DELETE answered an error"),
            }
        }
        drop(results);
        for (k, p) in send.into_iter().zip(paths) {
            if p.is_some_and(|p| gone.contains(p.as_ref())) {
                let size = self.sizes.lock().unwrap().get(&k).copied().unwrap_or(0);
                self.counts.bytes_deleted.fetch_add(size, Ordering::Relaxed);
            } else {
                failed.push(k);
            }
        }
        Obs::Deleted { failed }
    }
}

/// Take one slot of the run's delete budget (`--max-deletes`).
fn take_slot(budget: &AtomicUsize) -> bool {
    budget.fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1)).is_ok()
}

/// A decoded manifest object, or `Undecodable`.
fn manifest_dec(bytes: &[u8], base: &str, make: impl FnOnce(Vec<Vec<u8>>) -> Dec) -> Dec {
    match VolumeManifest::deserialize_stored(bytes) {
        Ok(vm) => make(names_of(&vm, base)),
        Err(_) => Dec::Undecodable,
    }
}

/// `{base}/h/{h}/{vol}`: the head's key, from the one key builder.
fn head_key(base: &str, vol: &str) -> Vec<u8> {
    use glidefs_kernels::key_grammar::{KeyArgs, build};
    let db = base.rsplit_once("/exports/").map_or(base, |(d, _)| d);
    build(base.as_bytes(), db.as_bytes(), &KeyArgs { fam: Fam::Head, h: crate::block::pack_ref::vol_h(vol), vol: vol.as_bytes(), inc: 0, tok: 0, seq: 0, cid: 0, x: b"" })
}
