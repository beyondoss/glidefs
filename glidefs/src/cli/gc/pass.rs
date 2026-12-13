//! The v5.1 collector's `p/` and `m/` pass in production (DESIGN-v5.1 s5 and s9.2).
//!
//! The pass IS `glidefs_kernels::gc_pass::Gc`: [`run_pass`] is its loop, `obs = Start; loop { next = step(obs); obs = perform(next) }`. [`Io::perform`]
//! does exactly the one request `next` names and decodes the reply with the decoders the daemon already uses (the head codec, `VolumeManifest`); it
//! holds no set, chooses no order and decides nothing. What the pass reads is `h/` (the head register: the daemon's metadata store), `s/` (the
//! snapshot family), `manifests/` (bases and bless scratches), `p/` and the pass records (the pool's object store).
//!
//! Two fail-closed facts live in the plumbing, because they are about what the plumbing can read, not about what is dead:
//!
//! * A pool that still holds an old-layout snapshot object (`snapshots/{name}/{seq}`, which names `p/` packs) has a root class this pass cannot
//!   read: the `s/` LIST is answered `ListErr`, so the pass has no verdict and deletes nothing (counted: `legacy_snapshots_refused`). The check is
//!   made at the `s/` LIST, after every head was read (CE-D3), so a snapshot cut after the heads were read is seen. It goes with the old `snapshots/`
//!   key family (W4, T3.2).
//! * `--dry-run` answers every data DELETE as done without sending it; the pass's own records are still created and deleted (they are the
//!   collector's bookkeeping, not data), and the `--max-deletes` budget caps the keys a DELETE actually sends (the rest are reported as failed:
//!   a leak until the next run, never a loss).

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::StreamExt;
use glidefs_kernels::gc_pass::{Dec, DelKind, Gc, HeadRec, Listed, Next, Obs, PutEnd, Reason, Report};
use glidefs_kernels::key_grammar::{Fam, parse};
use object_store::path::Path as ObjectPath;
use object_store::{PutMode, PutOptions, PutPayload};
use tracing::{error, info, warn};

use super::GcStats;
use crate::block::content_store::ContentStore;
use crate::block::pack_ref::PackRef;
use crate::block::volume_manifest::VolumeManifest;
use crate::head::{Error as HeadError, HeadRegister};

/// Passes one run makes per pool: the margin of s5.2 ("two consecutive complete passes of the same collector") needs a pass before the one that
/// deletes. The pass that deletes is the last.
pub(super) const PASSES_PER_RUN: usize = 2;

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
    // process) was complete and found it dead too. `Gc::new` is that two-pass kernel; the one-pass constructor exists only for the mutant.
    #[cfg(not(feature = "mut_gc_pass_margin_off"))]
    let mut gc = Gc::new(base.as_bytes(), db.as_bytes(), col.id.as_bytes(), col.boot);
    #[cfg(feature = "mut_gc_pass_margin_off")]
    let mut gc = Gc::new_one_pass(base.as_bytes(), db.as_bytes(), col.id.as_bytes(), col.boot);
    // What the last GET of each `s/` and `manifests/` key decoded to, by the ETag it answered with: a LIST that shows the same ETag needs no GET.
    let memo = Memo::default();
    let quarantine: Vec<Vec<u8>> = col.quarantine.iter().filter(|k| k.starts_with(&format!("{base}/"))).map(|k| k.as_bytes().to_vec()).collect();
    let mut buckets = 4096usize;
    for n in 1..=PASSES_PER_RUN {
        let io = Io { cs, heads: &heads, base: &base, dry_run, budget, counts: Default::default(), memo: &memo, listed: Default::default() };
        let end = run_pass(&mut gc, &io, quarantine.clone(), pool_drained, buckets).await;
        stats.pass_budget_denied += io.counts.budget_denied.load(Ordering::Relaxed);
        stats.pass_legacy_snapshots_refused += io.counts.legacy_snapshots.load(Ordering::Relaxed);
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

/// One pass: the kernel's loop. Everything the pass decides comes out of `Gc::step`.
pub(super) async fn run_pass(gc: &mut Gc, io: &Io<'_>, quarantine: Vec<Vec<u8>>, pool_drained: bool, buckets: usize) -> End {
    let mut next = gc.step(Obs::Start { quarantine, pool_drained, buckets });
    loop {
        match next {
            Next::Done { report } => return End::Done(report),
            Next::NoVerdict { reason } => return End::NoVerdict(reason),
            n => next = gc.step(io.perform(n).await),
        }
    }
}

#[derive(Default)]
pub(super) struct Counts {
    pub budget_denied: AtomicUsize,
    pub legacy_snapshots: AtomicUsize,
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
    /// The ETag each key of this pass's LISTs showed.
    pub listed: Mutex<HashMap<Vec<u8>, String>>,
}

/// `key -> (ETag of the GET that was decoded, what it decoded to)`, kept across the passes of a run.
#[derive(Default)]
pub(super) struct Memo(Mutex<HashMap<Vec<u8>, (String, Dec)>>);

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
            Next::PutCreate { key } => self.put_create(key).await,
            Next::List { prefix, continuation } => {
                // Every listing is one page: the stream is drained, and a stream error is the whole listing's error (never a short answer).
                debug_assert!(continuation.is_none(), "a one-page listing has no continuation");
                self.list(prefix).await
            }
            Next::Get { key } => self.get(key).await,
            Next::Head { key } => self.head(key).await,
            Next::PairCheck => unreachable!("the DynamoDB pairing check is answered by the DynamoDB pass (Obs::StartDdb is never sent here)"),
            Next::Delete { kind, keys } => self.send_delete(kind, keys).await,
            Next::Done { .. } | Next::NoVerdict { .. } => unreachable!("the loop ends at Done and NoVerdict"),
        }
    }

    /// The pass record: its body is its own key, so a re-GET after an ambiguous PUT can tell it is ours.
    async fn put_create(&self, key: Vec<u8>) -> glidefs_kernels::gc_pass::Obs {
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
            match self.heads.names().await {
                Ok(names) => names
                    .iter()
                    .map(|n| Listed { key: head_key(self.base, n) })
                    .collect::<Vec<_>>(),
                Err(e) => {
                    warn!(error = %e, "the heads could not be listed");
                    return err(prefix);
                }
            }
        } else {
            if prefix == s && !cfg!(feature = "mut_gc_pass_legacy_snapshots_unchecked") {
                match self.legacy_snapshots().await {
                    Ok(false) => {}
                    Ok(true) => {
                        self.counts.legacy_snapshots.fetch_add(1, Ordering::Relaxed);
                        error!(prefix = %self.base, "an old-layout snapshot (snapshots/) is in this pool: its names are a root class the p/ pass cannot read, so it has no verdict");
                        return err(prefix);
                    }
                    Err(e) => {
                        warn!(error = %e, "the old-layout snapshots could not be listed");
                        return err(prefix);
                    }
                }
            }
            let Some(p) = path(&prefix) else { return err(prefix) };
            let mut out = Vec::new();
            let mut it = self.cs.object_store().list(Some(&p));
            while let Some(m) = it.next().await {
                match m {
                    Ok(m) => {
                        let key = m.location.to_string().into_bytes();
                        if let Some(t) = m.e_tag {
                            self.listed.lock().unwrap().insert(key.clone(), t);
                        }
                        out.push(Listed { key });
                    },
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

    /// Does the pool still hold an old-layout snapshot object?
    async fn legacy_snapshots(&self) -> Result<bool, object_store::Error> {
        let p = ObjectPath::from(format!("{}/snapshots", self.base));
        match self.cs.object_store().list(Some(&p)).next().await {
            None => Ok(false),
            Some(Ok(_)) => Ok(true),
            Some(Err(e)) => Err(e),
        }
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
            Fam::GcPass => self.get_object(key, |k: &[u8], b: &[u8]| if b == k { Dec::Record } else { Dec::Undecodable }).await,
            Fam::Snap => {
                let base = self.base.to_string();
                self.get_object(key, move |_, b| manifest_dec(b, &base, |names| Dec::Snap { names })).await
            }
            Fam::Manifest => {
                let base = self.base.to_string();
                let sidecar = key.strip_prefix(format!("{}/manifests/", self.base).as_bytes()).is_some_and(glidefs_kernels::manifest_names::manifest_sidecar);
                // A sidecar (`.boot-set`, `.hot-set`, ...) is no manifest: it names no pack.
                self.get_object(key, move |_, b| if sidecar || cfg!(feature = "mut_gc_pass_base_unread") { Dec::Base { names: Vec::new() } } else { manifest_dec(b, &base, |names| Dec::Base { names }) }).await
            }
            // Only the families the kernel reads are asked for; anything else is a protocol error the kernel answers with no verdict.
            _ => Obs::GetErr { key },
        }
    }

    async fn get_object(&self, key: Vec<u8>, dec: impl FnOnce(&[u8], &[u8]) -> Dec) -> Obs {
        let Some(p) = path(&key) else { return Obs::GetErr { key } };
        // A key whose LIST ETag is the one we last decoded is the same object: its decoding stands (s5.2 memo). Heads and pass records are never memoised.
        let memoise = !matches!(parse(self.base.as_bytes(), self.base.rsplit_once("/exports/").map_or(self.base, |(d, _)| d).as_bytes(), &key).fam, Fam::GcPass);
        if memoise {
            let now = self.listed.lock().unwrap().get(&key).cloned();
            if let Some(now) = now.filter(|_| !cfg!(feature = "mut_gc_pass_memo_off")) {
                if let Some((t, d)) = self.memo.0.lock().unwrap().get(&key) {
                    if *t == now || cfg!(feature = "mut_gc_pass_memo_ignores_etag") {
                        return Obs::Got { key, dec: d.clone() };
                    }
                }
            }
        }
        match self.cs.object_store().get(&p).await {
            Ok(r) => {
                let tag = r.meta.e_tag.clone();
                match r.bytes().await {
                Ok(b) => {
                    let dec = dec(&key, &b);
                    if memoise {
                        if let Some(t) = tag {
                            self.memo.0.lock().unwrap().insert(key.clone(), (t, dec.clone()));
                        }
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
        match self.heads.read(&vol).await {
            Ok(None) => Obs::NotFound { key },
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
            Err(HeadError::Corrupt { .. }) => Obs::Got { key, dec: Dec::Undecodable },
            Err(e) => {
                warn!(volume = %vol, error = %e, "a head could not be read");
                Obs::GetErr { key }
            }
        }
    }

    async fn send_delete(&self, kind: DelKind, keys: Vec<Vec<u8>>) -> Obs {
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
        // One bulk request per call (the kernel hands at most 1000 keys): a key is gone when the store returned its path or answered 404; every other
        // key is failed, whatever the stream's errors say about which key they belong to (a whole-request failure carries no key).
        if cfg!(feature = "mut_gc_pass_delete_one_by_one") {
            for k in send {
                let ok = match path(&k) {
                    Some(p) => matches!(self.cs.object_store().delete(&p).await, Ok(()) | Err(object_store::Error::NotFound { .. })),
                    None => false,
                };
                if !ok {
                    failed.push(k);
                }
            }
            return Obs::Deleted { failed };
        }
        let paths: Vec<ObjectPath> = send.iter().filter_map(|k| path(k)).collect();
        let input = futures::stream::iter(paths.into_iter().map(Ok)).boxed();
        let mut gone = HashSet::new();
        let mut results = self.cs.object_store().delete_stream(input);
        while let Some(r) = results.next().await {
            match r {
                Ok(p) => {
                    gone.insert(p.to_string());
                }
                Err(object_store::Error::NotFound { path, .. }) => {
                    gone.insert(path);
                }
                Err(e) => warn!(error = %e, "a bulk DELETE reported an error"),
            }
        }
        for k in send {
            if !std::str::from_utf8(&k).is_ok_and(|s| gone.contains(s)) {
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
    match VolumeManifest::deserialize(bytes) {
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
