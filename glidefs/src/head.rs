//! The head register over the metadata store (DESIGN-v5.1 s2, s10): one object per volume, `h/{h}/{vol}`, that holds everything mutable about a
//! volume (its token, life, definition, commit count and manifest). Every decision is `glidefs_kernels::head_kernel`'s; this module is plumbing: it
//! encodes and decodes, maps the kernel's [`Cas`](hk::Cas) onto [`MetaStore`], and keeps the two [`Owned`](hk::Owned) versions a writer holds
//! (`V_own`, the version it last wrote or adopted; `V_a`, the version adopted at its attach).
//!
//! # API (what W2-W5 call)
//!
//! * [`HeadRegister::read`]: a [`Read`] (the head's [`Fresh`](hk::Fresh), its [`Body`] and etag), for any reader.
//! * [`HeadRegister::create`]: mint a head (`W-create`). [`Created::Created`] carries the writer's [`HeadHandle`].
//! * [`HeadRegister::attach`]: attach/seize. The fence decision is `fence_kernel::attach_fence`; a higher token is stamped with `W-seize`, an equal
//!   one writes nothing. Returns the writer's [`HeadHandle`].
//! * [`HeadHandle::commit`]: `W-commit` (flush, compaction, drain, publish_live) and, with `cut`, `W-cut`. A refused or ambiguous CAS goes through
//!   `head_kernel::on_conflict`: a rebase is re-run here; [`Error::SlotLost`] hands the head to the caller to re-stage; the rest are errors.
//!
//! A writer remembers every head it sent and has no answer for, and knows its own write by it (`head_kernel::was_sent`), whichever of them landed
//! and however late. A commit that names a pack the slot rule refuses (the token rose, or the slot passed, since the pack was named) is
//! [`Error::SlotLost`] too: the caller rebuilds from the head and uploads those blocks again.
//! * [`HeadHandle::resize`], [`HeadHandle::live`]: `W-resize`, `W-live`.
//! * [`HeadRegister::claim`], [`HeadRegister::delete_claimed`], [`HeadRegister::delete_clean`]: `W-claim`, `W-delete`. There is no `W-promote` writer: no index write names a volume's own manifest (DESIGN v5.2 W1-ROWS 1.11).
//!
//! # Encoding
//!
//! `wire (115 B: the kernel's fields, big-endian, CRC32C last) | def_len u32 | def | manifest`. The kernel's `def` and `Inline` manifest are the
//! 128-bit blake3 of those bytes, so the decoder refuses a body that is not the one the head names. S3 heads are always inline (s2). A DynamoDB
//! head holds a manifest inline up to `ddb_meta::INLINE_MAX` (8 KB, the kernel's `manifest_form`) and otherwise names a `Spill`: the object has no manifest
//! bytes and the manifest is the `m/{h}/{vol}/{inc}/{tok}/{seq}.{cid}` object the head's own fields name (`tok`, `published`, the high 64 bits of
//! the id). Order (never a head naming a missing `m/`): the `m/` is PUT create-only, then the head CAS names it; a lost CAS leaves an orphan `m/`
//! that `gc_pass` collects like a pack. A read of a spilled head ([`HeadRegister::read`]) GETs the `m/` and checks it against the id; a 404
//! is `ddb_meta::after_404` (s9.6): the head is read again, and the spill is [`Error::LineageLost`] only if the current head still names it.
//! [`HeadRegister::read_raw`] leaves the spill unread: the collector reads it as a `gc_pass` step of its own.
mod order;
use order::{Change, Order};
pub(crate) use order::Retire;
use crate::metastore::{self, Failure, MetaStore};
use bytes::{BufMut, Bytes, BytesMut};
use glidefs_kernels::ddb_meta::{Form, HeadNow, Spill, after_404, manifest_form};
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload, path::Path as ObjectPath};
use glidefs_kernels::attempts::{Next, Site, next_try};
use glidefs_kernels::fence_kernel::{Fence, attach_seize};
use glidefs_kernels::head_kernel::{self as hk, Cas, Class, Checked, Conflict, Fresh, FreshEvent, Head, HeadStore, Life, Manifest, Owned, OwnedEvent, PackKey, Reread, WIRE_LEN, Written};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub use glidefs_kernels::head_kernel::{Head as KernelHead, Life as HeadLife, PackKey as HeadPackKey, Refusal};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("head store: {0}")]
    Store(#[from] Failure),
    #[error("head {key} is corrupt: {why}")]
    Corrupt { key: String, why: &'static str },
    /// The head's fmt is not this release's (`hk::FMT`): written by an older release, which carries no writer mark, so decoding it as "no mark" would
    /// reopen bug 22. Refused, counted (`glidefs_head_fmt_refused_total{fmt}`, paged) and never served.
    #[error("head {key} is fmt {fmt}; this release reads fmt {want} only and does not serve it. Operator: drain the volume on the older binary (detach it, so its head holds no writer and every acknowledged write is published), then rewrite its head on this release (ARCHITECTURE.md, Head fmt)")]
    LegacyHead { key: String, fmt: u32, want: u32 },
    #[error("the head kernel refused: {0:?}")]
    Refused(hk::Refusal),
    #[error("no head")]
    NotFound,
    /// The head is absent or another incarnation: a purge or a re-created name. Abandon (`Conflict::Gone`).
    #[error("the head is gone (purged or re-created)")]
    Gone,
    /// A newer holder owns the volume (`Conflict::Fenced`, or an attach below the stored token).
    #[error("fenced: a newer token owns the volume")]
    Fenced { stored: u128 },
    /// Held 0 below a stored token (`Conflict::HaltConflict`): a halt.
    #[error("held token 0 below a stored token")]
    HaltConflict,
    /// Any other equal-token move: a live second writer (`Conflict::LivePeer`). Halt loudly.
    #[error("a live peer holds the same token")]
    LivePeer,
    /// The commit's packs cannot be named over the head the writer holds: exactly one foreign commit on the attach version (`Conflict::SlotLost`,
    /// the stored head adopted), or a slot or token that moved since the packs were named (`Refusal::OutsideSlot`). Rebuild from this head,
    /// re-stage and commit again.
    #[error("slot lost: re-stage on the stored head")]
    SlotLost(Box<Read>),
    /// Every rebase attempt lost the race (`attempts::Site::ManifestRebase`): terminal.
    #[error("the head moved under every rebase")]
    Raced,
    #[error("a head already exists")]
    Exists,
    /// The `m/` the current head names is gone (`ddb_meta::after_404`: re-read, still named): the manifest is lost. Fail closed; never serve blank.
    #[error("lineage lost: the head names an m/ that is gone")]
    LineageLost,
}

pub type Result<T> = std::result::Result<T, Error>;

/// Why a seize that decides its own go-ahead ([`HeadRegister::attach_marked`]) did not land: the head store's [`Error`], or the refusal the caller's decider
/// gave (`E`, the cache-loss verdict's `CacheLost`).
#[derive(Debug)]
pub enum Decided<E> {
    Head(Error),
    Refused(E),
}

impl<E> From<Error> for Decided<E> {
    fn from(e: Error) -> Self {
        Decided::Head(e)
    }
}

impl<E> From<Failure> for Decided<E> {
    fn from(e: Failure) -> Self {
        Decided::Head(Error::Store(e))
    }
}

impl Decided<std::convert::Infallible> {
    /// A decider that cannot refuse (a test fixture's) leaves only the head's own error.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn head(self) -> Error {
        match self {
            Decided::Head(e) => e,
            Decided::Refused(never) => match never {},
        }
    }
}

/// What a head carries besides the kernel's scalars: the definition (`ExportConfig` bytes) and the GLVM manifest (inline, or named by `spill`).
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Body {
    pub(crate) order: Order,
    pub def: Bytes,
    pub manifest: Bytes,
    /// The key of the `m/` object a spilled head names (UTF-8); empty for an inline head. A head object of a spill holds this where an inline head
    /// holds its manifest, so the key (its `tok` and slot are the commit's, not the head's now: a seize moves `tok`) survives every write that is not a
    /// commit. `manifest` is the manifest once the spill is read ([`Spills::resolve`]); a raw read leaves it empty.
    pub spill: Bytes,
}

/// A decoded head read: the kernel's [`Fresh`], its body and the version token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Read {
    pub fresh: Fresh,
    pub body: Body,
    pub etag: String,
}

impl Read {
    pub fn head(&self) -> &Head {
        self.fresh.head()
    }

    /// Nothing was committed, cut or indexed under this head. Its holder may still have acknowledged writes it has not published: while the
    /// writer mark stands, only a detach (which publishes them and clears the mark) settles that.
    pub fn never_written(&self) -> bool {
        let h = self.head();
        h.published == 0 && h.cut_hw == 0 && !h.indexed
    }
}

/// Who a create or an attach is, for the head's `holder` and `class` (T4.14 r17): the node and its `holder_incarnation`, and what the volume is.
pub use glidefs_kernels::head_kernel::Class as HeadClass;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Holder {
    /// `(node_id << 64) | holder_incarnation`.
    pub id: u128,
    pub class: Class,
}

impl Holder {
    pub fn new(node_id: u64, incarnation: u64, class: Class) -> Self {
        Holder { id: ((node_id as u128) << 64) | incarnation as u128, class }
    }
}

/// The 128-bit content id the kernel's `def` and `Inline` manifest hold.
pub fn content_id(bytes: &[u8]) -> u128 {
    u128::from_be_bytes(blake3::hash(bytes).as_bytes()[..16].try_into().expect("16 bytes"))
}

/// The id of the manifest a head names (`Inline` or `Spill`): the `man` of a cut's commit and of its recheck's read.
pub fn manifest_id(m: &glidefs_kernels::head_kernel::Manifest) -> u128 {
    match m {
        glidefs_kernels::head_kernel::Manifest::Inline(id) | glidefs_kernels::head_kernel::Manifest::Spill(id) => *id,
    }
}

/// The kernel's volume id: the 128-bit blake3 of the name.
pub fn vol_id(name: &str) -> u128 {
    content_id(name.as_bytes())
}

/// `glidefs_same_token_live_peer_total{volume}`: commits refused as `Conflict::LivePeer` (s4.3), by volume. Two live writers on one name is rare and
/// never routine, so the label set is the volumes it has happened to, not the fleet.
static LIVE_PEER: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());

/// A commit that met a live peer: what happens is the kernel's verdict (`manifest_publish::head_ending_of(HeadFailure::LivePeer)`). `HaltLoud` halts the
/// writer, counts `glidefs_same_token_live_peer_total{volume}` and logs the error the alert pages on (`GlidefsSameTokenLivePeer`); `Halt` halts without the
/// count (`mut_live_peer_silent`); `Abandon` ends the writer as a lost volume.
fn live_peer_halt(key: &str) -> Error {
    use glidefs_kernels::manifest_publish::{HeadEnding, HeadFailure, head_ending_of};
    let vol = key.rsplit('/').next().unwrap_or(key);
    let ending = head_ending_of(HeadFailure::LivePeer);
    if ending == HeadEnding::HaltLoud {
        *LIVE_PEER.lock().unwrap_or_else(std::sync::PoisonError::into_inner).entry(vol.to_string()).or_default() += 1;
    }
    tracing::error!(volume = vol, ?ending, "a live peer commits under this writer's token: two live writers on one volume; this writer ends");
    match ending {
        HeadEnding::Abandon => Error::Gone,
        HeadEnding::Halt | HeadEnding::HaltLoud => Error::LivePeer,
    }
}

/// `glidefs_head_fmt_refused_total{fmt}`: heads refused at decode because their `fmt` is not this release's (DESIGN-v5.2-delta T0.2 b), by the `fmt`
/// they carry. Anything an older binary wrote into the wiped store is visible here and inert: never served, never fast-purged.
static HEAD_FMT_REFUSED: Mutex<BTreeMap<u32, u64>> = Mutex::new(BTreeMap::new());

/// `glidefs_tag_fenced_total`: tags refused because a newer holder owns the volume ([`HeadHandle::holds`]).
static TAG_FENCED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(crate) fn count_tag_fenced() {
    TAG_FENCED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// How many tags were refused as a fenced holder's (tests, and the metric).
pub fn tag_fenced_total() -> u64 {
    TAG_FENCED.load(std::sync::atomic::Ordering::Relaxed)
}

/// The Prometheus text for the head register's counters.
pub fn write_prometheus(out: &mut String) {
    use std::fmt::Write;
    let _ = writeln!(out, "# HELP glidefs_head_fmt_refused_total Heads refused at decode: their fmt is not this release's (legacy head), by fmt");
    let _ = writeln!(out, "# TYPE glidefs_head_fmt_refused_total counter");
    for (fmt, n) in HEAD_FMT_REFUSED.lock().unwrap_or_else(std::sync::PoisonError::into_inner).iter() {
        let _ = writeln!(out, "glidefs_head_fmt_refused_total{{fmt=\"{fmt}\"}} {n}");
    }

    let _ = writeln!(out, "# HELP glidefs_tag_fenced_total Tags refused because a newer holder owns the volume");
    let _ = writeln!(out, "# TYPE glidefs_tag_fenced_total counter");
    let _ = writeln!(out, "glidefs_tag_fenced_total {}", tag_fenced_total());
    let _ = writeln!(out, "# HELP glidefs_same_token_live_peer_total Commits that halted because another live writer holds the same token (DESIGN-v5.1 s4.3), by volume");
    let _ = writeln!(out, "# TYPE glidefs_same_token_live_peer_total counter");
    for (vol, n) in LIVE_PEER.lock().unwrap_or_else(std::sync::PoisonError::into_inner).iter() {
        let _ = writeln!(out, "glidefs_same_token_live_peer_total{{volume=\"{vol}\"}} {n}");
    }
}

/// How many heads of `fmt` were refused at decode (tests).
#[cfg(test)]
pub(crate) fn head_fmt_refused_count(fmt: u32) -> u64 {
    HEAD_FMT_REFUSED.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&fmt).copied().unwrap_or(0)
}

/// How many times `vol`'s commits halted as a live peer (tests).
#[cfg(test)]
fn live_peer_count(vol: &str) -> u64 {
    LIVE_PEER.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(vol).copied().unwrap_or(0)
}

/// `h/{h}/{vol}` (s1): `{h}` is 4 hex of blake3(vol), the random-first component.
pub fn key_of(name: &str) -> String {
    use glidefs_kernels::key_grammar::{Fam, KeyArgs};
    crate::block::pack_ref::rel_key(&KeyArgs { fam: Fam::Head, h: crate::block::pack_ref::vol_h(name), vol: name.as_bytes(), inc: 0, tok: 0, seq: 0, cid: 0, x: b"" })
}

fn check_name(name: &str) -> Result<()> {
    if name.is_empty() || name.contains('/') || name == "." || name == ".." {
        return Err(Error::Store(Failure::Refused(format!("volume name {name:?}"))));
    }
    Ok(())
}

// ---- the codec ----

fn put_wire(h: &Head) -> [u8; WIRE_LEN] {
    let w = hk::encode(h);
    let mut b = BytesMut::with_capacity(WIRE_LEN);
    b.put_u32(w.fmt);
    b.put_u128(w.vol);
    b.put_u128(w.inc);
    b.put_u64(w.ver);
    b.put_u128(w.tok);
    b.put_u8(w.life_tag);
    b.put_u128(w.def);
    b.put_u64(w.published);
    b.put_u64(w.cut_hw);
    b.put_u8(w.indexed_tag);
    b.put_u8(w.man_tag);
    b.put_u128(w.man);
    b.put_u128(w.holder);
    b.put_u8(w.class_tag);
    b.put_u128(w.mark);
    b.put_u64(w.mark_since);
    b.put_u64(w.rollbacks);
    let crc = crc_fast::crc32_iscsi(&b);
    b.put_u32(crc as u32);
    b.as_ref().try_into().expect("WIRE_LEN bytes")
}

/// The object for `h` and `body`. `h.def` and `h.manifest` must be the ids of `body` (a step's output with the body that goes with it).
pub fn encode(h: &Head, body: &Body) -> Bytes {
    // A head that names a spill carries the key of its `m/` where an inline head carries the manifest: the manifest is the `m/` object's.
    let manifest: &[u8] = if matches!(h.manifest, Manifest::Spill(_)) { &body.spill } else { &body.manifest };
    let def = body.order.encode(&body.def);
    let mut b = BytesMut::with_capacity(WIRE_LEN + 4 + def.len() + manifest.len());
    b.extend_from_slice(&put_wire(h));
    b.put_u32(def.len() as u32);
    b.extend_from_slice(&def);
    b.extend_from_slice(manifest);
    b.freeze()
}

fn take<const N: usize>(b: &mut &[u8]) -> [u8; N] {
    let (a, rest) = b.split_at(N);
    *b = rest;
    a.try_into().expect("N bytes")
}

/// Decode an object: the kernel's decision over the decoded scalars (length, CRC, tags), then the body must be the one the head names.
pub fn decode(key: &str, bytes: &Bytes) -> Result<(Fresh, Body)> {
    let bad = |why| Error::Corrupt { key: key.to_string(), why };
    // The fmt is the first field: a head of another fmt (an older release's, shorter or longer, with its own CRC range) is named before anything else is read.
    if let Some(fmt) = bytes.get(..4).map(|b| u32::from_be_bytes(b.try_into().expect("4 bytes"))).filter(|f| *f != hk::FMT && !cfg!(feature = "mut_head_fmt_unchecked")) {
        *HEAD_FMT_REFUSED.lock().unwrap_or_else(std::sync::PoisonError::into_inner).entry(fmt).or_default() += 1;
        tracing::error!(key, fmt, want = hk::FMT, "a legacy head: its fmt is not this release's; refused, never served");
        return Err(Error::LegacyHead { key: key.to_string(), fmt, want: hk::FMT });
    }
    if bytes.len() < WIRE_LEN + 4 {
        return Err(bad("shorter than a head"));
    }
    let crc_ok = crc_fast::crc32_iscsi(&bytes[..WIRE_LEN - 4]) as u32 == u32::from_be_bytes(bytes[WIRE_LEN - 4..WIRE_LEN].try_into().expect("4 bytes"));
    let mut s = &bytes[..WIRE_LEN - 4];
    let w = hk::Wire {
        fmt: u32::from_be_bytes(take(&mut s)),
        vol: u128::from_be_bytes(take(&mut s)),
        inc: u128::from_be_bytes(take(&mut s)),
        ver: u64::from_be_bytes(take(&mut s)),
        tok: u128::from_be_bytes(take(&mut s)),
        life_tag: take::<1>(&mut s)[0],
        def: u128::from_be_bytes(take(&mut s)),
        published: u64::from_be_bytes(take(&mut s)),
        cut_hw: u64::from_be_bytes(take(&mut s)),
        indexed_tag: take::<1>(&mut s)[0],
        man_tag: take::<1>(&mut s)[0],
        man: u128::from_be_bytes(take(&mut s)),
        holder: u128::from_be_bytes(take(&mut s)),
        class_tag: take::<1>(&mut s)[0],
        mark: u128::from_be_bytes(take(&mut s)),
        mark_since: u64::from_be_bytes(take(&mut s)),
        rollbacks: u64::from_be_bytes(take(&mut s)),
    };
    let Some(fresh) = hk::decode(&w, WIRE_LEN, crc_ok) else {
        // The release's one head fmt (T0.2 b): the kernel refuses any other; a head of another fmt is counted by the fmt it carries and named a legacy
        // head, so anything an older binary wrote into the wiped store is visible and inert (never served, never fast-purged).
        return Err(bad("the kernel refuses its fields"));
    };
    let rest = &bytes[WIRE_LEN..];
    let def_len = u32::from_be_bytes(rest[..4].try_into().expect("4 bytes")) as usize;
    if rest.len() < 4 + def_len {
        return Err(bad("definition runs past the object"));
    }
    let tail = bytes.slice(WIRE_LEN + 4 + def_len..);
    let def = bytes.slice(WIRE_LEN + 4..WIRE_LEN + 4 + def_len);
    if content_id(&def) != fresh.head().def {
        return Err(bad("definition is not the one the head names"));
    }
    let (order, def) = Order::decode(key, def)?;
    let body = match fresh.head().manifest {
        Manifest::Inline(id) if id == content_id(&tail) => Body { order, def, manifest: tail, spill: Bytes::new() },
        Manifest::Inline(_) => return Err(bad("manifest is not the one the head names")),
        // The tail of a spilled head is the key of its `m/`, which must end in the id it names (`.{cid}`, the id's high 64 bits).
        Manifest::Spill(id) => {
            let named = std::str::from_utf8(&tail).is_ok_and(|k| k.ends_with(&format!(".{:016x}", (id >> 64) as u64)));
            if !named {
                return Err(bad("a spilled head's key is not the m/ its id names"));
            }
            Body { order, def, manifest: Bytes::new(), spill: tail }
        }
    };
    Ok((fresh, body))
}

fn fresh_of(h: &Head) -> Fresh {
    hk::decode(&hk::encode(h), WIRE_LEN, true).expect("a head the kernel produced decodes")
}

// ---- the store, as the kernel drives it ----

/// One operation's view of the head's key: the versions it knows etags for, the body its CAS carries, and what it saw.
struct Io<'a> {
    store: &'a dyn MetaStore,
    key: &'a str,
    known: Vec<(u64, String)>,
    send: Body,
    seen: Mutex<Vec<(u64, String, Body)>>,
}

impl<'a> Io<'a> {
    fn new(store: &'a dyn MetaStore, key: &'a str, known: Vec<(u64, String)>, send: Body) -> Self {
        Self { store, key, known, send, seen: Mutex::new(Vec::new()) }
    }

    /// The etag and body of version `ver` as this operation wrote or read it.
    fn version(&self, ver: u64) -> Option<(String, Body)> {
        self.seen.lock().expect("seen").iter().rev().find(|(v, ..)| *v == ver).map(|(_, e, b)| (e.clone(), b.clone()))
    }

    fn last_read(&self, stored: &Fresh) -> Result<Read> {
        let (etag, body) = self.version(stored.head().ver).ok_or(Error::Corrupt { key: self.key.to_string(), why: "a read the operation did not make" })?;
        Ok(Read { fresh: stored.clone(), body, etag })
    }
}

impl HeadStore for Io<'_> {
    type Error = Error;

    async fn read(&self) -> Result<Option<Fresh>> {
        let Some(v) = self.store.get(self.key).await? else { return Ok(None) };
        if let Some(Retire(through)) = Retire::decode(self.key, &v.value)? {
            // A marker is no head. Only a birth may use its ETag (zero is not a live head version).
            let order = Order { through: Some(through), flush: None };
            self.seen.lock().expect("seen").push((0, v.etag, Body { order, ..Body::default() }));
            return Ok(None);
        }
        let (fresh, body) = decode(self.key, &v.value)?;
        self.seen.lock().expect("seen").push((fresh.head().ver, v.etag, body));
        Ok(Some(fresh))
    }

    async fn cas(&self, c: &Checked) -> Result<Cas> {
        let bytes = encode(c.head(), &self.send);
        let ver = c.head().ver;
        let applied = |etag: String| {
            self.seen.lock().expect("seen").push((ver, etag, self.send.clone()));
            Cas::Applied
        };
        // A create normally uses If-None-Match. Only replacing a retirement uses the ETag of the marker.
        let r = if c.cond() == 0 && self.send.order.through.is_none() {
            match self.store.create(self.key, bytes).await {
                Ok(metastore::Created::Created(e)) => Ok(applied(e)),
                Ok(metastore::Created::AlreadyExists | metastore::Created::DeletedConcurrently) => Ok(Cas::Refused),
                Err(e) => Err(e),
            }
        } else {
            let etag = self
                .known
                .iter()
                .find(|(v, _)| *v == c.cond())
                .map(|(_, e)| e.clone())
                .ok_or(Error::Corrupt { key: self.key.to_string(), why: "a CAS on a version the writer holds no etag for" })?;
            match self.store.put_if(self.key, &etag, bytes).await {
                Ok(metastore::Cas::Put(e)) => Ok(applied(e)),
                Ok(metastore::Cas::Precondition) => Ok(Cas::Refused),
                Err(e) => Err(e),
            }
        };
        match r {
            Ok(c) => Ok(c),
            Err(Failure::Ambiguous(_)) => Ok(Cas::Ambiguous),
            Err(e) => Err(Error::Store(e)),
        }
    }
}

/// An adopted read, replayed: `attach` mints an `Owned` from a read the writer already made.
struct Replay(Fresh);

impl HeadStore for Replay {
    type Error = Error;
    async fn read(&self) -> Result<Option<Fresh>> {
        Ok(Some(self.0.clone()))
    }
    async fn cas(&self, _: &Checked) -> Result<Cas> {
        unreachable!("a replayed read is never written")
    }
}

async fn adopt(f: &Fresh) -> Owned {
    match hk::attach(&Replay(f.clone())).await {
        Ok(Some(o)) => o,
        _ => unreachable!("a replayed read adopts"),
    }
}

/// The slot-rule keys of `refs`, the packs this writer's manifest names that no commit of its has named yet (`VolumeManifest::unnamed`). Every
/// one goes to the kernel's slot rule with the commit, so none is named under another token or at a slot already passed.
pub fn new_pack_keys<'a>(vol: &str, head: &Head, refs: impl Iterator<Item = &'a crate::block::pack_ref::PackRef>) -> Vec<PackKey> {
    use crate::block::pack_ref::PackRef;
    let mut keys = Vec::new();
    for r in refs {
        if let PackRef::Vol { src, seq, .. } = r
            && &*src.vol == vol
        {
            let k = PackKey { vol: head.vol, inc: src.inc, tok: src.tok, seq: *seq };
            if !keys.contains(&k) {
                keys.push(k);
            }
        }
    }
    keys
}

// ---- the manifest's spill (DynamoDB, s2, s9.6) ----

/// The 128-bit id a head's manifest names, inline or spilled.
fn named_id(m: &Manifest) -> u128 {
    match *m {
        Manifest::Inline(id) | Manifest::Spill(id) => id,
    }
}

/// Where a head's manifest lives besides the head: the pool's data store (the `m/` objects sit beside the packs) and the metadata store (the re-read of
/// the head after a 404). One per [`HeadRegister`], cloned into each [`HeadHandle`].
#[derive(Clone)]
struct Spills {
    store: Arc<dyn MetaStore>,
    /// The pool's data store and its prefix (`P`). `None`: a register with no data store, which can only hold inline manifests.
    objects: Option<(Arc<dyn ObjectStore>, String)>,
}

impl Spills {
    /// The form of a manifest of `len` bytes here: the kernel's `manifest_form` over this backend.
    fn form(&self, len: usize) -> Form {
        manifest_form(crate::metastore::is_table(self.store.backend()), len as u64)
    }

    /// `P/m/{h}/{vol}/{inc}/{tok}/{seq}.{cid}` of the spill a commit of `h` (the head the commit writes: its token, its slot) names, `cid` the high 64 bits of
    /// the manifest's id. `head_key` is the head's key.
    fn mint(&self, head_key: &str, h: &Head, id: u128) -> Result<String> {
        let (_, pool) = self.objects.as_ref().ok_or_else(|| Error::Store(Failure::Refused("a spilled manifest needs the pool's data store, and this register has none".into())))?;
        let vol = head_key.rsplit('/').next().unwrap_or(head_key);
        use glidefs_kernels::key_grammar::{Fam, KeyArgs};
        Ok(crate::block::pack_ref::key_text(pool, &KeyArgs { fam: Fam::Spill, h: crate::block::pack_ref::vol_h(vol), vol: vol.as_bytes(), inc: h.inc, tok: h.tok, seq: h.published, cid: (id >> 64) as u64, x: b"" }))
    }

    /// PUT the `m/` create-only, before the head that names it is written. An `m/` already there is the same key, so the same slot and content (a redo
    /// after an ambiguous PUT or a lost CAS): left as is. Any other answer is an error and nothing names the object. Only a manifest the kernel says
    /// spills is written (`manifest_form`): a caller that asks for any other is refused with nothing written.
    async fn write_m(&self, key: &str, manifest: &Bytes) -> Result<()> {
        if glidefs_kernels::ddb_meta::manifest_form(crate::metastore::is_table(self.store.backend()), manifest.len() as u64) != Form::Spill {
            return Err(Error::Corrupt { key: key.to_string(), why: "an m/ for a manifest that does not spill" });
        }
        let (objects, _) = self.objects.as_ref().ok_or_else(|| Error::Store(Failure::Refused("no data store for the m/".into())))?;
        match objects.put_opts(&ObjectPath::from(key), PutPayload::from(manifest.clone()), PutOptions::from(PutMode::Create)).await {
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => Ok(()),
            Err(e) => Err(Error::Store(Failure::Ambiguous(format!("PUT {key}: {e}")))),
        }
    }

    /// The manifest bytes of a head read: the read itself when its manifest is inline or already resolved, else the `m/` it names, GET and checked
    /// against the id. An `m/` that answers 404 is `ddb_meta::after_404` (s9.6): the head is read again; LOST only if the current head still names
    /// it ([`Error::LineageLost`]), followed if it names another (bounded), unavailable (an ambiguous store error) when the re-reads run out or fail,
    /// and [`Error::NotFound`] when the head is gone (purged).
    async fn resolve(&self, head_key: &str, read: Read) -> Result<Read> {
        let mut r = read;
        let mut tried = 0u32;
        loop {
            let h = *r.head();
            let Manifest::Spill(id) = h.manifest else { return Ok(r) };
            if !crate::metastore::is_table(self.store.backend()) {
                return Err(Error::Corrupt { key: head_key.to_string(), why: "a spilled manifest on an S3 head" });
            }
            if !r.body.manifest.is_empty() && content_id(&r.body.manifest) == id {
                return Ok(r);
            }
            let Some((objects, _)) = self.objects.as_ref() else {
                return Err(Error::Store(Failure::Refused("a spilled head needs the pool's data store, and this register has none".into())));
            };
            let key = String::from_utf8(r.body.spill.to_vec()).map_err(|_| Error::Corrupt { key: head_key.to_string(), why: "a spilled head's key is not text" })?;
            match objects.get(&ObjectPath::from(key.as_str())).await {
                Ok(got) => {
                    let bytes = got.bytes().await.map_err(|e| Error::Store(Failure::Ambiguous(format!("GET {key}: {e}"))))?;
                    if content_id(&bytes) != id {
                        return Err(Error::Corrupt { key, why: "the m/ is not the manifest the head names" });
                    }
                    r.body.manifest = bytes;
                    return Ok(r);
                }
                Err(object_store::Error::NotFound { .. }) => {
                    let io = Io::new(&*self.store, head_key, vec![], Body::default());
                    let (now, next) = match io.read().await {
                        Ok(None) => (HeadNow::Absent, None),
                        Ok(Some(f)) => {
                            let again = io.last_read(&f)?;
                            let now = match again.head().manifest {
                                Manifest::Spill(_) if again.body.spill.as_ref() == key.as_bytes() => HeadNow::NamesSame,
                                Manifest::Spill(_) => HeadNow::NamesOther,
                                Manifest::Inline(_) => HeadNow::Inline,
                            };
                            (now, Some(again))
                        }
                        Err(_) => (HeadNow::Err, None),
                    };
                    match after_404(now, tried) {
                        Spill::Lost => return Err(Error::LineageLost),
                        Spill::Purged => return Err(Error::NotFound),
                        Spill::Retry => return Err(Error::Store(Failure::Ambiguous(format!("the m/ {key} answered 404 and the head did not settle: unavailable, not lost")))),
                        Spill::Reread => {
                            tried += 1;
                            r = next.ok_or(Error::Corrupt { key: head_key.to_string(), why: "a re-read the kernel asked for was not made" })?;
                        }
                    }
                }
                Err(e) => return Err(Error::Store(Failure::Ambiguous(format!("GET {key}: {e}")))),
            }
        }
    }
}

// ---- the register ----

#[derive(Clone)]
pub struct HeadRegister {
    store: Arc<dyn MetaStore>,
    spills: Spills,
}

/// The create grant (CE-D1) has passed: [`HeadRegister::grant`] made it and [`HeadRegister::create_granted`] spends it. It is the only way
/// to write a create without asking again, so a create cannot skip the gate; it is not `Clone`, so one grant admits one create.
pub struct Granted(());

/// The wait before the `Live` write is sent again, doubled each time.
const LIVE_RETRY_START_MS: u64 = 100;

/// This call's own create-only head write landed (an ambiguous reply re-read as the head sent included). Only [`HeadRegister::create_granted`]
/// makes one, so whatever asks for it (the unwind that deletes a failed create's head) cannot be had by a create that adopted a head.
#[derive(Debug)]
pub struct Wrote(());

/// What [`HeadRegister::create`] answered.
pub enum Created {
    /// The head was absent and now holds the create; the writer's handle.
    Created(HeadHandle, Wrote),
    /// A head is stored (a create-only refusal): nothing changed. The kernel's create step decides what that means (K4).
    Exists(Box<Read>),
    /// The create did not apply and the name is absent now: it was removed while the create was in flight (S3's create-only 409), or the
    /// write got no answer and did not land.
    DeletedConcurrently,
    /// The name was retired at this or a newer token. This create cannot ever land.
    Retired,
}

/// A writer's hold on a head: `V_own` and `V_a` (s2.3) and the etag and body of `V_own`. Commits through one handle are serialized.
pub struct HeadHandle {
    store: Arc<dyn MetaStore>,
    spills: Spills,
    key: String,
    st: tokio::sync::Mutex<State>,
}

struct State {
    v_own: Owned,
    v_a: Owned,
    etag: String,
    body: Body,
    /// Every head a commit sent over `V_own` that has no answer yet: recorded before the CAS, so a call that fails, or is dropped part way, cannot
    /// forget it. Each is conditioned on `V_own`'s version, so at most one lands, however late; a re-read that holds one of them is this writer's
    /// own write (`head_kernel::was_sent`). Emptied when `V_own` moves: nothing conditioned on an older version can land after that.
    sent: Vec<Head>,
    /// A commit this writer never sent is under its own (a dead same-token predecessor's, `Conflict::SlotLost`), found by a write other than a
    /// commit: the manifest it serves lacks that commit's, so the next commit is answered [`Error::SlotLost`].
    behind: bool,
}

impl State {
    /// `o` is this writer's version now. A version that moved leaves every unanswered write dead: each was conditioned on the old one. Re-adopting
    /// the same version keeps them.
    fn own(&mut self, o: Owned, etag: String, body: Body) {
        if o.head().ver != self.v_own.head().ver {
            self.sent.clear();
        }
        self.v_own = o;
        self.etag = etag;
        self.body = body;
    }
}

/// What a commit wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Committed {
    /// The head's `published` after the commit: the slot of this commit.
    pub published: u64,
    /// The head's `cut_hw` after the commit: a cut's W-cut leaves it at or above its slot (`cut_plan` refuses a commit that did not).
    pub cut_hw: u64,
    pub ver: u64,
    /// The token the head holds now (the sync decides `tok'`).
    pub tok: u128,
    /// Whether this commit's bytes are in the head by a write of its own. `false`: nothing needed writing (`head_kernel::commit_needed`), so the
    /// store was not asked who owns the head.
    pub written: bool,
}

/// A `W-commit` request. `keys` are the new pack keys the manifest names (each must pass `may_name`, checked by the kernel's step).
pub struct Commit {
    pub manifest: Bytes,
    pub held: u128,
    pub cut: bool,
    pub keys: Vec<PackKey>,
    /// The manifest names bytes the writer's local files do not durably hold (`head_kernel::commit_mark_spec`).
    pub ahead_of_disk: bool,
}

impl HeadRegister {
    pub fn new(store: Arc<dyn MetaStore>) -> Self {
        Self { spills: Spills { store: store.clone(), objects: None }, store }
    }

    /// The pool's data store and prefix, where a spilled manifest's `m/` object lives (beside the packs). A DynamoDB register needs it; S3 never spills.
    pub fn with_objects(mut self, objects: Arc<dyn ObjectStore>, pool: &str) -> Self {
        self.spills.objects = Some((objects, pool.trim_end_matches('/').to_string()));
        self
    }

    /// Candidate names, including retirements. Only a successful read counts as a head (`list` is complete, C8: a failed listing is an error, never a short answer).
    pub async fn names(&self) -> Result<Vec<String>> {
        let keys = self.store.list("h").await?;
        Ok(keys.iter().filter_map(|k| k.rsplit_once('/').map(|(_, name)| name.to_string())).collect())
    }

    /// The head of `name`, or `None`, with its manifest: a spilled one is read from its `m/` ([`Spills::resolve`], s9.6: [`Error::LineageLost`] only if
    /// the current head still names an `m/` that is gone).
    pub async fn read(&self, name: &str) -> Result<Option<Read>> {
        let Some(r) = self.read_raw(name).await? else { return Ok(None) };
        match self.spills.resolve(&key_of(name), r).await {
            Ok(r) => Ok(Some(r)),
            Err(Error::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The head of `name`, or `None`, as stored: a spilled head's `body.manifest` is empty and its `m/` is unread. The collector's read (`gc_pass`
    /// reads the `m/` as a step of its own, s9.2).
    pub async fn read_raw(&self, name: &str) -> Result<Option<Read>> {
        check_name(name)?;
        let key = key_of(name);
        let io = Io::new(&*self.store, &key, vec![], Body::default());
        match io.read().await? {
            None => Ok(None),
            Some(f) => Ok(Some(io.last_read(&f)?)),
        }
    }

    /// The key of the `m/` a raw head names (`None`: inline).
    pub fn spill_key(r: &Read) -> Option<String> {
        match r.head().manifest {
            Manifest::Inline(_) => None,
            Manifest::Spill(_) => Some(String::from_utf8_lossy(&r.body.spill).into_owned()),
        }
    }

    fn handle(&self, key: String, v_own: Owned, v_a: Owned, etag: String, body: Body) -> HeadHandle {
        HeadHandle { store: self.store.clone(), spills: self.spills.clone(), key, st: tokio::sync::Mutex::new(State { v_own, v_a, etag, body, sent: Vec::new(), behind: false }) }
    }

    /// [`Self::create`] by a test holder (node 0, incarnation 0, an instance): only tests create a head with no holder of their own.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn create_unheld(&self, name: &str, tok: u128, life: Life, def: Bytes, manifest: Bytes) -> Result<Created> {
        self.create(name, tok, life, def, manifest, Holder::new(0, 0, Class::Instance), 0).await
    }

    /// `W-create`: the incarnation is minted here (D19). `tok` is the caller's token (0: a fork into a new name with no attach stamp).
    /// `mark` is the writer mark the head is BORN with (bug 23: the creator's persisted attach id, `0` only for a head no cache writes through), so
    /// the volume's first session is covered like every later one.
    pub async fn create(&self, name: &str, tok: u128, life: Life, def: Bytes, manifest: Bytes, who: Holder, mark: u128) -> Result<Created> {
        let granted = self.grant().await?;
        self.create_granted(granted, name, tok, life, def, manifest, who, mark).await
    }

    /// CE-D1: a create is a grant: no write reaches a table that is not the paired one. The wait is for a check of the table that began after
    /// this call (the metastore's gate ticket is asked here), so a caller may ask for it early, run its own reads beside it, and spend it in
    /// [`Self::create_granted`]: the check still precedes the write, and what it saw is as fresh as the wait made it.
    pub async fn grant(&self) -> Result<Granted> {
        if !cfg!(feature = "mut_create_ungated") {
            self.store.before_grant().await?;
        }
        Ok(Granted(()))
    }

    /// [`Self::create`] after its grant ([`Self::grant`]).
    pub async fn create_granted(&self, _granted: Granted, name: &str, tok: u128, life: Life, def: Bytes, manifest: Bytes, who: Holder, mark: u128) -> Result<Created> {
        check_name(name)?;
        let key = key_of(name);
        let draw = rand::random::<u128>();
        let cid = content_id(&manifest);
        // The kernel's form: a DynamoDB manifest over 8 KB is a spill, PUT before the head that names it.
        let named = match self.spills.form(manifest.len()) {
            Form::Inline => Manifest::Inline(cid),
            Form::Spill => Manifest::Spill(cid),
        };
        let c = hk::create(vol_id(name), draw, 0, tok, life, content_id(&def), named, who.id, who.class, mark).map_err(Error::Refused)?;
        let mut spill = Bytes::new();
        if matches!(named, Manifest::Spill(_)) {
            let at = self.spills.mint(&key, c.head(), cid)?;
            self.spills.write_m(&at, &manifest).await?;
            spill = Bytes::from(at.into_bytes());
        }
        let mut body = Body { def, manifest, spill, ..Body::default() };
        let mut io = Io::new(&*self.store, &key, vec![], body.clone());
        let mut written = hk::write(&io, &c).await?;
        if matches!(written, Written::Refused(None)) && let Some((etag, marker)) = io.version(0) {
            let through = marker.order.through.expect("retired key");
            let Some(grant) = glidefs_kernels::head_order::successor(through, tok) else { return Ok(Created::Retired) };
            body.order.through = Some(grant.through());
            let def = content_id(&body.order.encode(&body.def));
            let c = hk::create(vol_id(name), draw, 0, tok, life, def, named, who.id, who.class, mark).map_err(Error::Refused)?;
            io = Io::new(&*self.store, &key, vec![(0, etag)], body.clone());
            written = hk::write(&io, &c).await?;
        }
        match written {
            Written::Landed(o) => {
                let (etag, _) = io.version(o.head().ver).ok_or(Error::Corrupt { key: key.clone(), why: "an applied create left no etag" })?;
                let v_a = adopt(&fresh_of(o.head())).await;
                Ok(Created::Created(self.handle(key, o, v_a, etag, body), Wrote(())))
            }
            Written::Refused(Some(f)) => Ok(Created::Exists(Box::new(self.spills.resolve(&key, io.last_read(&f)?).await?))),
            Written::Refused(None) => Ok(Created::DeletedConcurrently),
        }
    }

    /// Attach/seize with no verdict: a test fixture's attach. It keeps the head's mark (`Verdict::Replay`, mark `0`). Production attaches only through
    /// [`Self::attach_marked`], which needs the go-ahead the cache-loss verdict mints.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn attach(&self, name: &str, held: u128) -> Result<HeadHandle> {
        self.attach_on(name, held, None, None).await
    }

    /// [`Self::attach`] on a read the caller just made (`first`), as `who`: a test fixture's attach (see `attach`).
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn attach_on(&self, name: &str, held: u128, first: Option<Read>, who: Option<Holder>) -> Result<HeadHandle> {
        // Test-only: this fn and the constructor exist only with `test-utils`, so no production build mints a go-ahead by literal.
        self.attach_marked(name, held, first, who, |_| Ok::<_, std::convert::Infallible>(glidefs_kernels::cache_loss::attach_go_keeping_the_mark())).await.map_err(Decided::head)
    }

    /// Attach/seize. `held` is the caller's composite fence token. A token below the stored one is [`Error::Fenced`]; above it, the head is stamped
    /// (`W-seize`); equal, nothing is written. A `Creating` head attaches as it is: completing it is the create kernel's (K4).
    ///
    /// `first`: a read the caller just made and decided on, saving the GET a recovering writer would repeat; a lost race re-reads. `who` (an API attach):
    /// the CAS is written iff `fence_kernel::attach_seize` says so, which is when the token rose or the stored holder is not `who` (every holder change
    /// moves `ver`); with no `who` (a recovery or a collector attach) the stored holder and class are kept.
    ///
    /// `decide` is the cache-loss verdict (bug 26, `cache_loss::attach_go`: decided over the head's mark and the cache's id, and `CacheLost` mints none). It is
    /// called on EVERY read this fn seizes over, the caller's `first` and each re-read after a lost CAS, and returns the go-ahead, the only way into a seize,
    /// so no attach path can skip the verdict and no seize carries a verdict decided over a head other than the one its CAS is conditioned on (a verdict
    /// of `Replay` carries mark `0`, which the head kernel admits over any mark: kept past a lost CAS it would seize over a foreign writer's unpublished
    /// writes). It carries the writer mark (the attach id, `0` = leave the head's) the seize's own CAS sets
    /// (bug 22, `cache_loss::mark_to_set`): the attach writes whenever it carries a mark the head does not hold, so a writer that sets its mark costs no
    /// CAS beyond the seize it would have made, and one more when the token and holder were unchanged.
    pub async fn attach_marked<E>(
        &self,
        name: &str,
        held: u128,
        first: Option<Read>,
        who: Option<Holder>,
        mut decide: impl FnMut(&KernelHead) -> std::result::Result<glidefs_kernels::cache_loss::AttachGo, E>,
    ) -> std::result::Result<HeadHandle, Decided<E>> {
        check_name(name).map_err(Decided::Head)?;
        let key = key_of(name);
        let mut tries = 0u32;
        let mut first = first;
        let decided = first.is_some();
        let mut kept: Option<u128> = None;
        loop {
            // CE-D1: a grant of an existing head is made against the paired table only (DynamoDB re-validates its TableId; S3: nothing).
            self.store.before_grant().await?;
            let (f, r) = match first.take() {
                Some(r) => (r.fresh.clone(), r),
                None => {
                    let io = Io::new(&*self.store, &key, vec![], Body::default());
                    let Some(f) = io.read().await? else { return Err(Error::NotFound.into()) }; // attach_on: the read the fence decides on
                    let r = io.last_read(&f)?;
                    (f, r)
                }
            };
            // The handle holds the manifest bytes (`current`): a spilled one is read now, as a wake on another node reads it (s9.6).
            let r = self.spills.resolve(&key, r).await?;
            let stored = *f.head();
            // The verdict over THIS read, every time round: the seize below is conditioned on this read's version, so the mark it carries is decided on this read's mark.
            // `mut_attach_verdict_on_first_read`: the first read's go-ahead is kept past a lost CAS (the hole this closes).
            let mark = match kept {
                Some(m) if cfg!(feature = "mut_attach_verdict_on_first_read") => m,
                _ => decide(&stored).map_err(Decided::Refused)?.mark(),
            };
            kept = Some(mark);
            // The whole decision is the fence kernel's: reject, grant without a stamp (an equal token from the same holder writes nothing), or grant and seize.
            let me = who.map_or(stored.holder, |w| w.id);
            let a = attach_seize((stored.tok >> 64) as u64, stored.tok as u64, stored.holder, (held >> 64) as u64, held as u64, me, true);
            if a.fence == Fence::Reject {
                return Err(Error::Fenced { stored: stored.tok }.into());
            }
            if !a.write && (mark == 0 || mark == stored.mark) {
                return Ok(self.handle(key, adopt(&f).await, adopt(&f).await, r.etag, r.body));
            }
            let c = hk::step_fresh(&f, &FreshEvent::Seize { inc: stored.inc, tok: held, holder: me, class: who.map_or(stored.class, |w| w.class), mark }).map_err(|r| Decided::Head(Error::Refused(r)))?;
            // `mut_attach_first_cas_on_fresh`: a decision made on the caller's earlier read is stamped with a CAS on the version the head holds NOW.
            let etag = if cfg!(feature = "mut_attach_first_cas_on_fresh") && decided { self.store.get(&key).await?.map_or_else(|| r.etag.clone(), |v| v.etag) } else { r.etag.clone() };
            let io = Io::new(&*self.store, &key, vec![(stored.ver, etag)], r.body.clone());
            match hk::write(&io, &c).await? { // attach_on: the seize is one CAS on the read's version
                Written::Landed(o) => {
                    let (etag, _) = io.version(o.head().ver).ok_or(Error::Corrupt { key: key.clone(), why: "an applied seize left no etag" }).map_err(Decided::Head)?;
                    let v_a = adopt(&fresh_of(o.head())).await;
                    return Ok(self.handle(key, o, v_a, etag, r.body));
                }
                // Another writer moved the head between the read and the stamp: read again and decide again (the fence may now refuse us).
                Written::Refused(_) => {
                    tries += 1;
                    if next_try(Site::ManifestRebase, tries, true) == Next::GiveUp {
                        return Err(Error::Raced.into());
                    }
                }
            }
        }
    }

    /// One write on a fresh read (`W-claim`): the step on the read, the CAS on the read's version. `on` is a read the caller made and
    /// decided on: the step and the CAS use it, with no second GET, and the write is that one attempt, never read again. A head that moved since
    /// is a refused CAS (a 412 on the read's etag), so the decision is only ever applied to the version it was made on: [`Error::Raced`] for the
    /// caller to decide again, or [`Error::NotFound`] when the key is gone. With no `on`, a refused CAS is read again and the step re-run,
    /// bounded: a fresh predecessor owns no manifest, so a stale one is only a refusal.
    async fn fresh_write(&self, name: &str, on: Option<Read>, event: impl Fn(&Head, &mut Body) -> FreshEvent) -> Result<(Owned, String, Body)> {
        check_name(name)?;
        let key = key_of(name);
        let mut tries = 0u32;
        let decided = on.is_some();
        let mut on = on;
        loop {
            let (f, r) = match on.take() {
                Some(r) => (r.fresh.clone(), r),
                None => {
                    let io = Io::new(&*self.store, &key, vec![], Body::default());
                    let Some(f) = io.read().await? else { return Err(Error::NotFound) };
                    let r = io.last_read(&f)?;
                    (f, r)
                }
            };
            let mut body = r.body;
            let c = hk::step_fresh(&f, &event(f.head(), &mut body)).map_err(Error::Refused)?;
            let io = Io::new(&*self.store, &key, vec![(f.head().ver, r.etag)], body.clone());
            match hk::write(&io, &c).await? {
                Written::Landed(o) => {
                    let (etag, _) = io.version(o.head().ver).ok_or(Error::Corrupt { key, why: "an applied write left no etag" })?;
                    return Ok((o, etag, body));
                }
                Written::Refused(stored) => {
                    if decided {
                        return Err(if stored.is_none() { Error::NotFound } else { Error::Raced });
                    }
                    tries += 1;
                    if next_try(Site::ManifestRebase, tries, true) == Next::GiveUp {
                        return Err(Error::Raced);
                    }
                }
            }
        }
    }

    /// `W-claim` (the slow-path purge's first step): `Purging`, token `MAX`. The claim is the purge's own version: delete it with [`Self::delete_claimed`].
    /// It names the incarnation the purge was issued for: a head of another incarnation (a redelivered purge of i1 meeting a re-created i2) is
    /// refused `Error::Refused(WrongIncarnation)`, loudly, and nothing is written.
    pub async fn claim(&self, name: &str, expected_inc: u128) -> Result<Claim> {
        let (o, etag, body) = self.fresh_write(name, None, |_, _| FreshEvent::Claim { inc: expected_inc, retired_def: None }).await?;
        Ok(Claim { key: key_of(name), owned: o, etag, through: body.order.through })
    }

    /// [`Self::claim`] on the read the caller decided on (`on`, from [`Self::read`]): no second GET. The head has moved since ([`Error::Raced`])
    /// means the decision is stale: the CAS on the read's etag is refused and nothing is written. One attempt, never re-read: the caller reads
    /// the holder again.
    pub async fn claim_at(&self, name: &str, on: Read) -> Result<Claim> {
        self.claim_for(name, on, None).await
    }

    /// On the slow path the claim can outlive this process. Seal any retirement into it at the same time as the claim.
    pub(crate) async fn claim_for(&self, name: &str, on: Read, retire: Option<Retire>) -> Result<Claim> {
        let (o, etag, body) = self.fresh_write(name, Some(on), |h, body| {
            let retired_def = retire.map(|r| {
                body.order.through = glidefs_kernels::head_order::after_delete(body.order.through, Some(r.0));
                content_id(&body.order.encode(&body.def))
            });
            FreshEvent::Claim { inc: h.inc, retired_def }
        }).await?;
        Ok(Claim { key: key_of(name), owned: o, etag, through: body.order.through })
    }

    /// `W-rollback` (bug 22): the operator accepts that the acknowledged writes of the attach `(mark, since)` names (the refusal's) are gone. Clears the mark and counts the
    /// acceptance (`rollbacks`, the identity a consumer that must not trust older state reads). Returns the head's `rollbacks` after the write.
    /// [`hk::Refusal::NoMark`] (as `Error::Refused`) when the head holds no mark: nothing to accept, nothing written. [`hk::Refusal::MarkMoved`]
    /// when another attach's mark stands: nothing written. Decided on every read, a lost CAS's re-read included.
    pub async fn rollback(&self, name: &str, mark: u128, since: u64) -> Result<u64> {
        let (o, _, _) = self.fresh_write(name, None, |h, _| FreshEvent::Rollback { inc: h.inc, mark, since }).await?;
        Ok(o.head().rollbacks)
    }

    /// The claim a purge made before it crashed: the head stands `Purging` (a redelivered purge). `None`: no head, or one that is not claimed. This is
    /// the fourth place an `Owned` is minted from a read (DESIGN v5.2 W1-ROWS 1.4), narrowly: only from a `Purging` head (written by `W-claim` alone,
    /// so every purger of the incarnation is the claim's writer in role) and only of `expected_inc`; a `Purging` head of another incarnation is
    /// `Refused(WrongIncarnation)` and nothing is adopted. The `Owned` is sealed inside the [`Claim`]: only `delete_claimed` reads it, so it cannot
    /// carry a commit, a cut or a live.
    pub async fn resume_claim(&self, name: &str, expected_inc: u128, on: Option<&Read>) -> Result<Option<Claim>> {
        let owned_read;
        let r = match on {
            Some(r) => r,
            None => match self.read(name).await? {
                Some(r) => {
                    owned_read = r;
                    &owned_read
                }
                None => return Ok(None),
            },
        };
        if r.head().life != Life::Purging && !cfg!(feature = "mut_resume_claim_adopts_live") {
            return Ok(None);
        }
        if r.head().inc != expected_inc && !cfg!(feature = "mut_resume_claim_ignores_inc") {
            return Err(Error::Refused(hk::Refusal::WrongIncarnation));
        }
        Ok(Some(Claim { key: key_of(name), owned: adopt(&r.fresh).await, etag: r.etag.clone(), through: r.body.order.through }))
    }

    /// `W-delete` of the purge's claim, last. `Ok(false)`: another version stands (left).
    pub async fn delete_claimed(&self, claim: &Claim, expected_inc: u128, held: u128) -> Result<bool> {
        self.remove_claimed(claim, expected_inc, held, None).await
    }

    pub(crate) async fn remove_claimed(&self, claim: &Claim, expected_inc: u128, held: u128, retire: Option<Retire>) -> Result<bool> {
        hk::delete_owned(&claim.owned, expected_inc, held).map_err(Error::Refused)?;
        delete_at_on(&*self.store, &claim.key, &claim.etag, expected_inc, claim.through, retire).await
    }

    /// `W-delete` of a head with nothing to clean (`cut_hw == 0`, not indexed), on the read's version. `Ok(false)`: the head moved (left).
    pub async fn delete_clean(&self, name: &str, expected_inc: u128, held: u128) -> Result<bool> {
        check_name(name)?;
        let r = self.read(name).await?.ok_or(Error::NotFound)?;
        hk::delete_fresh(&r.fresh, expected_inc, held).map_err(Error::Refused)?;
        delete_at_on(&*self.store, &key_of(name), &r.etag, expected_inc, r.body.order.through, None).await
    }

    /// [`Self::delete_clean`] on the read the caller decided on (`on`): no GET. `hk::delete_fresh` on `on.fresh`, then the delete on `on.etag`, so a head that
    /// moved since is `Ok(false)` with nothing written (a conditional purge, `expect`).
    pub async fn delete_clean_at(&self, name: &str, on: &Read, expected_inc: u128, held: u128) -> Result<bool> {
        check_name(name)?;
        self.remove_clean_at(name, on, expected_inc, held, None).await
    }

    pub(crate) async fn remove_clean_at(&self, name: &str, on: &Read, expected_inc: u128, held: u128, retire: Option<Retire>) -> Result<bool> {
        hk::delete_fresh(&on.fresh, expected_inc, held).map_err(Error::Refused)?;
        delete_at_on(&*self.store, &key_of(name), &on.etag, expected_inc, on.body.order.through, retire).await
    }

    /// The collector's delete of a stale `Creating` head: the head at `name` must still be the one the collector judged (the same incarnation and
    /// version, `Creating`), and the delete is conditional on that version, so a create that went `Live` since, or a name created anew, is left.
    /// `Ok(false)`: not the head judged, or another version stands.
    pub async fn reap_creating(&self, name: &str, inc: u128, ver: u64) -> Result<bool> {
        check_name(name)?;
        let Some(r) = self.read(name).await? else { return Ok(false) };
        let h = r.head();
        if h.life != Life::Creating || h.inc != inc || h.ver != ver {
            return Ok(false);
        }
        hk::delete_fresh(&r.fresh, inc, h.tok).map_err(Error::Refused)?;
        delete_at_on(&*self.store, &key_of(name), &r.etag, inc, r.body.order.through, None).await
    }

}

/// Every head removal is conditional on the exact tag previously admitted. An explicit retirement
/// replaces the head directly. After an ambiguous reply only the original tag can be tried again.
async fn delete_at_on(store: &dyn MetaStore, key: &str, etag: &str, inc: u128, floor: Option<u128>, retire: Option<Retire>) -> Result<bool> {
    let mut tries = 0u32;
    loop {
        match order::remove(store, key, etag, floor, retire).await {
            Ok(done) => return Ok(done),
            Err(Failure::Ambiguous(_)) => {}
            Err(e) => return Err(e.into()),
        }
        tries += 1;
        if next_try(Site::ManifestRebase, tries, true) == Next::GiveUp {
            return Err(Error::Raced);
        }
        let io = Io::new(store, key, vec![], Body::default());
        let stored = io.read().await?;
        match hk::reread(&stored, inc) {
            Reread::NotFound => return Ok(true),
            Reread::LineageLost => return Ok(false),
            Reread::Proceed => {
                let Some(f) = stored else { return Ok(true) };
                if io.last_read(&f)?.etag != etag {
                    return Ok(false);
                }
            }
        }
    }
}

/// The purge's own claim version.
pub struct Claim {
    through: Option<u128>,
    key: String,
    owned: Owned,
    etag: String,
}

impl Claim {
    pub fn head(&self) -> &Head {
        self.owned.head()
    }
}

impl HeadHandle {
    /// `W-delete` of the head this writer holds (`V_own`, at `ver`) when it has nothing to clean (DESIGN-v5.1 s8: "none when the purger holds the head's
    /// version"): no GET. The kernel decides on `V_own` (`delete_owned`: the incarnation, `cut_hw == 0`, not indexed, the token not below the stored one) and the
    /// DELETE is conditional on `V_own`'s etag, so a head that moved since (a seize, a commit, another node's purge) is `Ok(false)` with nothing deleted: the caller
    /// reads the head and decides again. The handle's lock is held across the delete, so no commit of this writer interleaves.
    pub async fn delete_held(&self, expected_inc: u128, ver: u64) -> Result<bool> {
        self.remove_held(expected_inc, ver, None).await
    }

    pub(crate) async fn remove_held(&self, expected_inc: u128, ver: u64, retire: Option<Retire>) -> Result<bool> {
        let st = self.st.lock().await;
        let h = st.v_own.head();
        if h.ver != ver || !st.sent.is_empty() {
            return Ok(false);
        }
        hk::delete_owned(&st.v_own, expected_inc, h.tok).map_err(Error::Refused)?;
        delete_at_on(&*self.store, &self.key, &st.etag, expected_inc, st.body.order.through, retire).await
    }

    /// The head this writer holds now (`V_own`) and its body.
    pub async fn current(&self) -> (Head, Body) {
        let st = self.st.lock().await;
        (*st.v_own.head(), st.body.clone())
    }

    /// The stored head, read fresh (a GET; `None`: it is gone). Not `V_own`: what a cut's recheck compares with its own commit
    /// (`copy_verdict::cut_recheck`).
    pub async fn read_stored(&self) -> Result<Option<Read>> {
        let io = Io::new(&*self.store, &self.key, vec![], Body::default());
        match io.read().await? {
            None => Ok(None),
            Some(f) => Ok(Some(io.last_read(&f)?)),
        }
    }

    /// The version token of the head this writer holds (`V_own`).
    pub async fn etag(&self) -> String {
        self.st.lock().await.etag.clone()
    }

    /// A read this handle made, before anything is written over it: one of this writer's own unanswered writes is adopted (it landed); a commit
    /// it never sent, under its own token on the attach version (`Conflict::SlotLost`), is adopted and owed to the next commit. Any other head is
    /// left for the write to decide.
    async fn observe(&self, st: &mut State, f: &Fresh, read: Read, held: u128) -> Result<()> {
        if f.head().ver == st.v_own.head().ver {
            return Ok(());
        }
        let mine = hk::was_sent(f.head(), &st.sent);
        let inc = st.v_own.head().inc;
        let v = hk::on_conflict(&Some(f.clone()), mine, inc, held, &st.v_own, &st.v_a);
        if matches!(v.conflict, Conflict::Adopt | Conflict::SlotLost)
            && let Some(o) = v.adopted
        {
            let r = self.spills.resolve(&self.key, read).await?;
            st.own(o, r.etag, r.body);
            st.behind |= v.conflict == Conflict::SlotLost;
        }
        Ok(())
    }

    /// Settle commits that may have landed unanswered: read the head, and adopt it if it is one of them. They stay open while the head is still
    /// `V_own`: one may land later. A failed read leaves them open too.
    async fn settle(&self, st: &mut State, held: u128) -> Result<()> {
        if st.sent.is_empty() {
            return Ok(());
        }
        let io = Io::new(&*self.store, &self.key, vec![], Body::default());
        if let Some(f) = io.read().await? {
            let r = io.last_read(&f)?;
            self.observe(st, &f, r, held).await?;
        }
        Ok(())
    }

    /// The head this writer holds, as the read [`Error::SlotLost`] carries, its manifest resolved.
    async fn held_read(&self, st: &State) -> Result<Read> {
        let r = Read { fresh: fresh_of(st.v_own.head()), body: st.body.clone(), etag: st.etag.clone() };
        self.spills.resolve(&self.key, r).await
    }

    /// The head this writer holds and its body, once any unanswered commit that has landed is adopted ([`Self::settle`]): what a commit is built over.
    pub async fn settled(&self, held: u128) -> Result<(Head, Body)> {
        let mut st = self.st.lock().await;
        self.settle(&mut st, held).await?;
        Ok((*st.v_own.head(), st.body.clone()))
    }

    /// Settle an unanswered commit now ([`Self::settle`]), so the slot the writer names its next packs at is the head's. Returns the head the writer holds.
    pub async fn resolve(&self, held: u128) -> Result<Head> {
        // CE-D1: the wake resolve is a grant: a restored table refuses here, before the adopt that every later commit builds on.
        if !cfg!(feature = "mut_resolve_ungated") {
            self.store.before_grant().await?;
        }
        let mut st = self.st.lock().await;
        self.settle(&mut st, held).await?;
        Ok(*st.v_own.head())
    }

    /// Does this writer still hold the volume? The stored head is read now (not the handle's `V_own`) and its token compared with `held` by the
    /// fence's own decision (`fence_kernel::attach_fence`: a token below the stored one is refused). A tag writes a manifest nobody CASes, and a
    /// flush that writes no commit reports blocks published on its own manifest's word, so both ask this first: a holder that was fenced out
    /// must do neither. Writes nothing.
    pub async fn holds(&self, held: u128) -> Result<()> {
        let _st = self.st.lock().await;
        let io = Io::new(&*self.store, &self.key, vec![], Body::default());
        let Some(f) = io.read().await? else { return Err(Error::Gone) };
        let stored = *f.head();
        // A head claimed by a purge is gone to its writer: its token (`MAX`) is no newer holder's.
        if stored.inc != _st.v_own.head().inc || stored.life == HeadLife::Purging {
            return Err(Error::Gone);
        }
        if glidefs_kernels::fence_kernel::attach_fence(stored.tok, held) == glidefs_kernels::fence_kernel::Fence::Reject {
            return Err(Error::Fenced { stored: stored.tok });
        }
        Ok(())
    }

    /// `W-commit`, or `W-cut` with `cut`. On a refused or ambiguous CAS the kernel's `on_conflict` decides: `Rebase` re-runs the commit on the adopted
    /// head (bounded); [`Error::SlotLost`] has adopted the stored head and returns it for the caller to re-stage and commit again.
    pub async fn commit(&self, req: Commit) -> Result<Committed> {
        let mut st = self.st.lock().await;
        self.settle(&mut st, req.held).await?;
        if st.behind {
            let r = self.held_read(&st).await?;
            st.behind = false;
            return Err(Error::SlotLost(Box::new(r)));
        }
        let cid = content_id(&req.manifest);
        // T7.2: a commit the kernel says would change nothing but `ver` and `published` (not a cut, the manifest `V_own` stores, the token it holds) is
        // not written: `V_own` already names every block the manifest names, and answers the commit. A foreign write since is learned at the next
        // real commit, as today.
        // With a commit unanswered it is written anyway: only a write over `V_own` stops the unanswered one from landing after this answer.
        if st.sent.is_empty() && !hk::commit_needed(&st.v_own, cid, req.cut, req.held, req.ahead_of_disk) {
            let h = st.v_own.head();
            return Ok(Committed { published: h.published, cut_hw: h.cut_hw, ver: h.ver, tok: h.tok, written: false });
        }
        let inc = st.v_own.head().inc;
        let mut rebased = 0u32;
        // Whether any re-read showed a head other than this writer's own version: a foreign write, a lost race.
        let mut moved = false;
        loop {
            // The kernel's form: a DynamoDB manifest over 8 KB is a spill.
            let form = self.spills.form(req.manifest.len());
            let ev = OwnedEvent::Commit {
                inc,
                held: req.held,
                manifest: match form {
                    Form::Inline => Manifest::Inline(cid),
                    Form::Spill => Manifest::Spill(cid),
                },
                // A spill's `content_stored` is made true below, before any CAS: the step is pure (it writes nothing), and it is what names the slot and
                // token the `m/` key carries.
                content_stored: true,
                cut: req.cut,
                keys: req.keys.clone(),
                ahead_of_disk: req.ahead_of_disk,
            };
            let c = match hk::step_owned(&st.v_own, &ev) {
                Ok(c) => c,
                // The token rose, or the slot passed, since the packs were named: no retry of this request can name them.
                Err(hk::Refusal::OutsideSlot) => return Err(Error::SlotLost(Box::new(self.held_read(&st).await?))),
                Err(r) => return Err(Error::Refused(r)),
            };
            let mut man = Body { order: st.body.order, def: st.body.def.clone(), manifest: req.manifest.clone(), spill: Bytes::new() };
            if form == Form::Spill {
                // The `m/` first, then the head that names it: a head never names a missing `m/`. A failed PUT is an error and nothing is named; a CAS
                // that then loses leaves an orphan `m/` the collector deletes like a pack.
                let at = self.spills.mint(&self.key, c.head(), cid)?;
                self.spills.write_m(&at, &req.manifest).await?;
                man.spill = Bytes::from(at.into_bytes());
            }
            let io = Io::new(&*self.store, &self.key, vec![(st.v_own.head().ver, st.etag.clone())], man.clone());
            if !st.sent.contains(c.head()) {
                st.sent.push(*c.head());
            }
            match hk::write(&io, &c).await? {
                Written::Landed(o) => {
                    let ver = o.head().ver;
                    let (etag, _) = io.version(ver).ok_or(Error::Corrupt { key: self.key.clone(), why: "an applied commit left no etag" })?;
                    let done = Committed { published: o.head().published, cut_hw: o.head().cut_hw, ver, tok: o.head().tok, written: true };
                    st.own(o, etag, man);
                    return Ok(done);
                }
                Written::Refused(stored) => {
                    let mine = stored.as_ref().is_some_and(|f| hk::was_sent(f.head(), &st.sent));
                    let v = hk::on_conflict(&stored, mine, inc, req.held, &st.v_own, &st.v_a);
                    match v.conflict {
                        Conflict::Gone => return Err(Error::Gone),
                        Conflict::Fenced => return Err(Error::Fenced { stored: stored.map_or(0, |f| f.head().tok) }),
                        Conflict::HaltConflict => return Err(Error::HaltConflict),
                        Conflict::LivePeer => return Err(live_peer_halt(&self.key)),
                        Conflict::Adopt | Conflict::Rebase | Conflict::SlotLost => {
                            let (Some(f), Some(o)) = (stored, v.adopted) else { return Err(Error::Gone) };
                            // The adopted body carries the manifest bytes: a spilled foreign head is read from its `m/` (s9.6).
                            let r = self.spills.resolve(&self.key, io.last_read(&f)?).await?;
                            moved |= f.head().ver != st.v_own.head().ver;
                            st.own(o, r.etag.clone(), r.body.clone());
                            if v.conflict == Conflict::SlotLost {
                                return Err(Error::SlotLost(Box::new(r)));
                            }
                            if v.conflict == Conflict::Adopt {
                                if f.head() == c.head() {
                                    // The store holds what this call sent: it landed.
                                    return Ok(Committed { published: f.head().published, cut_hw: f.head().cut_hw, ver: f.head().ver, tok: f.head().tok, written: true });
                                }
                                // An earlier unanswered commit of this writer landed: this one is made over it.
                                continue;
                            }
                            rebased += 1;
                            if next_try(Site::ManifestRebase, rebased, true) == Next::GiveUp {
                                // The head still stands at this writer's own version: no one raced it, the PUT simply did not land (a store that
                                // answers every PUT with an error). That is a store outage, a transient error the flush retries with backoff,
                                // not a lost race, which ends the writer (`Halt`).
                                if !moved {
                                    crate::failloud::record(crate::failloud::Leak::HeadCommitLost, &self.key, &"the commit did not land and the head did not move");
                                    return Err(Error::Store(Failure::Ambiguous("the commit did not land and the head did not move".into())));
                                }
                                return Err(Error::Raced);
                            }
                        }
                    }
                }
            }
        }
    }

    /// `W-resize`: the new definition. Conditioned on a fresh read (a resize owns only `def`); when that read is this writer's own version, the
    /// written head is adopted, otherwise the next commit rebases over it.
    pub async fn resize(&self, held: u128, def: Bytes) -> Result<()> {
        self.edit(held, Change::Resize(def)).await.map(|_| ())
    }

    /// A rejected command changes neither the live mode nor the head. A repeat repairs the live mode after a lost answer.
    pub(crate) async fn set_mode(&self, held: u128, mode: crate::config::FlushMode, generation: Option<u64>) -> Result<Option<Bytes>> {
        self.edit(held, Change::Flush(mode, generation)).await
    }

    async fn edit(&self, held: u128, change: Change) -> Result<Option<Bytes>> {
        let mut st = self.st.lock().await;
        let mut tries = 0u32;
        loop {
            let io = Io::new(&*self.store, &self.key, vec![], Body::default());
            let Some(f) = io.read().await? else { return Err(Error::Gone) };
            let r = io.last_read(&f)?;
            self.observe(&mut st, &f, r.clone(), held).await?;
            let inc = st.v_own.head().inc;
            let Some(body) = change.apply(&self.key, &r.body)? else { return Ok(None) };
            let def = content_id(&body.order.encode(&body.def));
            let c = hk::step_fresh(&f, &FreshEvent::Resize { inc, held, def }).map_err(Error::Refused)?;
            let applied = body.def.clone();
            if matches!(change, Change::Flush(..)) && body.order == r.body.order && body.def == r.body.def {
                return Ok(Some(applied));
            }
            let io = Io::new(&*self.store, &self.key, vec![(f.head().ver, r.etag.clone())], body.clone());
            match hk::write(&io, &c).await? {
                Written::Landed(o) => {
                    if f.head().ver == st.v_own.head().ver {
                        let (etag, _) = io.version(o.head().ver).ok_or(Error::Corrupt { key: self.key.clone(), why: "an applied resize left no etag" })?;
                        st.own(o, etag, body);
                    }
                    return Ok(Some(applied));
                }
                Written::Refused(_) => {
                    tries += 1;
                    if next_try(Site::ManifestRebase, tries, true) == Next::GiveUp {
                        return Err(Error::Raced);
                    }
                }
            }
        }
    }

    /// `W-clear`: the drain published every dirty block, so the writer mark goes (bug 22: a later fresh attach proceeds). Idempotent: a head with no
    /// mark writes nothing. Conditioned on a fresh read (a clear owns only the mark); when that read is this writer's own version, the written head is
    /// adopted, otherwise the next commit rebases over it. The caller has just drained (`detach::drained`): it clears nothing while a block is dirty.
    pub async fn clear_mark(&self, held: u128) -> Result<()> {
        let mut st = self.st.lock().await;
        // The version this writer owns holds no mark, and only this writer sets one (a newer holder fences it, a rollback needs a mark to act on): there is
        // nothing to clear and no head to read. A volume born or attached with no mark detaches with no request.
        if st.v_own.head().mark == 0 {
            return Ok(());
        }
        let mut tries = 0u32;
        loop {
            let io = Io::new(&*self.store, &self.key, vec![], Body::default());
            let Some(f) = io.read().await? else { return Err(Error::Gone) };
            if f.head().mark == 0 {
                return Ok(());
            }
            let r = io.last_read(&f)?;
            self.observe(&mut st, &f, r.clone(), held).await?;
            let inc = st.v_own.head().inc;
            let c = hk::step_fresh(&f, &FreshEvent::Clear { inc, held }).map_err(Error::Refused)?;
            let io = Io::new(&*self.store, &self.key, vec![(f.head().ver, r.etag.clone())], r.body.clone());
            match hk::write(&io, &c).await? {
                Written::Landed(o) => {
                    if f.head().ver == st.v_own.head().ver {
                        let (etag, _) = io.version(o.head().ver).ok_or(Error::Corrupt { key: self.key.clone(), why: "an applied clear left no etag" })?;
                        st.own(o, etag, r.body);
                    }
                    return Ok(());
                }
                Written::Refused(_) => {
                    tries += 1;
                    if next_try(Site::ManifestRebase, tries, true) == Next::GiveUp {
                        return Err(Error::Raced);
                    }
                }
            }
        }
    }

    /// `W-restamp`: a writer that re-opened its cache and wrote nothing takes a new name (`FreshEvent::Restamp`), so a rollback that named it before
    /// it re-opened is `MarkMoved`. `mark` and `since` are the name the open found. `Ok`: it landed, or nothing is owed (the kernel refused: the
    /// head no longer holds that name, or the fence refuses this writer; or there is no head). `Err`: the store did not answer, and the caller tries
    /// again. A landed write whose answer was lost is found by the next try as a moved name. Conditioned on a fresh read; when that read is this
    /// writer's own version the written head is adopted, otherwise the next commit rebases over it.
    pub async fn restamp(&self, held: u128, mark: u128, since: u64) -> Result<()> {
        let mut st = self.st.lock().await;
        let mut tries = 0u32;
        loop {
            let io = Io::new(&*self.store, &self.key, vec![], Body::default());
            let Some(f) = io.read().await? else { return Ok(()) };
            let inc = st.v_own.head().inc;
            let Ok(c) = hk::step_fresh(&f, &FreshEvent::Restamp { inc, held, mark, since }) else { return Ok(()) };
            let r = io.last_read(&f)?;
            self.observe(&mut st, &f, r.clone(), held).await?;
            let io = Io::new(&*self.store, &self.key, vec![(f.head().ver, r.etag.clone())], r.body.clone());
            match hk::write(&io, &c).await? {
                Written::Landed(o) => {
                    if f.head().ver == st.v_own.head().ver {
                        let (etag, _) = io.version(o.head().ver).ok_or(Error::Corrupt { key: self.key.clone(), why: "an applied restamp left no etag" })?;
                        st.own(o, etag, r.body);
                    }
                    return Ok(());
                }
                Written::Refused(_) => {
                    tries += 1;
                    if next_try(Site::ManifestRebase, tries, true) == Next::GiveUp {
                        return Err(Error::Raced);
                    }
                }
            }
        }
    }

    /// `W-live`: `Creating -> Live` after the create's recheck. A PUT the store did not answer, and that did not land, is sent again (bounded): a head
    /// that did not move is a store that failed once, not a lost race.
    pub async fn live(&self) -> Result<()> {
        let mut st = self.st.lock().await;
        let inc = st.v_own.head().inc;
        let c = hk::step_owned(&st.v_own, &OwnedEvent::Live { inc }).map_err(Error::Refused)?;
        if cfg!(feature = "mut_live_unconditional") {
            // Seeded bug: the write is conditioned on whatever the store holds now (or creates the head when none does), not on the version
            // this writer holds: a head the collector reaped is brought back.
            let bytes = encode(c.head(), &st.body);
            match self.store.get(&self.key).await.map_err(Error::Store)? {
                Some(v) => drop(self.store.put_if(&self.key, &v.etag, bytes).await.map_err(Error::Store)?),
                None => drop(self.store.create(&self.key, bytes).await.map_err(Error::Store)?),
            }
            return Ok(());
        }
        let body = st.body.clone();
        let (mut unlanded, mut wait) = (0u32, LIVE_RETRY_START_MS);
        loop {
            let io = Io::new(&*self.store, &self.key, vec![(st.v_own.head().ver, st.etag.clone())], body.clone());
            let stored = match hk::write(&io, &c).await? {
                Written::Landed(o) => {
                    let (etag, _) = io.version(o.head().ver).ok_or(Error::Corrupt { key: self.key.clone(), why: "an applied live left no etag" })?;
                    st.own(o, etag, body);
                    return Ok(());
                }
                Written::Refused(stored) => stored,
            };
            match (hk::reread(&stored, inc), stored) {
                // An earlier try that got no answer landed after its re-read, ahead of this one: the store holds what this call sent.
                (hk::Reread::Proceed, Some(f)) if f.head() == c.head() => {
                    let r = io.last_read(&f)?;
                    let v = hk::on_conflict(&Some(f), true, inc, c.head().tok, &st.v_own, &st.v_a);
                    let (Conflict::Adopt, Some(o)) = (v.conflict, v.adopted) else { return Err(Error::Raced) };
                    st.own(o, r.etag, body);
                    return Ok(());
                }
                // The head still stands at this writer's own version: nobody raced it, the PUT did not land. Every try is conditioned on that one
                // version, so at most one of them ever lands.
                (hk::Reread::Proceed, Some(f)) if f.head() == st.v_own.head() => {
                    unlanded += 1;
                    if next_try(Site::ManifestRebase, unlanded, true) == Next::GiveUp {
                        return Err(Error::Store(Failure::Ambiguous("the Live write did not land and the head did not move".into())));
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(wait)).await;
                    wait = glidefs_kernels::attempts::backoff_after(wait);
                }
                (hk::Reread::Proceed, _) => return Err(Error::Raced),
                (hk::Reread::LineageLost, _) => return Err(Error::Gone),
                (hk::Reread::NotFound, _) => return Err(Error::NotFound),
            }
        }
    }
}

#[cfg(test)]
mod tests;
