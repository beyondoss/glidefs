//! The collector's pass as a state machine (storage layout v5.1, s5 and s9, K9): `Gc::step(obs) -> next`. Production's loop performs the one request
//! `next` names and feeds the reply back; it holds no set, chooses no order and decides nothing. The Stateright collector calls the same `step`.
//!
//! One pass, in phases (each a [`Ph`] variant; `step` refuses an observation that does not belong to the current one):
//!
//! ```text
//! pair check -> (process start: list and delete the own records of earlier boots) -> PUT the pass record (create-only)
//!   -> 0 list p/ and m/ (the candidates) -> 1 list h/, GET every head -> 2 list s/ (snapshots, tombs, inc tombs), GET every snapshot
//!   -> 3 list manifests/, GET every object -> 4 GET the own record, list gc.pass/ (the open records) -> decide -> delete -> delete the own record
//! ```
//!
//! * A listing is complete or the pass has no verdict ([`Reason::ListErr`]): a page error, or a page that does not answer the request made.
//! * A GET names a key listed earlier in the same phase (list before get). Heads are all read before the `s/` LIST is issued (CE-D3).
//! * The pass begins only when its own record is in the store (PUT applied, or an ambiguous PUT whose GET shows it).
//! * Every data delete follows a GET of the own record in phase 4 that found it ([`Ph::Gc`] is entered from [`Ph::ListRec`] only).
//! * A pack or spill is deleted only if `pack_window::dead_exec` says so over the names THIS pass decoded and the heads THIS pass read.
//! * A snapshot object is removed (object first, then its tomb) only when it is persistent (its tomb or its incarnation's tomb is in THIS pass's
//!   `s/` listing) and the set of open records recorded when it was first seen persistent has no member in this pass's phase-4 listing (s9.4).
//! * An incarnation tomb is deleted only when this pass's `s/` listing has no key under that incarnation.
//! * A pass that decides nothing deletes its own record (so it does not block removals until the next boot) and reports why.
//!
//! Scope of this kernel (S3 Standard): the DynamoDB spill re-read (s9.6) and the `ETag` memo (a pass re-GETs every root) are not here; an
//! unreadable root without an operator quarantine is [`Reason::GetErr`] for the whole pool (s5.4). The two-pass margin is the caller's.

use crate::key_grammar::{Fam, KeyArgs, Parsed, build, parse};
use crate::key_map::KeyMap;
use crate::pack_window::{HeadX, PackX, dead_exec};
use vstd::prelude::*;

verus! {

/// The head record a pass read: the numbers `pack_window` decides over.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct HeadRec {
    pub inc: u128,
    pub tok: u128,
    pub published: u64,
}

/// What a GET decoded to (the production decoders: `manifest_decode`, the head codec).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Dec {
    /// A head: its numbers and every pack key it names.
    Head { rec: HeadRec, names: Vec<Vec<u8>> },
    /// A snapshot object: every pack key it names.
    Snap { names: Vec<Vec<u8>> },
    /// A `manifests/` object (a base, a bless scratch): every pack key it names.
    Base { names: Vec<Vec<u8>> },
    /// A pass record.
    Record,
    /// Bytes no decoder reads.
    Undecodable,
}

/// How a create-only PUT of the pass record ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PutEnd {
    Applied,
    Exists,
    Refused,
    Ambiguous,
    Err,
}

/// One key of a listing.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Listed {
    pub key: Vec<u8>,
}

/// What the store answered (or the operator's start).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Obs {
    /// Begin a pass. `quarantine`: root keys the operator declared lost (s5.4). `pool_drained`: the operator input of s9.2.
    Start { quarantine: Vec<Vec<u8>>, pool_drained: bool, buckets: usize },
    Put { key: Vec<u8>, end: PutEnd },
    /// One page of the LIST `prefix`: its keys, and the continuation token when more follow.
    Page { prefix: Vec<u8>, keys: Vec<Listed>, next: Option<Vec<u8>> },
    ListErr { prefix: Vec<u8> },
    Got { key: Vec<u8>, dec: Dec },
    NotFound { key: Vec<u8> },
    GetErr { key: Vec<u8> },
    /// A bulk DELETE answered: the keys that failed (the rest are gone).
    Deleted { failed: Vec<Vec<u8>> },
}

/// What a delete is for (the caller needs it only for metrics; the kernel's guarantees are per kind).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DelKind {
    /// The own records of earlier boots (process start).
    Stale,
    Pack,
    Snapshot,
    Tomb,
    IncTomb,
    /// The pass's own record.
    Record,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Reason {
    /// An observation that does not belong to the phase, or a key the request did not name.
    Protocol,
    /// `P/store.pair` exists or could not be read.
    Pair,
    /// The own record could not be created or seen.
    RecordNotBegun,
    ListErr,
    /// A root could not be read and the operator has not quarantined it.
    GetErr,
    /// A root the decoder does not read and the operator has not quarantined it.
    Undecodable,
    /// The own record was gone at the phase-4 recheck (F5).
    OwnRecordLost,
    /// No head, yet packs or snapshots (D24's total-wipe guard).
    TotalWipe,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Report {
    pub candidates: usize,
    pub heads: usize,
    pub packs_deleted: usize,
    pub snapshots_removed: usize,
    pub tombs_removed: usize,
    pub inc_tombs_removed: usize,
    /// Keys a DELETE failed on (a leak until the next pass, never a loss).
    pub delete_failed: usize,
    /// Snapshots persistently tombed whose removal waits for an open pass record to end.
    pub snapshots_waiting: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Next {
    /// Create-only PUT of the pass record.
    PutCreate { key: Vec<u8> },
    List { prefix: Vec<u8>, continuation: Option<Vec<u8>> },
    Get { key: Vec<u8> },
    Head { key: Vec<u8> },
    Delete { kind: DelKind, keys: Vec<Vec<u8>> },
    Done { report: Report },
    NoVerdict { reason: Reason },
}

/// Where a pass is. `usize` fields index the vector the phase walks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Ph {
    Idle,
    /// HEAD `store.pair`.
    Pair,
    /// Process start: listing the own records of earlier boots.
    StaleList,
    StaleDel(usize),
    PutRec,
    /// The PUT of the record was ambiguous: GET it.
    AmbRec,
    /// Phase 0: `p/` then `m/`.
    List0(u8),
    List1,
    Get1(usize),
    List2,
    Get2(usize),
    List3,
    Get3(usize),
    /// Phase 4: GET the own record.
    OwnGet,
    /// Phase 4: list every open pass record.
    ListRec,
    /// Phase 4: the deletes. 0 packs, 1 snapshot objects, 2 tombs, 3 incarnation tombs; the index walks that stage's vector.
    Gc(u8, usize),
    /// The pass ends: delete the own record.
    DelRec,
    /// The pass has no verdict: delete the own record, then report.
    Abort(Reason),
    Done,
    Dead,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Hold {
    pub vol: Vec<u8>,
    /// `None`: every incarnation of the volume.
    pub inc: Option<u128>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Gc {
    pub p: Vec<u8>,
    pub d: Vec<u8>,
    pub collector: Vec<u8>,
    pub boot: u128,
    pub pass: u64,
    pub stale_done: bool,
    pub ph: Ph,
    // --- this pass ---
    pub quarantine: Vec<Vec<u8>>,
    pub pool_drained: bool,
    pub buckets: usize,
    pub own: Vec<u8>,
    pub rec_attempted: bool,
    pub req: Vec<u8>,
    pub cont_prefix: Vec<u8>,
    pub stale: Vec<Vec<u8>>,
    pub cands: Vec<Vec<u8>>,
    pub head_keys: Vec<Vec<u8>>,
    pub snap_keys: Vec<Vec<u8>>,
    pub tomb_keys: Vec<Vec<u8>>,
    pub inc_keys: Vec<Vec<u8>>,
    pub base_keys: Vec<Vec<u8>>,
    pub rec_keys: Vec<Vec<u8>>,
    pub s_listed: usize,
    pub named: KeyMap<()>,
    pub heads: KeyMap<HeadRec>,
    pub holds: Vec<Hold>,
    pub snap_set: KeyMap<()>,
    pub tomb_set: KeyMap<()>,
    pub inc_set: KeyMap<()>,
    pub inc_groups: KeyMap<()>,
    pub rec_now: KeyMap<()>,
    pub del_packs: Vec<Vec<u8>>,
    pub del_snaps: Vec<Vec<u8>>,
    pub del_tombs: Vec<Vec<u8>>,
    pub del_incs: Vec<Vec<u8>>,
    pub snaps_gone: Vec<Vec<u8>>,
    pub last_sent: usize,
    pub report: Report,
    // --- across passes of this process (lost at restart: A(S) is then recomputed, later, never earlier) ---
    pub a_gen: KeyMap<usize>,
    pub a_gens: Vec<Vec<Vec<u8>>>,
}


fn bytes(s: &[u8]) -> (r: Vec<u8>)
    ensures r@ == s@,
{
    s.to_vec()
}

fn same(a: &[u8], b: &[u8]) -> (r: bool)
    ensures r == (a@ == b@),
{
    crate::purge_gate::slices_eq(a, b)
}

/// `a ++ b`.
fn cat(a: &[u8], b: &[u8]) -> (r: Vec<u8>)
    ensures r@ == a@ + b@,
{
    let mut r = a.to_vec();
    r.extend_from_slice(b);
    r
}

/// `p/seg/`.
fn pre(p: &[u8], seg: &[u8]) -> (r: Vec<u8>)
    ensures r@ == p@ + seq![47u8] + seg@ + seq![47u8],
{
    let mut r = p.to_vec();
    r.push(47u8);
    r.extend_from_slice(seg);
    r.push(47u8);
    r
}

/// `v[i..min(i + 1000, len)]`, cloned.
fn chunk(v: &Vec<Vec<u8>>, i: usize) -> (r: Vec<Vec<u8>>)
    requires i < v.len(),
    ensures r.len() <= 1000, r.len() >= 1, forall|a: int| 0 <= a < r.len() ==> exists|b: int| 0 <= b < v.len() && r@[a]@ == v@[b]@,
{
    let n = if v.len() - i > 1000 { 1000 } else { v.len() - i };
    let mut r: Vec<Vec<u8>> = Vec::new();
    let mut k: usize = 0;
    while k < n
        invariant
            k <= n, n <= 1000, i + n <= v.len(),
            r.len() == k,
            forall|a: int| 0 <= a < k ==> r@[a]@ == v@[i as int + a]@,
        decreases n - k,
    {
        r.push(bytes(v[i + k].as_slice()));
        k += 1;
    }
    proof {
        assert forall|a: int| 0 <= a < r.len() implies exists|b: int| 0 <= b < v.len() && r@[a]@ == v@[b]@ by {
            assert(r@[a]@ == v@[i as int + a]@);
        }
    }
    r
}

impl Gc {
    /// A collector process: `collector` is its configured id (a key segment), `boot` a fresh 128-bit nonce.
    pub fn new(p: &[u8], d: &[u8], collector: &[u8], boot: u128) -> (r: Gc)
        requires collector@.len() > 0, crate::key_grammar::no_slash(collector@),
    {
        Gc {
            p: bytes(p),
            d: bytes(d),
            collector: bytes(collector),
            boot,
            pass: 0,
            stale_done: false,
            ph: Ph::Idle,
            quarantine: Vec::new(),
            pool_drained: false,
            buckets: 1,
            own: Vec::new(),
            rec_attempted: false,
            req: Vec::new(),
            cont_prefix: Vec::new(),
            stale: Vec::new(),
            cands: Vec::new(),
            head_keys: Vec::new(),
            snap_keys: Vec::new(),
            tomb_keys: Vec::new(),
            inc_keys: Vec::new(),
            base_keys: Vec::new(),
            rec_keys: Vec::new(),
            s_listed: 0,
            named: KeyMap::new(1),
            heads: KeyMap::new(1),
            holds: Vec::new(),
            snap_set: KeyMap::new(1),
            tomb_set: KeyMap::new(1),
            inc_set: KeyMap::new(1),
            inc_groups: KeyMap::new(1),
            rec_now: KeyMap::new(1),
            del_packs: Vec::new(),
            del_snaps: Vec::new(),
            del_tombs: Vec::new(),
            del_incs: Vec::new(),
            snaps_gone: Vec::new(),
            last_sent: 0,
            report: Report {
                candidates: 0,
                heads: 0,
                packs_deleted: 0,
                snapshots_removed: 0,
                tombs_removed: 0,
                inc_tombs_removed: 0,
                delete_failed: 0,
                snapshots_waiting: 0,
            },
            a_gen: KeyMap::new(1),
            a_gens: Vec::new(),
        }
    }

    /// The pass has no verdict: the own record goes (if one may exist), then `NoVerdict`. Never a delete of data.
    fn no_verdict(&mut self, r: Reason) -> (n: Next) {
        if self.rec_attempted {
            self.rec_attempted = false;
            self.ph = Ph::Abort(r);
            let k = bytes(self.own.as_slice());
            let mut keys: Vec<Vec<u8>> = Vec::new();
            keys.push(k);
            Next::Delete { kind: DelKind::Record, keys }
        } else {
            self.ph = Ph::Dead;
            Next::NoVerdict { reason: r }
        }
    }

    fn quarantined(&self, key: &[u8]) -> (r: bool) {
        let mut i: usize = 0;
        while i < self.quarantine.len()
            invariant i <= self.quarantine.len(),
            decreases self.quarantine.len() - i,
        {
            if same(self.quarantine[i].as_slice(), key) {
                return true;
            }
            i += 1;
        }
        false
    }

    fn list_first(&mut self, prefix: Vec<u8>) -> (n: Next) {
        self.cont_prefix = bytes(prefix.as_slice());
        Next::List { prefix, continuation: None }
    }

    fn get(&mut self, key: Vec<u8>) -> (n: Next) {
        self.req = bytes(key.as_slice());
        Next::Get { key }
    }

    /// The key of the pass record: `P/gc.pass/{collector}/{boot}/{pass}`.
    fn own_key(&self) -> (k: Vec<u8>)
        requires crate::key_grammar::no_slash(self.collector@), self.collector@.len() > 0,
    {
        let a = KeyArgs { fam: Fam::GcPass, h: 0, vol: &[], inc: self.boot, tok: 0, seq: self.pass, cid: 0, x: self.collector.as_slice() };
        build(self.p.as_slice(), self.d.as_slice(), &a)
    }

    fn pair_key(&self) -> (k: Vec<u8>) {
        let a = KeyArgs { fam: Fam::StorePair, h: 0, vol: &[], inc: 0, tok: 0, seq: 0, cid: 0, x: &[] };
        build(self.p.as_slice(), self.d.as_slice(), &a)
    }

    fn reset_pass(&mut self, quarantine: Vec<Vec<u8>>, pool_drained: bool, buckets: usize) {
        let n = if buckets == 0 { 1 } else { buckets };
        self.quarantine = quarantine;
        self.pool_drained = pool_drained;
        self.buckets = n;
        self.rec_attempted = false;
        self.stale = Vec::new();
        self.cands = Vec::new();
        self.head_keys = Vec::new();
        self.snap_keys = Vec::new();
        self.tomb_keys = Vec::new();
        self.inc_keys = Vec::new();
        self.base_keys = Vec::new();
        self.rec_keys = Vec::new();
        self.s_listed = 0;
        self.named = KeyMap::new(n);
        self.heads = KeyMap::new(n);
        self.holds = Vec::new();
        self.snap_set = KeyMap::new(n);
        self.tomb_set = KeyMap::new(n);
        self.inc_set = KeyMap::new(n);
        self.inc_groups = KeyMap::new(n);
        self.rec_now = KeyMap::new(n);
        self.del_packs = Vec::new();
        self.del_snaps = Vec::new();
        self.del_tombs = Vec::new();
        self.del_incs = Vec::new();
        self.snaps_gone = Vec::new();
        self.last_sent = 0;
        self.report = Report {
            candidates: 0,
            heads: 0,
            packs_deleted: 0,
            snapshots_removed: 0,
            tombs_removed: 0,
            inc_tombs_removed: 0,
            delete_failed: 0,
            snapshots_waiting: 0,
        };
    }

    /// The one entry point: feed the store's answer (or `Start`), get the next request.
    pub fn step(&mut self, obs: Obs) -> (n: Next)
        requires crate::key_grammar::no_slash(old(self).collector@), old(self).collector@.len() > 0,
    {
        match self.ph {
            Ph::Idle | Ph::Done | Ph::Dead => match obs {
                Obs::Start { quarantine, pool_drained, buckets } => self.start(quarantine, pool_drained, buckets),
                _ => {
                    self.ph = Ph::Dead;
                    Next::NoVerdict { reason: Reason::Protocol }
                }
            },
            Ph::Pair => self.on_pair(obs),
            Ph::StaleList => self.on_stale_list(obs),
            Ph::StaleDel(i) => self.on_stale_del(obs, i),
            Ph::PutRec => self.on_put_rec(obs),
            Ph::AmbRec => self.on_amb_rec(obs),
            Ph::List0(w) => self.on_list0(obs, w),
            Ph::List1 => self.on_list1(obs),
            Ph::Get1(i) => self.on_get1(obs, i),
            Ph::List2 => self.on_list2(obs),
            Ph::Get2(i) => self.on_get2(obs, i),
            Ph::List3 => self.on_list3(obs),
            Ph::Get3(i) => self.on_get3(obs, i),
            Ph::OwnGet => self.on_own_get(obs),
            Ph::ListRec => self.on_list_rec(obs),
            Ph::Gc(st, _) => self.on_deleted(obs, st),
            Ph::DelRec => self.on_del_rec(obs),
            Ph::Abort(r) => {
                self.ph = Ph::Dead;
                Next::NoVerdict { reason: r }
            },
        }
    }

    fn start(&mut self, quarantine: Vec<Vec<u8>>, pool_drained: bool, buckets: usize) -> (n: Next)
        requires crate::key_grammar::no_slash(old(self).collector@), old(self).collector@.len() > 0,
    {
        self.reset_pass(quarantine, pool_drained, buckets);
        self.pass = if self.pass == u64::MAX { self.pass } else { self.pass + 1 };
        self.own = self.own_key();
        self.ph = Ph::Pair;
        let key = self.pair_key();
        self.req = bytes(key.as_slice());
        Next::Head { key }
    }

    fn after_pair(&mut self) -> (n: Next)
        requires crate::key_grammar::no_slash(old(self).collector@), old(self).collector@.len() > 0,
    {
        if self.stale_done {
            self.put_rec()
        } else {
            self.ph = Ph::StaleList;
            let prefix = pre(self.p.as_slice(), b"gc.pass");
            let prefix = cat(prefix.as_slice(), self.collector.as_slice());
            let mut prefix = prefix;
            prefix.push(47u8);
            self.list_first(prefix)
        }
    }

    fn put_rec(&mut self) -> (n: Next) {
        self.ph = Ph::PutRec;
        self.rec_attempted = true;
        let key = bytes(self.own.as_slice());
        self.req = bytes(key.as_slice());
        Next::PutCreate { key }
    }

    fn on_pair(&mut self, obs: Obs) -> (n: Next)
        requires crate::key_grammar::no_slash(old(self).collector@), old(self).collector@.len() > 0,
    {
        match obs {
            // The pair record must be absent on an S3 pool: it names a DynamoDB table.
            Obs::NotFound { key } => if same(key.as_slice(), self.req.as_slice()) { self.after_pair() } else { self.no_verdict(Reason::Protocol) },
            Obs::Got { .. } => self.no_verdict(Reason::Pair),
            Obs::GetErr { .. } => self.no_verdict(Reason::Pair),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// Accepts a page of the LIST in flight: the keys of family `fam` are returned (others are none of this phase's business); `None` on a page
    /// that is not the answer to the request.
    fn page_keys(&mut self, prefix: &[u8], keys: Vec<Listed>) -> (r: Option<Vec<Vec<u8>>>) {
        if !same(prefix, self.cont_prefix.as_slice()) {
            return None;
        }
        let mut out: Vec<Vec<u8>> = Vec::new();
        let mut i: usize = 0;
        while i < keys.len()
            invariant i <= keys.len(),
            decreases keys.len() - i,
        {
            out.push(bytes(keys[i].key.as_slice()));
            i += 1;
        }
        Some(out)
    }

    fn on_stale_list(&mut self, obs: Obs) -> (n: Next)
        requires crate::key_grammar::no_slash(old(self).collector@), old(self).collector@.len() > 0,
    {
        match obs {
            Obs::Page { prefix, keys, next } => {
                let Some(ks) = self.page_keys(prefix.as_slice(), keys) else { return self.no_verdict(Reason::Protocol); };
                let mut i: usize = 0;
                while i < ks.len()
                    invariant i <= ks.len(),
                    decreases ks.len() - i,
                {
                    let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), ks[i].as_slice());
                    let own_family = match r.fam {
                        Fam::GcPass => true,
                        _ => false,
                    };
                    let k = ks[i].as_slice();
                    if own_family && r.x.a <= r.x.b && r.x.b <= k.len() && same(vstd::slice::slice_subrange(k, r.x.a, r.x.b), self.collector.as_slice()) {
                        self.stale.push(bytes(k));
                    }
                    i += 1;
                }
                match next {
                    Some(t) => {
                        let prefix = bytes(self.cont_prefix.as_slice());
                        Next::List { prefix, continuation: Some(t) }
                    },
                    None => self.stale_next(0),
                }
            },
            Obs::ListErr { .. } => self.no_verdict(Reason::ListErr),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// The next delete of earlier boots' records from index `i`, or on to the pass record.
    fn stale_next(&mut self, i: usize) -> (n: Next) {
        if i < self.stale.len() {
            let keys = chunk(&self.stale, i);
            let j = i + keys.len();
            self.ph = Ph::StaleDel(j);
            Next::Delete { kind: DelKind::Stale, keys }
        } else {
            self.stale_done = true;
            self.put_rec()
        }
    }

    fn on_stale_del(&mut self, obs: Obs, i: usize) -> (n: Next) {
        match obs {
            Obs::Deleted { failed } => {
                if failed.len() > 0 {
                    // A record of an earlier boot stays: it blocks snapshot removal, never data; the pass goes on only when it is gone.
                    return self.no_verdict(Reason::RecordNotBegun);
                }
                self.stale_next(i)
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn on_put_rec(&mut self, obs: Obs) -> (n: Next) {
        match obs {
            Obs::Put { key, end } => {
                if !same(key.as_slice(), self.own.as_slice()) {
                    return self.no_verdict(Reason::Protocol);
                }
                match end {
                    PutEnd::Applied => self.begin_pass(),
                    PutEnd::Ambiguous => {
                        self.ph = Ph::AmbRec;
                        let k = bytes(self.own.as_slice());
                        self.get(k)
                    },
                    _ => self.no_verdict(Reason::RecordNotBegun),
                }
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn on_amb_rec(&mut self, obs: Obs) -> (n: Next) {
        match obs {
            Obs::Got { key, dec } => match dec {
                Dec::Record => if same(key.as_slice(), self.own.as_slice()) { self.begin_pass() } else { self.no_verdict(Reason::Protocol) },
                _ => self.no_verdict(Reason::RecordNotBegun),
            },
            Obs::NotFound { .. } => self.no_verdict(Reason::RecordNotBegun),
            Obs::GetErr { .. } => self.no_verdict(Reason::RecordNotBegun),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// The record is in the store: phase 0.
    fn begin_pass(&mut self) -> (n: Next) {
        self.ph = Ph::List0(0);
        let prefix = pre(self.p.as_slice(), b"p");
        self.list_first(prefix)
    }

    fn on_list0(&mut self, obs: Obs, which: u8) -> (n: Next) {
        match obs {
            Obs::Page { prefix, keys, next } => {
                let Some(ks) = self.page_keys(prefix.as_slice(), keys) else { return self.no_verdict(Reason::Protocol); };
                let mut i: usize = 0;
                while i < ks.len()
                    invariant i <= ks.len(),
                    decreases ks.len() - i,
                {
                    let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), ks[i].as_slice());
                    let cand = match r.fam {
                        Fam::Pack => true,
                        Fam::Spill => true,
                        _ => false,
                    };
                    if cand {
                        self.cands.push(bytes(ks[i].as_slice()));
                    }
                    i += 1;
                }
                match next {
                    Some(t) => {
                        let prefix = bytes(self.cont_prefix.as_slice());
                        Next::List { prefix, continuation: Some(t) }
                    },
                    None => if which == 0 {
                        self.ph = Ph::List0(1);
                        let prefix = pre(self.p.as_slice(), b"m");
                        self.list_first(prefix)
                    } else {
                        self.report.candidates = self.cands.len();
                        self.ph = Ph::List1;
                        let prefix = pre(self.p.as_slice(), b"h");
                        self.list_first(prefix)
                    },
                }
            },
            Obs::ListErr { .. } => self.no_verdict(Reason::ListErr),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn on_list1(&mut self, obs: Obs) -> (n: Next) {
        match obs {
            Obs::Page { prefix, keys, next } => {
                let Some(ks) = self.page_keys(prefix.as_slice(), keys) else { return self.no_verdict(Reason::Protocol); };
                let mut i: usize = 0;
                while i < ks.len()
                    invariant i <= ks.len(),
                    decreases ks.len() - i,
                {
                    let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), ks[i].as_slice());
                    let is_head = match r.fam {
                        Fam::Head => true,
                        _ => false,
                    };
                    if is_head {
                        self.head_keys.push(bytes(ks[i].as_slice()));
                    }
                    i += 1;
                }
                match next {
                    Some(t) => {
                        let prefix = bytes(self.cont_prefix.as_slice());
                        Next::List { prefix, continuation: Some(t) }
                    },
                    None => self.next_get1(0),
                }
            },
            Obs::ListErr { .. } => self.no_verdict(Reason::ListErr),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// Every head is read before the `s/` LIST is issued.
    fn next_get1(&mut self, i: usize) -> (n: Next) {
        if i < self.head_keys.len() {
            self.ph = Ph::Get1(i + 1);
            let k = bytes(self.head_keys[i].as_slice());
            self.get(k)
        } else {
            self.ph = Ph::List2;
            let prefix = pre(self.p.as_slice(), b"s");
            self.list_first(prefix)
        }
    }

    /// Adds every name to the set the pass read.
    fn add_names(&mut self, names: Vec<Vec<u8>>) {
        let mut i: usize = 0;
        while i < names.len()
            invariant i <= names.len(), self.named.wf(),
            decreases names.len() - i,
        {
            self.named.insert(bytes(names[i].as_slice()), ());
            i += 1;
        }
    }

    /// A root that cannot be read: held when the operator quarantined it, else the pass decides nothing.
    fn unreadable(&mut self, key: &[u8], why: Reason) -> Option<Reason> {
        if !self.quarantined(key) {
            return Some(why);
        }
        let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), key);
        if r.vol.a <= r.vol.b && r.vol.b <= key.len() {
            let vol = bytes(vstd::slice::slice_subrange(key, r.vol.a, r.vol.b));
            match r.fam {
                Fam::Head => self.holds.push(Hold { vol, inc: None }),
                Fam::Snap | Fam::Tomb => self.holds.push(Hold { vol, inc: Some(r.inc) }),
                _ => {},
            }
        }
        None
    }

    fn on_get1(&mut self, obs: Obs, i: usize) -> (n: Next) {
        match obs {
            Obs::Got { key, dec } => {
                if !same(key.as_slice(), self.req.as_slice()) {
                    return self.no_verdict(Reason::Protocol);
                }
                match dec {
                    Dec::Head { rec, names } => {
                        let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), key.as_slice());
                        if r.vol.a <= r.vol.b && r.vol.b <= key.len() {
                            let vol = bytes(vstd::slice::slice_subrange(key.as_slice(), r.vol.a, r.vol.b));
                            self.heads.insert(vol, rec);
                            self.report.heads += 1;
                        }
                        self.add_names(names);
                        self.next_get1(i)
                    },
                    Dec::Undecodable => match self.unreadable(key.as_slice(), Reason::Undecodable) {
                        Some(r) => self.no_verdict(r),
                        None => self.next_get1(i),
                    },
                    _ => self.no_verdict(Reason::Protocol),
                }
            },
            // Listed, then gone: the volume was purged after the listing; it names nothing now.
            Obs::NotFound { key } => if same(key.as_slice(), self.req.as_slice()) { self.next_get1(i) } else { self.no_verdict(Reason::Protocol) },
            Obs::GetErr { key } => match self.unreadable(key.as_slice(), Reason::GetErr) {
                Some(r) => self.no_verdict(r),
                None => self.next_get1(i),
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn on_list2(&mut self, obs: Obs) -> (n: Next) {
        match obs {
            Obs::Page { prefix, keys, next } => {
                let Some(ks) = self.page_keys(prefix.as_slice(), keys) else { return self.no_verdict(Reason::Protocol); };
                let mut i: usize = 0;
                while i < ks.len()
                    invariant i <= ks.len(), self.snap_set.wf(), self.tomb_set.wf(), self.inc_set.wf(), self.inc_groups.wf(),
                    decreases ks.len() - i,
                {
                    let k = ks[i].as_slice();
                    let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), k);
                    match r.fam {
                        Fam::Snap => {
                            // `s/{h}/{vol}/{inc}/{seq}`: the incarnation's group is the key without `/{seq}` (21 bytes).
                            self.snap_keys.push(bytes(k));
                            self.snap_set.insert(bytes(k), ());
                            if k.len() >= 21 {
                                self.inc_groups.insert(bytes(vstd::slice::slice_subrange(k, 0, k.len() - 21)), ());
                            }
                            self.s_listed += 1;
                        },
                        Fam::Tomb => {
                            // `.../{seq}.tomb`: the group is the key without `/{seq}.tomb` (26 bytes), the snapshot's key without `.tomb`.
                            self.tomb_keys.push(bytes(k));
                            self.tomb_set.insert(bytes(k), ());
                            if k.len() >= 26 {
                                self.inc_groups.insert(bytes(vstd::slice::slice_subrange(k, 0, k.len() - 26)), ());
                            }
                            self.s_listed += 1;
                        },
                        Fam::IncTomb => {
                            // `.../{inc}.purged`: the group is the key without `.purged` (7 bytes).
                            self.inc_keys.push(bytes(k));
                            if k.len() >= 7 {
                                self.inc_set.insert(bytes(vstd::slice::slice_subrange(k, 0, k.len() - 7)), ());
                            }
                            self.s_listed += 1;
                        },
                        _ => {},
                    }
                    i += 1;
                }
                match next {
                    Some(t) => {
                        let prefix = bytes(self.cont_prefix.as_slice());
                        Next::List { prefix, continuation: Some(t) }
                    },
                    None => self.next_get2(0),
                }
            },
            Obs::ListErr { .. } => self.no_verdict(Reason::ListErr),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn next_get2(&mut self, i: usize) -> (n: Next) {
        if i < self.snap_keys.len() {
            self.ph = Ph::Get2(i + 1);
            let k = bytes(self.snap_keys[i].as_slice());
            self.get(k)
        } else {
            self.ph = Ph::List3;
            let prefix = pre(self.p.as_slice(), b"manifests");
            self.list_first(prefix)
        }
    }

    fn on_get2(&mut self, obs: Obs, i: usize) -> (n: Next) {
        match obs {
            Obs::Got { key, dec } => {
                if !same(key.as_slice(), self.req.as_slice()) {
                    return self.no_verdict(Reason::Protocol);
                }
                match dec {
                    Dec::Snap { names } => {
                        self.add_names(names);
                        self.next_get2(i)
                    },
                    Dec::Undecodable => match self.unreadable(key.as_slice(), Reason::Undecodable) {
                        Some(r) => self.no_verdict(r),
                        None => self.next_get2(i),
                    },
                    _ => self.no_verdict(Reason::Protocol),
                }
            },
            // Listed, then removed by a collector whose pass ended before ours began (s9.4): a snapshot nothing can still copy.
            Obs::NotFound { key } => if same(key.as_slice(), self.req.as_slice()) { self.next_get2(i) } else { self.no_verdict(Reason::Protocol) },
            Obs::GetErr { key } => match self.unreadable(key.as_slice(), Reason::GetErr) {
                Some(r) => self.no_verdict(r),
                None => self.next_get2(i),
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn on_list3(&mut self, obs: Obs) -> (n: Next) {
        match obs {
            Obs::Page { prefix, keys, next } => {
                let Some(ks) = self.page_keys(prefix.as_slice(), keys) else { return self.no_verdict(Reason::Protocol); };
                let mut i: usize = 0;
                while i < ks.len()
                    invariant i <= ks.len(),
                    decreases ks.len() - i,
                {
                    let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), ks[i].as_slice());
                    let is_base = match r.fam {
                        Fam::Manifest => true,
                        _ => false,
                    };
                    if is_base {
                        self.base_keys.push(bytes(ks[i].as_slice()));
                    }
                    i += 1;
                }
                match next {
                    Some(t) => {
                        let prefix = bytes(self.cont_prefix.as_slice());
                        Next::List { prefix, continuation: Some(t) }
                    },
                    None => self.next_get3(0),
                }
            },
            Obs::ListErr { .. } => self.no_verdict(Reason::ListErr),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn next_get3(&mut self, i: usize) -> (n: Next) {
        if i < self.base_keys.len() {
            self.ph = Ph::Get3(i + 1);
            let k = bytes(self.base_keys[i].as_slice());
            self.get(k)
        } else {
            self.ph = Ph::OwnGet;
            let k = bytes(self.own.as_slice());
            self.get(k)
        }
    }

    fn on_get3(&mut self, obs: Obs, i: usize) -> (n: Next) {
        match obs {
            Obs::Got { key, dec } => {
                if !same(key.as_slice(), self.req.as_slice()) {
                    return self.no_verdict(Reason::Protocol);
                }
                match dec {
                    Dec::Base { names } => {
                        self.add_names(names);
                        self.next_get3(i)
                    },
                    Dec::Undecodable => match self.unreadable(key.as_slice(), Reason::Undecodable) {
                        Some(r) => self.no_verdict(r),
                        None => self.next_get3(i),
                    },
                    _ => self.no_verdict(Reason::Protocol),
                }
            },
            Obs::NotFound { key } => if same(key.as_slice(), self.req.as_slice()) { self.next_get3(i) } else { self.no_verdict(Reason::Protocol) },
            Obs::GetErr { key } => match self.unreadable(key.as_slice(), Reason::GetErr) {
                Some(r) => self.no_verdict(r),
                None => self.next_get3(i),
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// Phase 4: the own record stands (F5), then the open records are listed.
    fn on_own_get(&mut self, obs: Obs) -> (n: Next) {
        match obs {
            Obs::Got { key, dec } => match dec {
                Dec::Record => if same(key.as_slice(), self.req.as_slice()) {
                    self.ph = Ph::ListRec;
                    let prefix = pre(self.p.as_slice(), b"gc.pass");
                    self.list_first(prefix)
                } else {
                    self.no_verdict(Reason::Protocol)
                },
                _ => self.no_verdict(Reason::Protocol),
            },
            Obs::NotFound { .. } => self.no_verdict(Reason::OwnRecordLost),
            Obs::GetErr { .. } => self.no_verdict(Reason::OwnRecordLost),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn on_list_rec(&mut self, obs: Obs) -> (n: Next) {
        match obs {
            Obs::Page { prefix, keys, next } => {
                let Some(ks) = self.page_keys(prefix.as_slice(), keys) else { return self.no_verdict(Reason::Protocol); };
                let mut i: usize = 0;
                while i < ks.len()
                    invariant i <= ks.len(), self.rec_now.wf(),
                    decreases ks.len() - i,
                {
                    self.rec_keys.push(bytes(ks[i].as_slice()));
                    self.rec_now.insert(bytes(ks[i].as_slice()), ());
                    i += 1;
                }
                match next {
                    Some(t) => {
                        let prefix = bytes(self.cont_prefix.as_slice());
                        Next::List { prefix, continuation: Some(t) }
                    },
                    None => self.decide(),
                }
            },
            Obs::ListErr { .. } => self.no_verdict(Reason::ListErr),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// A candidate's volume and incarnation are held by an operator quarantine.
    fn held(&self, vol: &[u8], inc: u128) -> (r: bool) {
        let mut i: usize = 0;
        while i < self.holds.len()
            invariant i <= self.holds.len(),
            decreases self.holds.len() - i,
        {
            let h = &self.holds[i];
            if same(h.vol.as_slice(), vol) {
                match h.inc {
                    None => return true,
                    Some(x) => if x == inc { return true; },
                }
            }
            i += 1;
        }
        false
    }

    /// Phase 4, the decision: the deletes of every stage are chosen here, over the sets this pass read.
    fn decide(&mut self) -> (n: Next) {
        // Total-wipe guard (D24): no head listed, yet packs or snapshots.
        if self.head_keys.len() == 0 && (self.cands.len() > 0 || self.s_listed > 0) && !self.pool_drained {
            return self.no_verdict(Reason::TotalWipe);
        }
        // Packs and spills: dead over the names this pass read and the heads it read.
        let mut i: usize = 0;
        while i < self.cands.len()
            invariant i <= self.cands.len(), self.named.wf(), self.heads.wf(),
            decreases self.cands.len() - i,
        {
            let k = self.cands[i].as_slice();
            let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), k);
            if r.vol.a <= r.vol.b && r.vol.b <= k.len() {
                let vol = vstd::slice::slice_subrange(k, r.vol.a, r.vol.b);
                let px = PackX { fam: r.fam, vol, inc: r.inc, tok: r.tok, seq: r.seq };
                let named = self.named.contains(k);
                let hx = match self.heads.get(vol) {
                    Some(h) => Some(HeadX { vol, inc: h.inc, tok: h.tok, published: h.published }),
                    None => None,
                };
                if dead_exec(px, named, hx) && !self.held(vol, r.inc) {
                    self.del_packs.push(bytes(k));
                }
            }
            i += 1;
        }
        self.decide_snapshots()
    }

    /// Snapshots (s9.4), orphan tombs and incarnation tombs.
    fn decide_snapshots(&mut self) -> (n: Next) {
        let mut agen: Option<usize> = None;
        let mut i: usize = 0;
        while i < self.snap_keys.len()
            invariant i <= self.snap_keys.len(), self.tomb_set.wf(), self.inc_set.wf(), self.rec_now.wf(), self.a_gen.wf(),
            decreases self.snap_keys.len() - i,
        {
            let k = self.snap_keys[i].as_slice();
            let mut tomb = bytes(k);
            tomb.extend_from_slice(b".tomb");
            let by_tomb = self.tomb_set.contains(tomb.as_slice());
            let by_inc = k.len() >= 21 && self.inc_set.contains(vstd::slice::slice_subrange(k, 0, k.len() - 21));
            if by_tomb || by_inc {
                let known: Option<usize> = match self.a_gen.get(k) {
                    Some(g) => Some(*g),
                    None => None,
                };
                match known {
                    Some(g) => {
                        // Removable only if none of the records open when S was first seen persistent is open now.
                        let mut open = false;
                        if g < self.a_gens.len() {
                            let a = &self.a_gens[g];
                            let mut j: usize = 0;
                            while j < a.len()
                                invariant j <= a.len(), self.rec_now.wf(),
                                decreases a.len() - j,
                            {
                                if self.rec_now.contains(a[j].as_slice()) {
                                    open = true;
                                }
                                j += 1;
                            }
                        } else {
                            open = true;
                        }
                        if open {
                            self.report.snapshots_waiting += 1;
                        } else {
                            self.del_snaps.push(bytes(k));
                        }
                    },
                    None => {
                        // First seen persistent: remember the records open now (their end is the earliest removal).
                        let g = match agen {
                            Some(g) => g,
                            None => {
                                let g = self.a_gens.len();
                                self.a_gens.push(bytes_vec(&self.rec_keys));
                                agen = Some(g);
                                g
                            },
                        };
                        self.a_gen.insert(bytes(k), g);
                        self.report.snapshots_waiting += 1;
                    },
                }
            }
            i += 1;
        }
        // A tomb whose snapshot is not in this listing is an orphan.
        let mut t: usize = 0;
        while t < self.tomb_keys.len()
            invariant t <= self.tomb_keys.len(), self.snap_set.wf(),
            decreases self.tomb_keys.len() - t,
        {
            let k = self.tomb_keys[t].as_slice();
            if k.len() >= 5 {
                let snap = vstd::slice::slice_subrange(k, 0, k.len() - 5);
                if !self.snap_set.contains(snap) {
                    self.del_tombs.push(bytes(k));
                }
            }
            t += 1;
        }
        // An incarnation tomb with no key of its incarnation in this listing.
        let mut u: usize = 0;
        while u < self.inc_keys.len()
            invariant u <= self.inc_keys.len(), self.inc_groups.wf(),
            decreases self.inc_keys.len() - u,
        {
            let k = self.inc_keys[u].as_slice();
            if k.len() >= 7 && !self.inc_groups.contains(vstd::slice::slice_subrange(k, 0, k.len() - 7)) {
                self.del_incs.push(bytes(k));
            }
            u += 1;
        }
        self.ph = Ph::Gc(0, 0);
        self.gc_next()
    }

    /// The next bulk delete of the current stage, or the next stage, or the end of the pass.
    fn gc_next(&mut self) -> (n: Next) {
        loop {
            let (st, i) = match self.ph {
                Ph::Gc(st, i) => (st, i),
                _ => return self.no_verdict(Reason::Protocol),
            };
            if st == 0 {
                if i < self.del_packs.len() {
                    let keys = chunk(&self.del_packs, i);
                    self.ph = Ph::Gc(0, i + keys.len());
                    self.last_sent = keys.len();
                    return Next::Delete { kind: DelKind::Pack, keys };
                }
                self.ph = Ph::Gc(1, 0);
            } else if st == 1 {
                if i < self.del_snaps.len() {
                    let keys = chunk(&self.del_snaps, i);
                    self.ph = Ph::Gc(1, i + keys.len());
                    self.last_sent = keys.len();
                    let mut k: usize = 0;
                    while k < keys.len()
                        invariant k <= keys.len(),
                        decreases keys.len() - k,
                    {
                        self.snaps_gone.push(bytes(keys[k].as_slice()));
                        k += 1;
                    }
                    return Next::Delete { kind: DelKind::Snapshot, keys };
                }
                // Tombs of the snapshots just removed: only after their objects are gone.
                let mut k: usize = 0;
                while k < self.snaps_gone.len()
                    invariant k <= self.snaps_gone.len(), self.tomb_set.wf(),
                    decreases self.snaps_gone.len() - k,
                {
                    let mut tomb = bytes(self.snaps_gone[k].as_slice());
                    tomb.extend_from_slice(b".tomb");
                    if self.tomb_set.contains(tomb.as_slice()) {
                        self.del_tombs.push(tomb);
                    }
                    k += 1;
                }
                self.ph = Ph::Gc(2, 0);
            } else if st == 2 {
                if i < self.del_tombs.len() {
                    let keys = chunk(&self.del_tombs, i);
                    self.ph = Ph::Gc(2, i + keys.len());
                    self.last_sent = keys.len();
                    return Next::Delete { kind: DelKind::Tomb, keys };
                }
                self.ph = Ph::Gc(3, 0);
            } else if st == 3 {
                if i < self.del_incs.len() {
                    let keys = chunk(&self.del_incs, i);
                    self.ph = Ph::Gc(3, i + keys.len());
                    self.last_sent = keys.len();
                    return Next::Delete { kind: DelKind::IncTomb, keys };
                }
                self.ph = Ph::DelRec;
                let k = bytes(self.own.as_slice());
                let mut keys: Vec<Vec<u8>> = Vec::new();
                keys.push(k);
                return Next::Delete { kind: DelKind::Record, keys };
            } else {
                return self.no_verdict(Reason::Protocol);
            }
        }
    }

    fn on_deleted(&mut self, obs: Obs, st: u8) -> (n: Next) {
        match obs {
            Obs::Deleted { failed } => {
                let n_failed = failed.len();
                self.report.delete_failed += n_failed;
                // How many keys the delete that just answered held: the stage's cursor moved by its length.
                let sent = self.last_sent;
                let ok = if sent >= n_failed { sent - n_failed } else { 0 };
                if st == 0 {
                    self.report.packs_deleted += ok;
                } else if st == 1 {
                    self.report.snapshots_removed += ok;
                    // A snapshot whose object delete failed keeps its tomb.
                    let mut keep: Vec<Vec<u8>> = Vec::new();
                    let mut k: usize = 0;
                    while k < self.snaps_gone.len()
                        invariant k <= self.snaps_gone.len(),
                        decreases self.snaps_gone.len() - k,
                    {
                        let mut bad = false;
                        let mut f: usize = 0;
                        while f < failed.len()
                            invariant f <= failed.len(),
                            decreases failed.len() - f,
                        {
                            if same(failed[f].as_slice(), self.snaps_gone[k].as_slice()) {
                                bad = true;
                            }
                            f += 1;
                        }
                        if !bad {
                            keep.push(bytes(self.snaps_gone[k].as_slice()));
                        }
                        k += 1;
                    }
                    self.snaps_gone = keep;
                } else if st == 2 {
                    self.report.tombs_removed += ok;
                } else {
                    self.report.inc_tombs_removed += ok;
                }
                self.gc_next()
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn on_del_rec(&mut self, obs: Obs) -> (n: Next) {
        match obs {
            Obs::Deleted { failed } => {
                self.report.delete_failed += failed.len();
                self.rec_attempted = false;
                self.ph = Ph::Done;
                Next::Done { report: self.report }
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }
}

/// A copy of a list of keys.
fn bytes_vec(v: &Vec<Vec<u8>>) -> (r: Vec<Vec<u8>>)
    ensures r.len() == v.len(),
{
    let mut r: Vec<Vec<u8>> = Vec::new();
    let mut i: usize = 0;
    while i < v.len()
        invariant i <= v.len(), r.len() == i,
        decreases v.len() - i,
    {
        r.push(bytes(v[i].as_slice()));
        i += 1;
    }
    r
}

} // verus!
