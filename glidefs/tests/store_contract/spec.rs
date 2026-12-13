//! The object-store CONTRACT, as a pure state machine: what GlideFS may assume of the store, and nothing more.
//!
//! No I/O, no clock, no object_store types. A history of calls is acceptable exactly when some order of the calls (consistent with
//! real time) is a run of [`State::step`] / [`State::applied_unobserved`], see `checker.rs`. The Verus kernels take these clauses
//! as their axioms (`kernels/src/{manifest_publish,store_probe,snapshot_put,purge_tally,gc_liveness}.rs`); `docs/STORE_CONTRACT.md`
//! is the table from clause to call site to kernel.
//!
//! The store is a map from key to object. An object is the payload of one write. Every write in a test carries a payload no other
//! write carries (`Val`), so an ETag names one version, and E-s3-etag-content is checkable ([`EtagBook`]).
//!
//! # Clauses
//!
//! * **C1 create-only** (E-s3-cond): `Put{Create}` is applied iff the key is absent at its linearization point; on a present key it
//!   answers `AlreadyExists` and changes nothing.
//! * **C2 if-match** (E-s3-cond): `Put{IfMatch(e)}` is applied iff the key holds the version `e` names; otherwise (stale ETag, or an
//!   absent key: object_store folds S3's 404 into `Precondition`) it answers `Precondition` and changes nothing.
//! * **C3 atomic**: C1 and C2 are one step: no write lands between the condition's test and the write.
//! * **C4 current reads** (E-s3-head-current): `Get`, `Head` and `GetRange` answer the object at their linearization point (read your
//!   writes, monotonic reads), or `NotFound` if there is none.
//! * **C5 etag names content** (E-s3-etag-content): one ETag names one version and one version has one ETag ([`EtagBook`]).
//! * **C6 delete is idempotent**: `Delete` answers `Ok` whether or not the key was there (a backend that answers `NotFound` for an
//!   absent key is also accepted: every call site accepts both).
//! * **C7 delete-if-match**: `DeleteIfMatch(e)` removes the key iff it holds the version `e` names (`true`); an absent key is
//!   `true` (404: gone); a present key at another version is `false` (412) and is left.
//! * **C8 list**, in two parts.
//!   **C8a** is the documented LIST guarantee, and NOTHING stronger (S3: strong read-after-write for LIST; DynamoDB: a consistent Query or
//!   Scan reads committed items, with no snapshot across items). A key that exists for the whole LIST is in the answer; a key whose
//!   delete was acknowledged before the LIST began is not; a key created or deleted during the LIST may or may not be. So each key of
//!   the answer is a read of that key at an instant inside the call, and the keys are NOT read at one instant: a LIST is not an atomic
//!   snapshot, and no proof may assume it is (that assumption is what falsified Theorem G, V4-REVIEW s2). The checker splits a LIST
//!   into one [`Op::Probe`] per key of the prefix, each placed anywhere in the LIST's interval. This is the clause the axiom
//!   [`E_S3_LIST_CURRENT`] needs: "every object whose PUT was acknowledged before the LIST began is listed".
//!   **C8b** the answer is in ascending byte order (`list_claims` and `list_markers` stop at the first key past their prefix). A
//!   backend that lists unordered satisfies C8a and fails C8b: a finding, reported apart. A DynamoDB Scan is unordered by contract, so
//!   that adapter sorts and C8b says nothing about Scan; no caller may stop early on order there.
//! * **C9 ranged GET**: `GetRange` returns exactly the bytes `[start, end)` of the version it answers for.
//! * **C10 ambiguous** (E-s3-lost): a call that ends in a transport error, a timeout, a 5xx or a reset ("ambiguous") may have been
//!   applied or not, at any time after its call, even after the caller saw the error; a read that is ambiguous says nothing.
//!   Further, with a retrying client between (object_store retries 5xx, and 409 on an If-Match write only; [`SpecCfg::lost_retry_rejects`]) a conditional write
//!   answered `Precondition`/`AlreadyExists` may be the rejection of its OWN earlier landed attempt: it is then applied.
//! * **C15 stale incarnation**: an `If-Match` at the ETag of a deleted incarnation of a key is refused on its next incarnation, even
//!   if the new object has the same key. (S3: the ETag differs by nonce in the bytes; DynamoDB: `ver = :v AND inc = :inc`.) The
//!   random histories cover it through the ETags clients keep across deletes; `stale_incarnation_is_refused` states it on its own.
//! * **C16 multipart create-only**: `CompleteMultipartUpload` with `If-None-Match: *` refuses an existing key (probed live, S3 only:
//!   `object_store`'s `put_multipart_opts` has no condition, so GlideFS's large-pack PUT does not use it).
//! * **C14 retryable conflict** ([`SpecCfg::conflict_409`], real S3 only): S3 answers 409 to a conditional write (create-only or
//!   If-Match) that races another request on the key. object_store retries it on an If-Match write only; a create-only 409 is NOT retried
//!   and reads at once as `AlreadyExists`, as does an If-Match 409 when its retries run out. So on S3 a create-only `AlreadyExists`
//!   does not prove the key exists: S3 answers a create-only 409 ONLY when a concurrent DELETE of the key succeeded first (the checker admits the key absent only if a Delete or DeleteIfMatch of that key was called before the create returned, else the reply is strict, `Reply::ExistsNoDelete`) ("a delete happened concurrently"; S3 user guide, conditional writes), so the key may be absent and the caller must re-read or verify (finding F5). The spec models it so: the DELETE is a recorded call that linearizes first, and the rejected create leaves the state as it is. That answer is a retryable conflict, not a contract failure: the write was not applied (or was applied by its own
//!   earlier attempt, C10). A 409 never reads as `Precondition`, which therefore stays strict.
//! * **C1-mp multipart create-only**: a multipart upload whose `CompleteMultipartUpload` carries `If-None-Match: *` is a create-only
//!   write whose condition is tested AT COMPLETE, not at initiate: it is applied iff the key is absent when Complete lands, so a key
//!   created between initiate and Complete refuses it. It is `Cond::CreateMultipart`, checked as `Cond::Create`; raced against
//!   concurrent writers in the suite (`SuiteCfg::multipart`), with `Mutant::MultipartIgnoresCondition`.
//! * **C11 durability** (an acknowledged write is not lost): a write that answered `PutOk`, or a delete that answered `Deleted`, stays
//!   until another call changes the key. THE CLAUSE FAULT INJECTION CANNOT TEST AGAINST A REAL STORE: a real backend loses data
//!   rarely, in ways no 25-history run reaches, so on S3 Standard, S3 Express and DynamoDB C11 is a DOCUMENTED PREMISE, not a
//!   tested property. The suite checks it only on the fault store, where `Mutant::DropsAckedWrite` breaks it. Per backend:
//!   S3 Standard: 99.999999999% annual object durability, data redundantly stored across at least three AZs (S3 User Guide, "Data
//!   protection in Amazon S3"; the storage-class table at aws.amazon.com/s3/storage-classes). S3 Express One Zone: the same
//!   per-object durability inside ONE AZ only; the loss of that AZ loses the data (S3 User Guide, "S3 Express One Zone": data is
//!   "redundantly stored on multiple devices within a single Availability Zone"), so Express may hold only what can be rebuilt
//!   (DESIGN-v3 section 4.4). DynamoDB on demand: a write is acknowledged after it is durable on a majority of the item's three
//!   replicas across AZs (DynamoDB Developer Guide, "Consistency"; Service SLA); point-in-time recovery is separate and off here.
//! * **C12 availability**: 503 SlowDown and timeouts BEFORE the store applied the call are the `Ambiguous` outcome with the call not
//!   applied (indistinguishable to the caller); the store eventually answers (E-s3-available: liveness, not a safety clause).
use std::collections::BTreeMap;

/// Store axiom `E-s3-list-current`, as written in `metastore/DESIGN-v3.txt` section 14:
///
/// > the LIST of a prefix reflects every object whose PUT was acknowledged before the LIST began, and no object whose DELETE was
/// > acknowledged before it began: the listing is a strongly consistent, COMPLETE enumeration of the prefix, not a sample, paginated to
/// > the end with no error. A LIST that errors or is truncated is NOT a listing and yields no verdict.
/// > Holds on S3 Standard (strong LIST since 2020-12). Does NOT hold unmodified on S3 Express (LIST is unordered, single-AZ).
/// > Violation shape: a stale LIST misses a just-acked pack, GC deletes a live pack. Mutant: mut_list_axiom_stale (a fault-injecting
/// > store that serves a LIST from before an acked PUT) must be caught by the conformance suite's linearizability checker.
///
/// The suite's [`Mutant::ListStale`](super::fault_store::Mutant) is that mutant; `State::step` on `Op::List` is the axiom.
#[allow(dead_code)]
pub const E_S3_LIST_CURRENT: &str = "E-s3-list-current";

/// A key, by index; its name is `base/{group}/{n}` (see `suite.rs`).
pub type Key = u8;
/// The payload of one write; unique in a run.
pub type Val = u64;
/// Bytes per object.
pub const BODY_LEN: usize = 64;

/// The bytes of version `v`.
pub fn body(v: Val) -> Vec<u8> {
    let mut b = Vec::with_capacity(BODY_LEN);
    b.extend_from_slice(&v.to_le_bytes());
    for i in 8..BODY_LEN {
        b.push((v as u8).wrapping_add((i as u8).wrapping_mul(37)) ^ 0x5a);
    }
    b
}

/// The version a body is, or `None` for bytes no write produced.
pub fn val_of_body(b: &[u8]) -> Option<Val> {
    let v = Val::from_le_bytes(b.get(..8)?.try_into().ok()?);
    (body(v) == b).then_some(v)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cond {
    /// Unconditional PUT.
    Overwrite,
    /// `If-None-Match: *`.
    Create,
    /// A multipart upload completed with `If-None-Match: *` (C1-mp): create-only, the condition tested at Complete.
    CreateMultipart,
    /// `If-Match: etag`.
    IfMatch(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Put {
        key: Key,
        val: Val,
        cond: Cond,
    },
    Get {
        key: Key,
    },
    GetRange {
        key: Key,
        start: usize,
        end: usize,
    },
    Head {
        key: Key,
    },
    Delete {
        key: Key,
    },
    DeleteIfMatch {
        key: Key,
        etag: String,
    },
    /// Keys whose group is `group` (the prefix `base/{group}/`), or every key (`None`: the prefix `base/`).
    List {
        group: Option<u8>,
    },
    /// One key of a LIST's answer (C8a): is it present? Made by the checker from a `List`, never by a client.
    Probe {
        key: Key,
    },
}

/// What a call answered. `Ambiguous` (an error that does not say whether the call applied) is [`Outcome::Ambiguous`], not a reply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    PutOk {
        etag: String,
    },
    AlreadyExists,
    /// A create-only `AlreadyExists` that no DELETE of the key can explain (C14): made by the checker from an `AlreadyExists` under
    /// `conflict_409`, never by a store. It is strict: the key exists.
    ExistsNoDelete,
    Precondition,
    NotFound,
    Got {
        val: Val,
        etag: String,
    },
    Range(Vec<u8>),
    Head {
        etag: String,
    },
    Deleted,
    CondDeleted(bool),
    Listed(Vec<Key>),
    Present(bool),
    /// The body the store returned is not any write's bytes.
    Corrupt,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Reply(Reply),
    Ambiguous,
}

/// The ETags the history shows, and the versions they name (C5). Built from the whole history before the search: an ETag is a fact
/// of the store, not of a point in the order.
#[derive(Default, Clone, Debug)]
pub struct EtagBook {
    etag_of: BTreeMap<Val, String>,
    val_of: BTreeMap<String, Val>,
}

impl EtagBook {
    /// Record `etag` names `val`; `Err` names the C5 violation.
    pub fn bind(&mut self, val: Val, etag: &str) -> Result<(), String> {
        if let Some(e) = self.etag_of.get(&val)
            && e != etag
        {
            return Err(format!("C5: version {val} has two ETags, {e} and {etag}"));
        }
        if let Some(v) = self.val_of.get(etag)
            && *v != val
        {
            return Err(format!("C5: ETag {etag} names two versions, {v} and {val}"));
        }
        self.etag_of.insert(val, etag.to_string());
        self.val_of.insert(etag.to_string(), val);
        Ok(())
    }
    pub fn val_of(&self, e: &str) -> Option<Val> {
        self.val_of.get(e).copied()
    }
    pub fn etag_of(&self, v: Val) -> Option<&String> {
        self.etag_of.get(&v)
    }
}

/// Does the object `o` carry ETag `e`? Yes/No when the history fixes it; `Maybe` when `o`'s ETag was never shown on its own (a HEAD of
/// a write whose answer was lost) and `e` names no other version: then `e` may be it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Tri {
    Yes,
    No,
    Maybe,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Obj {
    pub val: Val,
    /// The ETag the history showed for this version, once it has.
    pub etag: Option<String>,
}

impl Obj {
    fn names(&self, book: &EtagBook, bound: &BTreeMap<String, Val>, e: &str) -> Tri {
        if let Some(x) = &self.etag {
            return if x == e { Tri::Yes } else { Tri::No };
        }
        if let Some(x) = book.etag_of(self.val) {
            return if x == e { Tri::Yes } else { Tri::No };
        }
        match (book.val_of(e), bound.get(e)) {
            (Some(v), _) | (None, Some(&v)) => {
                if v == self.val {
                    Tri::Yes
                } else {
                    Tri::No
                }
            }
            (None, None) => Tri::Maybe,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SpecCfg {
    /// C10, second half: a retrying client may see its own landed write rejected.
    pub lost_retry_rejects: bool,
    /// C14.
    pub conflict_409: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct State {
    pub objs: BTreeMap<Key, Obj>,
    /// Every ETag the history has shown, and the version it named when it was shown (HEAD included), kept after the version is gone:
    /// an ETag names one version for ever (C5, C15).
    pub bound: BTreeMap<String, Val>,
}

impl State {
    pub fn with_vals(vals: &[(Key, Val)]) -> State {
        State {
            objs: vals
                .iter()
                .map(|(k, v)| {
                    (
                        *k,
                        Obj {
                            val: *v,
                            etag: None,
                        },
                    )
                })
                .collect(),
            bound: BTreeMap::new(),
        }
    }

    /// Does the condition of a write hold now?
    fn cond(&self, book: &EtagBook, key: Key, cond: &Cond) -> Tri {
        match cond {
            Cond::Overwrite => Tri::Yes,
            Cond::Create | Cond::CreateMultipart => {
                if self.objs.contains_key(&key) {
                    Tri::No
                } else {
                    Tri::Yes
                }
            }
            Cond::IfMatch(e) => self
                .objs
                .get(&key)
                .map_or(Tri::No, |o| o.names(book, &self.bound, e)),
        }
    }

    fn with(&self, key: Key, o: Option<Obj>) -> State {
        let mut s = self.clone();
        match o {
            Some(o) => s.objs.insert(key, o),
            None => s.objs.remove(&key),
        };
        s
    }

    /// The effect of a call whose answer was lost, if it landed (C10). Reads have none.
    pub fn applied_unobserved(&self, book: &EtagBook, op: &Op) -> State {
        match op {
            Op::Put { key, val, cond } if self.cond(book, *key, cond) != Tri::No => {
                self.holding(book, *key, cond).with(
                    *key,
                    Some(Obj {
                        val: *val,
                        etag: None,
                    }),
                )
            }
            Op::Delete { key } => self.with(*key, None),
            Op::DeleteIfMatch { key, etag }
                if self
                    .objs
                    .get(key)
                    .is_none_or(|o| o.names(book, &self.bound, etag) != Tri::No) =>
            {
                self.bind(book, *key, etag).with(*key, None)
            }
            _ => self.clone(),
        }
    }

    /// A condition that holds at an ETag the history has not yet tied to a version ties it now (C5, C15): it names the version the key holds,
    /// for ever, exactly as an answer that shows it does.
    fn bind(&self, book: &EtagBook, key: Key, e: &str) -> State {
        match self.objs.get(&key) {
            Some(o) if o.names(book, &self.bound, e) == Tri::Maybe => {
                let mut s = self.with(
                    key,
                    Some(Obj {
                        val: o.val,
                        etag: Some(e.to_string()),
                    }),
                );
                s.bound.insert(e.to_string(), o.val);
                s
            }
            _ => self.clone(),
        }
    }

    /// The state in which `cond` holds, with the ETag it tests bound to the version it matched.
    fn holding(&self, book: &EtagBook, key: Key, cond: &Cond) -> State {
        match cond {
            Cond::IfMatch(e) => self.bind(book, key, e),
            _ => self.clone(),
        }
    }

    /// An answer that shows `etag` for object `key`: the state that has bound it, or none if the object has another.
    fn shows(&self, book: &EtagBook, key: Key, val: Option<Val>, etag: &str) -> Option<State> {
        let o = self.objs.get(&key)?;
        if val.is_some_and(|v| v != o.val) {
            return None;
        }
        match o.names(book, &self.bound, etag) {
            Tri::No => None,
            Tri::Yes => Some(self.clone()),
            Tri::Maybe => {
                let mut s = self.with(
                    key,
                    Some(Obj {
                        val: o.val,
                        etag: Some(etag.to_string()),
                    }),
                );
                s.bound.insert(etag.to_string(), o.val);
                Some(s)
            }
        }
    }

    /// The states the contract allows after `op` answered `reply` from this state. Empty: the reply is not allowed here.
    pub fn step(&self, book: &EtagBook, cfg: SpecCfg, op: &Op, reply: &Reply) -> Vec<State> {
        let cur = |k: &Key| self.objs.get(k);
        match (op, reply) {
            (Op::Put { key, val, cond }, Reply::PutOk { etag })
                if self.cond(book, *key, cond) != Tri::No
                    && self
                        .holding(book, *key, cond)
                        .bound
                        .get(etag)
                        .is_none_or(|v| v == val) =>
            {
                let mut s = self.holding(book, *key, cond).with(
                    *key,
                    Some(Obj {
                        val: *val,
                        etag: Some(etag.clone()),
                    }),
                );
                s.bound.insert(etag.clone(), *val);
                vec![s]
            }
            (Op::Put { key, cond, .. }, Reply::AlreadyExists)
                if matches!(cond, Cond::Create | Cond::CreateMultipart)
                    || (cfg.conflict_409 && matches!(cond, Cond::IfMatch(_))) =>
            {
                self.rejected(book, cfg, op, *key, cond, true)
            }
            (Op::Put { key, cond, .. }, Reply::ExistsNoDelete)
                if matches!(cond, Cond::Create | Cond::CreateMultipart) =>
            {
                self.rejected(
                    book,
                    SpecCfg {
                        conflict_409: false,
                        ..cfg
                    },
                    op,
                    *key,
                    cond,
                    true,
                )
            }
            (Op::Put { key, cond, .. }, Reply::Precondition)
                if matches!(cond, Cond::IfMatch(_)) =>
            {
                self.rejected(book, cfg, op, *key, cond, false)
            }
            (Op::Get { key }, Reply::Got { val, etag }) => self
                .shows(book, *key, Some(*val), etag)
                .into_iter()
                .collect(),
            (Op::Head { key }, Reply::Head { etag }) => {
                self.shows(book, *key, None, etag).into_iter().collect()
            }
            (Op::GetRange { key, start, end }, Reply::Range(bytes))
                if cur(key).is_some_and(|o| bytes[..] == body(o.val)[*start..*end]) =>
            {
                vec![self.clone()]
            }
            (Op::Get { key } | Op::Head { key } | Op::GetRange { key, .. }, Reply::NotFound)
                if cur(key).is_none() =>
            {
                vec![self.clone()]
            }
            (Op::Delete { key }, Reply::Deleted) => vec![self.with(*key, None)],
            (Op::Delete { key }, Reply::NotFound) if cur(key).is_none() => vec![self.clone()],
            (Op::DeleteIfMatch { key, etag }, Reply::CondDeleted(true))
                if cur(key).is_none_or(|o| o.names(book, &self.bound, etag) != Tri::No) =>
            {
                vec![self.bind(book, *key, etag).with(*key, None)]
            }
            (Op::DeleteIfMatch { key, etag }, Reply::CondDeleted(false))
                if cur(key).is_some_and(|o| o.names(book, &self.bound, etag) != Tri::Yes) =>
            {
                vec![self.clone()]
            }
            (Op::Probe { key }, Reply::Present(p)) if cur(key).is_some() == *p => {
                vec![self.clone()]
            }
            _ => vec![],
        }
    }

    /// A conditional write answered with a rejection: not applied (its condition is false, or C11), or applied by the caller's own earlier attempt (C10).
    fn rejected(
        &self,
        book: &EtagBook,
        cfg: SpecCfg,
        op: &Op,
        key: Key,
        cond: &Cond,
        reply_is_409: bool,
    ) -> Vec<State> {
        let c = self.cond(book, key, cond);
        let mut out = vec![];
        if c != Tri::Yes || (cfg.conflict_409 && matches!(reply_is_409, true)) {
            out.push(self.clone());
        }
        if cfg.lost_retry_rejects && c != Tri::No {
            out.push(self.applied_unobserved(book, op));
        }
        out
    }

    /// C8: the keys under the prefix, ascending.
    pub fn list(&self, group: Option<u8>) -> Vec<Key> {
        self.objs
            .keys()
            .copied()
            .filter(|k| group.is_none_or(|g| group_of(*k) == g))
            .collect()
    }
}

/// Every key a history uses.
pub const KEYS: [Key; 6] = [0, 1, 2, 10, 11, 12];

/// Keys are numbered so a group is a contiguous run and key order is name order: group `k / 10`, name `k % 10`.
pub fn group_of(k: Key) -> u8 {
    k / 10
}
