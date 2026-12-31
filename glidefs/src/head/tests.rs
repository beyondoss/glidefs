//! The head register over an in-memory MetaStore with injectable faults: the wiring of `head_kernel`, not its decisions (those are the kernel's
//! tests). Each test names the path it covers.
use super::*;
use crate::metastore::{Cas as MCas, Created as MCreated, Failure, MetaStore, Versioned};
use async_trait::async_trait;
use std::collections::HashMap;

#[derive(Default)]
struct Mem {
    objs: Mutex<HashMap<String, (Bytes, u64)>>,
    n: Mutex<u64>,
    /// The next write applies, then answers ambiguous.
    apply_then_lose: Mutex<bool>,
    /// The next write is lost: not applied, answers ambiguous.
    lose: Mutex<bool>,
    /// Every write is lost until cleared: a store outage.
    outage: Mutex<bool>,
    /// GETs served.
    gets: Mutex<u64>,
    /// `before_grant` refuses (a same-name table restore, CE-D1).
    restored: Mutex<bool>,
    /// Writes (create, put_if, delete_if) that reached the store.
    writes: Mutex<u64>,
    /// `before_grant` calls.
    grants: Mutex<u64>,
    /// The next conditional write is held in the network: it answers ambiguous now and applies when [`Mem::land`] delivers it, if its etag still
    /// stands then.
    delay: Mutex<bool>,
    /// The caller of a delayed write never gets an answer at all (its future is dropped by a deadline).
    hang: Mutex<bool>,
    delayed: Mutex<Vec<(String, String, Bytes)>>,
    /// The first delayed write is delivered just ahead of the next conditional write.
    land_ahead: Mutex<bool>,
}

impl Mem {
    fn etag(&self) -> u64 {
        let mut n = self.n.lock().unwrap();
        *n += 1;
        *n
    }
    /// Deliver the `i`th delayed write: whether the store applied it.
    fn land(&self, i: usize) -> bool {
        let (key, etag, value) = self.delayed.lock().unwrap()[i].clone();
        let e = self.etag();
        let mut o = self.objs.lock().unwrap();
        if o.get(&key).is_none_or(|(_, cur)| cur.to_string() != etag) {
            return false;
        }
        o.insert(key, (value, e));
        true
    }
    fn faulted(&self, applied: bool) -> Option<Failure> {
        if (std::mem::take(&mut *self.lose.lock().unwrap()) || *self.outage.lock().unwrap()) && !applied {
            return Some(Failure::Ambiguous("lost".into()));
        }
        None
    }
}

#[async_trait]
impl MetaStore for Mem {
    async fn create(&self, key: &str, value: Bytes) -> metastore::Result<MCreated> {
        *self.writes.lock().unwrap() += 1;
        if let Some(f) = self.faulted(false) {
            return Err(f);
        }
        let e = self.etag();
        let mut o = self.objs.lock().unwrap();
        if o.contains_key(key) {
            return Ok(MCreated::AlreadyExists);
        }
        o.insert(key.to_string(), (value, e));
        if std::mem::take(&mut *self.apply_then_lose.lock().unwrap()) {
            return Err(Failure::Ambiguous("applied, reply lost".into()));
        }
        Ok(MCreated::Created(e.to_string()))
    }
    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> metastore::Result<MCas> {
        *self.writes.lock().unwrap() += 1;
        if std::mem::take(&mut *self.delay.lock().unwrap()) {
            self.delayed.lock().unwrap().push((key.to_string(), etag.to_string(), value));
            if std::mem::take(&mut *self.hang.lock().unwrap()) {
                std::future::pending::<()>().await;
            }
            return Err(Failure::Ambiguous("delayed".into()));
        }
        if std::mem::take(&mut *self.land_ahead.lock().unwrap()) {
            assert!(self.land(0), "the delayed write lands");
        }
        if let Some(f) = self.faulted(false) {
            return Err(f);
        }
        let e = self.etag();
        let mut o = self.objs.lock().unwrap();
        match o.get(key) {
            Some((_, cur)) if cur.to_string() == etag => {}
            _ => return Ok(MCas::Precondition),
        }
        o.insert(key.to_string(), (value, e));
        if std::mem::take(&mut *self.apply_then_lose.lock().unwrap()) {
            return Err(Failure::Ambiguous("applied, reply lost".into()));
        }
        Ok(MCas::Put(e.to_string()))
    }
    async fn delete_if(&self, key: &str, etag: &str) -> metastore::Result<bool> {
        *self.writes.lock().unwrap() += 1;
        if let Some(f) = self.faulted(false) {
            return Err(f);
        }
        let mut o = self.objs.lock().unwrap();
        let r = match o.get(key) {
            None => true,
            Some((_, cur)) if cur.to_string() == etag => {
                o.remove(key);
                true
            }
            _ => false,
        };
        if std::mem::take(&mut *self.apply_then_lose.lock().unwrap()) {
            return Err(Failure::Ambiguous("applied, reply lost".into()));
        }
        Ok(r)
    }
    async fn get(&self, key: &str) -> metastore::Result<Option<Versioned>> {
        *self.gets.lock().unwrap() += 1;
        Ok(self.objs.lock().unwrap().get(key).map(|(v, e)| Versioned { value: v.clone(), etag: e.to_string() }))
    }
    async fn list(&self, prefix: &str) -> metastore::Result<Vec<String>> {
        Ok(self.objs.lock().unwrap().keys().filter(|k| k.starts_with(prefix)).cloned().collect())
    }
    async fn before_grant(&self) -> metastore::Result<()> {
        *self.grants.lock().unwrap() += 1;
        if *self.restored.lock().unwrap() {
            return Err(Failure::Refused("table restored under the same name".into()));
        }
        Ok(())
    }
    fn backend(&self) -> &'static str {
        "mem"
    }
    fn max_value_bytes(&self) -> usize {
        crate::metastore::OBJECT_MAX_VALUE_BYTES
    }
}

fn reg() -> (HeadRegister, Arc<Mem>) {
    let m = Arc::new(Mem::default());
    (HeadRegister::new(m.clone()), m)
}

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

async fn created(r: &HeadRegister, name: &str, tok: u128) -> HeadHandle {
    match r.create_unheld(name, tok, Life::Live, b("def0"), b("m0")).await.unwrap() {
        Created::Created(h, _) => h,
        _ => panic!("create"),
    }
}

fn commit(m: &str, held: u128) -> Commit {
    Commit { manifest: b(m), held, cut: false, keys: vec![], ahead_of_disk: false }
}

/// The head's key is `key_grammar`'s `P/h/{h}/{vol}` (s1): it parses back as a head of that volume, and is the key this store always used.
#[test]
fn a_head_key_is_the_grammars_and_parses_back() {
    use glidefs_kernels::key_grammar::{Fam, parse};
    let rel = key_of("vol1");
    let h = blake3::hash(b"vol1");
    assert_eq!(rel, format!("h/{:02x}{:02x}/vol1", h.as_bytes()[0], h.as_bytes()[1]));
    let full = format!("db/exports/p/{rel}");
    let p = parse(b"db/exports/p", b"db", full.as_bytes());
    assert!(matches!(p.fam, Fam::Head), "{full}");
    assert_eq!(p.vol_of(full.as_bytes()), b"vol1");
}

/// The release's one head fmt (DESIGN-v5.2-delta T0.2 b): a head of any other fmt, whatever its CRC says, is refused at decode, loudly (an error naming
/// it as a legacy head, `glidefs_head_fmt_refused_total{fmt}` counts it) and never served. A head of this release's fmt decodes (the partner).
/// Red under `mut_head_fmt_unchecked`.
#[test]
fn a_head_of_another_fmt_is_refused_loudly_and_counted() {
    let h = Head {
        fmt: hk::FMT,
        vol: 1,
        inc: 2,
        ver: 3,
        tok: 4,
        life: Life::Live,
        def: content_id(b"d"),
        published: 5,
        cut_hw: 6,
        indexed: false,
        manifest: Manifest::Inline(content_id(b"m")),
        holder: 0,
        class: hk::Class::DataVolume,
        mark: 0,
        mark_since: 0,
        rollbacks: 0,
    };
    let body = Body { def: b("d"), manifest: b("m"), ..Default::default() };
    assert!(decode("k", &encode(&h, &body)).is_ok(), "this release's fmt decodes");
    let before = head_fmt_refused_count(hk::FMT - 1);
    for legacy in [hk::FMT - 1, hk::FMT + 1] {
        // A head an older binary wrote carries its own fmt and a valid CRC over it.
        let mut x = encode(&Head { fmt: legacy, ..h }, &body).to_vec();
        let crc = crc_fast::crc32_iscsi(&x[..WIRE_LEN - 4]) as u32;
        x[WIRE_LEN - 4..WIRE_LEN].copy_from_slice(&crc.to_be_bytes());
        let err = decode("k", &Bytes::from(x)).unwrap_err();
        assert!(matches!(&err, Error::LegacyHead { fmt, want, .. } if *fmt == legacy && *want == hk::FMT), "{err}");
        assert!(err.to_string().contains("drain the volume on the older binary"), "the refusal names the operator action: {err}");
    }
    assert_eq!(head_fmt_refused_count(hk::FMT - 1), before + 1, "the refusal is counted by the fmt it carries");
    let mut out = String::new();
    write_prometheus(&mut out);
    assert!(out.contains(&format!("glidefs_head_fmt_refused_total{{fmt=\"{}\"}}", hk::FMT - 1)), "{out}");
}

#[test]
fn the_codec_round_trips_and_refuses_a_foreign_body() {
    let h = Head {
        fmt: hk::FMT,
        vol: 1,
        inc: 2,
        ver: 3,
        tok: 4,
        life: Life::Live,
        def: content_id(b"d"),
        published: 5,
        cut_hw: 6,
        indexed: true,
        manifest: Manifest::Inline(content_id(b"m")),
        holder: (9u128 << 64) | 7,
        class: hk::Class::DataVolume,
        mark: (3u128 << 100) | 5,
        mark_since: 8,
        rollbacks: 2,
    };
    let body = Body { def: b("d"), manifest: b("m"), ..Default::default() };
    let bytes = encode(&h, &body);
    let (f, got) = decode("k", &bytes).unwrap();
    assert_eq!((*f.head(), got), (h, body.clone()));
    let mut x = bytes.to_vec();
    *x.last_mut().unwrap() ^= 1;
    assert!(decode("k", &Bytes::from(x)).is_err(), "a manifest that is not the one named");
    let mut x = bytes.to_vec();
    x[20] ^= 1;
    assert!(decode("k", &Bytes::from(x)).is_err(), "a flipped scalar fails the CRC");
    assert!(decode("k", &bytes.slice(..WIRE_LEN)).is_err(), "no body");
}

/// Exercise delayed store calls themselves. A held put hitting a different version must be refused,
/// and a resent request (which sees the new ETag) must be judged again on the new predecessor.
#[tokio::test]
async fn ordered_writes_survive_ambiguous_replies_restarts_and_rollback() {
    use crate::config::FlushMode::{Auto, Manual};
    let (r, m) = reg();
    *m.apply_then_lose.lock().unwrap() = true;
    assert!(r.retire_absent("vol", Retire(0)).await.unwrap());
    let new = |tok| r.create_unheld("vol", tok, Life::Live, b(r#"{"name":"vol","size_gb":1.0}"#), b("m0"));
    assert!(matches!(new(0).await.unwrap(), Created::Retired));
    *m.delay.lock().unwrap() = true;
    assert!(matches!(new(1).await.unwrap(), Created::DeletedConcurrently));
    assert!(r.retire_absent("vol", Retire(1)).await.unwrap());
    assert!(!m.land(0), "an old marker CAS cannot beat a newer purge");
    let Created::Created(h, _) = new(2).await.unwrap() else { panic!("new incarnation") };
    *m.delay.lock().unwrap() = true;
    *m.hang.lock().unwrap() = true;
    {
        let pending = h.set_mode(2, Manual, Some(4));
        tokio::pin!(pending);
        assert!(futures::poll!(pending.as_mut()).is_pending());
    }
    *m.apply_then_lose.lock().unwrap() = true;
    assert!(h.set_mode(2, Auto, Some(5)).await.unwrap().is_some());
    assert!(!m.land(1), "the old definition cannot land late");
    drop(h);
    let h = r.attach("vol", 2).await.unwrap();
    assert!(h.set_mode(2, Manual, Some(4)).await.unwrap().is_none());
    let (head, _) = h.current().await;
    assert!(h.delete_held(head.inc, head.ver).await.unwrap(), "unwind the newer birth");
    assert!(matches!(new(1).await.unwrap(), Created::Retired));
    assert!(matches!(new(2).await.unwrap(), Created::Created(..)), "the unwound attempt may retry");

    // The slow path dies immediately after the claim. Even an ordinary, unnumbered recovery must retain its floor.
    let live = r.read("vol").await.unwrap().unwrap();
    let inc = live.head().inc;
    let claim = r.claim_for("vol", live, Some(Retire(3))).await.unwrap();
    *m.delay.lock().unwrap() = true;
    *m.hang.lock().unwrap() = true;
    {
        let pending = r.remove_claimed(&claim, inc, 0, Some(Retire(3)));
        tokio::pin!(pending);
        assert!(futures::poll!(pending.as_mut()).is_pending());
    }
    drop(claim);
    let resumed = r.resume_claim("vol", inc, None).await.unwrap().unwrap();
    *m.apply_then_lose.lock().unwrap() = true;
    assert!(r.delete_claimed(&resumed, inc, 0).await.unwrap());
    assert!(matches!(new(3).await.unwrap(), Created::Retired));
    assert!(matches!(new(4).await.unwrap(), Created::Created(..)));
    assert!(!m.land(2), "the original retirement cannot overwrite its successor");
}

#[tokio::test]
async fn create_attach_and_commit_chain_published() {
    let (r, _) = reg();
    let h = created(&r, "vol", 10).await;
    assert!(matches!(r.create_unheld("vol", 10, Life::Live, b("x"), b("y")).await.unwrap(), Created::Exists(_)));
    let c1 = h.commit(commit("m1", 10)).await.unwrap();
    let c2 = h.commit(commit("m2", 10)).await.unwrap();
    assert_eq!((c1.published, c2.published, c2.ver), (1, 2, 3));
    let read = r.read("vol").await.unwrap().unwrap();
    assert_eq!((read.body.manifest, read.body.def), (b("m2"), b("def0")));
}

/// T7.2: a commit of the manifest the head already stores, under the token it holds, writes nothing and answers the handle's own version. Red under
/// nothing here (`a_detach_after_a_write_lands_it` and `a_cut_commit_is_never_elided` are the mutants' tests); this one pins the saving.
#[tokio::test]
async fn a_commit_that_changes_nothing_writes_nothing() {
    let (r, m) = reg();
    let h = created(&r, "vol", 10).await;
    let c1 = h.commit(commit("m1", 10)).await.unwrap();
    let before = *m.writes.lock().unwrap();
    let again = h.commit(commit("m1", 10)).await.unwrap();
    assert_eq!(*m.writes.lock().unwrap(), before, "the same manifest under the same token is not written");
    assert_eq!((again.published, again.ver, again.tok), (c1.published, c1.ver, c1.tok), "it answers the version the handle holds");
    // The creating manifest counts too: a volume that never wrote anything commits nothing.
    let (r2, m2) = reg();
    let h2 = created(&r2, "idle", 10).await;
    let w = *m2.writes.lock().unwrap();
    assert_eq!(h2.commit(commit("m0", 10)).await.unwrap().published, 0);
    assert_eq!(*m2.writes.lock().unwrap(), w);
}

/// T7.2: the elision never hides a write. A manifest that moved since the head's own version is committed (a detach after a write lands it), and the
/// next unchanged commit is then the elided one. Red under `mut_commit_elided_when_manifest_moved`.
#[tokio::test]
async fn a_detach_after_a_write_lands_it() {
    let (r, m) = reg();
    let h = created(&r, "vol", 10).await;
    let c = h.commit(commit("m1", 10)).await.unwrap();
    assert_eq!(c.published, 1, "a changed manifest is a commit");
    assert_eq!(r.read("vol").await.unwrap().unwrap().body.manifest, b("m1"), "the store holds what the writer committed");
    let w = *m.writes.lock().unwrap();
    h.commit(commit("m1", 10)).await.unwrap();
    assert_eq!(*m.writes.lock().unwrap(), w, "and the repeat is not");
    h.commit(commit("m2", 10)).await.unwrap();
    assert_eq!(r.read("vol").await.unwrap().unwrap().body.manifest, b("m2"));
}

/// T7.2, CE-11: a cut owns its commit even when the manifest did not move. Red under `mut_cut_commit_elided`.
#[tokio::test]
async fn a_cut_commit_is_never_elided() {
    let (r, m) = reg();
    let h = created(&r, "vol", 10).await;
    h.commit(commit("m1", 10)).await.unwrap();
    let w = *m.writes.lock().unwrap();
    let c = h.commit(Commit { manifest: b("m1"), held: 10, cut: true, keys: vec![], ahead_of_disk: false }).await.unwrap();
    assert_eq!(*m.writes.lock().unwrap(), w + 1, "a cut commits");
    assert_eq!(c.published, 2);
    assert_eq!(r.read("vol").await.unwrap().unwrap().head().cut_hw, 2, "its own slot is its cut high-water");
}

/// T7.2: only an unchanged token is elided. A lower held token is the refusal the writer must hear; a higher one is a write (it moves the token).
#[tokio::test]
async fn a_commit_under_another_token_is_not_elided() {
    let (r, m) = reg();
    let h = created(&r, "vol", 10).await;
    h.commit(commit("m1", 10)).await.unwrap();
    assert!(matches!(h.commit(commit("m1", 9)).await, Err(Error::Refused(Refusal::Fenced))), "a lower token is refused, never answered from the handle");
    let w = *m.writes.lock().unwrap();
    let c = h.commit(commit("m1", 11)).await.unwrap();
    assert_eq!(*m.writes.lock().unwrap(), w + 1, "a higher token is written");
    assert_eq!(c.tok, 11);
}

#[tokio::test]
async fn a_higher_attach_seizes_and_fences_the_old_holder() {
    let (r, _) = reg();
    let a = created(&r, "vol", 10).await;
    a.commit(commit("m1", 10)).await.unwrap();
    assert!(matches!(r.attach("vol", 9).await, Err(Error::Fenced { .. })));
    let s = r.attach("vol", 11).await.unwrap();
    assert_eq!(s.current().await.0.tok, 11);
    assert!(matches!(a.commit(commit("m2", 10)).await, Err(Error::Fenced { .. })));
    s.commit(commit("m2", 11)).await.unwrap();
    assert!(matches!(r.attach("nope", 1).await, Err(Error::NotFound)));
}

#[tokio::test]
async fn an_equal_token_attach_writes_nothing() {
    let (r, m) = reg();
    let a = created(&r, "vol", 10).await;
    let before = *m.n.lock().unwrap();
    let s = r.attach("vol", 10).await.unwrap();
    assert_eq!(*m.n.lock().unwrap(), before);
    assert_eq!(s.current().await.0.ver, a.current().await.0.ver);
}

/// CE-D1: a create against a restored table is refused and nothing is written. Red under `mut_create_ungated`.
#[tokio::test]
async fn a_create_on_a_restored_table_is_refused_with_no_write() {
    let (r, m) = reg();
    *m.restored.lock().unwrap() = true;
    assert!(matches!(r.create_unheld("vol", 10, Life::Live, b("def0"), b("m0")).await, Err(Error::Store(Failure::Refused(_)))));
    assert_eq!(*m.writes.lock().unwrap(), 0, "no PutItem reached the store");
}

/// CE-D1: a grant asked for early is the gate itself: against a restored table it is refused, so no `Granted` exists to spend and nothing is
/// written. Red under `mut_create_ungated`.
#[tokio::test]
async fn a_grant_on_a_restored_table_is_refused_before_any_head_is_made() {
    let (r, m) = reg();
    *m.restored.lock().unwrap() = true;
    assert!(matches!(r.grant().await, Err(Error::Store(Failure::Refused(_)))));
    assert_eq!(*m.writes.lock().unwrap(), 0, "no PutItem reached the store");
}

/// A create that spends its grant asks the gate once, as a create that asks for its own does: the early ask replaces the create's, never adds one.
#[tokio::test]
async fn a_granted_create_asks_the_gate_once() {
    let (r, m) = reg();
    let g = r.grant().await.unwrap();
    assert!(matches!(r.create_granted(g, "vol", 10, Life::Live, b("def0"), b("m0"), Holder::new(0, 0, Class::Instance), 0).await, Ok(Created::Created(..))));
    assert_eq!(*m.grants.lock().unwrap(), 1, "one gate for the create");
    r.create_unheld("vol2", 10, Life::Live, b("def0"), b("m0")).await.unwrap();
    assert_eq!(*m.grants.lock().unwrap(), 2, "a plain create asks its own");
}

/// CE-D1: the wake resolve against a restored table is refused and nothing is written. Red under `mut_resolve_ungated`.
#[tokio::test]
async fn a_resolve_on_a_restored_table_is_refused_with_no_write() {
    let (r, m) = reg();
    let h = created(&r, "vol", 10).await;
    let before = *m.writes.lock().unwrap();
    *m.restored.lock().unwrap() = true;
    assert!(matches!(h.resolve(10).await, Err(Error::Store(Failure::Refused(_)))));
    assert_eq!(*m.writes.lock().unwrap(), before, "no write reached the store");
}

#[tokio::test]
async fn a_commit_whose_reply_is_lost_landed() {
    let (r, m) = reg();
    let h = created(&r, "vol", 10).await;
    *m.apply_then_lose.lock().unwrap() = true;
    let c = h.commit(commit("m1", 10)).await.unwrap();
    assert_eq!(c.published, 1);
    h.commit(commit("m2", 10)).await.unwrap();
    *m.lose.lock().unwrap() = true;
    // The write was lost (it did not apply): the re-read shows the head unmoved, the kernel rebases, and the commit lands once.
    let c = h.commit(commit("m3", 10)).await.unwrap();
    assert_eq!(c.published, 3);
    let stored = r.read("vol").await.unwrap().unwrap();
    assert_eq!((stored.head().published, stored.body.manifest), (3, b("m3")));
}

/// A store that answers every write with an error is an outage, not a lost race: the commit fails as a transient store error (the flush retries with
/// backoff), never `Raced` (which ends the writer), and the writer commits once the store heals.
#[tokio::test]
async fn a_commit_that_never_lands_with_the_head_unmoved_is_a_store_error_not_a_race() {
    let (r, m) = reg();
    let h = created(&r, "vol", 10).await;
    *m.outage.lock().unwrap() = true;
    let e = h.commit(commit("m1", 10)).await.unwrap_err();
    assert!(matches!(e, Error::Store(Failure::Ambiguous(_))), "{e:?}");
    *m.outage.lock().unwrap() = false;
    assert_eq!(h.commit(commit("m1", 10)).await.unwrap().published, 1);
}

/// A commit that gets no answer: it is held in the network and every retry is lost.
async fn unanswered(h: &HeadHandle, m: &Mem, manifest: &str) {
    *m.delay.lock().unwrap() = true;
    *m.outage.lock().unwrap() = true;
    let e = h.commit(commit(manifest, 10)).await.unwrap_err();
    assert!(matches!(e, Error::Store(Failure::Ambiguous(_))), "{e:?}");
    *m.outage.lock().unwrap() = false;
}

/// A writer that has committed once since its attach, so a head it does not know would be a live peer's.
async fn writer(r: &HeadRegister) -> HeadHandle {
    let h = created(r, "vol", 10).await;
    h.commit(commit("m1", 10)).await.unwrap();
    h
}

/// The lone writer's own commit lands long after its call gave up: it is its own, not a live peer's.
#[tokio::test]
async fn our_commit_that_lands_late_is_our_own() {
    let (r, m) = reg();
    let h = writer(&r).await;
    unanswered(&h, &m, "m2").await;
    assert!(m.land(0));
    let c = h.commit(commit("m3", 10)).await.unwrap();
    assert_eq!(c.published, 3, "over the landed commit");
    assert_eq!(r.read("vol").await.unwrap().unwrap().body.manifest, b("m3"));
}

/// A CAS times out, the re-read still shows the old head, and the first lands ahead of the second, which is refused: the head is the writer's own,
/// and the call that sent it answers that it landed.
#[tokio::test]
async fn our_commit_that_lands_ahead_of_its_retry_is_our_own() {
    let (r, m) = reg();
    let h = writer(&r).await;
    *m.delay.lock().unwrap() = true;
    *m.land_ahead.lock().unwrap() = true;
    assert_eq!(h.commit(commit("m2", 10)).await.unwrap().published, 2);
    assert_eq!(h.commit(commit("m3", 10)).await.unwrap().published, 3);
}

/// The same when the caller's deadline drops the commit part way: nothing ran after the write was sent.
#[tokio::test]
async fn our_commit_whose_call_was_dropped_is_our_own() {
    let (r, m) = reg();
    let h = writer(&r).await;
    *m.delay.lock().unwrap() = true;
    *m.hang.lock().unwrap() = true;
    tokio::time::timeout(std::time::Duration::from_millis(20), h.commit(commit("m2", 10))).await.expect_err("the call is dropped");
    assert!(m.land(0));
    assert_eq!(h.commit(commit("m3", 10)).await.unwrap().published, 3);
}

/// Whichever of several unanswered commits lands, it is recognised, also when the writer read the head unmoved in between.
#[tokio::test]
async fn any_one_of_our_unanswered_commits_is_our_own() {
    let (r, m) = reg();
    let h = writer(&r).await;
    unanswered(&h, &m, "m2").await;
    unanswered(&h, &m, "m3").await;
    h.resolve(10).await.unwrap();
    assert!(m.land(0), "the older one lands");
    assert!(!m.land(1), "both were conditioned on one version");
    assert_eq!(h.commit(commit("m4", 10)).await.unwrap().published, 3);
}

/// A resize over our own landed commit does not turn that commit into a peer's.
#[tokio::test]
async fn a_resize_over_our_late_commit_keeps_it_ours() {
    let (r, m) = reg();
    let h = writer(&r).await;
    unanswered(&h, &m, "m2").await;
    assert!(m.land(0));
    h.resize(10, b("def1")).await.unwrap();
    assert_eq!(h.commit(commit("m3", 10)).await.unwrap().published, 3);
}

/// While a commit is unanswered, one that would otherwise change nothing is still written, so the unanswered one cannot land after it.
#[tokio::test]
async fn a_commit_is_not_elided_while_one_is_unanswered() {
    let (r, m) = reg();
    let h = writer(&r).await;
    unanswered(&h, &m, "m2").await;
    assert_eq!(h.commit(commit("m1", 10)).await.unwrap().published, 2);
    assert!(!m.land(0), "nothing lands after the answer");
}

/// A second writer at the same token is refused as before while a commit of ours is unanswered.
#[tokio::test]
async fn a_peer_is_refused_while_our_commit_is_unanswered() {
    let (r, m) = reg();
    let h = writer(&r).await;
    let peer = r.attach("vol", 10).await.unwrap();
    unanswered(&h, &m, "m2").await;
    peer.commit(commit("peer", 10)).await.unwrap();
    assert!(matches!(h.commit(commit("m3", 10)).await, Err(Error::LivePeer)));
}

/// A pack named under a token below the one the head now holds can never be committed: the writer is told to rebuild and re-stage, and its
/// next commit lands.
#[tokio::test]
async fn a_pack_named_under_an_older_token_is_slot_lost_not_a_refusal_for_good() {
    let (r, _) = reg();
    let h = created(&r, "vol", 10).await;
    let (head, _) = h.current().await;
    let keys = vec![PackKey { vol: head.vol, inc: head.inc, tok: 9, seq: 1 }];
    let Err(Error::SlotLost(read)) = h.commit(Commit { manifest: b("m1"), held: 10, cut: false, keys, ahead_of_disk: false }).await else { panic!("slot lost") };
    assert_eq!(read.body.manifest, b("m0"), "rebuild from the head as it stands");
    h.commit(commit("m1", 10)).await.unwrap();
}

#[tokio::test]
async fn a_dead_peers_last_commit_is_slot_lost_once_then_a_second_is_a_live_peer() {
    let (r, _) = reg();
    let a = created(&r, "vol", 10).await;
    let dead = r.attach("vol", 10).await.unwrap();
    // The same-token peer's commit lands after this process attached: one foreign commit on the attach version.
    dead.commit(commit("peer1", 10)).await.unwrap();
    let Err(Error::SlotLost(stored)) = a.commit(commit("mine", 10)).await else { panic!("slot lost") };
    assert_eq!(stored.body.manifest, b("peer1"));
    // Re-staged on the stored head, the commit lands.
    a.commit(commit("peer1+mine", 10)).await.unwrap();
    // The peer is stale now (a's commit moved the head); a live second writer re-attaches at the equal token and commits: a live peer.
    drop(dead);
    r.attach("vol", 10).await.unwrap().commit(commit("peer2", 10)).await.unwrap();
    assert!(matches!(a.commit(commit("mine2", 10)).await, Err(Error::LivePeer)));
}

/// A live second writer at the same token halts at its second foreign commit, LOUDLY: the metric `glidefs_same_token_live_peer_total{volume}` counts it
/// and the exposition carries it (the alert pages on it). Red under `mut_live_peer_silent` (the kernel ends a live peer as a quiet `Halt`).
#[tokio::test]
async fn a_live_peer_halts_loudly_and_is_counted_per_volume() {
    let (r, _) = reg();
    let a = created(&r, "livepeer-vol", 10).await;
    let dead = r.attach("livepeer-vol", 10).await.unwrap();
    dead.commit(commit("peer1", 10)).await.unwrap();
    assert!(matches!(a.commit(commit("mine", 10)).await, Err(Error::SlotLost(_))));
    a.commit(commit("peer1+mine", 10)).await.unwrap();
    assert_eq!(live_peer_count("livepeer-vol"), 0, "a slot lost is not a live peer");
    r.attach("livepeer-vol", 10).await.unwrap().commit(commit("peer2", 10)).await.unwrap();
    assert!(matches!(a.commit(commit("mine2", 10)).await, Err(Error::LivePeer)));
    assert_eq!(live_peer_count("livepeer-vol"), 1);
    let mut out = String::new();
    write_prometheus(&mut out);
    assert!(out.contains("glidefs_same_token_live_peer_total{volume=\"livepeer-vol\"} 1"), "{out}");
}

#[tokio::test]
async fn a_resize_rebases_a_peers_commit_and_keeps_the_handle_current() {
    let (r, _) = reg();
    let a = created(&r, "vol", 10).await;
    a.commit(commit("m1", 10)).await.unwrap();
    a.resize(10, b("def1")).await.unwrap();
    let c = a.commit(commit("m2", 10)).await.unwrap();
    assert_eq!(c.published, 2);
    let read = r.read("vol").await.unwrap().unwrap();
    assert_eq!((read.body.def, read.body.manifest), (b("def1"), b("m2")));
    // A resize by another process moves the head under the handle: the next commit rebases over it and keeps the new definition.
    let other = r.attach("vol", 10).await.unwrap();
    other.resize(10, b("def2")).await.unwrap();
    a.commit(commit("m3", 10)).await.unwrap();
    let read = r.read("vol").await.unwrap().unwrap();
    let published = read.head().published;
    assert_eq!((read.body.def, read.body.manifest, published), (b("def2"), b("m3"), 3));
}

/// T7.2: only a `Live` head's commit is ever elided. A `Creating` head's repeat commit goes to the kernel and is refused `BadLife`, not answered from
/// the handle. Red under `mut_commit_elided_when_not_live`.
#[tokio::test]
async fn a_commit_of_a_creating_head_is_never_elided() {
    let (r, _) = reg();
    let Created::Created(h, _) = r.create("vol", 10, Life::Creating, b("d"), b("m0"), Holder::new(0, 0, Class::Instance), 0).await.unwrap() else { panic!() };
    assert!(matches!(h.commit(commit("m0", 10)).await, Err(Error::Refused(Refusal::BadLife))), "the unchanged commit of a Creating head is refused, not elided");
}

#[tokio::test]
async fn creating_goes_live_once() {
    let (r, _) = reg();
    let Created::Created(h, _) = r.create_unheld("vol", 0, Life::Creating, b("d"), b("m")).await.unwrap() else { panic!() };
    h.live().await.unwrap();
    assert!(matches!(h.live().await, Err(Error::Refused(Refusal::BadLife))));
    assert_eq!(r.read("vol").await.unwrap().unwrap().head().life, Life::Live);
}

/// A `Live` write with no answer whose head did not move is sent again; a first try that lands late, ahead of the second, is this writer's own write;
/// a store that never answers is a store error, not a lost race.
#[tokio::test(start_paused = true)]
async fn an_unanswered_live_write_is_sent_again() {
    for late in [false, true] {
        let (r, m) = reg();
        let Created::Created(h, _) = r.create_unheld("vol", 0, Life::Creating, b("d"), b("m")).await.unwrap() else { panic!() };
        *(if late { &m.delay } else { &m.lose }).lock().unwrap() = true;
        *m.land_ahead.lock().unwrap() = false;
        let landing = async {
            if late {
                while m.delayed.lock().unwrap().is_empty() {
                    tokio::task::yield_now().await;
                }
                *m.land_ahead.lock().unwrap() = true;
            }
        };
        let (live, ()) = tokio::join!(h.live(), landing);
        live.unwrap();
        assert_eq!(r.read("vol").await.unwrap().unwrap().head().life, Life::Live);
        h.commit(commit("m1", 0)).await.expect("the handle holds the version that landed");
    }
    let (r, m) = reg();
    let Created::Created(h, _) = r.create_unheld("vol", 0, Life::Creating, b("d"), b("m")).await.unwrap() else { panic!() };
    *m.outage.lock().unwrap() = true;
    assert!(matches!(h.live().await, Err(Error::Store(_))));
}

/// The create's safety does not rest on the reap margin (`gc_liveness::CREATING_REAP_MS`): a `Creating` head the collector reaped while its create ran
/// fails the create's `Live` write loudly and the write does not bring the head back (`model v51::slow_fork_reaped`).
#[tokio::test]
async fn a_reaped_creating_head_fails_its_live_write_and_is_not_resurrected() {
    let (r, _) = reg();
    let Created::Created(h, _) = r.create_unheld("vol", 0, Life::Creating, b("d"), b("m")).await.unwrap() else { panic!() };
    let (inc, ver) = { let (head, _) = h.current().await; (head.inc, head.ver) };
    assert!(r.reap_creating("vol", inc, ver).await.unwrap(), "the collector reaped the head");
    let live = h.live().await;
    assert!(matches!(live, Err(Error::NotFound | Error::Gone)), "the create's Live write fails visibly: {live:?}");
    assert!(r.read("vol").await.unwrap().is_none(), "a failed Live write leaves no head behind");
}

#[tokio::test]
async fn a_purged_name_is_gone_to_its_old_holder() {
    let (r, _) = reg();
    let a = created(&r, "vol", 10).await;
    let inc = a.current().await.0.inc;
    let claim = r.claim("vol", inc).await.unwrap();
    assert_eq!(claim.head().tok, hk::TOK_MAX);
    assert!(r.delete_claimed(&claim, inc, 10).await.unwrap());
    assert!(matches!(a.commit(commit("m", 10)).await, Err(Error::Gone)));
    assert!(r.read("vol").await.unwrap().is_none());
    // A re-created name has a new incarnation: the old holder is still refused.
    let b2 = created(&r, "vol", 10).await;
    assert_ne!(b2.current().await.0.inc, inc);
    assert!(matches!(a.commit(commit("m", 10)).await, Err(Error::Gone)));
}

#[tokio::test]
async fn a_claim_of_another_incarnation_is_refused_and_writes_nothing() {
    let (r, _) = reg();
    let a = created(&r, "vol", 10).await;
    let inc = a.current().await.0.inc;
    let ver = r.read("vol").await.unwrap().unwrap().head().ver;
    assert!(matches!(r.claim("vol", inc ^ 1).await, Err(Error::Refused(Refusal::WrongIncarnation))));
    let h = r.read("vol").await.unwrap().unwrap();
    assert_eq!((h.head().life, h.head().ver), (Life::Live, ver));
}

/// `claim_at` claims on the read it is given, with no GET of its own; a head that moved since is a refused CAS (`Raced`) that writes nothing, and
/// a head that is gone is `NotFound`.
#[tokio::test]
async fn claim_at_uses_the_callers_read_and_a_moved_head_is_raced() {
    let (r, m) = reg();
    let a = created(&r, "vol", 10).await;
    let read = r.read("vol").await.unwrap().unwrap();
    let before = *m.gets.lock().unwrap();
    let claim = r.claim_at("vol", read.clone()).await.unwrap();
    assert_eq!(*m.gets.lock().unwrap(), before, "the claim read nothing");
    assert_eq!(claim.head().tok, hk::TOK_MAX);
    assert_eq!(r.read("vol").await.unwrap().unwrap().head().life, Life::Purging);
    // The head moved since the read (a seize stamped it): the CAS on the old etag is refused and the newer head stands.
    let b = created(&r, "other", 10).await;
    let stale = r.read("other").await.unwrap().unwrap();
    let _ = r.attach("other", 11).await.unwrap();
    let now = r.read("other").await.unwrap().unwrap();
    assert_ne!(stale.etag, now.etag);
    assert!(matches!(r.claim_at("other", stale).await, Err(Error::Raced)));
    assert_eq!(r.read("other").await.unwrap().unwrap(), now, "a refused claim writes nothing");
    // Deleted since the read: the key is gone.
    assert!(r.delete_claimed(&claim, claim.head().inc, 0).await.unwrap());
    assert!(matches!(r.claim_at("vol", read).await, Err(Error::NotFound)));
    drop((a, b));
}

#[tokio::test]
async fn a_clean_head_deletes_on_its_read_and_a_cut_one_does_not() {
    let (r, _) = reg();
    let a = created(&r, "vol", 10).await;
    let inc = a.current().await.0.inc;
    a.commit(Commit { manifest: b("m1"), held: 10, cut: true, keys: vec![], ahead_of_disk: false }).await.unwrap();
    assert!(matches!(r.delete_clean("vol", inc, 10).await, Err(Error::Refused(Refusal::NotClean))));
    let c = created(&r, "other", 10).await;
    let inc = c.current().await.0.inc;
    assert!(r.delete_clean("other", inc, 10).await.unwrap());
}

#[tokio::test]
async fn an_ambiguous_delete_is_read_again_and_decided() {
    // The delete applied and the reply was lost: the head is absent, so it is deleted.
    let (r, m) = reg();
    let a = created(&r, "vol", 10).await;
    let inc = a.current().await.0.inc;
    let claim = r.claim("vol", inc).await.unwrap();
    *m.apply_then_lose.lock().unwrap() = true;
    assert!(r.delete_claimed(&claim, inc, 10).await.unwrap());
    assert!(r.read("vol").await.unwrap().is_none());
    // The delete was lost (it did not apply): the same version stands, so it is tried again and lands.
    let c = created(&r, "other", 10).await;
    let inc = c.current().await.0.inc;
    *m.lose.lock().unwrap() = true;
    assert!(r.delete_clean("other", inc, 10).await.unwrap());
    assert!(r.read("other").await.unwrap().is_none());
}

/// The sites in `src` (the production half of a source file: everything before its `#[cfg(test)]` module) whose enclosing `fn` mints an `Owned` from a read:
/// a call of `adopt(` (the one wrapper over `head_kernel::attach`, `Owned::from_attach`), or of the kernel's `attach` / `from_attach` itself.
fn mint_sites(src: &str) -> Vec<String> {
    // The test module, not the first `#[cfg(test)]` item: a test-only helper above the code must not hide it.
    let prod = src.split("#[cfg(test)]\nmod ").next().unwrap_or(src);
    // `use glidefs_kernels::head_kernel::attach;` (or inside a braced list) makes a bare `attach(` the kernel's mint.
    let direct = prod.lines().any(|l| {
        let l = l.trim_start();
        l.starts_with("use ") && l.contains("head_kernel::") && l.split(['{', '}', ',', ';', ' ', ':']).any(|w| w == "attach")
    });
    let mut sites = Vec::new();
    let mut current = String::new();
    for line in prod.lines() {
        let t = line.trim_start();
        if t.starts_with("//") {
            continue;
        }
        if let Some(rest) = t.split("fn ").nth(1).filter(|_| t.contains("fn ") && !t.contains("\"")) {
            current = rest.split(['(', '<']).next().unwrap_or("").to_string();
        }
        let bare_attach = t.contains("attach(") && !t.contains("_attach(") && !t.contains("::attach(") && !t.contains("fn attach") && !t.contains("pub use");
        let calls = t.contains("adopt(") || t.contains("from_attach(") || t.contains("hk::attach(") || t.contains("head_kernel::attach(") || (direct && bare_attach);
        let defines = t.contains("fn adopt(") || t.contains("pub async fn attach<") || t.contains("fn from_attach(");
        if calls && !defines && current != "adopt" && !sites.contains(&current) {
            sites.push(current.clone());
        }
    }
    sites
}

/// DESIGN-v5.1 s2.1 (M8): `Owned::from_attach` is called at a short, named list of sites, so `step_owned` cannot be handed a version the writer did not write
/// or adopt. The type cannot see a new caller; this walk does. Every production file is read, and a mint outside `head.rs`'s `create` and `attach_marked` (the
/// attach/seize and the create, `attach_on` being `attach_marked` with no mark; the handoff successor's adopt is `attach_on` through `ContentStore::attach_head`) fails the build.
/// `resume_claim` is the fourth site (DESIGN v5.2 W1-ROWS 1.4): a crashed purge's `Purging` head of the purge's own incarnation, no kernel step can re-write it.
#[test]
fn owned_is_minted_only_at_the_designed_sites() {
    let mut elsewhere = Vec::new();
    let mut scanned = 0;
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut stack = vec![root.clone()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else if p.extension().is_some_and(|x| x == "rs") && p.file_name().is_some_and(|n| n != "head.rs") && !p.ends_with("tests.rs") {
                let src = std::fs::read_to_string(&p).unwrap();
                scanned += 1;
                if !mint_sites(&src).is_empty() {
                    elsewhere.push(p.strip_prefix(&root).unwrap().display().to_string());
                }
            }
        }
    }
    assert!(scanned > 20, "the walk read {scanned} source files under {}: it no longer finds the code", root.display());
    assert!(elsewhere.is_empty(), "a mint site outside head.rs: {elsewhere:?}");
    // The walk sees a direct import of the kernel's `attach` too (`use ...head_kernel::attach;` then `attach(&store)`): a bare call is a mint.
    assert_eq!(mint_sites("use glidefs_kernels::head_kernel::attach;\nasync fn sneaky2() { let o = attach(&s).await; }"), ["sneaky2"]);
    let head_rs = include_str!("../head.rs");
    assert!(head_rs.contains("#[cfg(test)]\nmod tests"), "head.rs's test module marker moved: the walk would read test code as production");
    let mut here = mint_sites(head_rs);
    assert!(!here.is_empty(), "the walk parsed zero mint sites in head.rs: it no longer reads the code");
    here.sort();
    assert_eq!(here, ["attach_marked", "create_granted", "resume_claim"], "the sites that mint an Owned from a read");
}

/// The walker has teeth: a fourth function that adopts a read is a site.
#[test]
fn the_mint_walk_sees_a_new_site() {
    let src = "async fn create() { adopt(&f).await; }\nasync fn sneaky() {\n    let o = adopt(&r.fresh).await;\n}\n#[cfg(test)]\nmod tests { fn t() { adopt(&x); } }";
    assert_eq!(mint_sites(src), ["create", "sneaky"]);
}

/// A resumed purge adopts a `Purging` head of its own incarnation only. Red under `mut_resume_claim_ignores_inc`.
#[tokio::test]
async fn a_resume_never_adopts_another_incarnation() {
    let (r, _) = reg();
    let a = created(&r, "resume-inc", 10).await;
    let inc = a.current().await.0.inc;
    r.claim("resume-inc", inc).await.unwrap();
    assert!(r.resume_claim("resume-inc", inc, None).await.unwrap().is_some(), "the purge's own claim resumes");
    assert!(matches!(r.resume_claim("resume-inc", inc ^ 1, None).await, Err(Error::Refused(Refusal::WrongIncarnation))));
}

/// A resumed purge never adopts a head that is not claimed. Red under `mut_resume_claim_adopts_live`.
#[tokio::test]
async fn a_resume_never_adopts_a_live_head() {
    let (r, _) = reg();
    let a = created(&r, "resume-live", 10).await;
    let inc = a.current().await.0.inc;
    assert!(r.resume_claim("resume-live", inc, None).await.unwrap().is_none());
}

/// T4.14 r17: an attach writes iff `attach_seize` says so. An equal token from the same holder writes nothing; from another holder it writes
/// (the holder and class move, `ver` moves); a lower token is refused. `mut_attach_skips_holder_change` is red.
#[tokio::test]
async fn an_attach_from_another_holder_writes_and_from_the_same_holder_does_not() {
    let (r, _) = reg();
    let a = Holder::new(1, 100, Class::Instance);
    let hb = Holder::new(2, 200, Class::DataVolume);
    let Created::Created(..) = r.create("vol", 10, Life::Live, b("d"), b("m"), a, 0).await.unwrap() else { panic!() };
    let created_ver = r.read("vol").await.unwrap().unwrap().head().ver;
    r.attach_on("vol", 10, None, Some(a)).await.unwrap();
    assert_eq!(r.read("vol").await.unwrap().unwrap().head().ver, created_ver, "the same holder at an equal token writes nothing");
    r.attach_on("vol", 10, None, Some(hb)).await.unwrap();
    let h = *r.read("vol").await.unwrap().unwrap().head();
    assert_eq!((h.ver, h.holder, h.class, h.tok), (created_ver + 1, hb.id, Class::DataVolume, 10), "another holder at an equal token writes");
    assert!(matches!(r.attach_on("vol", 9, None, Some(a)).await, Err(Error::Fenced { .. })));
    r.attach_on("vol", 11, None, Some(a)).await.unwrap();
    let h = *r.read("vol").await.unwrap().unwrap().head();
    assert_eq!((h.holder, h.class, h.tok), (a.id, Class::Instance, 11), "a higher token seizes and stamps the holder");
    r.attach_on("vol", 11, None, None).await.unwrap();
    assert_eq!(r.read("vol").await.unwrap().unwrap().head().holder, a.id, "a recovery attach keeps the stored holder");
}

/// An attach may decide on a head read the caller made earlier (`attach_on`'s `first`: the route's admission read, so an attach is one GET). The
/// decision is applied only to the version it was made on (the CAS names the read's version): a head that moved since is a refused CAS, and the
/// attach reads again and decides again, so a newer holder still fences it and its token is never lowered. Red under `mut_attach_first_cas_on_fresh`.
#[tokio::test]
async fn an_attach_decided_on_a_stale_read_is_never_applied_over_a_newer_head() {
    let (r, _) = reg();
    let a = Holder::new(1, 100, Class::Instance);
    let hb = Holder::new(2, 200, Class::DataVolume);
    let Created::Created(..) = r.create("vol", 10, Life::Live, b("d"), b("m"), a, 0).await.unwrap() else { panic!() };
    let stale = r.read("vol").await.unwrap().unwrap();
    r.attach_on("vol", 12, None, Some(hb)).await.unwrap();
    let moved = *r.read("vol").await.unwrap().unwrap().head();
    assert!(matches!(r.attach_on("vol", 11, Some(stale.clone()), Some(a)).await, Err(Error::Fenced { .. })), "token 11 over a stored 12 is fenced, whatever the stale read said");
    assert_eq!(*r.read("vol").await.unwrap().unwrap().head(), moved, "the refused attach wrote nothing");
    // The same stale read at a token that wins on the current head: the CAS is refused once, the re-read decides, the seize lands on the current version.
    r.attach_on("vol", 13, Some(stale), Some(a)).await.unwrap();
    let h = *r.read("vol").await.unwrap().unwrap().head();
    assert_eq!((h.tok, h.holder, h.ver), (13, a.id, moved.ver + 1));
}

/// A seize that loses its CAS decides the cache-loss verdict again on the read it re-reads. This cache's id is M and the verdict on its first read was
/// `Replay` (the head's mark is M, the seize carries mark `0`, which the head kernel admits over any mark). Before the CAS the drain clears M and another
/// cache attaches under a token below ours and sets its mark Z: the re-read holds Z, a mark this cache does not own, so the attach is refused `CacheLost`
/// and writes nothing, never a mark-`0` seize over Z's unpublished writes. Red under `mut_attach_verdict_on_first_read`.
#[tokio::test]
async fn an_attach_that_loses_its_cas_decides_the_verdict_again_on_the_fresh_read() {
    use glidefs_kernels::cache_loss::{Local, attach_go};
    let (r, _) = reg();
    let (m, z) = (7u128, 9u128);
    created(&r, "vol", 10).await;
    // This cache attaches and sets its mark M (the head was clear: `Proceed`).
    let own = r.attach_marked("vol", 10, None, None, |h| attach_go(h.mark, Local::Absent, m).ok_or(())).await.unwrap();
    let stale = r.read("vol").await.unwrap().unwrap();
    assert_eq!(stale.head().mark, m);
    // The verdict on that read is `Replay`: the mark is this directory's own.
    assert_eq!(attach_go(stale.head().mark, Local::Attached(m), 1).unwrap().mark(), 0);
    // Before the CAS: M is drained and cleared, and another cache attaches at a token below ours and sets Z.
    own.clear_mark(10).await.unwrap();
    r.attach_marked("vol", 11, None, None, |h| attach_go(h.mark, Local::Absent, z).ok_or(())).await.unwrap();
    let moved = *r.read("vol").await.unwrap().unwrap().head();
    assert_eq!((moved.mark, moved.tok), (z, 11));
    // Our attach at token 12 decided on the stale read: its CAS is refused, the re-read holds Z, and the verdict is decided on it.
    let mut decided_on = Vec::new();
    let out = r
        .attach_marked("vol", 12, Some(stale), None, |h| {
            decided_on.push(h.mark);
            attach_go(h.mark, Local::Attached(m), 1).ok_or(())
        })
        .await;
    assert!(matches!(out, Err(Decided::Refused(()))), "a mark this cache does not own refuses the attach, whatever the first read said");
    assert_eq!(decided_on, [m, z], "the verdict is decided on the first read and again on the re-read");
    assert_eq!(*r.read("vol").await.unwrap().unwrap().head(), moved, "the refused attach wrote nothing");
}

// ---- the spill: a DynamoDB manifest over 8 KB is an `m/` object (row 1.22), and an `m/` that answers 404 is `after_404` (row 5.9) ----

mod spill {
    use super::*;
    use crate::metastore::MemMetaStore;
    use futures::future::BoxFuture;
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::{GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, PutMultipartOptions, PutOptions, PutPayload, PutResult};

    const POOL: &str = "db/exports/pool";

    /// An in-memory data store whose PUTs can fail and whose first GET of an `m/` can run a step first (a commit and a collection that land between
    /// the reader's head read and its GET).
    #[derive(Default)]
    struct Spy {
        inner: InMemory,
        fail_put: Mutex<bool>,
        puts: Mutex<Vec<String>>,
        gets: Mutex<Vec<String>>,
        before_get: tokio::sync::Mutex<Option<BoxFuture<'static, ()>>>,
        /// A step run before every GET of an `m/` (a head that moves under each re-read).
        each_get: Mutex<Option<Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>>>,
    }

    impl std::fmt::Display for Spy {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Spy")
        }
    }
    impl std::fmt::Debug for Spy {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Spy")
        }
    }

    #[async_trait]
    impl object_store::ObjectStore for Spy {
        async fn put_opts(&self, l: &object_store::path::Path, p: PutPayload, o: PutOptions) -> object_store::Result<PutResult> {
            if *self.fail_put.lock().unwrap() {
                return Err(object_store::Error::Generic { store: "Spy", source: "put refused".into() });
            }
            self.puts.lock().unwrap().push(l.to_string());
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(&self, l: &object_store::path::Path, o: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(&self, l: &object_store::path::Path, o: GetOptions) -> object_store::Result<GetResult> {
            self.gets.lock().unwrap().push(l.to_string());
            if let Some(step) = self.before_get.lock().await.take() {
                step.await;
            }
            let each = self.each_get.lock().unwrap().clone();
            if let Some(each) = each {
                each().await;
            }
            self.inner.get_opts(l, o).await
        }
        async fn delete(&self, l: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.delete(l).await
        }
        fn list(&self, p: Option<&object_store::path::Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(p)
        }
        async fn list_with_delimiter(&self, p: Option<&object_store::path::Path>) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.copy(a, b).await
        }
        async fn copy_if_not_exists(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(a, b).await
        }
    }

    fn ddb() -> (HeadRegister, Arc<Spy>) {
        let spy = Arc::new(Spy::default());
        (HeadRegister::new(Arc::new(MemMetaStore::default())).with_objects(spy.clone(), POOL), spy)
    }

    /// A manifest of `n` bytes: `n` is the only thing the register looks at.
    fn manifest(n: usize, fill: u8) -> Bytes {
        Bytes::from(vec![fill; n])
    }

    async fn make(r: &HeadRegister, name: &str, tok: u128, m: Bytes) -> HeadHandle {
        match r.create_unheld(name, tok, Life::Live, b("def0"), m).await.unwrap() {
            Created::Created(h, _) => h,
            _ => panic!("create"),
        }
    }

    fn m_keys(spy: &Spy) -> Vec<String> {
        spy.puts.lock().unwrap().iter().filter(|k| k.contains("/m/")).cloned().collect()
    }

    /// A DynamoDB head holds a manifest up to 8 KB inline and spills a larger one to `m/{h}/{vol}/{inc}/{tok}/{seq}.{cid}`, PUT before the head that names it
    /// (the head object holds the key, not the manifest). A read returns the manifest either way; a raw read leaves the spill unread. Red under
    /// `mut_ddb_inline_unbounded` (a 20 KB manifest stays inline: no `m/` PUT).
    #[tokio::test]
    async fn a_large_manifest_on_ddb_spills_before_the_head_names_it() {
        let (r, spy) = ddb();
        let small = manifest(8192, 1);
        let h = make(&r, "vol", 10, small.clone()).await;
        assert!(m_keys(&spy).is_empty(), "8 KB is inline: no m/");
        let big = manifest(20_000, 2);
        let c = h.commit(Commit { manifest: big.clone(), held: 10, cut: false, keys: vec![], ahead_of_disk: false }).await.unwrap();
        let ms = m_keys(&spy);
        assert_eq!(ms.len(), 1, "one m/ PUT for the commit over 8 KB");
        let (head, body) = h.current().await;
        let inc = head.inc;
        assert_eq!(ms[0], format!("{POOL}/m/{:04x}/vol/{inc:032x}/{:032x}/{:020}.{:016x}", crate::block::pack_ref::vol_h("vol"), 10u128, c.published, (content_id(&big) >> 64) as u64), "the m/ key is the grammar's");
        assert_eq!(body.manifest, big);
        assert!(matches!(head.manifest, Manifest::Spill(id) if id == content_id(&big)));
        // The head object holds the key, no manifest bytes: it is far below 400 KB however large the volume.
        let raw = r.read_raw("vol").await.unwrap().unwrap();
        assert!(raw.body.manifest.is_empty() && raw.body.spill.as_ref() == ms[0].as_bytes());
        assert_eq!(HeadRegister::spill_key(&raw).as_deref(), Some(ms[0].as_str()));
        let full = r.read("vol").await.unwrap().unwrap();
        assert_eq!(full.body.manifest, big, "a read returns the manifest");
        // A wake on another node: attach reads the `m/` and holds the bytes; a seize keeps naming the same `m/` though the token moves.
        let w = r.attach("vol", 11).await.unwrap();
        assert_eq!(w.current().await.1.manifest, big);
        assert_eq!(r.read("vol").await.unwrap().unwrap().body.manifest, big, "a seize does not move the m/ the head names");
        // And back under 8 KB: inline again.
        w.commit(Commit { manifest: small.clone(), held: 11, cut: false, keys: vec![], ahead_of_disk: false }).await.unwrap();
        assert_eq!(m_keys(&spy).len(), 1, "no m/ for the small commit");
        assert!(matches!(r.read_raw("vol").await.unwrap().unwrap().head().manifest, Manifest::Inline(_)));
        assert_eq!(r.read("vol").await.unwrap().unwrap().body.manifest, small);
    }

    /// A create over 8 KB PUTs its `m/` before the head (a head never names a missing `m/`), and a create whose `m/` PUT fails leaves no head.
    #[tokio::test]
    async fn a_create_puts_its_m_before_the_head_and_a_failed_put_leaves_no_head() {
        let (r, spy) = ddb();
        *spy.fail_put.lock().unwrap() = true;
        let e = r.create_unheld("vol", 10, Life::Live, b("def0"), manifest(9000, 3)).await.err().expect("the PUT failed");
        assert!(matches!(e, Error::Store(Failure::Ambiguous(_))), "{e:?}");
        assert!(r.read_raw("vol").await.unwrap().is_none(), "no head names the missing m/");
        *spy.fail_put.lock().unwrap() = false;
        let h = make(&r, "vol", 10, manifest(9000, 3)).await;
        assert_eq!(m_keys(&spy).len(), 1);
        assert_eq!(h.current().await.1.manifest, manifest(9000, 3));
        assert_eq!(r.read("vol").await.unwrap().unwrap().body.manifest, manifest(9000, 3));
    }

    /// A commit whose `m/` PUT fails writes no head: the head stays at its version, naming the `m/` it named.
    #[tokio::test]
    async fn a_commit_whose_m_put_fails_leaves_the_head_where_it_was() {
        let (r, spy) = ddb();
        let h = make(&r, "vol", 10, manifest(10, 1)).await;
        let before = r.read_raw("vol").await.unwrap().unwrap();
        *spy.fail_put.lock().unwrap() = true;
        assert!(h.commit(Commit { manifest: manifest(9000, 2), held: 10, cut: false, keys: vec![], ahead_of_disk: false }).await.is_err());
        let after = r.read_raw("vol").await.unwrap().unwrap();
        assert_eq!((after.head().ver, after.etag), (before.head().ver, before.etag), "the head did not move");
    }

    /// A commit that loses its CAS leaves an orphan `m/`: nothing names it (the collector deletes it like a pack), and the retried commit PUTs the
    /// same key again without error.
    #[tokio::test]
    async fn a_lost_cas_leaves_an_orphan_m_and_a_redo_is_the_same_key() {
        let (r, spy) = ddb();
        let a = make(&r, "vol", 10, manifest(10, 1)).await;
        let b2 = r.attach("vol", 10).await.unwrap();
        b2.commit(Commit { manifest: manifest(9000, 5), held: 10, cut: false, keys: vec![], ahead_of_disk: false }).await.unwrap();
        let e = a.commit(Commit { manifest: manifest(9000, 6), held: 10, cut: false, keys: vec![], ahead_of_disk: false }).await.err().expect("the first foreign commit on a's version is a lost slot");
        assert!(matches!(e, Error::SlotLost(_)), "{e:?}");
        let orphan = m_keys(&spy);
        assert_eq!(orphan.len(), 2, "both PUT their m/");
        let named = HeadRegister::spill_key(&r.read_raw("vol").await.unwrap().unwrap()).unwrap();
        assert_eq!(orphan.iter().filter(|k| **k != named).count(), 1, "one m/ is named by no head");
        // The slot-lost commit handed back the stored head WITH its manifest (read from its m/), to re-stage on.
        if let Error::SlotLost(read) = e {
            assert_eq!(read.body.manifest, manifest(9000, 5));
        }
    }

    /// An `m/` the head names that answers 404 and that the CURRENT head still names is lost: `Error::LineageLost`, never a blank volume
    /// (`ddb_meta::after_404`). Red under `mut_m404_is_lineage_lost` in the kernel (the verdict is the kernel's).
    #[tokio::test]
    async fn an_m_that_is_gone_under_the_current_head_is_lineage_lost() {
        let (r, spy) = ddb();
        make(&r, "vol", 10, manifest(9000, 1)).await;
        let m = HeadRegister::spill_key(&r.read_raw("vol").await.unwrap().unwrap()).unwrap();
        spy.inner.delete(&object_store::path::Path::from(m)).await.unwrap();
        assert!(matches!(r.read("vol").await, Err(Error::LineageLost)));
        assert!(matches!(r.attach("vol", 11).await.err(), Some(Error::LineageLost)));
        assert!(r.read_raw("vol").await.unwrap().is_some(), "the head itself is readable: the collector reads the m/ as its own step");
    }

    /// An `m/` that answers 404 because the head moved on (a commit and the collection of the old `m/` landed between the reader's head read and its
    /// GET) is not lost: the head is read again and the new `m/` is followed (`after_404`: `NamesOther`, `Reread`).
    #[tokio::test]
    async fn a_head_that_moved_to_another_m_is_followed_not_lost() {
        let (r, spy) = ddb();
        let h = Arc::new(make(&r, "vol", 10, manifest(9000, 1)).await);
        let old = HeadRegister::spill_key(&r.read_raw("vol").await.unwrap().unwrap()).unwrap();
        let step = {
            let (h, spy) = (h.clone(), spy.clone());
            async move {
                h.commit(Commit { manifest: manifest(9000, 2), held: 10, cut: false, keys: vec![], ahead_of_disk: false }).await.unwrap();
                spy.inner.delete(&object_store::path::Path::from(old)).await.unwrap();
            }
        };
        *spy.before_get.lock().await = Some(Box::pin(step));
        let read = r.read("vol").await.unwrap().unwrap();
        assert_eq!(read.body.manifest, manifest(9000, 2), "the reader followed the head to the m/ it names now");
    }

    /// A head that moves to another `m/` under every re-read is waited out to the bound and then unavailable (`after_404`: `Retry`): never a loss.
    #[tokio::test]
    async fn a_head_that_moves_under_every_reread_is_unavailable_not_lost() {
        let (r, spy) = ddb();
        let h = Arc::new(make(&r, "vol", 10, manifest(9000, 1)).await);
        let n = Arc::new(std::sync::atomic::AtomicU8::new(2));
        let each: Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync> = {
            let (h, r, spy, n) = (h.clone(), r.clone(), spy.clone(), n.clone());
            Arc::new(move || {
                let (h, r, spy, n) = (h.clone(), r.clone(), spy.clone(), n.clone());
                Box::pin(async move {
                    let old = HeadRegister::spill_key(&r.read_raw("vol").await.unwrap().unwrap()).unwrap();
                    let k = n.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    h.commit(Commit { manifest: manifest(9000, k), held: 10, cut: false, keys: vec![], ahead_of_disk: false }).await.unwrap();
                    spy.inner.delete(&object_store::path::Path::from(old)).await.unwrap();
                })
            })
        };
        let first = HeadRegister::spill_key(&r.read_raw("vol").await.unwrap().unwrap()).unwrap();
        spy.inner.delete(&object_store::path::Path::from(first)).await.unwrap();
        *spy.each_get.lock().unwrap() = Some(each);
        let e = r.read("vol").await.unwrap_err();
        assert!(matches!(e, Error::Store(_)), "a moving head is unavailable, not lost: {e:?}");
    }

    /// A head that is purged between the read and the GET is no head (`after_404`: `Purged`), not an error and not a loss.
    #[tokio::test]
    async fn a_head_purged_under_a_spill_read_is_absent() {
        let (r, spy) = ddb();
        let h = make(&r, "vol", 10, manifest(9000, 1)).await;
        let inc = h.current().await.0.inc;
        let m = HeadRegister::spill_key(&r.read_raw("vol").await.unwrap().unwrap()).unwrap();
        let step = {
            let (r, spy) = (r.clone(), spy.clone());
            async move {
                spy.inner.delete(&object_store::path::Path::from(m)).await.unwrap();
                let c = r.claim("vol", inc).await.unwrap();
                assert!(r.delete_claimed(&c, inc, 0).await.unwrap());
            }
        };
        *spy.before_get.lock().await = Some(Box::pin(step));
        assert!(r.read("vol").await.unwrap().is_none());
    }

    /// An `m/` that is not the manifest the head names (a corrupt or foreign object at the key) is `Corrupt`, never served.
    #[tokio::test]
    async fn an_m_that_is_not_the_named_manifest_is_corrupt() {
        let (r, spy) = ddb();
        make(&r, "vol", 10, manifest(9000, 1)).await;
        let m = HeadRegister::spill_key(&r.read_raw("vol").await.unwrap().unwrap()).unwrap();
        spy.inner.put(&object_store::path::Path::from(m), manifest(9000, 9).into()).await.unwrap();
        assert!(matches!(r.read("vol").await, Err(Error::Corrupt { .. })));
    }

    /// S3 never spills: a manifest of any size is inline, and a register with no data store refuses a spill rather than naming one.
    #[tokio::test]
    async fn s3_never_spills_and_a_register_without_a_data_store_refuses_a_spill() {
        let (s3, _) = reg();
        let h = created(&s3, "big", 10).await;
        h.commit(Commit { manifest: manifest(100_000, 1), held: 10, cut: false, keys: vec![], ahead_of_disk: false }).await.unwrap();
        assert!(matches!(s3.read_raw("big").await.unwrap().unwrap().head().manifest, Manifest::Inline(_)));
        let bare = HeadRegister::new(Arc::new(MemMetaStore::default()));
        let e = bare.create_unheld("v", 10, Life::Live, b("d"), manifest(9000, 1)).await.err().expect("refused");
        assert!(matches!(e, Error::Store(Failure::Refused(_))), "{e:?}");
        assert!(bare.read_raw("v").await.unwrap().is_none(), "nothing was written");
    }
}

