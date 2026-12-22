use super::*;
use futures::{StreamExt, TryStreamExt};
use glidefs::metastore::{Cas, Created, Failure};
use object_store::{Error, GetOptions, GetRange, PutMode, PutOptions, PutPayload, UpdateVersion};
use std::collections::BTreeSet;
use std::ops::Range;
use std::process::Command;

const SEEDS: Range<u64> = 0..24;

/// A process holds one simulation, so each story gets one of its own: this test binary again, told which seed to run. What each seed answered.
fn story<F: Future<Output = String>>(test: &str, seeds: Range<u64>, f: impl FnOnce(Arc<Cloud>) -> F) -> Vec<String> {
    if let Ok(seed) = std::env::var("SIM_STORY_SEED") {
        let seed = seed.parse().expect("a seed");
        let (out, _) = simos::run(simos::Config { seed, schedule: simos::Schedule::Random { one_in: 2 }, trace: None, limit: Duration::from_secs(24 * 3600) }, || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().expect("a runtime");
            rt.block_on(f(Cloud::new(seed)))
        });
        println!("\nOUT {out}");
        std::process::exit(0);
    }
    let me = std::env::current_exe().expect("this program");
    let name = format!("world::cloud::tests::{test}");
    seeds
        .map(|seed| {
            let o = Command::new(&me).args([&name, "--exact", "--nocapture"]).env("SIM_STORY_SEED", seed.to_string()).output().expect("spawn");
            let out = String::from_utf8_lossy(&o.stdout);
            let line = out.lines().find_map(|l| l.strip_prefix("OUT "));
            assert!(o.status.success() && line.is_some(), "seed {seed}: {out}{}", String::from_utf8_lossy(&o.stderr));
            line.expect("checked").to_string()
        })
        .collect()
}

fn distinct(outcomes: Vec<String>) -> BTreeSet<String> {
    outcomes.into_iter().collect()
}

fn set(words: &[&str]) -> BTreeSet<String> {
    words.iter().map(ToString::to_string).collect()
}

fn path(p: &str) -> Path {
    Path::from(p)
}

async fn create(store: &Arc<dyn ObjectStore>, key: &str, body: &'static str) -> object_store::Result<String> {
    store.put_opts(&path(key), body.into(), PutMode::Create.into()).await.map(|r| r.e_tag.expect("an etag"))
}

async fn update(store: &Arc<dyn ObjectStore>, key: &str, body: &'static str, etag: &str) -> object_store::Result<String> {
    let mode = PutMode::Update(UpdateVersion { e_tag: Some(etag.to_string()), version: None });
    store.put_opts(&path(key), body.into(), PutOptions::from(mode)).await.map(|r| r.e_tag.expect("an etag"))
}

async fn read(store: &Arc<dyn ObjectStore>, key: &str) -> Option<Vec<u8>> {
    match store.get(&path(key)).await {
        Ok(r) => Some(r.bytes().await.expect("a body").to_vec()),
        Err(Error::NotFound { .. }) => None,
        Err(e) => panic!("{e}"),
    }
}

#[test]
fn racing_creates_have_one_winner_and_either_may_be_it() {
    let got = story("racing_creates_have_one_winner_and_either_may_be_it", SEEDS, async |cloud| {
        let (a, b) = (cloud.link(0).objects(), cloud.link(1).objects());
        let (x, y) = tokio::join!(create(&a, "k", "a"), create(&b, "k", "b"));
        assert!(matches!((&x, &y), (Ok(_), Err(Error::AlreadyExists { .. })) | (Err(Error::AlreadyExists { .. }), Ok(_))), "{x:?} {y:?}");
        let winner = if x.is_ok() { "a" } else { "b" };
        assert_eq!(read(&cloud.truth().0, "k").await.as_deref(), Some(winner.as_bytes()));
        winner.into()
    });
    assert_eq!(distinct(got), set(&["a", "b"]));
}

#[test]
fn racing_head_writes_have_one_winner_and_either_may_be_it() {
    let got = story("racing_head_writes_have_one_winner_and_either_may_be_it", SEEDS, async |cloud| {
        let (a, b) = (cloud.link(0).metastore().await, cloud.link(1).metastore().await);
        let Ok(Created::Created(e)) = a.create("h/k", "0".into()).await else { panic!("a create") };
        let (x, y) = tokio::join!(a.put_if("h/k", &e, "a".into()), b.put_if("h/k", &e, "b".into()));
        let winner = match (x, y) {
            (Ok(Cas::Put(_)), Ok(Cas::Precondition)) => "a",
            (Ok(Cas::Precondition), Ok(Cas::Put(_))) => "b",
            both => panic!("{both:?}"),
        };
        assert_eq!(cloud.truth().1.get("h/k").await.unwrap().unwrap().value, winner);
        winner.into()
    });
    assert_eq!(distinct(got), set(&["a", "b"]));
}

#[test]
fn what_a_killed_sender_sent_may_still_land() {
    let got = story("what_a_killed_sender_sent_may_still_land", SEEDS, async |cloud| {
        let link = cloud.link(0);
        link.set(Some(LinkFault::Slow { ms: 1_000 }));
        let sender = link.clone();
        simos::spawn_in(Proc(7), move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().expect("a runtime");
            let answer = rt.block_on(create(&sender.objects(), "k", "late"));
            panic!("a dead process was answered: {answer:?}");
        });
        std::thread::sleep(Duration::from_millis(500));
        simos::kill(Proc(7));
        link.proc_died();
        let truth = cloud.truth().0;
        assert_eq!(read(&truth, "k").await, None, "it was still on its way");
        std::thread::sleep(Duration::from_secs(10));
        read(&truth, "k").await.map_or("never", |_| "landed").into()
    });
    assert_eq!(distinct(got), set(&["landed", "never"]));
}

#[test]
fn down_loses_requests_until_healed() {
    story("down_loses_requests_until_healed", 0..1, async |cloud| {
        let link = cloud.link(0);
        let heads = link.metastore().await;
        link.set(Some(LinkFault::Down));
        let sent = simos::now();
        assert!(matches!(heads.create("h/k", "v".into()).await, Err(Failure::Ambiguous(_))));
        assert!(simos::now() - sent >= request_timeout(), "only the timeout ends the wait");
        assert_eq!(cloud.truth().1.get("h/k").await.unwrap(), None);
        cloud.heal();
        assert!(matches!(heads.create("h/k", "v".into()).await, Ok(Created::Created(_))));
        "ok".into()
    });
}

#[test]
fn errors_apply_nothing() {
    story("errors_apply_nothing", 0..4, async |cloud| {
        let link = cloud.link(0);
        let (heads, objects) = (link.metastore().await, link.objects());
        link.set(Some(LinkFault::Errors { one_in: 1 }));
        assert!(matches!(heads.create("h/k", "v".into()).await, Err(Failure::Ambiguous(_))));
        assert!(matches!(create(&objects, "k", "v").await, Err(Error::Generic { .. })), "object_store gives up after its retries");
        let (truth, table) = cloud.truth();
        assert_eq!((read(&truth, "k").await, table.get("h/k").await.unwrap()), (None, None));
        "ok".into()
    });
}

/// The write lands. `object_store` resends after a 500 and is refused by its own object; after silence it does not resend a conditional write.
#[test]
fn a_lost_reply_leaves_the_write_applied() {
    let got = story("a_lost_reply_leaves_the_write_applied", SEEDS, async |cloud| {
        let link = cloud.link(0);
        let (heads, objects) = (link.metastore().await, link.objects());
        link.set(Some(LinkFault::LostReplies { one_in: 1 }));
        assert!(matches!(heads.create("h/k", "v".into()).await, Err(Failure::Ambiguous(_))));
        // The link heals once the write has landed, so only the reply to that first attempt is lost.
        let healed = async {
            let (truth, by) = (cloud.truth().0, simos::now() + request_timeout());
            while read(&truth, "k").await.is_none() {
                assert!(simos::now() < by, "the write never landed");
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            cloud.heal();
        };
        let answer = match tokio::join!(create(&objects, "k", "v"), healed).0 {
            Err(Error::AlreadyExists { .. }) => "refused by itself",
            Err(Error::Generic { .. }) => "no answer",
            other => panic!("{other:?}"),
        };
        let (truth, table) = cloud.truth();
        assert_eq!(read(&truth, "k").await.as_deref(), Some(b"v".as_slice()));
        assert!(table.get("h/k").await.unwrap().is_some());
        answer.into()
    });
    assert_eq!(distinct(got), set(&["refused by itself", "no answer"]));
}

#[test]
fn a_slow_link_delays_and_answers() {
    story("a_slow_link_delays_and_answers", 0..1, async |cloud| {
        let link = cloud.link(0);
        let heads = link.metastore().await;
        link.set(Some(LinkFault::Slow { ms: 20_000 }));
        let sent = simos::now();
        assert_eq!(heads.get("h/k").await.unwrap(), None);
        assert!(simos::now() - sent >= Duration::from_secs(20));
        "ok".into()
    });
}

/// The clauses of the store contract (`glidefs/tests/store_contract/spec.rs`), one call after another, through the production DynamoDB store.
#[test]
fn the_metadata_store_keeps_its_contract() {
    story("the_metadata_store_keeps_its_contract", 0..2, async |cloud| {
        let heads = cloud.link(0).metastore().await;
        let get = async |k: &str| heads.get(k).await.unwrap().map(|v| (v.value, v.etag));
        // C1
        let Ok(Created::Created(e1)) = heads.create("h/k", "v1".into()).await else { panic!("a create") };
        assert_eq!(heads.create("h/k", "x".into()).await, Ok(Created::AlreadyExists));
        // C4, C5
        assert_eq!(get("h/k").await, Some(("v1".into(), e1.clone())));
        // C2, C3
        let Ok(Cas::Put(e2)) = heads.put_if("h/k", &e1, "v2".into()).await else { panic!("a put") };
        assert_eq!(heads.put_if("h/k", &e1, "x".into()).await, Ok(Cas::Precondition));
        assert_eq!(heads.put_if("h/absent", &e1, "x".into()).await, Ok(Cas::Precondition));
        assert_eq!(get("h/k").await, Some(("v2".into(), e2.clone())));
        // C8: more keys than a Scan page holds, under a whole-segment prefix
        for k in ["h/a", "h/b", "h/c", "h/d", "hh/e"] {
            heads.create(k, "v".into()).await.unwrap();
        }
        let mut listed = heads.list("h").await.unwrap();
        listed.sort();
        assert_eq!(listed, ["h/a", "h/b", "h/c", "h/d", "h/k"]);
        // C6, C7
        assert_eq!(heads.delete_if("h/k", &e1).await, Ok(false));
        assert_eq!(heads.delete_if("h/k", &e2).await, Ok(true));
        assert_eq!(heads.delete_if("h/k", &e2).await, Ok(true));
        assert_eq!(get("h/k").await, None);
        // C15: the same bytes again are another incarnation
        let Ok(Created::Created(e3)) = heads.create("h/k", "v2".into()).await else { panic!("a create") };
        assert_eq!(heads.put_if("h/k", &e2, "x".into()).await, Ok(Cas::Precondition));
        assert_ne!(e3, e2);
        // C13
        // (an item is at most 400 KB, key and attributes included)
        let big = bytes::Bytes::from(vec![0; 400 << 10]);
        assert!(matches!(heads.create("h/big", big).await, Err(Failure::Refused(_))));
        "ok".into()
    });
}

#[test]
fn objects_keep_s3s_conditions() {
    story("objects_keep_s3s_conditions", 0..2, async |cloud| {
        let link = cloud.link(0);
        let (s3, cd) = (link.objects(), link.cond_delete());
        // the ETag names content: the same bytes, the same ETag, so A, B, A is not seen (C5, C15)
        let a = create(&s3, "k", "hello").await.unwrap();
        assert_eq!(a, "\"5d41402abc4b2a76b9719d911017c592\"");
        assert!(matches!(create(&s3, "k", "x").await, Err(Error::AlreadyExists { .. })));
        let b = update(&s3, "k", "other", &a).await.unwrap();
        assert!(matches!(update(&s3, "k", "x", &a).await, Err(Error::Precondition { .. })));
        assert!(matches!(update(&s3, "absent", "x", &a).await, Err(Error::Precondition { .. })));
        assert_eq!(update(&s3, "k", "hello", &b).await.unwrap(), a);
        update(&s3, "k", "again", &a).await.unwrap();
        // conditional DELETE (C7)
        assert_eq!(cd.delete_if_match(&path("k"), &a).await, Ok(false));
        let now = s3.head(&path("k")).await.unwrap().e_tag.unwrap();
        assert_eq!(cd.delete_if_match(&path("k"), &now).await, Ok(true));
        assert_eq!(cd.delete_if_match(&path("k"), &now).await, Ok(true));
        // ranged and conditional GET (C9)
        let tag = create(&s3, "r", "0123456789").await.unwrap();
        assert_eq!(s3.get_range(&path("r"), 2..5).await.unwrap(), "234");
        let suffix = GetOptions { range: Some(GetRange::Suffix(3)), ..Default::default() };
        assert_eq!(s3.get_opts(&path("r"), suffix).await.unwrap().bytes().await.unwrap(), "789");
        assert!(s3.get_range(&path("r"), 20..30).await.is_err());
        let unchanged = GetOptions { if_none_match: Some(tag), ..Default::default() };
        assert!(matches!(s3.get_opts(&path("r"), unchanged).await, Err(Error::NotModified { .. })));
        "ok".into()
    });
}

#[test]
fn a_multipart_upload_is_invisible_until_it_completes_and_creates_only() {
    story("a_multipart_upload_is_invisible_until_it_completes_and_creates_only", 0..2, async |cloud| {
        let s3 = cloud.link(0).objects();
        let part = |byte: u8, len: usize| PutPayload::from(vec![byte; len]);
        let mut first = s3.put_multipart(&path("m")).await.unwrap();
        first.put_part(part(1, 5 << 20)).await.unwrap();
        first.put_part(part(2, 10)).await.unwrap();
        assert_eq!(read(&s3, "m").await, None);
        assert!(s3.list(None).try_all(|o| futures::future::ready(o.location.as_ref().starts_with("sim/metastore"))).await.unwrap(), "parts are not listed");
        let mut second = s3.put_multipart(&path("m")).await.unwrap();
        second.put_part(part(3, 10)).await.unwrap();
        assert!(first.complete().await.unwrap().e_tag.unwrap().ends_with("-2\""));
        assert!(first.complete().await.is_err(), "the upload is gone");
        assert!(matches!(second.complete().await, Err(Error::AlreadyExists { .. })));
        second.abort().await.unwrap();
        assert!(second.complete().await.is_err(), "an aborted upload is gone");
        assert_eq!(read(&s3, "m").await.unwrap().len(), (5 << 20) + 10);
        let mut small = s3.put_multipart(&path("s")).await.unwrap();
        small.put_part(part(1, 10)).await.unwrap();
        small.put_part(part(2, 10)).await.unwrap();
        assert!(small.complete().await.is_err(), "a part before the last is under 5 MiB");
        "ok".into()
    });
}

#[test]
fn list_is_paginated_and_each_page_reads_what_is_there_then() {
    story("list_is_paginated_and_each_page_reads_what_is_there_then", 0..2, async |cloud| {
        let s3 = cloud.link(0).objects();
        let keys = ["d/a", "d/b", "d/c", "d/e", "d/f", "d/sub/x", "d/sub/y", "d/t/q", "d/u", "dd/no"];
        for k in keys {
            create(&s3, k, "v").await.unwrap();
        }
        let names = |m: Vec<object_store::ObjectMeta>| m.into_iter().map(|m| m.location.to_string()).collect::<Vec<_>>();
        assert_eq!(names(s3.list(Some(&path("d"))).try_collect().await.unwrap()), keys[..9]);
        let top = s3.list_with_delimiter(Some(&path("d"))).await.unwrap();
        assert_eq!(names(top.objects), ["d/a", "d/b", "d/c", "d/e", "d/f", "d/u"]);
        assert_eq!(top.common_prefixes, [path("d/sub"), path("d/t")]);
        // after the first page: a key behind it is missed, a key ahead of it is seen
        let mut pages = s3.list(Some(&path("d")));
        pages.next().await.unwrap().unwrap();
        create(&s3, "d/0", "v").await.unwrap();
        create(&s3, "d/z", "v").await.unwrap();
        let rest = names(pages.try_collect().await.unwrap());
        assert!(rest.contains(&"d/z".to_string()) && !rest.contains(&"d/0".to_string()), "{rest:?}");
        // one bulk DELETE
        let gone = futures::stream::iter(["d/a", "d/b", "d/absent"].map(|k| Ok(path(k)))).boxed();
        s3.delete_stream(gone).try_collect::<Vec<_>>().await.unwrap();
        assert_eq!((read(&s3, "d/a").await, read(&s3, "d/b").await, read(&s3, "d/c").await), (None, None, Some(b"v".to_vec())));
        "ok".into()
    });
}

#[test]
fn last_modified_is_the_clouds_clock_not_the_senders() {
    story("last_modified_is_the_clouds_clock_not_the_senders", 0..1, async |cloud| {
        let link = cloud.link(0);
        simos::set_wall_skew(Proc(9), Duration::from_secs(3_600), true);
        let sender = simos::spawn_in(Proc(9), move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().expect("a runtime");
            rt.block_on(create(&link.objects(), "k", "v")).expect("a create");
        });
        sender.join().expect("the sender does not panic");
        let written = cloud.truth().0.head(&path("k")).await.unwrap().last_modified.timestamp();
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_secs() as i64;
        assert!((0..60).contains(&(now - written)), "{written} {now}");
        "ok".into()
    });
}

/// What the client folds into one error: which status two overlapping conditional writes get.
#[test]
fn an_overlapping_conditional_write_may_be_answered_409() {
    let put = |name: hyper::http::header::HeaderName, value: &str| s3::Request {
        method: hyper::http::Method::PUT,
        key: "k".into(),
        query: BTreeMap::new(),
        headers: [(name, value.parse().unwrap())].into_iter().collect(),
        body: b"v".to_vec(),
    };
    let create = || put(hyper::http::header::IF_NONE_MATCH, "*");
    let stale = || put(hyper::http::header::IF_MATCH, "\"old\"");
    let delete = || s3::Request { method: hyper::http::Method::DELETE, headers: Default::default(), ..create() };
    let now = chrono::DateTime::UNIX_EPOCH;
    let mut b = s3::Bucket::default();
    let sent = b.seq();
    assert_eq!(b.apply(&create(), sent, now, true).status, 200);
    // the winner overlapped these two
    assert_eq!(b.apply(&create(), sent, now, true).status, 409);
    assert_eq!(b.apply(&create(), sent, now, false).status, 412);
    assert_eq!(b.apply(&stale(), sent, now, true).status, 409);
    // these were sent after it
    assert_eq!(b.apply(&create(), b.seq(), now, true).status, 412);
    assert_eq!(b.apply(&stale(), b.seq(), now, true).status, 412);
    // a DELETE overtakes a create, and an If-Match
    let sent = b.seq();
    assert_eq!(b.apply(&delete(), sent, now, true).status, 204);
    assert_eq!(b.apply(&stale(), sent, now, true).status, 409);
    assert_eq!(b.apply(&stale(), b.seq(), now, true).status, 404);
    assert_eq!(b.apply(&create(), sent, now, true).status, 409);
}
