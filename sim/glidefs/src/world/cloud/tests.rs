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
    story_on(Heads::Dynamo, test, seeds, f)
}

fn story_on<F: Future<Output = String>>(heads: Heads, test: &str, seeds: Range<u64>, f: impl FnOnce(Arc<Cloud>) -> F) -> Vec<String> {
    if let Ok(seed) = std::env::var("SIM_STORY_SEED") {
        let seed = seed.parse().expect("a seed");
        let (out, _) = simos::run(simos::Config { seed, schedule: simos::Schedule::Random { one_in: 2 }, trace: None, limit: Duration::from_secs(24 * 3600) }, || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().expect("a runtime");
            rt.block_on(f(Cloud::new(seed, heads)))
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
        link.set(Store::Both, Some(LinkFault::Slow { ms: 1_000 }));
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
        link.set(Store::Both, Some(LinkFault::Down));
        let sent = simos::now();
        assert!(matches!(heads.create("h/k", "v".into()).await, Err(Failure::Ambiguous(_))));
        assert!(simos::now() - sent >= HEAD_WRITE_TIMEOUT, "only the timeout ends the wait");
        assert_eq!(cloud.truth().1.get("h/k").await.unwrap(), None);
        cloud.heal();
        assert!(matches!(heads.create("h/k", "v".into()).await, Ok(Created::Created(_))));
        "ok".into()
    });
}

/// A failed request applies nothing, and reads two ways: one GlideFS may retry, and a refusal it may not (credentials that stop being good).
#[test]
fn errors_apply_nothing() {
    let got = story("errors_apply_nothing", SEEDS, async |cloud| {
        let link = cloud.link(0);
        let (heads, objects) = (link.metastore().await, link.objects());
        link.set(Store::Both, Some(LinkFault::Errors { one_in: 1 }));
        let head = match heads.create("h/k", "v".into()).await {
            Err(Failure::Ambiguous(_)) => "head ambiguous",
            Err(Failure::Refused(_)) => "head refused",
            other => panic!("{other:?}"),
        };
        let object = match create(&objects, "k", "v").await {
            Err(Error::Generic { .. }) => "object gave up",
            Err(Error::PermissionDenied { .. }) => "object refused",
            other => panic!("{other:?}"),
        };
        let (truth, table) = cloud.truth();
        assert_eq!((read(&truth, "k").await, table.get("h/k").await.unwrap()), (None, None));
        format!("{head},{object}")
    });
    let words: BTreeSet<String> = got.iter().flat_map(|o| o.split(',')).map(ToString::to_string).collect();
    assert_eq!(words, set(&["head ambiguous", "head refused", "object gave up", "object refused"]));
}

/// A fault on one side leaves the other working: with DynamoDB two services, with S3 heads two sets of keys.
fn one_side_at_a_time(cloud: Arc<Cloud>) -> impl Future<Output = String> {
    async move {
        let link = cloud.link(0);
        let (heads, objects) = (link.metastore().await, link.objects());
        link.set(Store::Heads, Some(LinkFault::Errors { one_in: 1 }));
        assert!(heads.create("h/a", "v".into()).await.is_err(), "the heads fail");
        create(&objects, "a", "v").await.expect("the objects work");
        link.set(Store::Heads, None);
        link.set(Store::Objects, Some(LinkFault::Errors { one_in: 1 }));
        assert!(create(&objects, "b", "v").await.is_err(), "the objects fail");
        assert!(matches!(heads.create("h/b", "v".into()).await, Ok(Created::Created(_))), "the heads work");
        "ok".into()
    }
}

#[test]
fn dynamo_heads_fail_apart_from_objects() {
    story_on(Heads::Dynamo, "dynamo_heads_fail_apart_from_objects", 0..4, one_side_at_a_time);
}

#[test]
fn s3_heads_fail_apart_from_objects() {
    story_on(Heads::S3, "s3_heads_fail_apart_from_objects", 0..4, one_side_at_a_time);
}

/// S3 heads are objects under the storage URL's `metastore/`.
#[test]
fn s3_heads_are_keys_of_the_bucket() {
    story_on(Heads::S3, "s3_heads_are_keys_of_the_bucket", 0..1, async |cloud| {
        let heads = cloud.link(0).metastore().await;
        heads.create("h/k", "v".into()).await.unwrap();
        assert_eq!(read(&cloud.truth().0, "sim/metastore/h/k").await.as_deref(), Some(b"v".as_slice()));
        "ok".into()
    });
}

/// A body cut short is asked for again from where it ended; a reader gets the bytes or an error, never fewer bytes.
#[test]
fn a_cut_body_is_asked_for_again_or_is_an_error() {
    let got = story("a_cut_body_is_asked_for_again_or_is_an_error", SEEDS, async |cloud| {
        let link = cloud.link(0);
        let (heads, objects) = (link.metastore().await, link.objects());
        create(&objects, "k", "0123456789").await.unwrap();
        heads.create("h/k", "v".into()).await.unwrap();
        link.set(Store::Both, Some(LinkFault::Damaged { one_in: 2 }));
        let head = match heads.get("h/k").await {
            Ok(Some(v)) if v.value == "v" => "head whole",
            Err(Failure::Ambiguous(_)) => "head error",
            other => panic!("a damaged DynamoDB reply was believed: {other:?}"),
        };
        let listed = match objects.list(Some(&path("sim"))).try_collect::<Vec<_>>().await {
            Ok(_) => "list whole",
            Err(_) => "list error",
        };
        format!("{head},{listed}")
    });
    let words: BTreeSet<String> = got.iter().flat_map(|o| o.split(',')).map(ToString::to_string).collect();
    assert_eq!(words, set(&["head whole", "head error", "list whole", "list error"]));
}

/// What the real client does with a damaged object: it asks again for what a short body lacks, and hands a flipped bit to its caller.
#[test]
fn a_damaged_object_is_whole_an_error_or_one_bit_off() {
    let got = story("a_damaged_object_is_whole_an_error_or_one_bit_off", SEEDS, async |cloud| {
        let link = cloud.link(0);
        let objects = link.objects();
        create(&objects, "k", "0123456789").await.unwrap();
        link.set(Store::Objects, Some(LinkFault::Damaged { one_in: 2 }));
        let first = objects.get(&path("k")).await.expect("headers arrive whole");
        match first.bytes().await {
            Ok(b) if b == "0123456789" => "whole",
            Ok(b) => {
                let bits: u32 = b.iter().zip(b"0123456789").map(|(a, b)| (a ^ b).count_ones()).sum();
                assert_eq!((b.len(), bits), (10, 1), "{b:?}");
                "flipped"
            }
            Err(_) => "error",
        }
        .into()
    });
    let got = distinct(got);
    assert!(got.contains("flipped") && got.contains("whole"), "{got:?}");
}

/// The write lands. `object_store` resends after a 500 and is refused by its own object; after silence it does not resend a conditional write.
#[test]
fn a_lost_reply_leaves_the_write_applied() {
    let got = story("a_lost_reply_leaves_the_write_applied", SEEDS, async |cloud| {
        let link = cloud.link(0);
        let (heads, objects) = (link.metastore().await, link.objects());
        link.set(Store::Both, Some(LinkFault::LostReplies { one_in: 1 }));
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

/// Two bodies of 4 MiB on a link of 2 MiB/s take the 4 s of both, a head read between them does not wait for either, and what its sender gave up on
/// leaves the link to the rest and never lands.
#[test]
fn a_narrow_link_is_shared() {
    story("a_narrow_link_is_shared", 0..1, async |cloud| {
        let link = cloud.link(0);
        let (s3, heads) = (link.objects(), link.metastore().await);
        link.set(Store::Both, Some(LinkFault::Narrow { kib_s: 2048 }));
        let put = |key: &'static str, mib: usize| {
            let s3 = Arc::clone(&s3);
            async move { s3.put(&path(key), PutPayload::from(vec![7u8; mib << 20])).await.map(|_| simos::now()) }
        };
        let sent = simos::now();
        let head = async {
            heads.get("h/k").await.unwrap();
            simos::now()
        };
        let (a, b, h) = tokio::join!(put("a", 4), put("b", 4), head);
        for at in [a.unwrap(), b.unwrap()] {
            assert!((Duration::from_millis(3_900)..Duration::from_secs(10)).contains(&(at - sent)), "{:?}", at - sent);
        }
        assert!(h - sent < Duration::from_millis(3_800), "{:?}", h - sent);
        // 40 MiB would hold the link for 20 s.
        assert!(tokio::time::timeout(Duration::from_secs(1), put("big", 40)).await.is_err());
        let sent = simos::now();
        put("c", 2).await.unwrap();
        assert!(simos::now() - sent < Duration::from_secs(8), "{:?}", simos::now() - sent);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(read(&s3, "big").await.is_none());
        "ok".into()
    });
}

#[test]
fn a_slow_link_delays_and_answers() {
    story("a_slow_link_delays_and_answers", 0..1, async |cloud| {
        let link = cloud.link(0);
        let heads = link.metastore().await;
        link.set(Store::Both, Some(LinkFault::Slow { ms: 8_000 }));
        let sent = simos::now();
        assert_eq!(heads.get("h/k").await.unwrap(), None);
        assert!(simos::now() - sent >= Duration::from_secs(8));
        "ok".into()
    });
}

/// The clauses of the store contract (`glidefs/tests/store_contract/spec.rs`), one call after another, through the production DynamoDB store.
fn keeps_the_contract(cloud: Arc<Cloud>) -> impl Future<Output = String> {
    async move {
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
        // S3's ETag names content, so there the stale version lands (ABA): GlideFS's heads never write the same bytes twice.
        match cloud.heads() {
            Heads::Dynamo => {
                assert_eq!(heads.put_if("h/k", &e2, "x".into()).await, Ok(Cas::Precondition));
                assert_ne!(e3, e2);
            }
            Heads::S3 => assert_eq!(e3, e2),
        }
        // C13 (a DynamoDB item is at most 400 KB, key and attributes included)
        let big = bytes::Bytes::from(vec![0; heads.max_value_bytes() + 4096]);
        assert!(matches!(heads.create("h/big", big).await, Err(Failure::Refused(_))));
        "ok".into()
    }
}

#[test]
fn the_dynamo_store_keeps_its_contract() {
    story_on(Heads::Dynamo, "the_dynamo_store_keeps_its_contract", 0..2, keeps_the_contract);
}

#[test]
fn the_s3_store_keeps_its_contract() {
    story_on(Heads::S3, "the_s3_store_keeps_its_contract", 0..2, keeps_the_contract);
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
