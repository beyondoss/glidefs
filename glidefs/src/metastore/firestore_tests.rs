//! The Firestore backend over `MemFs` (the service's answers in memory, shared with `tests/store_contract`): what a registered mutant must turn red.
//! The conformance suite is in `tests/store_contract/fs_tests.rs`.
#[path = "../../tests/store_contract/mem_fs.rs"]
mod mem_fs;

use super::firestore::{FsApi, FsMetaStore, HttpApi};
use super::{Cas, Created, Failure, MemMetaStore, MetaStore};
use bytes::Bytes;
use mem_fs::MemFs;
use std::sync::Arc;
use std::time::Duration;

fn store(api: Arc<dyn FsApi>) -> FsMetaStore {
    FsMetaStore::with_api(api, "p", "d", "pool", Arc::new(MemMetaStore::default())).unwrap()
}

/// Two writes of the same bytes are two versions, though Firestore gives a write that changes nothing the version before it: the holder of the first
/// is refused after the second. Red under `mut_firestore_same_bytes_same_version`.
#[tokio::test]
async fn a_firestore_write_of_the_same_bytes_is_a_new_version() {
    let st = store(Arc::new(MemFs::clean(1)));
    let same = Bytes::from_static(b"same");
    let Created::Created(first) = st.create("h/a", same.clone()).await.unwrap() else { panic!("not created") };
    let Cas::Put(second) = st.put_if("h/a", &first, same.clone()).await.unwrap() else { panic!("not put") };
    assert_ne!(first, second);
    assert_eq!(st.put_if("h/a", &first, same).await.unwrap(), Cas::Precondition);
    assert!(!st.delete_if("h/a", &first).await.unwrap());
    assert!(st.delete_if("h/a", &second).await.unwrap());
    assert!(st.delete_if("h/a", &second).await.unwrap(), "already absent");
}

/// LIST is every page, by whole segments, and gives back the keys that were written. Red under `mut_firestore_list_stops_at_first_page`.
#[tokio::test]
async fn a_firestore_list_follows_every_page() {
    let st = store(Arc::new(MemFs::clean(2)));
    let mut keys: Vec<String> = (0..10).map(|i| format!("h/v{i}")).collect();
    keys.extend(["h/a%2Fb%25", "h/a%5Fb", "h/__x__"].map(String::from));
    for k in &keys {
        st.create(k, Bytes::from_static(b"x")).await.unwrap();
    }
    for k in ["__other__", "p/other"] {
        st.create(k, Bytes::from_static(b"x")).await.unwrap();
    }
    let mut got = st.list("h").await.unwrap();
    got.sort();
    keys.sort();
    assert_eq!(got, keys);
    assert_eq!(st.list("").await.unwrap().len(), keys.len() + 2);
    assert!(st.list("h/v1").await.unwrap().is_empty());
}

/// Five hundred grants describe the database a handful of times, far inside the 60 a minute Google allows a project.
#[tokio::test]
async fn firestore_grants_do_not_spend_the_describe_quota() {
    let api = Arc::new(MemFs::clean(3));
    let st = store(api.clone());
    st.pair().await.unwrap();
    let before = api.st.lock().unwrap().describes;
    for _ in 0..500 {
        st.before_grant().await.unwrap();
    }
    assert_eq!(api.st.lock().unwrap().describes - before, 1);
}

/// CE-D1: a database replaced under the same name while the process runs is refused at the next grant, and for ever. Red under
/// `mut_firestore_grant_unproven`.
#[tokio::test]
async fn a_firestore_database_replaced_under_its_name_grants_nothing() {
    let api = Arc::new(MemFs::clean(4));
    let st = store(api.clone());
    st.pair().await.unwrap();
    st.before_grant().await.unwrap();
    st.before_grant().await.unwrap();
    api.replace_same_name("22222222-2222-4222-8222-222222222222");
    for _ in 0..2 {
        assert!(matches!(st.before_grant().await, Err(Failure::Refused(_))));
    }
}

/// The time a grant is checked at runs out after an idle hour: the next grant describes the database and is given. While the database cannot be
/// read or described the grant waits, and nothing is latched.
#[tokio::test]
async fn a_firestore_grant_after_an_idle_hour_or_an_outage_is_given() {
    let api = Arc::new(MemFs::clean(5));
    let st = store(api.clone());
    st.pair().await.unwrap();
    st.before_grant().await.unwrap();
    api.st.lock().unwrap().now += 2 * 3_600_000_000;
    st.before_grant().await.unwrap();
    api.st.lock().unwrap().down = true;
    assert!(matches!(st.before_grant().await, Err(Failure::Ambiguous(_))));
    {
        let mut s = api.st.lock().unwrap();
        (s.down, s.describes_left) = (false, 0);
        s.now += 2 * 3_600_000_000;
    }
    assert!(matches!(st.before_grant().await, Err(Failure::Ambiguous(_))), "the quota refused the describe");
    api.st.lock().unwrap().describes_left = 60;
    st.before_grant().await.unwrap();
    st.before_grant().await.unwrap();
}

/// A missing database is never a missing document.
#[tokio::test]
async fn a_missing_firestore_database_says_nothing_of_a_key() {
    let api = Arc::new(MemFs::clean(6));
    let st = store(api.clone());
    let Created::Created(e) = st.create("h/a", Bytes::from_static(b"1")).await.unwrap() else { panic!("not created") };
    api.st.lock().unwrap().exists = false;
    assert!(matches!(st.get("h/a").await, Err(Failure::Ambiguous(_))));
    assert!(matches!(st.list("").await, Err(Failure::Ambiguous(_))));
    assert!(matches!(st.delete_if("h/a", &e).await, Err(Failure::Ambiguous(_))));
    assert!(matches!(st.put_if("h/a", &e, Bytes::from_static(b"2")).await, Err(Failure::Ambiguous(_))));
}

/// Every request to an endpoint that takes it and never answers is `Ambiguous` at 10 s. Red under `mut_head_write_unbounded`.
#[tokio::test]
async fn an_unanswered_firestore_head_request_is_ambiguous_at_ten_seconds() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let taken = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = taken.clone();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((c, _)) = listener.accept().await {
            held.push(c);
            count.store(held.len(), std::sync::atomic::Ordering::Relaxed);
        }
    });
    // A key that asks for no token: the requests go out unsigned, with no metadata server to wait for.
    let key = r#"{"gcs_base_url":"http://localhost","disable_oauth":true,"client_email":"","private_key":"","private_key_id":""}"#;
    let unsigned = vec![("google_service_account_key".to_string(), key.to_string())];
    let st = store(Arc::new(HttpApi::new(unsigned, None, Some(Duration::from_secs(300))).unwrap().at(url)));
    let start = std::time::Instant::now();
    let v = || Bytes::from_static(b"1");
    let calls = async { tokio::join!(st.create("h/a", v()), st.put_if("h/a", "2026-01-01T00:00:00Z", v()), st.delete_if("h/a", "x"), st.get("h/a"), st.list("h")) };
    let (create, put_if, delete_if, get, list) = tokio::time::timeout(Duration::from_secs(20), calls).await.expect("a head request outlived its bound by 10 s");
    assert!(start.elapsed() >= Duration::from_secs(9), "the calls ended before the bound: {:?}", start.elapsed());
    assert!(matches!((create, put_if, delete_if, get, list), (Err(Failure::Ambiguous(_)), Err(Failure::Ambiguous(_)), Err(Failure::Ambiguous(_)), Err(Failure::Ambiguous(_)), Err(Failure::Ambiguous(_)))));
    assert_eq!(taken.load(std::sync::atomic::Ordering::Relaxed), 5, "every call reached the endpoint");
}
