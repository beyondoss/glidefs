//! A `DELETE` delivered late ends only the attach it names (`fence_kernel::detach_admit`).

#![cfg(feature = "test-utils")]

use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use object_store::memory::InMemory;
use tempfile::TempDir;

use glidefs::block::api::handle_request_for_test;
use glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES;
use glidefs::block::cache::SimpleBlockCache;
use glidefs::block::router::{ExportRouter, RouterConfig, RouterError};

async fn router(dir: &TempDir) -> Arc<ExportRouter> {
    Arc::new(
        ExportRouter::new(RouterConfig {
            object_store: Arc::new(InMemory::new()),
            db_path: "test".to_string(),
            cache_dir: dir.path().to_path_buf(),
            block_size: 128 * 1024,
            clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
            pack_index_cache: None,
            max_s3_uploads: 0,
            max_s3_downloads: 0,
            default_flush_threshold: 500,
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: 0,
            max_exports: 100,
            base_cache_bytes: DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        })
        .await
        .unwrap(),
    )
}

async fn request(router: &Arc<ExportRouter>, method: Method, uri: String, body: String) -> (StatusCode, serde_json::Value) {
    let req = Request::builder().method(method).uri(uri).body(Full::new(Bytes::from(body))).unwrap();
    let resp = handle_request_for_test(Arc::clone(router), req).await.unwrap();
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null))
}

/// `PUT` `vol` at `generation`; returns its record as a query.
async fn put(router: &Arc<ExportRouter>, intent: &str, record: &str, generation: u64) -> String {
    let uri = format!("/api/exports/vol?intent={intent}&holder=1:1&class=instance{record}");
    let body = format!(r#"{{"size_gb": 0.01, "generation": {generation}, "lease_revision": 1, "flush_mode": "manual"}}"#);
    let (status, body) = request(router, Method::PUT, uri, body).await;
    assert!(status.is_success(), "{intent}: {status} {body}");
    format!("&pool={}&inc={}", body["pool"].as_str().unwrap(), body["inc"].as_str().unwrap())
}

async fn delete(router: &Arc<ExportRouter>, record: &str, token: &str) -> (StatusCode, serde_json::Value) {
    request(router, Method::DELETE, format!("/api/exports/vol?x=1{record}{token}"), String::new()).await
}

/// The volume was detached and attached again; the earlier attach's `DELETE` arrives now.
#[tokio::test]
async fn a_late_detach_of_an_older_attach_is_refused() {
    let dir = TempDir::new().unwrap();
    let router = router(&dir).await;
    let vol = put(&router, "create", "", 1).await;
    assert_eq!(delete(&router, &vol, "&generation=1&lease_revision=1").await.0, StatusCode::OK);
    put(&router, "attach", &vol, 2).await;

    let (status, body) = delete(&router, &vol, "&generation=1&lease_revision=1").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().ends_with("(fenced)"), "{body}");
    assert!(router.get_handler("vol").await.is_some(), "the newer attach still serves");

    assert_eq!(delete(&router, &vol, "&generation=2&lease_revision=1").await.0, StatusCode::OK);
    assert!(router.get_handler("vol").await.is_none());
    // A caller that sends no token is served as before.
    put(&router, "attach", &vol, 3).await;
    assert_eq!(delete(&router, &vol, "").await.0, StatusCode::OK);
    assert!(router.get_handler("vol").await.is_none());
}

/// A fork's child is first attached with no token, cut, detached, and attached again with the caller's. That first detach, delivered late, names the
/// token of its attach, zero: the oldest there is, not a request with none.
#[tokio::test]
async fn a_late_detach_of_a_forks_first_attach_is_refused() {
    let dir = TempDir::new().unwrap();
    let router = router(&dir).await;
    let (first, own) = ("&generation=0&lease_revision=0", "&generation=3&lease_revision=1");
    let (status, body) =
        request(&router, Method::PUT, "/api/exports/vol?intent=create&holder=1:1&class=instance".into(), r#"{"size_gb": 0.01, "flush_mode": "manual"}"#.into()).await;
    assert!(status.is_success(), "{status} {body}");
    let vol = format!("&pool={}&inc={}", body["pool"].as_str().unwrap(), body["inc"].as_str().unwrap());
    assert_eq!(delete(&router, &vol, first).await.0, StatusCode::OK, "its own detach ends it");
    put(&router, "attach", &vol, 3).await;

    let (status, body) = delete(&router, &vol, first).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(router.get_handler("vol").await.is_some(), "the caller's attach still serves");
    assert_eq!(delete(&router, &vol, own).await.0, StatusCode::OK);
}

/// The record gate passed before the volume was purged and created again (its head read was answered late): under the name's hold the detach
/// is judged against the export that is here.
#[tokio::test]
async fn a_late_detach_of_a_purged_volume_is_refused() {
    let dir = TempDir::new().unwrap();
    let router = router(&dir).await;
    put(&router, "create", "", 1).await;
    let inc = router.get_export_info("vol").await.unwrap().inc;

    let late = router.release_export("vol", Some("vol"), Some(inc ^ 1), None).await;
    assert!(matches!(late, Err(RouterError::StaleRecord { .. })), "{late:?}");
    assert!(router.get_handler("vol").await.is_some(), "the export that is here still serves");
}
