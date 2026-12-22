//! The collector's state in the store and the run's coverage, through the production run (`gc_orchestrate`).

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use tokio_util::sync::CancellationToken;

use super::state::{layers_key, load, pool_key, save};
use super::{GcState, GcStats, exit_verdict, gc_orchestrate, mark_value, pack_key, summarise, test_collector};
use crate::block::content_store::{ContentStore, test_cond_delete};
use crate::block::volume_manifest::VolumeManifest;

const HOUR: Duration = Duration::from_secs(3600);

fn empty_manifest() -> Vec<u8> {
    VolumeManifest::new(1024 * 1024 * 1024, 131072).serialize().unwrap()
}

/// A pool with one pack nothing names and a head, so the total-wipe guard passes.
async fn pool(s3: &Arc<dyn ObjectStore>, name: &str, pack: u64) -> ContentStore {
    let cs = ContentStore::new(Arc::clone(s3), &format!("db/exports/{name}"), test_cond_delete(s3));
    cs.put_chunk_pack(0, pack, vec![0u8; 100]).await.unwrap();
    cs.heads()
        .unwrap()
        .create_unheld("vm", crate::block::fence::compose_token(1, 0), crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), empty_manifest().into())
        .await
        .unwrap();
    cs
}

async fn run(s3: &Arc<dyn ObjectStore>, grace: Duration, stop: &CancellationToken) -> GcStats {
    gc_orchestrate(s3, "db", grace, 100, false, None, None, &[], &test_cond_delete(s3), &test_collector(), stop).await.unwrap()
}

async fn stored(s3: &Arc<dyn ObjectStore>, key: &ObjectPath) -> Option<GcState> {
    match s3.get(key).await {
        Ok(r) => Some(serde_json::from_slice(&r.bytes().await.unwrap()).unwrap()),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(e) => panic!("{e}"),
    }
}

fn memory() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

/// Each pool's marks are in its own object; a run that starts from them deletes once they have aged.
#[tokio::test]
async fn each_pool_keeps_its_own_state() {
    let s3 = memory();
    pool(&s3, "a", 1).await;
    pool(&s3, "b", 2).await;
    let stats = run(&s3, HOUR, &CancellationToken::new()).await;
    assert_eq!((stats.pools_found, stats.pools_judged, stats.packs_deleted), (2, 2, 0));
    exit_verdict(&stats).unwrap();
    for (name, pack, other) in [("a", 1, 2), ("b", 2, 1)] {
        let state = stored(&s3, &pool_key("db", &format!("db/exports/{name}"))).await.expect("the pool's state");
        assert!(state.dead_packs.contains_key(&pack_key(0, pack)) && !state.dead_packs.contains_key(&pack_key(0, other)));
    }
    let stats = run(&s3, Duration::ZERO, &CancellationToken::new()).await;
    assert_eq!(stats.packs_deleted, 2);
    assert_eq!(stats.bytes_deleted, 200);
}

/// Two runs read one state; the one that saves second does not replace what the first saved. Red under `mut_gc_state_blind_write`.
#[tokio::test]
async fn a_run_that_read_an_older_state_does_not_replace_a_newer_one() {
    let s3 = memory();
    let cd = test_cond_delete(&s3);
    let key = pool_key("db", "db/exports/a");
    for from_nothing in [true, false] {
        if !from_nothing {
            s3.put(&key, serde_json::to_vec(&GcState::default()).unwrap().into()).await.unwrap();
        } else {
            s3.delete(&key).await.ok();
        }
        let mut stats = GcStats::default();
        let mut first = load(&s3, key.clone(), &mut stats).await;
        let mut second = load(&s3, key.clone(), &mut stats).await;
        first.state.dead_packs.insert(pack_key(0, 1), "first".into());
        second.state.dead_packs.insert(pack_key(0, 2), "second".into());
        save(&s3, &cd, first, false, &mut stats).await;
        save(&s3, &cd, second, false, &mut stats).await;
        let state = stored(&s3, &key).await.unwrap();
        assert_eq!(state.dead_packs.keys().collect::<Vec<_>>(), [&pack_key(0, 1)], "from nothing: {from_nothing}");
        assert_eq!((stats.state_superseded, stats.state_failures), (1, 0));
    }
}

/// A state the run emptied goes; an unchanged one is not written. Red under `mut_gc_state_empty_kept`.
#[tokio::test]
async fn a_state_that_emptied_is_removed() {
    let s3 = memory();
    let cd = test_cond_delete(&s3);
    let key = pool_key("db", "db/exports/a");
    let mut held = GcState::default();
    held.dead_packs.insert(pack_key(0, 1), "mark".into());
    s3.put(&key, serde_json::to_vec(&held).unwrap().into()).await.unwrap();
    let written = s3.head(&key).await.unwrap().e_tag;
    let mut stats = GcStats::default();
    let unchanged = load(&s3, key.clone(), &mut stats).await;
    save(&s3, &cd, unchanged, false, &mut stats).await;
    assert_eq!(s3.head(&key).await.unwrap().e_tag, written, "an unchanged state is not written");
    let mut emptied = load(&s3, key.clone(), &mut stats).await;
    emptied.state.dead_packs.clear();
    save(&s3, &cd, emptied, false, &mut stats).await;
    assert!(stored(&s3, &key).await.is_none(), "an emptied state is removed");
}

/// The mark of a pack that is gone leaves its pool's state, and the state of a pool that is gone is removed.
#[tokio::test]
async fn marks_and_states_of_what_is_gone_are_removed() {
    let s3 = memory();
    pool(&s3, "a", 1).await;
    let mut old = GcState::default();
    old.dead_packs.insert(pack_key(0, 99), Utc::now().to_rfc3339());
    for name in ["a", "gone"] {
        s3.put(&pool_key("db", &format!("db/exports/{name}")), serde_json::to_vec(&old).unwrap().into()).await.unwrap();
    }
    run(&s3, HOUR, &CancellationToken::new()).await;
    let state = stored(&s3, &pool_key("db", "db/exports/a")).await.unwrap();
    assert!(!state.dead_packs.contains_key(&pack_key(0, 99)) && state.dead_packs.contains_key(&pack_key(0, 1)));
    assert!(stored(&s3, &pool_key("db", "db/exports/gone")).await.is_none());
}

/// A mark made of a layer that was deleted says nothing of the layer stored under the same digest since (a state saved before the delete was).
/// Red under `mut_gc_mark_ignores_object`.
#[tokio::test]
async fn a_mark_of_a_deleted_layer_does_not_age_its_replacement() {
    let s3 = memory();
    let layer = ObjectPath::from("db/layers/abc/manifest");
    s3.put(&layer, vec![1u8].into()).await.unwrap();
    let long_ago = Utc::now() - chrono::Duration::days(2);
    let mut old = GcState::default();
    old.dead_layers.insert("abc".into(), mark_value(long_ago, long_ago));
    s3.put(&layers_key("db"), serde_json::to_vec(&old).unwrap().into()).await.unwrap();
    let stats = run(&s3, HOUR, &CancellationToken::new()).await;
    assert_eq!(stats.layers_deleted, 0);
    s3.head(&layer).await.expect("the layer stays");
    let written = s3.head(&layer).await.unwrap().last_modified;
    let mark = stored(&s3, &layers_key("db")).await.unwrap().dead_layers["abc"].clone();
    assert!(mark.ends_with(&written.to_rfc3339()), "marked afresh, of the object that stands: {mark}");
}

/// A pool that is not judged to the end fails the run and is named; the others are collected and save their state. Red under
/// `mut_gc_coverage_unchecked`.
#[tokio::test]
async fn a_pool_with_an_unreadable_root_makes_the_run_incomplete() {
    let s3 = memory();
    pool(&s3, "a", 1).await;
    pool(&s3, "b", 2).await;
    s3.put(&ObjectPath::from("db/exports/b/manifests/bases/broken"), b"not a manifest".to_vec().into()).await.unwrap();
    let stats = run(&s3, HOUR, &CancellationToken::new()).await;
    assert_eq!((stats.pools_found, stats.pools_judged), (2, 1));
    assert_eq!(stats.pools_unjudged, ["db/exports/b"]);
    assert!(!stats.verdict().0);
    exit_verdict(&stats).unwrap_err();
    assert!(stored(&s3, &pool_key("db", "db/exports/a")).await.is_some());
}

/// A database-wide sweep that fails does not lose what the pools saw.
#[tokio::test]
async fn a_failed_layer_sweep_keeps_the_pools_states() {
    let s3 = memory();
    pool(&s3, "a", 1).await;
    s3.put(&ObjectPath::from("db/gc.layers.lease"), b"garbled".to_vec().into()).await.unwrap();
    let stats = run(&s3, HOUR, &CancellationToken::new()).await;
    assert_eq!((stats.sweeps_unfinished, stats.pools_judged), (1, 1));
    exit_verdict(&stats).unwrap_err();
    assert!(stored(&s3, &pool_key("db", "db/exports/a")).await.is_some());
}

/// A state that does not parse starts afresh (a delete waits again), fails that run and no later one.
#[tokio::test]
async fn a_garbled_state_delays_deletes_once_and_heals() {
    let s3 = memory();
    pool(&s3, "a", 1).await;
    let key = pool_key("db", "db/exports/a");
    s3.put(&key, b"garbled".to_vec().into()).await.unwrap();
    let stats = run(&s3, HOUR, &CancellationToken::new()).await;
    assert_eq!((stats.state_failures, stats.packs_deleted), (1, 0));
    exit_verdict(&stats).unwrap_err();
    let stats = run(&s3, Duration::ZERO, &CancellationToken::new()).await;
    assert_eq!((stats.state_failures, stats.packs_deleted), (0, 1));
    exit_verdict(&stats).unwrap();
}

/// A run told to stop deletes nothing more and is not complete.
#[tokio::test]
async fn a_stopped_run_is_not_complete() {
    let s3 = memory();
    pool(&s3, "a", 1).await;
    let stop = CancellationToken::new();
    stop.cancel();
    let stats = run(&s3, Duration::ZERO, &stop).await;
    assert!(stats.stopped && !stats.verdict().0);
    assert_eq!(stats.packs_deleted, 0);
    exit_verdict(&stats).unwrap_err();
}

/// With a budget of one delete, run after run, every pool is collected: a run starts at a different pool, so none is always past the limit.
#[tokio::test]
async fn a_tiny_delete_budget_reaches_every_pool() {
    let s3 = memory();
    let pools: Vec<ContentStore> = futures::future::join_all([("a", 100u64), ("b", 200), ("c", 300)].map(|(name, first)| {
        let s3 = Arc::clone(&s3);
        async move {
            let cs = pool(&s3, name, first).await;
            for pack in first + 1..first + 40 {
                cs.put_chunk_pack(0, pack, vec![0u8; 100]).await.unwrap();
            }
            cs
        }
    }))
    .await;
    let mut left = [40usize; 3];
    for _ in 0..30 {
        let stats = gc_orchestrate(&s3, "db", Duration::ZERO, 1, false, None, None, &[], &test_cond_delete(&s3), &test_collector(), &CancellationToken::new()).await.unwrap();
        assert_eq!(stats.packs_deleted, 1);
        for (n, cs) in left.iter_mut().zip(&pools) {
            let chunks = ObjectPath::from(format!("{}/chunks", cs.base_path()));
            *n = s3.list(Some(&chunks)).filter(|m| std::future::ready(m.as_ref().is_ok_and(|m| m.location.as_ref().ends_with(".pack")))).count().await;
        }
        if left.iter().all(|n| *n < 40) {
            return;
        }
    }
    panic!("30 runs left a pool untouched: {left:?}");
}

/// Whatever was tried and did not happen fails the run; what a healthy run keeps does not.
#[test]
fn a_skip_that_will_not_heal_by_waiting_fails_the_run() {
    macro_rules! one {
        ($field:ident) => {
            GcStats { $field: 1, ..GcStats::default() }
        };
    }
    for stats in [
        one!(deletes_not_sent),
        one!(pass_deletes_failed),
        one!(pack_deletes_failed),
        one!(blob_deletes_failed),
        one!(claims_kept),
        one!(claims_failed),
        one!(claims_undeleted),
        one!(stale_claims_undeleted),
        one!(markers_unreadable),
        one!(markers_undeleted),
        one!(markers_unknown_holder),
        one!(index_unreadable),
        one!(index_deletes_failed),
        one!(creating_heads_failed),
        one!(base_claims_failed),
        one!(chunks_record_undeleted),
        one!(leases_unreaped),
        one!(roots_incomplete),
    ] {
        exit_verdict(&stats).unwrap_err();
    }
    for stats in [one!(markers_held_unpublished), one!(leases_waiting), one!(pass_snapshots_waiting), one!(empty_head_listings), one!(state_superseded), one!(budget_denied)] {
        exit_verdict(&stats).unwrap();
    }
    // A pass counts a key the delete budget refused among its failed deletes.
    exit_verdict(&GcStats { pass_deletes_failed: 2, pass_budget_denied: 2, ..GcStats::default() }).unwrap();
}

/// The line the scheduled job's alarms read: its message, its field names, their order and their values, as text.
#[test]
fn the_summary_line_is_what_the_alarms_match() {
    #[derive(Clone, Default)]
    struct Out(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Out {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let line = |stats: &GcStats, dry_run| {
        let out = Out::default();
        let writer = out.clone();
        let subscriber = tracing_subscriber::fmt().with_ansi(false).without_time().with_writer(move || writer.clone()).finish();
        tracing::subscriber::with_default(subscriber, || summarise(stats, true, dry_run, Duration::from_secs(7)));
        String::from_utf8(out.0.lock().unwrap().clone()).unwrap().trim().to_string()
    };
    let mut stats = GcStats { discovered: true, pools_found: 3, pools_judged: 3, packs_deleted: 2, bytes_deleted: 200, budget_denied: 5, ..GcStats::default() };
    // The delete limit: the run exits 0 and does not call itself complete.
    exit_verdict(&stats).unwrap();
    assert_eq!(
        line(&stats, false),
        "INFO glidefs::cli::gc: gc_run_summary ok=true complete=false limit_reached=true stopped=false dry_run=false pools_found=3 pools_judged=3 pools_missed=0 \
         packs_deleted=2 bytes_deleted=200 deletes_left_over=5 failures=0 state_superseded=0 seconds=7"
    );
    stats.budget_denied = 0;
    assert_eq!(
        line(&stats, false),
        "INFO glidefs::cli::gc: gc_run_summary ok=true complete=true limit_reached=false stopped=false dry_run=false pools_found=3 pools_judged=3 pools_missed=0 \
         packs_deleted=2 bytes_deleted=200 deletes_left_over=0 failures=0 state_superseded=0 seconds=7"
    );
    stats.budget_denied = 5;
    // A stopped run: not complete, and what its own stop refused is not the delete limit's.
    stats.stopped = true;
    stats.pools_judged = 1;
    assert_eq!(
        line(&stats, true),
        "INFO glidefs::cli::gc: gc_run_summary ok=true complete=false limit_reached=false stopped=true dry_run=true pools_found=3 pools_judged=1 pools_missed=2 \
         packs_deleted=2 bytes_deleted=200 deletes_left_over=0 failures=0 state_superseded=0 seconds=7"
    );
}
