//! One daemon process. (The skeleton: the router called directly, never killed.)
use super::cloud::Cloud;
use crate::history::{Answer, Boot, PAGE, read_stamp, stamp};
use crate::plan::{Io, StepId, Vol};
use glidefs::block::handler::BlockHandler;
use glidefs::block::router::{ExportRouter, RouterConfig};
use glidefs::block::{base_cache::DEFAULT_BASE_CACHE_BYTES, cache::SimpleBlockCache};
use glidefs::metastore::{MetaStore, StoreCondDelete};
use object_store::ObjectStore;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, mpsc};

pub struct Node {
    pub boot: Boot,
    runtime: tokio::runtime::Handle,
    router: Arc<ExportRouter>,
}

fn name(vol: Vol) -> String {
    format!("vol-{vol}")
}

impl Node {
    pub fn start(boot: Boot, cloud: &Cloud) -> Node {
        let objects: Arc<dyn ObjectStore> = cloud.objects.clone();
        let heads: Arc<dyn MetaStore> = cloud.heads.clone();
        let cache_dir: PathBuf = std::env::temp_dir().join(format!("glidefs-sim-{}-node{}", std::process::id(), boot.node));
        std::fs::create_dir_all(&cache_dir).expect("a cache directory");
        let (up, ready) = mpsc::channel();
        simos::spawn_in(simos::Proc(u32::from(boot.node) * 1000 + boot.boot), move || {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("a runtime");
            rt.block_on(async move {
                let config = RouterConfig {
                    object_store: Arc::clone(&objects),
                    db_path: super::DB.into(),
                    cache_dir,
                    block_size: 128 * 1024,
                    clean_cache: Arc::new(SimpleBlockCache::new(16 << 20)),
                    pack_index_cache: None,
                    max_s3_uploads: 0,
                    max_s3_downloads: 0,
                    default_flush_threshold: glidefs::block::pack::DEFAULT_FLUSH_THRESHOLD,
                    ublk_nr_queues: 1,
                    ublk_max_devices: None,
                    nbd_dead_conn_timeout: 0,
                    max_exports: 100,
                    base_cache_bytes: DEFAULT_BASE_CACHE_BYTES,
                    profile: None,
                };
                let router = ExportRouter::new(config).await.expect("a router").with_cond_delete(Some(Arc::new(StoreCondDelete(objects)))).with_metastore(heads);
                up.send((tokio::runtime::Handle::current(), Arc::new(router))).expect("the world waits for the node");
                std::future::pending::<()>().await;
            });
        });
        let (runtime, router) = ready.recv().expect("the node came up");
        Node { boot, runtime, router }
    }

    /// Run `f` on the node and wait for it.
    fn call<T: Send + 'static>(&self, f: impl Future<Output = T> + Send + 'static) -> T {
        let (tx, rx) = mpsc::channel();
        self.runtime.spawn(async move { drop(tx.send(f.await)) });
        rx.recv().expect("the node answers")
    }

    pub fn create(&self, vol: Vol) -> Option<Answer> {
        let router = Arc::clone(&self.router);
        let config = serde_json::from_value(serde_json::json!({ "name": name(vol), "size_gb": 0.01 })).expect("a definition");
        Some(match self.call(async move { router.create_export(config, false, None, None).await }) {
            Ok(_) => Answer::Ok,
            Err(e) => Answer::Refused { status: 500, code: e.to_string() },
        })
    }

    /// `None`: the volume is not attached here.
    pub fn io(&self, vol: Vol, step: StepId, io: Io) -> Option<Answer> {
        let router = Arc::clone(&self.router);
        self.call(async move { Some(guest(router.get_handler(&name(vol)).await?, step, io).await) })
    }
}

async fn guest(h: Arc<BlockHandler>, step: StepId, io: Io) -> Answer {
    let at = |page: u32| u64::from(page) * PAGE as u64;
    let r = match io {
        Io::Write { page, pages, fua } => {
            let data: Vec<u8> = (page..page + pages).flat_map(|p| stamp(step, p)).collect();
            h.write(at(page), &data, fua).await
        }
        Io::Zero { page, pages, trim: true } => h.trim(at(page), pages * PAGE as u32, false).await,
        Io::Zero { page, pages, trim: false } => h.write_zeroes(at(page), pages * PAGE as u32, false).await,
        Io::Flush => tokio::task::spawn_blocking(move || h.flush()).await.expect("a flush does not panic"),
        Io::Read { page, pages } => match h.read(at(page), pages * PAGE as u32).await {
            Ok(b) => return Answer::Pages(b.chunks(PAGE).zip(page..).map(|(b, p)| read_stamp(b, p)).collect()),
            Err(e) => Err(e),
        },
    };
    r.map_or_else(|e| Answer::IoError(format!("{e:?}")), |()| Answer::Ok)
}
