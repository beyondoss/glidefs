//! `glidefs orphan --list` / `--purge NAME --pool P --ver V` (DESIGN-v5.2-delta T4.14): the operator's view of heads nothing has written to.
//!
//! A head that was never written (`published == 0`, `cut_hw == 0`, not indexed) and that no instance's record owns is a leak (a create that landed after
//! its caller gave up). `--list` prints every such head with its holder and class; `--purge` deletes ONE, on the version the operator read (`--ver`):
//! one GET, a delete conditional on that read's version, so a head that moved since (written, re-held, re-created) is refused and left. A head that
//! was ever written is never purged here (its packs and snapshots need the purge path of the API).

use crate::block::content_store::ContentStore;
use crate::config::Settings;
use crate::head::{HeadLife, Read};
use anyhow::{Context, bail};
use std::path::PathBuf;
use std::sync::Arc;

/// `(pool, name)` of every head in the store: `exports/{pool}/h/{4 hex}/{name}` (a pool may hold slashes).
fn head_of_key(key: &str) -> Option<(String, String)> {
    let seg: Vec<&str> = key.split('/').collect();
    if seg.len() < 5 || seg[0] != "exports" {
        return None;
    }
    let i = seg.len() - 3;
    (i >= 2
        && seg[i] == "h"
        && seg[i + 1].len() == 4
        && seg[i + 1].bytes().all(|b| b.is_ascii_hexdigit()))
    .then(|| (seg[1..i].join("/"), seg[i + 2].to_string()))
}

/// Never written: nothing was committed, cut or indexed under it.
pub fn never_written(r: &Read) -> bool {
    let h = r.head();
    h.published == 0 && h.cut_hw == 0 && !h.indexed
}

fn describe(pool: &str, name: &str, r: &Read) -> String {
    let h = r.head();
    format!(
        "{pool}\t{name}\tinc={:032x}\tver={}\tlife={:?}\tholder={}:{}\tclass={:?}",
        h.inc,
        h.ver,
        h.life,
        (h.holder >> 64) as u64,
        h.holder as u64,
        h.class
    )
}

pub async fn run_orphan(
    config_path: PathBuf,
    list: bool,
    purge: Option<String>,
    pool: Option<String>,
    ver: Option<u64>,
) -> anyhow::Result<()> {
    let settings = Settings::from_file(&config_path)
        .with_context(|| format!("Failed to load config from {}", config_path.display()))?;
    let url: url::Url = settings.storage.url.parse()?;
    let env = settings.cloud_provider_env_vars();
    let (object_store, path) = crate::parse_object_store::parse_url_opts(
        &url,
        env.clone().into_iter(),
        Some(settings.storage.connect_timeout()),
        Some(settings.storage.request_timeout()),
    )?;
    let object_store: Arc<dyn object_store::ObjectStore> = Arc::from(object_store);
    let cond_delete: Arc<dyn crate::metastore::CondDelete> = Arc::new(
        crate::parse_object_store::s3_conditional_delete(
            &url,
            env.clone().into_iter(),
            Some(settings.storage.connect_timeout()),
            Some(settings.storage.request_timeout()),
        )?
        .ok_or_else(|| anyhow::anyhow!("this store has no conditional DELETE"))?,
    );
    let meta = crate::metastore::open(
        &settings.metastore.clone().unwrap_or_default(),
        &url,
        env,
        Some(settings.storage.connect_timeout()),
        Some(settings.storage.request_timeout()),
    )
    .await?;
    let store_of = |pool: &str| {
        ContentStore::new(
            Arc::clone(&object_store),
            &format!("{path}/exports/{pool}"),
            Arc::clone(&cond_delete),
        )
        .with_metastore(Some(Arc::clone(&meta)))
    };
    match (list, purge) {
        (true, None) => {
            let mut found = 0usize;
            for key in meta
                .list("exports")
                .await
                .map_err(|e| anyhow::anyhow!("listing the heads: {e}"))?
            {
                let Some((pool, name)) = head_of_key(&key) else {
                    continue;
                };
                let Some(read) = store_of(&pool).heads()?.read(&name).await? else {
                    continue;
                };
                if never_written(&read) {
                    println!("{}", describe(&pool, &name, &read));
                    found += 1;
                }
            }
            eprintln!("{found} head(s) never written");
            Ok(())
        }
        (false, Some(name)) => {
            let (Some(pool), Some(ver)) = (pool, ver) else {
                bail!("--purge NAME needs --pool P and --ver V (the version `--list` printed)")
            };
            let heads = store_of(&pool).heads()?;
            let Some(read) = heads.read(&name).await? else {
                bail!("no head of '{name}' in pool '{pool}'")
            };
            if read.head().ver != ver {
                bail!(
                    "the head of '{name}' is at ver {}, not {ver}: it moved since you read it; left alone",
                    read.head().ver
                );
            }
            if !never_written(&read) || read.head().life == HeadLife::Purging {
                bail!(
                    "the head of '{name}' was written or is being purged: purge it through the API, not here; left alone"
                );
            }
            if heads
                .delete_clean_at(&name, &read, read.head().inc, read.head().tok)
                .await?
            {
                println!("purged {pool}\t{name}\tver={ver}");
                Ok(())
            } else {
                bail!("the head of '{name}' moved under the delete: left alone")
            }
        }
        _ => bail!("give exactly one of --list or --purge NAME"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_head_key_names_its_pool_and_volume() {
        assert_eq!(
            head_of_key("exports/p1/h/00ff/vol"),
            Some(("p1".into(), "vol".into()))
        );
        assert_eq!(
            head_of_key("exports/a/b/h/00ff/vol"),
            Some(("a/b".into(), "vol".into()))
        );
        assert_eq!(head_of_key("exports/p1/p/00ff/vol/x/y/z"), None);
        assert_eq!(head_of_key("h/00ff/vol"), None);
    }
}
