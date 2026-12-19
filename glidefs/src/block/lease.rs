//! The rising-token lease: `{token} {expires_ms}` at a key, advanced by a conditional PUT (`gc_liveness::next_token`: the token rises over the
//! last one and is seeded from the clock, so tokens never repeat even after the lease is deleted). The collector's lease and a bless's fence
//! token both come from it; it lives here, not in `cli`, because the router's bless needs it in the production library.

use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::Utc;
use glidefs_kernels::gc_liveness;
use object_store::path::Path as ObjectPath;

pub(crate) fn now_ms() -> u64 {
    u64::try_from(Utc::now().timestamp_millis())
        .unwrap_or(0)
        .min(0xFFFF_FFFF_FFFF)
}

/// A lease's `(token, expires_ms)`; one written by an older version (`{token}` alone) has already expired (`expires_ms` 0). Empty or garbled
/// text is an error, never `(0, 0)`: reading it as an expired lease would let a caller act while a collector may still hold it.
pub(crate) fn parse_lease(body: &[u8]) -> Result<(u64, u64)> {
    let text = String::from_utf8_lossy(body);
    let mut words = text.split_whitespace();
    let token = words
        .next()
        .and_then(|w| w.parse().ok())
        .with_context(|| format!("collector lease is empty or unparseable: {text:?}"))?;
    let expires = match words.next() {
        None => 0,
        Some(w) => w
            .parse()
            .ok()
            .with_context(|| format!("collector lease expiry is unparseable: {text:?}"))?,
    };
    anyhow::ensure!(words.next().is_none(), "collector lease has trailing text: {text:?}");
    Ok((token, expires))
}

/// Take the lease at the clock `now_ms`: `(token, expires_ms)`.
pub(crate) async fn acquire_lease(
    store: &Arc<dyn object_store::ObjectStore>,
    key: &str,
    now_ms: u64,
    ttl_ms: u64,
) -> Result<(u64, u64)> {
    let path = ObjectPath::from(key.to_string());
    let expires = now_ms + ttl_ms;
    for _ in 0..gc_liveness::LEASE_ATTEMPTS {
        let (prev, opts) = match store.get(&path).await {
            Ok(r) => {
                let etag = r.meta.e_tag.clone();
                let (n, _) = parse_lease(&r.bytes().await?)
                    .with_context(|| format!("the lease at {key} is corrupt: delete it once no collector runs"))?;
                (
                    n.min(u64::MAX - 1),
                    object_store::PutOptions::from(object_store::PutMode::Update(
                        object_store::UpdateVersion {
                            e_tag: etag,
                            version: None,
                        },
                    )),
                )
            }
            Err(object_store::Error::NotFound { .. }) => (
                0,
                object_store::PutOptions::from(object_store::PutMode::Create),
            ),
            Err(e) => return Err(e).context("read collector lease"),
        };
        let token = gc_liveness::next_token(prev, now_ms.min(0xFFFF_FFFF_FFFF));
        match store
            .put_opts(
                &path,
                object_store::PutPayload::from(format!("{token} {expires}")),
                opts,
            )
            .await
        {
            Ok(_) => return Ok((token, expires)),
            Err(
                object_store::Error::Precondition { .. }
                | object_store::Error::AlreadyExists { .. },
            ) => continue,
            Err(e) => return Err(e).context("take collector lease"),
        }
    }
    anyhow::bail!("collector lease at {key} is contended: another collector keeps taking it")
}

/// Give a bless scratch cache its own fence token (`gc_liveness::scratch_token` of this bless's token, a rising counter per base name): its
/// markers are then its own (another bless of the name writes other keys), and a later bless's scratch manifest supersedes a crashed one's.
pub(crate) async fn install_scratch_token(
    object_store: &Arc<dyn object_store::ObjectStore>,
    db_path: &str,
    name: &str,
    cache: &crate::block::write_cache::WriteCache<crate::block::Active>,
) -> Result<()> {
    let bless_token = acquire_lease(object_store, &format!("{}/bless-lease/bases/{}", db_path, name), now_ms(), gc_liveness::LEASE_TTL_MS).await?.0;
    let (generation, lease) = gc_liveness::scratch_token(bless_token);
    cache.install_held_token(generation, lease)?;
    Ok(())
}
