//! Where the collector keeps its memory: in the bucket, one object per pool (`{db}/gc.state/pools/{pool}`) and one for the layers
//! (`{db}/gc.state/layers`). A pool's object is read when the pool is collected and written when the pool is done, so a run that is killed keeps
//! what it finished and holds only the pools in flight.
//!
//! Every write is conditional on the version read (`gc_state::save_plan` says which write). Two runs that overlap do not merge: the first save
//! wins and the other run's observations of that object are dropped, as if it had been killed before saving. So a stored state is always one a run
//! made from the state before it, and a delete is never due sooner than it would be had the losing run never run.
//!
//! What a dropped save loses may be that an object was in use again: its old mark then stands, and once unused it can go before it has been
//! unused for the whole grace period. That is a matter of time only: a delete rests on the claim, the publishers' markers and a second read of what
//! names the object (`gc_liveness::delete_decision`), never on the mark.

use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use glidefs_kernels::gc_state::{self, Prior, Write};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};
use tracing::{error, warn};

use super::{GcState, GcStats};
use crate::metastore::CondDelete;

fn root(db_path: &str) -> String {
    format!("{}/gc.state", db_path.trim_end_matches('/'))
}

/// The layers are the database's: their marks belong to no pool.
pub(super) fn layers_key(db_path: &str) -> ObjectPath {
    ObjectPath::from(format!("{}/layers", root(db_path)))
}

pub(super) fn pool_key(db_path: &str, prefix: &str) -> ObjectPath {
    let pool = prefix.rsplit_once('/').map_or(prefix, |(_, pool)| pool);
    ObjectPath::from(format!("{}/pools/{pool}", root(db_path)))
}

/// One state object as this run read it, and the state the run works on.
pub(super) struct Held {
    key: ObjectPath,
    pub(super) state: GcState,
    read: GcState,
    prior: Prior,
    e_tag: Option<String>,
}

/// Read the state at `key`. One that cannot be read, or does not parse, is an empty state (which only delays deletes) and a failure of the run.
pub(super) async fn load(store: &Arc<dyn ObjectStore>, key: ObjectPath, stats: &mut GcStats) -> Held {
    let mut held = Held { key, state: GcState::default(), read: GcState::default(), prior: Prior::Unreadable, e_tag: None };
    let got = match store.get(&held.key).await {
        Ok(r) => {
            let e_tag = r.meta.e_tag.clone();
            r.bytes().await.map(|b| (b, e_tag))
        }
        Err(e) => Err(e),
    };
    match got {
        Ok((bytes, e_tag)) => {
            held.e_tag = e_tag;
            match serde_json::from_slice::<GcState>(&bytes) {
                Ok(state) => {
                    held.prior = Prior::Read;
                    held.read = state.clone();
                    held.state = state;
                }
                Err(e) => {
                    held.prior = Prior::Corrupt;
                    stats.state_failures += 1;
                    error!(key = %held.key, error = %e, "the collector's state does not parse: it starts afresh, so its deletes wait the grace period again");
                }
            }
        }
        Err(object_store::Error::NotFound { .. }) => held.prior = Prior::Absent,
        Err(e) => {
            stats.state_failures += 1;
            error!(key = %held.key, error = %e, "the collector's state could not be read: this run starts from nothing and saves nothing over it");
        }
    }
    held
}

/// Write what the run changed. A refused condition means another run saved first: this one's state is dropped, and the run says so.
pub(super) async fn save(store: &Arc<dyn ObjectStore>, cond_delete: &Arc<dyn CondDelete>, held: Held, dry_run: bool, stats: &mut GcStats) {
    let Held { key, state, read, prior, e_tag } = held;
    let plan = gc_state::save_plan(prior, dry_run, state != read, state.is_empty());
    // Mutation `mut_gc_state_not_saved`: the state is not written back, so the next run starts with no memory of this one.
    if cfg!(feature = "mut_gc_state_not_saved") || plan == Write::Nothing {
        return;
    }
    if plan == Write::Remove {
        // `If-Match` on the version read; a store that gave none cannot be asked.
        let removed = match e_tag.as_deref() {
            Some(e_tag) => cond_delete.delete_if_match(&key, e_tag).await,
            None => Err("the store gave no version".to_string()),
        };
        match removed {
            Ok(true) => {}
            Ok(false) => superseded(&key, stats),
            Err(e) => {
                stats.state_failures += 1;
                error!(key = %key, error = %e, "the collector's emptied state could not be removed: what it holds stays");
            }
        }
        return;
    }
    let mode = match plan {
        // Mutation `mut_gc_state_blind_write`: the state is written over whatever stands.
        _ if cfg!(feature = "mut_gc_state_blind_write") => PutMode::Overwrite,
        Write::Create => PutMode::Create,
        _ => PutMode::Update(UpdateVersion { e_tag, version: None }),
    };
    let body = match serde_json::to_vec(&state) {
        Ok(body) => body,
        Err(e) => {
            stats.state_failures += 1;
            error!(key = %key, error = %e, "the collector's state could not be encoded");
            return;
        }
    };
    match store.put_opts(&key, PutPayload::from(Bytes::from(body)), PutOptions::from(mode)).await {
        Ok(_) => {}
        Err(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. }) => superseded(&key, stats),
        Err(e) => {
            stats.state_failures += 1;
            error!(key = %key, error = %e, "the collector's state could not be saved: what this run first saw dead is first seen again later");
        }
    }
}

fn superseded(key: &ObjectPath, stats: &mut GcStats) {
    stats.state_superseded += 1;
    warn!(key = %key, "another run saved this state first: this run's is dropped");
}

/// Remove the state of the pools that are gone: those with a state object and not among `pools`, which must be every pool of the database.
pub(super) async fn remove_gone_pools(
    store: &Arc<dyn ObjectStore>,
    cond_delete: &Arc<dyn CondDelete>,
    db_path: &str,
    pools: &[String],
    stats: &mut GcStats,
) {
    let found: HashSet<&str> = pools.iter().filter_map(|p| p.rsplit_once('/').map(|(_, pool)| pool)).collect();
    let dir = ObjectPath::from(format!("{}/pools", root(db_path)));
    let mut listing = store.list(Some(&dir));
    while let Some(item) = listing.next().await {
        let meta = match item {
            Ok(meta) => meta,
            Err(e) => {
                stats.state_failures += 1;
                error!(error = %e, "the collector's states could not be listed: those of pools that are gone stay");
                return;
            }
        };
        let pool_found = meta.location.filename().is_some_and(|pool| found.contains(pool));
        if gc_state::listed_plan(pool_found) != Write::Remove {
            continue;
        }
        // `false`: written since the listing (a run that found the pool again): left.
        let removed = match meta.e_tag.as_deref() {
            Some(e_tag) => cond_delete.delete_if_match(&meta.location, e_tag).await,
            None => Err("the store gave no version".to_string()),
        };
        if let Err(e) = removed {
            stats.state_failures += 1;
            error!(key = %meta.location, error = %e, "the state of a pool that is gone could not be removed");
        }
    }
}
