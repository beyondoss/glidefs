# Fail-loud allowlist

Every `let _ =` / `.ok()` / `is_ok()` / `unwrap_or_default()` in `glidefs/src` (not `#[cfg(test)]`, not `src/bin` probes) that is not fixed is listed here with the reason it is not a swallowed effect. A site that is not here is a bug. Audit: 2026-12-10, `docs`-lane `g-failloud`; method: `grep -rn 'let _ = \|\.ok();\|\.ok()?\|is_ok()\|is_err()\|unwrap_or_default()' glidefs/src`.

Fixed (counted by `failloud::record` or propagated): bless scratch manifest (`router.rs run_bless_oci_task`, `cli/bless.rs drop_scratch_manifest`), `.runspec` / `.boot-set.meta` sidecars (`bless.rs record_profile_sidecars`), pending-publish markers (`content_store.rs end_publish`), OCI blob and layer markers (`oci/blob_pool.rs`, `oci/layer_store.rs`), the compatibility probe's objects (`storage_compatibility.rs`), disk-cache index read (`pack_index_cache.rs`), rotation marker read and its directory fsync (`write_cache/init.rs`), `named_packs` (`content_store.rs`, three `unwrap_or_default` on a manifest decode), the handoff attach's swallowed errors (`handoff/coordinator.rs`).

Owned by another lane (not touched here): `block/ublk/device_map.rs` (g-devmap), `block/pack.rs` multipart abort and the `expect`s (g-multipart), `block/router.rs` fork rollback `delete_manifest` and `content_store.rs` marker deletes in `stream_chunk_pack` / `upload_pack` (g-ownership), `cli/gc.rs` `head(..).is_ok()`, `put(..).is_ok()` claims and `delete(&claim_path)` (gc-head).

## Allowed, with the reason

| Where | Pattern | Why it is not a swallowed effect |
|---|---|---|
| `block/server.rs`, `block/ublk/worker_pool.rs`, `ublk/zc_pool.rs`, `ublk/teardown.rs`, `ublk/device.rs`, `handler.rs:113,717,723`, `cli/server.rs:883,1146,1148`, `nbd/mod.rs` | `let _ = tx.send(..)`, `done.send(())`, `ready.send(..)`, `response_tx.send(..)` | A channel whose receiver is gone: the peer (a connection, a teardown waiter) already left; nothing is owed to it and no store state hangs on the send. |
| `block/router.rs:4398-4404,4659-4661,4769-4773,5076,5149,5245` | `let _ = h.await`, `flush_shutdown_tx.send(true)` | Shutdown of a task being torn down: a join error is a panic already counted by `spawn_supervised`; a closed shutdown channel means the task is gone. |
| `block/router.rs:1827` | `let _ = self.boot_recover(..)` | `boot_recover` records its result in `withheld` and returns the `Fate`; the export is not served until recovery succeeds. |
| `block/router.rs:4351` | `let _ = Self::teardown_export(..)` | The unwind of a failed create; the local files are kept or removed by `unwind_removes_local_files`, not by this result. |
| `block/router.rs:3818-3829`, `foyer_engine.rs:45` | `.is_ok()` on a health or O_DIRECT probe | The bool is the answer to "is it writable / supported"; a failure is the "no" and is reported as such. |
| `block/router.rs:4375` | `timeout(..).await.ok()` | `Option`: `None` is "the fence wait expired", returned to the caller as such. |
| `block/router.rs:4467`, `block/api.rs:672,675` | `.is_ok()` into a kernel input | The bool is an input to `detach::leaves_the_map` / the attach rollback kernel, which refuses on false. |
| `block/router.rs:1325` | `read.ok().flatten()` | After `lineage_record(seen)` already returned `Refuse` for every error. |
| `block/handler.rs:501`, `write_cache/read.rs:667,1271`, `write_cache/flush.rs:1641,1782` | `chunk_pack_ids(..).unwrap_or_default()` | `None` is a chunk the manifest does not name: zero packs, an all-zero chunk. Not an error. |
| `block/handler.rs:1829`, `write_cache/read.rs:1308` | `let _ = prefetch_chunk(..)` | Fire-and-forget readahead; a failed prefetch is a cache miss and the demand read fails loudly (EIO) if the store is down. |
| `write_cache/flush.rs:413` | `let _ = spawn_blocking_named(..)` | A join error means the closure panicked; the phase store cannot. |
| `write_cache/flush.rs:1584` | `let _ = d.sync_all()` on the cache directory after an unlink | A lost unlink resurrects a file nothing needs; retired again on the next pass (comment at the site). |
| `write_cache/inner.rs:1747` | `let _ = remove_file(&tmp_path)` in an error path that returns the original error | The operation fails with its own error; the tmp file is the leak row A18 (not a swallowed result). |
| `write_cache/inner.rs:471,879-988,1042,1049`, `write_cache/order.rs`, `claim.rs` | gate and condvar waits, `fetch_update(..)` that always returns `Some` | Test gates and counters whose closure never returns `None`; no effect depends on the result. |
| `write_cache/write.rs:171,293,391,540,656` | `let _ = self.wal_append_and_mark_dirty(..)?` | The `?` propagates; only the `Ok` value is unused. |
| `write_cache/init.rs:124,317,334,346`, `block_map.rs:499,725,832` | `let _ = state_map.cas(..)` | A lost CAS means another thread moved the block; the state machine tolerates it by construction (`block_state` kernel). |
| `block_map.rs:523,678-746` | `cas(..).is_ok()` | The bool is the CAS outcome that the caller branches on. |
| `block_map.rs:915,997`, `bless.rs:65`, `api.rs:4121` | `env::var(..).ok()`, `get_frame_content_size(..).ok()` | Optional configuration and an optional frame header; absent is the documented default. |
| `block/wal.rs`, `write_cache/init.rs` (WAL header) | header probe `.is_ok()` | A missing v2 header selects the legacy format. Open errors propagate through `wal_open_verdict`. |
| `block/pack_index_cache.rs:298-308`, `write_trace.rs`, `capacity_monitor.rs:158`, `gc.rs:1242-1308`, `blob_pool.rs:116` | `try_into().ok()?`, `parse().ok()?` | Parsing a key or a fixed-width field of data already length-checked; `None` skips an object that is not ours. |
| `block/flush_scheduler.rs:261,282`, `capacity_monitor.rs:103,114` | `result.is_err()` of `watch::changed` / `timeout` | A closed shutdown channel or an expired timeout: the loop exits or the pass is skipped, both logged. |
| `circuit_breaker.rs` | `let _ = compare_exchange(..)`, `allow().is_ok()` | A lost CAS means another thread already moved the state; `allow()` is the breaker's answer. |
| `handoff/predecessor.rs:86,111,242-393`, `handoff/successor.rs:138` | `let _ = remove_file(socket)`, `send_one(Abort).await.ok()` | Best-effort notice to a peer on a path that already returns the real error (the abort reason); a stale socket is removed at next bind. |
| `handoff/metrics.rs:133,155`, `main.rs`, `handoff/fault.rs`, `handoff/strategy/crh.rs`, `successor.rs:130`, `api.rs:491,712`, `foyer_engine.rs:50,90`, `ublk/mod.rs:997`, `router.rs:3730,4343`, `oci/pull.rs:59`, `oci/boot_set.rs:71` | `write!` to a `String`, `let _ = unused_param;` | Infallible writes and deliberate unused bindings. |
| `handoff/coordinator.rs:229`, `ublk/mod.rs:490,725`, `nbd/mod.rs:317,455,521`, `ublk/mod.rs:1073`, `ublk/device_map.rs:40,123,176`, `ublk/numa.rs`, `ublk/buffer_pool.rs:309`, `block/server.rs:365`, `cli/server.rs:1083-1085`, `parse_object_store.rs:605,661` | teardown and socket-file removal, `OnceCell::set`, `spawn_blocking(..).await` join | Process-local resources removed on shutdown or at next start (a stale file is removed on bind); the device-map write path is g-devmap's. |
| `oci/sandbox/*`, `oci/boot_capture*.rs`, `oci/block_adapter.rs` (tests), `bin/*` | `let _ = child.kill()`, `umount`, `remove_dir`, scratch cleanup | The profiling sandbox: a process or mount of a throwaway profile run, killed or detached on every exit (`oci_layer::tree_removable` guards the removal); a failed one leaves a temp directory, not store state. |
| `cli/bless.rs:41,60`, `cli/profile.rs:66`, `parse_object_store.rs:139-155`, `oci/profile_runner.rs`, `block/metrics.rs:544`, `block/api.rs:2936,3985-3997` | `unwrap_or_default()` of a config `Option`, a metric sample, a URL part | Optional config with a defined default, and test stubs. |
| `block/api.rs:2790,2840,3970`, `handler.rs:1999,2341-2720`, `scrubber.rs:318`, `router.rs:5517-6565` | `.is_ok()` / `.is_err()` | Inside `#[cfg(test)]` assertions. |
| `block/content_store.rs:680` | `VolumeManifest::deserialize(..).ok()` in `put_snapshot` | `visible:` the snapshot's bytes are stored as given; `None` only leaves the ack without a parsed manifest, the caller re-reads it. Manifest publishes refuse undecodable bytes (`Undecodable`). |
| `failloud.rs` `cache_read` | `Err => None` | Counted (`pack_index_cache`) and logged; the caller fetches the index from the store. |
