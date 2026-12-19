# GlideFS audit: decisions and effects vs kernels, models, owners

Tree: beyondoss/glidefs origin/main b995f25, worktree ~/.cache/wt/audit-glidefs (read-only, no code changed).
Paths are relative to that tree. `cs` = glidefs/src/block/content_store.rs, `rt` = glidefs/src/block/router.rs.
Scope note: the leak in bug-s3-manifests-left-after-overload-run (publish_manifest "fails" but the PUT landed, delete_export never removes the object) is another agent's fix. It appears here only where the same shape recurs in a family the fix will not touch (rows A3, A4, A5, A6).
Method: read every S3 put/delete site (about 110 in prod code), every `Err(e) => return Err` after a PUT, every local file create/rename/remove, the 43 kernels' callers, and all 189 `mut_*` features against glidefs/Cargo.toml forwards and kernels/tests. Not done: a Verus run, a mutant run, a live test (read-only brief).

Ranking is by blast radius: R1 = data loss or a GC root that pins storage forever, R2 = permanent leak of S3 objects/billed bytes, R3 = local file leak or loud-but-unmodelled, R4 = hygiene.

## A. Object ownership (writer -> deleter on every end)

Legend for ends: S = success, F = failure after a partial write, L = write errored but landed, C = cancel/drop, X = crash then restart. "kernel" = a kernel names the object as owned.

| # | Family (key) | Writer | Deleter by end | Kernel owner | Verdict |
|---|---|---|---|---|---|
| A3 | `snapshots/{name}/{seq:020}` | put_snapshot cs:652-720 (create-only, `put_step` kernel) | S: delete_snapshot cs:1010-1060, delete_all_snapshots cs:1076-1186. L: put_snapshot returns `Err(e)` on any non-AlreadyExists error (cs:688-690) with no re-read, so a landed PUT is reported as failed; the cut's index entry is never written (rt:2590) and the manifest is found only by a later purge LIST. X: the purge lists by prefix, so a landed one is swept at purge only. | snapshot_put (put_step), snapshot_objects, purge_index | Partial: purge sweeps it; between failure and purge it is invisible (not in index, not in `list_snapshots_owned`) and pins packs (GC root `scan_snapshots` gc.rs:1225). R2 |
| A4 | `snapshot-owners/{name}/{owner}/{seq}` markers | put_snapshot_owner cs:860-868 | S: delete_snapshot cs:1033-1059 (`markers_to_delete`). F/L: marker written before manifest by design; a bare marker is listed and cleared on retry. X: same. Export never retried: only purge removes it (delete_all_snapshots owners prefix cs:1090-1115). | snapshot_owner | Covered |
| A5 | `snapshot-owners/{name}/{owner}/closed` | put_owner_closed cs:873-881 | gc_closed_owners cs:899-921, called only from the next close of the same export (flush.rs:2428). An export that is never closed again keeps its marker until purge. | snapshot_owner::closed_marker_removable | Weak: no periodic sweep (R4); bounded by purge |
| A6 | `index/snapshots/{name}@{seq}.json` | save_snapshot_entry rt:2590, rt:2763 (put_json_guarded cs:261-280) | S: delete_export_snapshot rt:3470-3492 (entry first, then manifest); purge cs:1138-1150; GC sweep gc.rs:391-470 (`sweep_orphan`). L/F: written only after the manifest is acknowledged, so an entry never outlives its manifest. | purge_index | Covered (the best-covered family) |
| A7 | `index/images/{name}.json` | save_image_entry rt:2924, rt:1510-1532 | purge: delete_own_image_entry rt:1621-1636 deletes only an entry that resolves to the volume's own manifest (`image_entry_goes`). A base's entry registered by a promote has no deleter: there is no base delete anywhere (grep: no `delete_base`). | purge_gate::image_entry_goes | LEAK by design: bases (`manifests/bases/{n}`, `.boot-set`, `.boot-set.meta`, `.runspec`, `index/images/{n}`) have writers (cs:1306-1372, bless.rs:120-132) and no deleter in any end. Intended? No ADR or kernel states "bases are immortal". R4 unless a base is meant to be removable |
| A8 | `manifests/bases/{n}.boot-set`, `.boot-set.meta`, `.runspec` sidecars | put_boot_set cs:1306, put_boot_set_meta cs:1340, put_runspec cs:1369 | None on any end. A failed bless leaves them (bless.rs:120-132 logs "non-fatal" and continues). | manifest_names (`manifest_sidecar` names them as not-a-root) | LEAK GAP (R4: small objects, orphaned when a bless fails after the sidecar PUT; no purge of a failed bless's base name) |
| A9 | `manifests/bless-oci-{n}`, `bless-erofs-{n}` scratch manifests | bless scratch cache flush | S/F: run_bless_oci_task rt:3226-3236 (warn on failure, so a failed delete leaves a root that pins the bless packs); CLI drop_scratch_manifest bless.rs:80,525,781. X: a process crash mid-bless leaves it; no sweep. `mut_oci3_today` shows the author knew the shape. | manifest_names (rejects admitted names that collide) | Partial. Ends X, and a failed delete (`warn!` only) leak. R2 |
| A10 | `exports/{pool}/export.json` | none: deleted (T4.1); the definition is `head.def` | none | export_lifecycle, purge_gate | Gone. A stale `export.json` of an older build is allowed by `purge_gate` (an operator cleanup) and never read |
| A11 | `chunks/{idx}/{pack}.pack` | stream_chunk_pack cs:1500-1550, upload_pack cs:1553-1650 (single PUT or multipart) | Only the collector deletes a pack (gc.rs reconcile_prefix; `pack_verdict` via gc_liveness::gc_action gc.rs:1112). F/L: an unnamed pack (landed or not) is reclaimed after grace. | pack_liveness, gc_liveness | Covered |
| A13 | `chunks/{idx}/{pack}.pack.{token}.mk` pending-publish markers | put_marker cs:1747-1754 | S: end_publish cs:1832-1856 (after the manifest is stored). F: `let _ = delete(&marker)` at cs:1516, 1525, 1536, 1540 (a failed delete is silent; the marker then blocks GC while its volume holds the same token: `markers_block` gc.rs:1256-1282 returns `blocking` for an equal stamp). C: no drop guard; a cancelled upload leaves marker and pack. X: `pending_markers` is in memory (cs, `pending_markers.lock()`), lost on crash. | gc_liveness::marker_reclaimable (reclaimable only if a newer token holds or the volume is gone) | LEAK GAP (R2): a live, unpurged volume's stranded marker pins its pack indefinitely: no kernel liveness rule (age) applies to a marker whose holder is alive and idle |
| A14 | `chunks/{idx}/{pack}.pack.claim.{token}` | claim_pack cs:1780-1787 | clear_own_claim cs:1790-1800; GC `claim_removable`. X: a crashed collector's claim is left (`claims_standing` any collector's); `upload_verdict` retires the key with a fresh pack id, up to MAX_PACK_ID_ATTEMPTS=8 (cs:109), then `PackClaimed`. | gc_liveness | Covered, but a crashed collector's claim is permanent per key (R4: bounded at 8 retries, then writes fail) |
| A15 | OCI `blobs/`, `claims/`, `pending/*.mk`, `layer-pending/*.mk`, layer manifests | blob_pool.rs:60-110, layer_store.rs:70-105, 229 | S: markers deleted after publish; F: `let _ = delete(&marker)` blob_pool.rs:72,79 layer_store.rs:82,89; X: GC `reconcile` of oci (gc.rs:962-1100, delete_decision) | oci_blobs, oci_layer, gc_liveness | Covered by GC; the `let _` is the D3 pattern |
| A16 | collector lease `{...}/lease` (a counter) | acquire_lease gc.rs:893-915 | none by design (a monotone counter) | gc_liveness (token order) | Fine. Retry bound 16 and "contended" bail are inline (B7) |
| A17 | `{cache_dir}/{name}.{cache,flushing,meta,wal,wal.lock,rotation,token,token.tmp}` | write_cache config.rs:31-59 | remove_local_files (purge, failed-create unwind via `unwind_removes_local_files` kernel); a file that stays fails the purge, or is counted (`glidefs_local_file_remove_failures_total`) on a path that returns nothing | export_lifecycle::unwind_removes_local_files, local_files_done | Covered |
| A18 | `{name}.meta.tmp.{id}` | `save_block_states` (inner.rs): create+truncate, write, sync, `local_tmp::commit` | a failed save removes its own temporary (`local_tmp::discard`; red `mut_save_leaves_tmp`); one a crash left is removed by the next cold open (`local_tmp::sweep_strays`, licensed by `boot_sweep::removes` under an exclusive WAL lease, Verus `thm_a_sweep_removes_only_a_stray_under_an_exclusive_lease`, red `mut_sweep_ignores_lease`) or by a purge (`remove_local_files`) | boot_sweep::removes, export_lifecycle::local_files_done | Closed (a passive open never sweeps: the predecessor may be mid-write) |
| A19 | `{name}.wal.tmp`, `{name}.wal.v2tmp` | init.rs (rewrite), `upgrade_to_v2_locked` (wal.rs, `local_tmp::commit`) | the same boot sweep (`stray_tmp` names `STRAY_EXTS` and checkpoint temporaries only), or a purge | boot_sweep::removes, export_lifecycle::local_files_done | Closed |
| A21 | `{trace_dir}/{name}.trace` | rt:2431 | none (an operator's directory, opt-in `GLIDEFS_WRITE_TRACE_DIR`; not volume state, so `remove_local_files` does not touch it) | none | R4 (debug only) |
| A22 | Unix sockets (handoff, API, block) | predecessor.rs:86,111; cli/server.rs:1083; block/server.rs:365 | stale socket removed at next bind; not removed on clean exit | none | Fine (self-healing); R4 |
| A23 | ublk/nbd kernel devices | ublk/mod.rs, nbd/mod.rs | teardown.rs:201 `ops.delete` (admission via ublk_admit_kernel); crash: device map -> `discover_local_exports` rt:1840-1900 | ublk_admit_kernel, ublk_ctrl_kernel, attach_kernel | Covered; the map's own durability (A20) is closed: tmp+fsync+rename+dir fsync, the tmp named by `device_map_kernel::tmp_name` in the shape the startup sweep reads (`tmp_owner`, `is_stray`) |
| A24 | `{cache_dir}/foyer_pack_index_v2` (retired legacy dir) | none (an older build wrote it) | `open_with_sizes` stats each `local_files::retired_names()` entry and `retired_dir(name, seen)` licenses the one-time `remove_dir_all` (`RetiredDir`, a performer type) only for a retired name that is there; the live tier is never named (red `mut_retired_dirs_include_live`, `mut_retired_dir_unseen`); an unexaminable path fails the open | local_files::retired_dir | Closed (plain Rust kernel: not Verus-proven, mutants red in kernels/tests/local_files.rs) |
| A25 | `{cache_dir}/` readiness probe file | `cache_dir_takes_a_probe` (router.rs) | `local_files::probe_file(name, seen)` licenses the write and remove (`ProbeFile`, a performer type) only for a name a stat found unused, so the probe never overwrites or removes a file it did not create (red `mut_probe_overwrites`, `mut_readiness_shared_probe`); no probe is `cache_writable: false` | local_files::probe_file | Closed (plain Rust kernel: not Verus-proven) |

## B. Decisions made inline (no kernel call)

| # | Where | Decision | Why it is a gap |
|---|---|---|---|
| B1 | cs:449-451 `for _ in 0..REBASE_ATTEMPTS` (const cs:107 = 3) and the final `ManifestRaced` cs:487 | give up a publish after 3 rebases | The give-up bound is inline. `manifest_publish` has `on_conflict` but no liveness lemma that 3 attempts suffice or that the failure then leaves nothing behind. R2 |
| B2 | cs:480-483 `Err(e) => return Err(e.into())` in publish_manifest, (put_snapshot, put_snapshot_owner and put_owner_closed now re-read through `landed_after_error` / `on_ambiguous`, 12-18), cs:1300-1380 sidecars, cs:261-290 put_json_* | "an error from the store means the PUT did not happen" | Only `Precondition`/`AlreadyExists` reaches `on_conflict`. A 5xx, timeout or reset (PUT landed, response lost) is not a verdict input, so the kernel cannot see landed-but-errored. This is the root of the known row, and the same code shape repeats at every put in A1-A8. Add `Ambiguous` to the kernel, then a re-read in every writer. R1 |
| B4 | rt:1386 `for _ in 0..3u32` (attach seize CAS) and rt:4081 `for _ in 0..5u32` (admit_mutation Claim) | retry bound, then `HolderUnreadable` | fence_kernel decides the grant; the bound and what the caller owes after giving up are inline. R3 |
| B5 | rt:509 `MAX_DRAIN_ITERATIONS = 100` (rt:3961, 4687) with the "about eight minutes" backoff comment rt:4715 | drain give-up | detach_kernel decides "reported", not "gave up"; DrainIncomplete leaves the export in the map (retry handle) but no liveness partner proves a retry ever finishes. R3 |
| B6 | handler.rs:1634 MAX_BACKFILL_RETRIES = 16 | ZC write fails EIO after 16 eviction races | The comment is the proof ("a handful absorbs"); backfill_kernel does not bound it. A write the guest issued is failed visibly (OK per fail-loud), but the bound is not proven. R3 |
| B7 | gc.rs:896 `for _ in 0..16` acquire_lease; gc.rs:1800 `for _ in 0..2`; blob_pool.rs:211 HOLD_ATTEMPTS=5; nbd/mod.rs:222 MAX_RETRIES=10 | give-up bounds | inline, no kernel. R4 |
| B9 | rt:4570-4575 `Ok(None) => delete_snapshot_index_entries(name)` | what a purge does when the definition is gone | export_lifecycle names purge-order (definition last) but not "definition gone, manifest present" (A1/A2). The branch assumes nothing else exists. R1 |
| B10 | cs:1830-1856 end_publish keep/done partition | which markers a published manifest releases | decided inline by set membership, not by `gc_liveness`. R4 |
| B11 | router.rs and api.rs source-text tests (rt:6499-6531, cs:1942-1953, api.rs:1929) | structure asserted by `src.find(...)`/`matches("...").count()` | Not a model: it restates "one call site" as a string match, so renaming the call passes the test. R4 |
| B12 | rt `create_export_once` vs `remove_export` / `purge_absent_export` | a create and a purge of the same name | CLOSED (checked 12-19 against the code): `claim_for_create` (router.rs:5430) takes `detaching[name] = Closing` before the create opens its cache files and holds it until the export is in `exports`; `claim_export` holds the name `Closing` for a purge's whole sweep of an absent name (router.rs:5402-5413), so each refuses the other (`detach_handoff::entry`). Interleaving test `a_purge_of_a_name_being_created_is_refused_and_the_create_goes_live` (router.rs:~7480); mutant `mut_create_unclaimed`. |

## C. Kernels and mutants without teeth

| # | Kernel / mutant | Evidence | Gap |
|---|---|---|---|
| C1 | `pack_liveness` | no glidefs caller of `pack_liveness::` (grep: only gc_liveness.rs:43-44 and snapshot_objects.rs:27 use it); gc.rs:1737 cites its theorem in a comment | Reachable only through `gc_liveness::gc_action` (gc.rs:1112). Its own mutants `mut_gc_reclaims_named`, `mut_gc_ignores_manifests` have a glidefs forward and cut by Verus; OK if gc_action is the sole caller, but nothing asserts that gc_action calls pack_verdict |
| C2 | `mut_cut_steps_skip_the_lock` | registered `verus-only` in mutants.tsv: it changes a spec fn, so no executable decision differs; Verus sweeps it red; production guard is the `CutHold` type, pinned by `cut_hold_structure`. Not counted as Rust-red | closed 12-11 |
| C3 | `cut_publish` (kernels/src/cut_publish.rs) | only caller flush.rs `pass_verdict`; kernels/tests/cut_publish.rs now calls it, red under its mutants | closed 12-11 |
| C4 | `purge_gate` | kernels/tests has no file; in-file tests kernels/src/purge_gate.rs:414-440 exist but `mut_purge_gate_admits_packs` is in C2 | the one invariant "a purge deletes no pack" has no red Rust test |
| C5 | `purge_tally`, `snapshot_objects`, `snapshot_owner`, `snapshot_put`, `manifest_publish`, `fence_kernel`, `pack_index`, `live_after`, `manifest_cover`, `seq_counter`, `read_locate`, `store_probe`, `handoff_phase`, `durability`, `block_counters`, `cut_hold` | kernels/tests has no file naming them (13 of 43 kernels have a kernels/tests file) | Tests live in glidefs (router/cs/flush tests) instead; acceptable only where the mutant is forwarded, which C2 shows is not uniform |
| C6 | `mut_n4_today`, comment "resize_claim" (kernels/Cargo.toml:34, rt:4211, rt:6621) | there is no `resize_claim` module; the logic lives in export_lifecycle.rs:860-890 | stale kernel name in 3 places; a reader hunting "resize_claim::op_admits" finds nothing |
| C7 | `publish_manifest` landed-but-errored | manifest_publish has no `Ambiguous` input (B2) | The kernel's liveness partner proves "a refusal becomes a verdict", not "every outcome of a PUT is a verdict"; this is the one hole that lets the known leak exist |
| C8 | kernels without a `kind = "liveness"` partner for refusals I checked | export_lifecycle, fence_kernel (Reject), purge_gate (None) | no ranking or completeness lemma found on the refusal arms by reading; not verified by running Verus |

## D. Fail-loud violations

| # | file:line | Pattern | Effect |
|---|---|---|---|
| D3 | cs:1516, 1525, 1536, 1540; blob_pool.rs:72,79; layer_store.rs:82,89 | `let _ = delete(&marker)` | stranded marker pins its pack while the holder lives (A13). R2 |
| D5 | rt:3230 and run_bless_oci_task | `warn!` only when the scratch manifest delete fails | a stuck root pins the bless packs (A9). R2 |
| D6 | bless.rs:120-132 | sidecar PUT failure `info!(... non-fatal)` | a base without runspec/boot-set; no metric. R4 |
| D8 | cs:1850-1855 | end_publish logs a failed marker delete at warn and the next publish retries | OK in intent, but there is no metric or bound, and a crash drops the retry list (A13). R3 |
| D10 | pack.rs:278,309 `joined.expect("part upload task panicked")`, `expect("upload semaphore unexpectedly closed")` | panics in an upload path rather than errors | a panicked part kills the flush task; no cleanup of the multipart (A12). R3 |

## Ranked by blast radius

Closed 12-11: the fork rollback and create unwind with a counted owed list (#199), multipart aborts on every end (#204; the bucket lifecycle rule is in infra/modules/{snapshot,checkpoint,artifact}-storage), a HEAD error is `Def::Unknown` and keeps the marker (#201), the ublk device map is atomic and retried (#206), the nbd device map uses the same writer and a failed write fails the add (this PR).

1. A1/A2 residual: the owed fork child (`ExportRouter::owed_fork_children`) is in memory. A crash between the child's PUT and its rollback, or a restart with one owed, leaves a manifest with no definition that pins every pack it names; only a purge of the name (`purge_absent_export`) or a later create of it removes it, and nothing lists such manifests.
2. B2/C7: the kernel cannot see a PUT that errored but landed; every writer returns `Err(e)` on 5xx (cs:480-483, 688-690). The known row is one instance (lane g-s3-slowdown).
3. A13/D3: a stranded `.mk` marker on a live, idle volume pins its pack: the writer retries it only at its next publish or claim (`retry_stranded_markers`), and `marker_reclaimable` has no age rule (a time rule needs an axiom that no publish outlives T, enforced by the writer).
4. C2: closed (one spec-only mutant, registered verus-only).
5. A18/A19: closed (boot sweep, `boot_sweep`).
6. A7/A8: bases and their sidecars have no deleter at all (decide: immortal by design or a gap).

## GFSB-1: gc.rs effect sites read, guard outside the gate's text check

Read 12-11 (PR #211). Each is a `gap GFSB-1` row in `sites.tsv` because the gate's guard test (a kernel call plus a lock/CAS/fence name in the same fn) cannot see the guard; none is an open bug. Dropping a row needs the guard moved into the fn that acts.

| fn | guard (where it actually is) |
|---|---|
| `abandon_bless_markers` (3 deletes) | operator-run, the operator asserts no bless or collector runs; deletes the named base's pending markers, every layer claim in the db (layer-claims has no per-base key), and the base's blob and pack markers; errors returned, rerun idempotent |
| `acquire_lease` (put) | conditional PUT (`PutMode::Create` / `Update` with the read etag); a lost race retries, 16 tries (bound row GAPS:B7), then bails |
| `delete_index_entry` | S3 `DeleteObject` with `If-Match` on the etag the sweep read (`S3Delete::delete_if_match`); no conditional DELETE returns Err and the entry is left |
| `delete_layer_subtree` | called only after `gc_liveness::delete_decision == Delete` in `reconcile_layers`; NotFound is a delete done, any other error aborts the pass and the rerun lists what is left |
| `head_then_delete` | `cfg(test)` only (an in-memory store has no concurrent writer); compiled out of the binary |
| `GcState::save` | temp file in the state's own directory, `sync_all`, atomic persist, directory fsync; every error returned |
| `reconcile_chunk_packs` (marker and pack deletes) | `marker_reclaimable` and `gc_liveness::delete_decision` after `claim_pack`, the marker listing and a second scan; the claim is create-if-absent (`ContentStore::claim_pack`, `object_owner::claim_fate`): a standing claim under the token is refused and counted (`token_collisions`) |

## GFSB-2: content_store.rs effect sites read, guard outside the gate's text check

Read 12-11. Each is a `gap GFSB-2` row in `sites.tsv` because the gate's guard test (a kernel call plus a lock/CAS/fence name in the same fn) cannot see the guard; none is an open bug. The one that was (`claim_pack`, a plain put that overwrote another pass's claim) is fixed and now guarded. Dropping a row needs the guard moved into the fn that acts.

| fn | guard (where it actually is) |
|---|---|
| `clear_own_claim` | reads the claim first and deletes it only when its body names the pass's token (`claim_removable(owner, token)`); no other pass writes or deletes that key; errors returned, and `reconcile_chunk_packs` counts them (`claims_undeleted`) and logs at error |
| `delete_all_snapshots` (5 deletes) | `purge_gate` on every key, `purge_tally`/`purge_verdict` fold every failure into a `PurgeIncomplete` the retry reruns |
| `delete_chunk_pack` | only caller is `reconcile_chunk_packs` after `gc_liveness::delete_decision == Delete`; errors returned |
| `delete_marker` | only caller deletes what `marker_reclaimable` released; a failure is counted (`markers_undeleted`) and the pack kept |
| `delete_snapshot` (2 deletes) | manifest first, then `snapshot_owner::markers_to_delete`; errors returned |
| `gc_closed_owners` | `closed_marker_removable`, and the caller (`close_owner`) holds the flush lock across the closing PUT and this sweep |
| `put_chunk_pack`, `seed_manifest` | compiled only for tests, benches and `test-utils` |
| `upload_pack` | `PutMode::Create`; the caller's `upload_verdict` reads the claims after the upload |
