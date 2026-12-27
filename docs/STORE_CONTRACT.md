# The object-store contract

What GlideFS may assume of its store, written as a pure model (`glidefs/tests/store_contract/spec.rs`), checked by a linearizability
suite (`checker.rs`, `suite.rs`) against any backend that implements `ContractStore` (`backend.rs`). It changes no runtime behaviour.

* **Spec**: `spec.rs`, a state machine of the store (key -> version with its ETag), each op's allowed outcomes, ambiguous ones included.
* **Fault store**: `fault_store.rs`, `InMemory` on the `object_store` trait with seeded delays, 503s, timeouts before and after the apply,
  and the mutants (one store per clause, each must make the suite red).
* **Suite**: concurrent clients run random ops, the history is recorded, `checker.rs` (Wing-Gong-Luchangco with memoization, nondeterministic
  for ambiguous calls: Stateright's tester needs a deterministic spec) decides linearizability. `conformance(cfg, fresh)` is the one entry
  point; a new backend implements `ContractStore::call`.
* **Legs**: in-memory (CI: `cargo test -p glidefs --test store_contract`), S3 Standard and DynamoDB (our AWS lane, never GitHub: no AWS credential lives there; S3 by
  `scripts/store-contract-aws.sh`, which writes `~/.cache/tmp/pgfs/store-contract/<sha9>.pass`; DynamoDB by hand from the homelab host;
  `-- --ignored`, env `BEYOND_S3_TEST_BUCKET`, `BEYOND_DDB_TEST_TABLE`; Express is out of this build, D17: the adapter seam takes it back unchanged). A live leg fails, never skips, without its resource.
  Any other bucket (Azure, Google, an emulator): `live_cloud_store_conforms` and `live_cloud_metastore_conforms`, given `GLIDEFS_STORE_TEST_URL` and
  `GLIDEFS_STORE_TEST_OPTIONS` (JSON). Azurite, Google Cloud Storage and S3 pass both (2026-12-26).
  Each leg is at most 25 histories (S3 20, DynamoDB scan 20: a Scan pages) of 4 clients x 9 calls, no ramp, and a HARD request budget in
  code (`live::BUDGET` 1,200 per leg; every S3 and DynamoDB request is spent, cleanup and the stale-incarnation check included, and the
  leg panics past it; the S3 store is built with `max_retries` 0, so one call is one request). The env may only lower the history count. The DynamoDB legs need a DEDICATED empty table (a 1-page Scan precheck fails the
  leg otherwise) and clean each history's items right after it ran, so a Scan (which reads the whole table) costs at most 4 pages. A leg also
  fails if too few writes of any kind were ANSWERED YES (`Summary::landed`): C14 lets S3 409 any conditional write, so a store that always
  does would otherwise pass. Infra, not code: the S3 bucket needs a lifecycle rule (expire `glidefs-store-contract/` after 1 day,
  `AbortIncompleteMultipartUpload` after 1 day), since a Complete whose answer is lost leaves an upload `list` never shows.

## Clauses and who relies on them

Axiom names are the ones in `kernels/`. `file:line` is glidefs `origin/main` at the time of writing.

| Clause | Statement | Call sites that rely on it | Kernel / axiom |
|---|---|---|---|
| C1 create-only | `If-None-Match:*` applies iff the key is absent; else `AlreadyExists`, nothing changes. On S3 `AlreadyExists` is a sufficient reading only: a create-only PUT may answer 409 (`ConditionalRequestConflict`) when a concurrent DELETE of the key succeeded before the PUT completed (S3 user guide, conditional writes (If-None-Match): "You can also receive a 409 Conflict response in the case of concurrent requests if a delete request to an object succeeds before a conditional write operation on that object completes."); object_store does NOT retry it and maps it to `AlreadyExists`, so the key may be ABSENT afterwards (C14) | `put_json_guarded`/`put_json_create` content_store.rs:321,345; `publish_manifest` CreateOnly :524; pack PUT :1685; snapshot PUT :771; collector lease first take gc.rs:1071; claims `put_claim` gc.rs:682,1190 | `E-s3-cond`: `store_probe`, `manifest_publish` (M-1), `snapshot_put`, `gc_liveness` |
| C2 If-Match PUT | applies iff the key holds the version named; else `Precondition` (an absent key too: object_store folds S3's 404) | `publish_manifest` :525,562; `put_json_guarded` :335; `acquire_lease` gc.rs:1047,1061; fence seize and purge claim through `publish_manifest` | `E-s3-cond`: `store_probe`, `manifest_publish` (M), `fence_kernel` ("manifest's If-Match makes each step read-compare-write one step") |
| C3 atomic | C1/C2 are one step | all of the above | `E-s3-cond` ("applied atomically") |
| C4 current reads | GET/HEAD/ranged GET answer the object at their linearization point | `publish_manifest` conflict re-read; `head_manifest_seen` :661; fork source recheck; `cache_kernel::serve` | `E-s3-head-current` (`manifest_publish`), `gc_liveness` fork_verdict |
| C5 ETag names content | one ETag, one version | `on_conflict` Adopt/Rebase, `cache_kernel::serve` ETag equality | `E-s3-etag-content` (`manifest_publish`) |
| C6 delete idempotent | `Ok` whether or not present | `delete_manifest` :712, `delete_marker` :2052, `clear_own_claim` :2011 (all accept `Ok` and `NotFound`) | `purge_tally` ("an absent object counts as gone") |
| C7 If-Match DELETE | removes iff at the version; 404 is gone (`true`: an adapter mapping, `S3Delete` maps 204 and 404 to true; the S3 docs say nothing of If-Match on an absent key); 412 is `false` once a HEAD shows the key present, and gone when it does not (Azure and SeaweedFS answer 412 for an absent key) | `StoreOps::delete_if_match` store_ops/mod.rs (a 5xx or no answer within the request timeout is repeated with jittered backoff, `attempts::Site::ConditionalDelete` tries, then an error; 412 and 409 are never repeated), used by `delete_index_entry` gc.rs:530 | `metastore_reply::refused_delete` for the refusal; the rest none (finding F2) |
| C8a list current | the DOCUMENTED guarantee, not a snapshot: a key that exists for the whole LIST is included, a key deleted before the LIST began is excluded, a key created or deleted during it may or may not appear. The checker splits each LIST into one per-key probe at an instant inside the call. Any call site that reads a LIST as an atomic snapshot is a finding (the same assumption made Theorem G false, V4-REVIEW s2) | marker/claim handshake content_store.rs:1919,2033, gc.rs:697,1205; owners :1191; scans gc.rs | `E-s3-list-current` (stated in `spec.rs`, was unnamed: finding F1); `gc_liveness` "one sees the other" |
| C8b list order | ascending byte order | `list_claims`/`list_markers` stop at the first key past the prefix (:1919,2033) | none (finding F3) |
| C9 ranged GET | `[start,end)` of the version answered | `get_range_from_key` :1305, `get_suffix_from_key` :1346 | pack index math (`read_locate`) |
| C10 ambiguous | an error may or may not have applied; a retried conditional write may be rejected by its own landing | `on_conflict` (adopt own bytes), `put_json_*` | `E-s3-lost` |
| C11 durability | an acknowledged write is not lost. A documented premise for real stores, tested only on the fault store | everything | none: `DESIGN-v3` "C11 only proposed" |
| C12 availability | 503/timeout before apply is the ambiguous outcome, not applied | all retry loops | `E-s3-available` (liveness) |
| C13 size | an item over the backend's limit is refused visibly, never truncated (DynamoDB 400 KB) | manifests/heads on a non-S3 metastore | none |
| C1-mp multipart create-only | `CompleteMultipartUpload` with `If-None-Match:*` refuses an existing key and a key created between initiate and Complete (race test `multipart: true`; mutants `MultipartIgnoresCondition`, `MultipartCondAtInitiate`) | large-pack branch (see C16). A 409 on Complete means re-initiate and re-upload every part: a NEW upload, never a retried Complete (the adapter maps 409 and 412 to `AlreadyExists` and aborts) | none |
| C15 stale incarnation | an `If-Match` at the ETag of a deleted incarnation is refused on the key's next incarnation (`stale_incarnation_is_refused`; DynamoDB: `ver = :v AND inc = :inc`, S3: the ETag differs by nonce) | `publish_manifest` rebase after purge+create of one name; snapshot index (gc.rs:530 comment) | `E-s3-etag-content` allows A-B-A of the SAME bytes only |
| C16 multipart create-only | `CompleteMultipartUpload` with `If-None-Match: *` refuses an existing key (`live_s3_multipart_create_only`) | `upload_pack` large-pack branch content_store.rs:1710: `put_multipart_opts(.., default)` carries no condition | see findings |
| C14 retryable conflict | S3 may answer 409 (read as `AlreadyExists`) to a conditional write that raced another request. For a create-only PUT the documented cause is a concurrent DELETE that succeeded first (S3 user guide, conditional writes (If-None-Match): "You can also receive a 409 Conflict response in the case of concurrent requests if a delete request to an object succeeds before a conditional write operation on that object completes."), so the answer means "a delete happened concurrently" and the key may be absent; the write was not applied. A 412 (`Precondition`) stays strict: only at a version that is not current | `publish_manifest`'s re-read handles it (but see F4 and F5 below) | n/a |


**C14 findings.** F4 is WITHDRAWN (Opus review of #248): on a volume manifest the concurrent DELETE is the purge, so `publish_manifest` CreateOnly (content_store.rs:545) reading AlreadyExists, re-reading None and deciding `Gone`, then `Abandon`, is correct, and a retry would resurrect the purged volume; #248 pins `Gone`. The QUEUE row `gfs-create-409-manifest-gone` is withdrawn. F5 STANDS (fixed by #242, row `gfs-pack-put-409-unverified`): the pack PUT content_store.rs:1701 treats AlreadyExists as a dedup hit with no read, but a 409 there means GC deleted the pack, so the pack may not exist: verify, and re-upload. Fine: gc lease (gc.rs:1087, bounded), `put_claim` (re-reads), snapshot PUT (re-reads), put_json_*.

C11 per backend: S3 Standard 11 nines across >= 3 AZs; S3 Express (not built) the same inside ONE AZ (losing the AZ loses the data); DynamoDB
majority-of-three-replicas ack. Citations in `spec.rs`.

## The kernels against the spec

* `store_probe` (E-s3-cond): the three probe replies are exactly what the spec allows (test `the_startup_probe_reads_the_replies_the_spec_allows`).
* `manifest_publish` (`publish_mode`, M-1, M, E-s3-lost): test `the_publish_modes_replace_only_what_the_spec_lets_them`.
* Not covered by any kernel axiom, so no kernel contradicts the spec on them, but the spec has clauses nothing in `kernels/` states: C7, C8a (until now), C8b, C11, C13.


Review round (HOLD #237): ETags seen only by HEAD now bind to the value they name for ever (`State.bound`), so a stale-incarnation CAS and one ETag naming two versions are rejected (tests `an_etag_seen_only_by_head_cannot_name_a_later_incarnation`). DynamoDB legs: random run id, cleanup on any outcome, consistent paginated Scan (`E-ddb-scan-current`: ConsistentRead on every page), adapter mutants `DropsInc`, `EventualRead`, `StopsAtFirstPage` red in CI. The nightly S3 leg passes the runner's environment credentials as options (the production builder reads no environment).

Checker, second door (review of 8101ebb): an ETag a CONDITION resolved (an If-Match PutOk, a CondDeleted(true), a landed lost write) is bound to the version it matched, like a shown one; crafted histories a, b, c are rejected (`an_etag_a_condition_resolved_names_one_version_for_ever`).

## G4 live run (layout-v51, 2026-12-12)

`scripts/g4-conformance/live.sh <worktree>` creates a tagged bucket, an on-demand DynamoDB table, a role and a spot runner, runs every `live_*` leg, and `down.sh` removes all of it (verified: bucket, table, role, security group, instance gone). Every leg is under `live::BUDGET` (1,200 requests).

| leg | result |
|---|---|
| S3 Standard (`tests::live_tests::live_s3_standard_conforms`) | pass, 20 histories, 720 calls, 0 ambiguous, stale incarnation refused |
| S3 Standard through the production `ObjectMetaStore` (`meta_tests::live_tests::live_s3_standard_conforms`) | pass, 20 histories, 720 calls |
| startup probe on S3 Standard | pass |
| C16 multipart create-only | pass (412 over an existing key, race refused, key intact) |
| DynamoDB, unique version, Query LIST (`live_dynamodb_conforms`) | pass, 25 histories, 900 calls, 0 ambiguous, C13 oversized refused |
| DynamoDB, version counter + incarnation, paginated Scan (`live_dynamodb_counter_scan_conforms`) | pass, 20 histories, 720 calls, stale incarnation refused |

The DynamoDB leg now runs the PRODUCTION `DdbMetaStore` (`dynamo.rs`) on the standing table (`scripts/ddb-table/up.sh`, hash key `pk` only), through `MetaBackend` like every MetaStore; the suite's own adapter (pk+sk) and its counter/Scan variant are gone. In CI the same store runs over `MemDdb` (`tests/store_contract/mem_ddb.rs`: DynamoDB's conditional PutItem/DeleteItem with `ALL_OLD`, `ConsistentRead`, a paginated filtered Scan, DescribeTable, seeded faults before and after the apply). `GFS_DDB_TABLE=<name> live.sh <worktree>` uses the standing table as it is and never deletes it.
