# Handoff Architecture

Takes a running glidefs daemon (`SIGHUP` or `POST /admin/handoff`) and hands off all ublk block devices and network listener sockets to a freshly-started successor process — producing zero I/O errors, zero data loss, and a kernel-stall window measured in tens of milliseconds.

## Data Flow

### Happy path

```
Predecessor (P)                           Successor (S)
SERVING                                   not started
   │
   ├── SIGHUP / handoff CLI
   │
   ├── bind /run/glidefs/handoff.sock
   ├── fork+exec glidefs --handoff-from <sock> --config <path>
   │                                          │
   │                                          │     prepare router + shared caches
   │                              connect to handoff.sock
   │   ◄── HELLO {version=3, caps, pid} ──────┤
   │                                          │
   ├── fence changes, drain flushes            │
   ├── pause checkpoint truncation            │
   ├── HELLO_ACK {version, caps, strategy,    │
   │   exports[], listener_kinds[]}           │   WARMING:
   │   + SCM_RIGHTS: dup'd listener fds ─────►│     open listed exports passively
   │                                          │     replay WAL
   │                                          │     prefetch S3 metadata
   │   ◄── READY ──────────────────────────────┤
   │
   ├── freeze_all()
   │   (block new writes, fsync WALs per export)
   │
   ├── CUTOVER ──────────────────────────────►│
   ├── strategy.predecessor_cutover()
   │   CRH: drop UblkServer
   │   → kernel transitions devices to QUIESCED
   │
   ├── PREDS_DEAD ───────────────────────────►│   TAKING OVER:
   │                                          │     replay_wal_tail()
   │                                          │     hold_gates() (before any device is up)
   │                                          │     recover_devices_by_id()
   │                                          │       START_USER_RECOVERY ioctl
   │                                          │       FETCH_REQ per tag (×64 parallel)
   │                                          │       END_USER_RECOVERY ioctl
   │   ◄── ALIVE {recovered_count} ───────────┤   (every recovered device's write gate and
   │                                          │    the flush gates stay HELD: no write is
   │                                          │    admitted, so none acknowledged)
   ├── COMMIT ───────────────────────────────►│   release_gates(true); reopen_caches_after_commit(&go)
   │   (P never revives from here)            │   SERVING
   │
   ├── set_all_caches_freeze(false)
DEAD (exit 0)                            set_freeze_in_progress(false)
                                         bind or inherit listeners
                                         enter signal loop
                                         SERVING
```

### Abort paths (safe — no cutover occurs)

```
                    VersionMismatch
                    NoCommonStrategy        P sends Abort, stays SERVING
  HELLO ──► HELLO_ACK ──► READY ──────────►│ S sends Abort on ExportMismatch
                    ExportMismatch              (an export it cannot warm)
                                                or WarmingFailed, then exits
                    WarmingFailed
                    FreezeFailed ────────── P sends Abort, calls unfreeze_all,
                                            stays SERVING
                    dry-run-complete ─────── P sends Abort(Other), stays SERVING
                                            (operator proved WARMING works;
                                            outcome DryRunPassed, CLI exits 0)
```

### One writer through a handoff (`handoff_phase`, theorem W)

Per export the predecessor's gate is `Serving`, `Frozen` (the freeze began: no write admitted, admitted ones may be in flight) or `Cut` (frozen with nothing in flight). The successor replays the WAL tail only after PREDS_DEAD, which is sent only after every handler answered `cut`; so a replaying successor means the predecessor admits no write and has none in flight (`thm_one_writer_through_a_handoff`). Every failure past the freeze (the CUTOVER send, the cutover step, the PREDS_DEAD send, and a socket error, ALIVE timeout or Abort after it) goes through `abort_after_freeze`: it kills and reaps the successor (the kill is retried for 10 s, with a final check), then does what `handoff_phase::abort_verdict` and `gate_after` say, proven in Verus. `Serve` (CUTOVER never left, so the devices are untouched): reopen the gates. `Revive` (the devices were cut over and the successor is reaped): recover the devices with the gates still cut (a write to a recovered device waits at the gate), and reopen them only once the revival succeeded and brought back every device the predecessor held at the freeze (`handoff_phase::revival_complete`: a missing device, a partial revival, is `NotServed` for every export, naming the missing devices; all gates stay cut because the daemon exits for operator action and a restart replays the WAL of every export). `NotServed` (PREDS_DEAD may have left and the successor could not be reaped, or the revival failed): the gates stay cut and the outcome is `HandoffOutcome::NotServed`. At the end of a handoff the caches' flush gates reopen only where `handoff_phase::end_reopens` says: after an abort or a revival, never after `Succeeded` (the successor owns the WAL and the store token; the predecessor only exits) or `NotServed` (`thm_a_predecessor_reopens_no_gate_while_a_successor_owns_the_wal`). The handler gates reopen only through `gate_after`, so the proven decision is the only source of the gate's state (`thm_after_a_failure_the_gates_open_only_with_preds_dead_unsent_or_the_successor_reaped_and_the_devices_served`). That a successor that never got CUTOVER cannot write rests on `successor.rs` (it replays and serves only after PREDS_DEAD, which is not sent on a CUTOVER failure). The daemon reports `NotServed` truthfully (the control-socket verdict says the devices are not served), skips the drain and exits non-zero.

**The successor acknowledges no write before the predecessor commits (FINDING-1).** The successor recovers the devices before it sends ALIVE, and the guest's writes reach a recovered device at once. It used to admit them: if it then failed (a crash, an error, the predecessor's ALIVE wait expiring) the predecessor reaped it and revived from its own state, which lacks the entries the successor appended and the head it advanced, so writes the guest saw acknowledged were lost. Now `CrhStrategy::successor_takeover` calls `hold_gates` (`handoff_phase::succ_hold`: every handler's gate `Frozen`, a write waits at it) before `recover_handoff_devices`; `run_successor` sends ALIVE and waits for COMMIT (`HandoffTimeouts::commit_wait`, 30 s); the predecessor, once it received ALIVE, sends COMMIT and reports `Succeeded` (it never revives from there); the successor then `release_gates(true)` (`succ_release`) and `server.rs` reopens its caches (the flush gates, so no PUT before COMMIT either). A COMMIT that does not arrive (timeout, EOF, Abort) leaves the gates held and the successor exits. A COMMIT whose send fails is `Failed::CommitSend`: the predecessor reaps the successor and revives exactly as after a failed ALIVE, with no acknowledged write to lose (`thm_a_successor_acknowledges_no_write_before_the_predecessor_commits`: a successor that admitted a write has a predecessor that sent COMMIT, so it never resumed and its gates are cut; liveness partner `lemma_a_fair_commit_then_release_reaches_a_write`: a run over the environment's events under the named axiom **FA-commit-delivered** (`steady`: the successor lives and the predecessor does not revive while the wait lasts; `fair_commit`: the COMMIT, once ALIVE arrived, is sent, delivered and received), ranking `succ_rank`, the first `decreases` measure, then the sequence length). The environment axiom **E-seqpacket-atomic**: `send` on a connected `SOCK_SEQPACKET` queues the whole datagram and returns `Ok`, or queues nothing and returns `Err`, so a COMMIT whose send returned `Err` was not delivered and no acknowledgement by the successor can land in the window between a delivered COMMIT and the predecessor's kill (`predecessor.rs::send_one`; the model's `commit_err_after_delivery` takes the impossible step anyway and shows H1 holds, but does not cover that window). The serving path takes a go-ahead: `HandoffCoordinator::release_gates` returns `CommitGoAhead` (`handoff_phase::serve_token` of `commit_wait`) only when COMMIT arrived, `TakeoverResult` carries it and `reopen_caches_after_commit` takes it. No bool opens a held gate: `release_gates` mints the go-ahead first and every handler's gate opens only through `handoff_phase::succ_open(gate, Option<&CommitGoAhead>)` (`WriteGate::release`, `BlockHandler::release_after_commit`); the predecessor's `reopen_caches(ended)` takes the kernel's `Ended` verdict and the coordinator's `successor_gates_held` flag (`handoff_phase::pred_reopens`: `end_reopens` AND no successor gate held in this process), never a bool, and is the only caller of the shared reopen besides `reopen_caches_after_commit` (the successor's path, which takes the `CommitGoAhead` and clears the flag): `hold_gates` sets the flag, so a predecessor-path call whatever its verdict (`Aborted`, `Revived`) leaves a successor's flush gates held and logs the call at error (`thm_a_held_successor_gate_is_not_reopened_by_the_predecessor_path`; `mut_h_held_pred_reopens` red; test `a_predecessor_reopen_leaves_a_held_successor_gate_held`). `scripts/gates/performer-gated.txt` lists these fns and `gate-sites.py` goes red (`GATED-NO-TOKEN`) when one takes no go-ahead. The gate-level liveness is `handoff_phase::lemma_a_fair_commit_opens_the_held_gate` (rank `gate_rank`, run `run_gate`, axiom FA-commit-delivered as `commit_delivered`). A wait that ends without COMMIT is `successor::await_commit`'s `Err` (tested: timeout, EOF, Abort, a wrong message, every gate stays held): it returns out of `run_server_as_successor` and `main`, the process exits and the kernel quiesces the ublk devices the successor recovered (user-recovery mode: they wait for the predecessor's revival or a restart's recovery); that exit is the cleanup, not an explicit device release. Why not replay the WAL tail in the revival instead: the successor may also have advanced the store's head and its caches, so the predecessor would have to rebuild its cache and manifest as a takeover does; the hold costs one message and one gate transition, and the revival stays what it was. Cost: guest writes wait from the recovery to COMMIT, one round trip inside the existing stall (the predecessor sends COMMIT as soon as ALIVE arrives). Protocol version 4 (a v3 peer aborts the handoff with `VersionMismatch`; the first handoff to this release is a cold restart). Model: `models/src/handoff.rs` (`mut_h_succ_serves_today` is the code before the fix, red).

An ALIVE timeout no longer leaves a slow successor replaying beside the revived predecessor. A zero-copy write counts as in flight while it holds the data file's rotation gate (`BlockHandler::cut_for_handoff`); the zero-copy entries check the gate under that guard. Each side stores one word and then reads the other, so each has a `SeqCst` fence between the two (`WriteGate::freeze`/`close`, `WriteGate::admits`). A freeze that cannot cut within 30 s fails (Abort(FreezeFailed), gates reopen); it never proceeds past a flush in flight.

The cache has a second gate of the same kernel type, the flush gate (`WriteCache::flush_gate`, `handoff_phase::flush_enter`): every path that PUTs to the store (`flush_dirty_inner`, which both the background `flush_packs` and the snapshot/drain `flush_until_no_skips` call; `flush_to_s3`; `snapshot_owned`; `sync_manifest`; the attach stamp) holds a guard from it. `prepare_snapshot` cuts the flush gate before HELLO_ACK. `freeze_all` rechecks the cut with the write gate. The successor starts with its flush gate frozen. So the predecessor issues no PUT and runs no rotation once PREDS_DEAD is sent (`thm_no_put_after_preds_dead`).

The successor adopts each export, ublk or NBD, only after `HandoffCoordinator::takeover_exports`: WAL tail replay, flush-file recovery (the cold open's copy-back, from the `.meta` and WAL on disk: repo `ARCHITECTURE.md`, Crash Recovery; the successor writes no `.meta` while warming), manifest reload, and `handoff_phase::takeover_verdict` (the replay reached the snapshot's `last_wal_seq`; the manifest is the store's, or absent while the warmed one is empty). A refusal fails the takeover; the predecessor revives. An export whose cache is superseded (another node attached: `cache_loss::superseded`, repo `ARCHITECTURE.md`) is not seized: the successor leaves it fenced. Every export the takeover leaves fenced (superseded, a newer token, or a head written between the read and the seize) has its unpublished blocks, counted after the WAL tail replay, added to `glidefs_superseded_dropped_blocks_total` and logged at ERROR (`ExportRouter::report_stranded`): they can never be published. The later close does not count them again. The head reads of adoption and takeover are given up after 10 s (`HEAD_READ_WAIT`), inside the predecessor's `ready_wait` and `alive_wait`; the store client's own bound (request timeout 300 s by default) is past both. The fencing token travels in `ExportSnapshot` (`generation`, `lease_revision`; protocol version 2) so the successor commits under the predecessor's token.

**What the snapshot does not list.** The snapshot holds the export map only, so a volume the predecessor was still detaching (closing or stranded) or had withheld is not in it. After COMMIT the successor takes up every directory that owes the node's volumes (`ExportRouter::take_up_unlisted`, repo `ARCHITECTURE.md`, "What a node owes for a volume"), so a repeated `DELETE` publishes before it answers Ok.

**The head holds the token, and the successor reads it** (`fence_kernel::adopt_seed`, Verus `thm_a_handoff_seed_follows_the_head`). In `adopt_snapshot` the successor reads each listed volume's head from the store and compares its token with the snapshot's. Equal: it holds the token. Head higher: another node took the volume, and tokens never fall, so no process here writes it again. The successor serves it fenced (reads answer, writes are refused, nothing is committed), as a restart would, and the rest of the handoff goes on: aborting would not give the predecessor the volume back, and would keep the node from ever upgrading while that export stays. `takeover_exports` applies the same verdict to a head that moved after adoption. Head lower (a token the head never held), head absent, or a head that cannot be read (a failed read, or none in 10 s): the successor sends Abort, whose `ExportMismatch` names each refused volume and its cause (the first 16, then a count), and the predecessor keeps serving. A volume's token is never taken from a manifest body's `generation`: no head commit writes it. Manifest bodies' `generation` is read elsewhere: a base manifest (`bases/{name}`) carries its bless's lease there, which `ContentStore::publish_manifest` compares when its conditional PUT is refused (and reports in `ManifestFenced`) and the collector reads for that base's markers. The export-set fence means the predecessor cannot re-attach at a new token during a handoff, so a higher head token is never its own.

### Revival path (successor crashes after PREDS_DEAD)

```
  P: PREDS_DEAD sent; awaiting ALIVE
      │
      ├── socket EOF / error / timeout after alive_wait (60 s)
      │
      ├── kill + reap the successor (it may be replaying the WAL tail)
      │
      ├── revive_after_failed_handoff() with the gates still cut
      │   recover_quiesced_devices() — reattaches QUIESCED devices to P's own router
      │
      └── on success unfreeze_all() (gate_after) → RevivedFromFailedHandoff; SERVING
          on failure the gates stay cut → NotServed
```

### After `NotServed`: how the node gets back to serving

`NotServed` keeps the export set fenced. The successor may still hold a WAL slot even before cutover, or device recovery may have failed after cutover. The daemon logs at ERROR level (`handoff failed and this daemon is NOT serving its devices; exiting for operator action`), answers the `glidefs handoff` CLI with `F` and the reason (so a deploy gate fails), skips the drain (the flush gate is cut) and exits non-zero. The unit (`deploy/systemd/glidefs.service`: `Restart=on-failure`, `RestartSec=10`, `KillMode=mixed`, no start limit) then restarts it: `KillMode=mixed` SIGKILLs the rest of the cgroup, which kills an unreaped successor, and the cold start scans the kernel for QUIESCED ublk devices and runs `recover_quiesced_devices` against the device map and each export's `export.json` (`cli/server.rs`, "Recovering this node's exports from local device map"), replaying each WAL. A start that fails is tried again, 10 s later at first and at most 60 s apart, for as long as it fails (`StartLimitIntervalSec=0`).

What fires: the ERROR log line, the non-zero exit (the unit goes `failed`, `systemctl status`), and the CLI's non-zero exit. `glidefs_handoff_outcome_total{result="failed"}` is also incremented, but `handoff::metrics::render_prometheus` is not wired to any endpoint yet and the process exits right after, so no Prometheus metric or alert fires from this repo; an alert on `glidefs.service` entering `failed` is the platform's to add.

## Concepts & Terminology

| Term | What It Controls | NOT |
|---|---|---|
| **WARMING** | The window where S does all slow startup: foyer open, WAL replay, S3 prefetch, ExportRouter build. P serves I/O normally throughout. | Not the stall window — guests see no I/O impact here. |
| **freeze** | Per-export write gate (`gate.rs`, the proven `handoff_phase` kernel: `Serving` -> `Frozen` -> `Cut`). `freeze_all()` freezes every handler (no new write is admitted: `write`, `trim`, `write_zeroes` and the zero-copy entries wait at the gate, held not failed), cuts it once every write admitted before the freeze has completed, then fsyncs the WAL. PREDS_DEAD is sent only after every cut. A teardown (stop, detach, failed create) moves the same gate to the terminal `Closed` phase, which no unfreeze reopens (root `ARCHITECTURE.md`, the writer mark's Clear). Distinct from `freeze_in_progress`. | Not the same as the ublk QUIESCED state (a kernel concept). |
| **Warming phase** | P pauses checkpoints after taking the export-set fence and before sending HELLO_ACK. S opens caches in passive mode. | Device writes continue on P until `freeze_all()`. |
| **QUIESCED** | Kernel ublk device state after the predecessor drops its UblkServer. In-flight bios queue in the kernel; no userspace daemon is processing them. | Not a glidefs application state — it's a kernel ublk state machine value. |
| **CRH** (Cooperative Recovery Handoff) | The only implemented strategy. Uses `UBLK_F_USER_RECOVERY`: predecessor drops UblkServer, kernel QUIESCES devices, successor recovers via `START_USER_RECOVERY`+FETCH_REQ+`END_USER_RECOVERY`. | Not the same as crash recovery — CRH requires both processes to cooperate. |
| **PIOD** (Per-IO Daemon) | Reserved future strategy for kernel 6.16+. Per-tag daemon tracking eliminates the QUIESCED transition entirely. | Not implemented in any current build. |
| **ExportSnapshot** | The predecessor's in-memory export view transferred to S in HELLO_ACK: `(name, size_bytes, readonly, last_wal_seq, ublk_dev_id)`. S verifies its warmed router matches this set. | Not the full in-memory state — dirty blocks and pending S3 ops are not transferred; S rebuilds from disk. |
| **stall window** | The interval from P's `predecessor_cutover()` call through S's ALIVE send. Guest I/O is queued in the kernel (QUIESCED). | Not the full handoff duration (~500 ms); just the QUIESCED kernel window (~20–250 ms). |
| **listener fd inheritance** | P dups its bound NBD/HTTP listener fds and ships them via SCM_RIGHTS in HELLO_ACK. S uses these instead of calling `bind()` fresh — preserving in-flight TCP connections. | Not a future feature — fully implemented and active when listeners are registered. |

## Core Mechanism

### Protocol transport

Messages travel over an `AF_UNIX SOCK_SEQPACKET` socket at `/run/glidefs/handoff.sock`. SEQPACKET preserves message boundaries (no framing needed), delivers in-order, and supports ancillary `SCM_RIGHTS` data in the same call. Each message is bincode-serialized and fits in a 64 KiB receive buffer (handles ~1,000 exports at ~60 bytes/export + overhead).

**The export list arrives whole, at any size.** A node may hold `max_exports` (20,000) volumes and a datagram holds a few hundred of them. `HELLO_ACK` states how many there are and `Exports` messages follow until that many arrived; the successor adopts nothing before (`handoff_list_kernel::list_step`). `recv` cuts a datagram bigger than its buffer and says so only in `msg_flags`, so every receive goes through `fdpass::recv_msg`, where `MSG_TRUNC` or `MSG_CTRUNC` is an error (`handoff_list_kernel::datagram_whole`). Both happen while the predecessor is still warming the successor, before the freeze. Protocol version 5: a version 4 peer, either side, gets `Abort(VersionMismatch)` in answer to HELLO, so the first deploy of this release is a restart.

A separate byte-level control socket at `/run/glidefs/handoff.ctl.sock` accepts single-byte commands from `glidefs handoff` CLI and `POST /admin/handoff`: `H` (handoff), `D` (dry-run). Responses: `A` (accepted), `B` (busy), `U` (unsupported). This separates triggering from the handoff protocol itself.

After `A` the daemon keeps the connection open until the handoff has an outcome, then sends `K` (ok: handoff succeeded, or dry run passed) or `F` followed by the reason up to EOF (aborted, revived, or failed). `glidefs handoff` waits for it (`--timeout-secs`, default 300) and exits non-zero on `F`, on a timeout, or on EOF with no verdict (a daemon older than the CLI sends none). `POST /admin/handoff` reads only the `A` and hangs up; the handoff runs regardless. A real handoff that succeeds sends `K` just before the predecessor exits.

### Export-set fence

Before HELLO, S prepares the object store, the shared caches and an empty
router. P continues serving creates, deletes and resizes. A resize must
reopen the volume after detach, and purge must obtain both WAL slots.
Opening even a passive volume during this interval would prevent both.

1. API changes and boot recovery retries hold `ExportRouter::lifecycle`
   shared. At HELLO, P waits up to 30 seconds for the exclusive lock.
   A withheld export does not stop the handoff: S finds it by the device
   maps and attach ids after COMMIT, and serves it or withholds it with
   its own error. P aborts only for one S would not find
   (`ExportRouter::withheld_no_successor_finds`).
2. P closes flush admission and waits up to 30 seconds across all
   volumes for admitted flushes to finish. It then drains in-flight
   checkpoints and pauses truncation before sending HELLO_ACK. S opens
   exactly the listed volumes from the heads in the indicated pools.
   Only cold starts recover from device maps and static
   configuration. S checks the name, pool, actual device size, read-only
   state and writer token, then prefetches metadata before READY.
3. P retains the fence through cutover or abort. A returning predecessor
   releases it only after reaping S and reopening its own flush gates.
   An exiting predecessor keeps it until exit. Monitor `fence_held_ms`
   for the wait imposed on queued export changes.

Cold startup and purge acquire exclusive locks on both current lockfile
inodes. During handoff S holds the free slot while P owns the other.
`WalLease` checks the kernel's contended lock against S's direct parent
via `/proc/locks`. The PID recorded on disk is diagnostic only. Each
cache retains its slot across WAL replacement. These rules require
matching binaries and a shared view of the lock inodes and kernel locks.

The kernel-device integration cases `handoff_export_churn_warm_window_crh`,
`handoff_export_churn_frozen_crh`, `handoff_export_churn_resize_crh` and
`handoff_dry_run_outcome_crh` exercise both ublk transports. The resize
case writes a marker using direct
synchronous I/O immediately before HELLO and reads it from the successor.
Unit tests keep a flush admitted until the protocol is waiting, then
cover a withheld boot retry, an unreaped child and a mismatched size.
The lock decision model assumes accurate inode and kernel ownership observations.

### WAL tail replay

S's WARMING-time `WriteCache::open` reads the WAL up to the point-in-time of that open. P continues appending through PREDS_DEAD. After receiving PREDS_DEAD, before calling `recover_devices_by_id`, S calls `replay_wal_tail()` per export to absorb entries added since WARMING. This keeps S's `state_map` consistent with what P actually persisted — otherwise S would serve stale block→chunk mappings.

### Listener fd inheritance

At HELLO_ACK time, P snapshots its `ListenerRegistry` (populated at daemon start by each `start_*_server` task), dups every fd with `F_DUPFD_CLOEXEC`, and sends the duplicates as SCM_RIGHTS ancillary data alongside HELLO_ACK. The `listener_kinds` field in HELLO_ACK tags each fd with its type (`NbdTcp(addr)`, `NbdUnix`, `HttpApi`). S reconstructs an `InheritedFds` map from the kinds+fds pair, then passes each fd to the corresponding server constructor instead of calling `bind()`. Clients see no RST. If kinds/fds counts mismatch (dup failure), S falls back to `bind()` silently.

### WAL flock parent-process whitelist

`Wal::open` holds a cross-process `flock` on the WAL lockfile. During handoff S would normally fail to open the WAL because P holds the lock. The whitelist: if the lockfile's owning PID equals `getppid()`, the flock is accepted (handoff scenario). Third-party processes still get `EWOULDBLOCK`.

### CRH recovery parallelism

`recover_devices_by_id` issues `START_USER_RECOVERY`, FETCH_REQ, and `END_USER_RECOVERY` ioctls for each ublk device. These run 64-wide concurrently (`RECOVERY_CONCURRENCY = 64`). At 1,000-device density this hits the parallel ioctl floor, not a queuing ceiling. The stall window is dominated by the kernel's QUIESCED transition and ioctl latency, not by application work.

## State Machine

### Predecessor

```
SERVING
   │
   SIGHUP / handoff trigger
   │
   ├── bind socket, fork+exec successor
   │
   WAITING_HELLO
   │
   ├── timeout (warming + ready_wait) ──► Aborted{timeout}; unfreeze; SERVING
   ├── recv Hello
   │     version mismatch ──────────────► send Abort, Aborted; unfreeze; SERVING
   │     no common strategy ────────────► send Abort, Aborted; unfreeze; SERVING
   │
   ├── fence changes, drain flushes, pause truncation
   ├── send HelloAck + SCM_RIGHTS fds
   │
   WAITING_READY
   │
   ├── timeout (ready_wait) ───────────► Aborted{timeout}; unfreeze; SERVING
   ├── recv Abort ─────────────────────► Aborted{successor reason}; unfreeze; SERVING
   ├── recv Ready (dry_run=true) ──────► send Abort(dry-run-complete); SERVING
   ├── recv Ready
   │
   ├── freeze_all() ──── failure ──────► send Abort(FreezeFailed); unfreeze; SERVING
   │
   FROZEN
   │
   ├── send Cutover
   ├── predecessor_cutover() ─ failure ► revive_after_failed_handoff(); unfreeze
   │                                     RevivedFromFailedHandoff; SERVING
   ├── send PredsDead
   │
   WAITING_ALIVE (alive_wait = 60 s)
   │
   ├── socket error / EOF ─────────────► revive; unfreeze; RevivedFromFailedHandoff
   ├── timeout ────────────────────────► revive; unfreeze; RevivedFromFailedHandoff
   ├── recv Abort ─────────────────────► revive; unfreeze; RevivedFromFailedHandoff
   ├── recv Alive{recovered_count}
   ├── send Commit ── failure ─────────► reap; revive; unfreeze; RevivedFromFailedHandoff
   │
   ├── set_all_caches_freeze(false)
DEAD (exit 0)                        Succeeded
```

| From | Event | To | Guard | What Actually Happens |
|---|---|---|---|---|
| SERVING | SIGHUP / CLI | WAITING_HELLO | — | socket bound, successor forked |
| WAITING_HELLO | recv Hello | WAITING_READY | version match, common strategy, export-set fence taken | Warming phase applied to the final set, HelloAck (final snapshot) + SCM_RIGHTS listener fds sent |
| WAITING_HELLO | fence not taken in 30 s | SERVING | — | Abort(Other) sent; a create or remove is stuck |
| WAITING_HELLO | timeout / bad version | SERVING | — | Abort sent; freeze cleared |
| WAITING_READY | recv Ready (dry_run=false) | FROZEN | — | `freeze_all()` called (blocks writes, fsyncs WALs) |
| WAITING_READY | recv Abort / timeout | SERVING | successor reaped | Flush gates reopened, export fence released |
| WAITING_READY | failed abort or dry run | EXIT | successor cannot be reaped | NotServed, fence retained |
| FROZEN | freeze_all OK | FROZEN | — | Cutover sent; `predecessor_cutover()` drops UblkServer → QUIESCED |
| FROZEN | freeze fails | SERVING | — | Abort(FreezeFailed); `unfreeze_all()` |
| FROZEN | cutover fails | SERVING | — | `revive_after_failed_handoff()` + unfreeze |
| WAITING_ALIVE | recv Alive | DEAD | COMMIT delivered | COMMIT sent (the successor releases its gates), `set_all_caches_freeze(false)`; exit 0 |
| WAITING_ALIVE | recv Alive, COMMIT send fails | SERVING | — | `Failed::CommitSend`: reap, `revive_after_failed_handoff()` + unfreeze; RevivedFromFailedHandoff (the successor held its gates: it acknowledged nothing) |
| WAITING_ALIVE | error / timeout / Abort | SERVING | — | `revive_after_failed_handoff()` + unfreeze; RevivedFromFailedHandoff |

### Successor

```
STARTED (--handoff-from <socket>)
   │
   ├── prepare empty router and shared caches
   ├── connect to handoff socket
   ├── send Hello{version, caps, pid, dry_run}
   ├── recv HelloAck + SCM_RIGHTS fds
   │     version mismatch ──────────────► exit with error
   │     recv Abort ────────────────────► exit with error
   │
   ├── adopt_snapshot(): router := exactly the listed exports
   │     open each head at its listed pool
   │     replay WAL and prefetch chunk metadata
   │     cannot warm one ────────────────► send Abort(ExportMismatch); exit
   │
   ├── send Ready
   │
   ├── recv Cutover
   │     recv Abort ─────────────────────► exit (P staying SERVING)
   │
   ├── recv PredsDead
   │
   ├── replay_wal_tail() per export
   ├── recover_devices_by_id() (64-wide parallel CRH ioctls)
   │
   ├── send Alive{recovered_count}
   │
   ├── set_freeze_in_progress(false)
   ├── bind or inherit listeners (from InheritedFds)
SERVING
```

| From | Event | To | Guard | What Actually Happens |
|---|---|---|---|---|
| WARMING | recv HelloAck | POST_WARMING | version matches | `adopt_snapshot()`: router made equal to the listed exports |
| POST_WARMING | an export cannot be warmed | EXIT | — | Abort(ExportMismatch) sent; successor exits |
| POST_WARMING | exports OK | READY_SENT | — | Ready sent |
| READY_SENT (dry_run) | recv Abort(dry-run-complete) | EXIT | — | Successor exits cleanly; P stays SERVING |
| READY_SENT | recv Cutover then PredsDead | TAKING_OVER | — | `replay_wal_tail()`; then `recover_devices_by_id()` |
| TAKING_OVER | recovery OK | SERVING | — | Alive{count} sent; listeners bound/inherited |
| TAKING_OVER | recovery fails | EXIT | — | Error logged; P detects via socket EOF → revival |

## Why It Behaves This Way

### Checkpoint ordering

S opens no volume until it receives HELLO_ACK. Closing admission alone
leaves a race. A flush may have already rotated the data file when S
reads a bitmap that still names blocks in the old file. If the flush
then commits and retires that file, the bitmap can direct reads to
unwritten offsets in the new file. P must finish the rotation and pause
checkpoint truncation before sending HELLO_ACK. Truncating a WAL between S's first open
and the final freeze could remove entries needed by `replay_wal_tail`.

### Why the predecessor's ExportRouter survives past `predecessor_cutover()`

`predecessor_cutover()` calls `take_ublk_server()`, not "destroy the router." The handlers, WAL references, and block-state metadata all stay alive in P's process. If S crashes after PREDS_DEAD, P calls `revive_after_failed_handoff()` against its own still-alive router — `recover_quiesced_devices()` reattaches the QUIESCED devices to P. Without this, the devices would stay in QUIESCED indefinitely (or until the kernel times them out), hanging all guest I/O.

### Why drain is skipped on successful handoff

Normal shutdown drains dirty blocks to S3. After handoff, S inherits the same on-disk state (same foyer SSD, same WAL). Re-draining would re-upload blocks S already has. On the `file://` test backend it hangs (manifest sync is unsupported). The skip is safe: pack uploads are content-addressed (re-upload is idempotent), manifest writes use ETag preconditions (no double-overwrite), orphan packs are reclaimed by `glidefs gc`.

### Why the protocol uses SEQPACKET, not STREAM or DGRAM

SEQPACKET preserves message boundaries (like DGRAM) while providing a connected, ordered, reliable session (like STREAM). The handoff protocol is a strict request/response sequence — boundaries matter for bincode framing, ordering matters for the state machine, and SCM_RIGHTS fd passing requires a connected socket. DGRAM has a lower MTU and no connection semantics. STREAM requires manual framing.

### Why capabilities are intersected, not version-gated

Strategy capabilities (CRH, PIOD) evolve independently of the wire format. Bumping `PROTOCOL_VERSION` for every new strategy would force simultaneous predecessor+successor upgrades. Instead, both advertise their capabilities and take the intersection. A v1+CRH predecessor handoffs cleanly to a v1+CRH+PIOD successor (result: CRH). A breaking wire format change (non-extensible) bumps the version and aborts explicitly.

### Why `replay_wal_tail` runs after PREDS_DEAD, not after CUTOVER

Between S's WARMING-time `WriteCache::open` and P's `PredsDead`, P continues appending to the WAL. `replay_wal_tail` absorbs those entries. It must run after PREDS_DEAD (P has stopped appending) but before `recover_devices_by_id` (so S's state_map matches what P persisted before the last write). Running it at CUTOVER would be too early — P can still append between CUTOVER and PREDS_DEAD.

## Trust Boundaries

**What the handoff protocol checks (aborts if invalid):**

- Protocol version must be exactly `PROTOCOL_VERSION = 5` (both directions)
- Negotiated capabilities must include at least one common strategy
- Successor's warmed router must contain every export named in `ExportSnapshot`
- A contended WAL slot must belong to the passive successor’s direct parent
- Tail replay must reach the snapshot’s `last_wal_seq` before takeover

**What passes through unchecked:**

- Successor binary identity: P execs whatever path is configured; no signature check
- Successor PID in HELLO: logged only; P doesn't verify it matches the forked child
- Listener fd count vs `listener_kinds` length: mismatch triggers a warn+rebind, not an abort

**Security posture:**

The handoff socket is created at `/run/glidefs/handoff.sock` (mode 0600, owned by the daemon user). Only a process running as the same user can connect. The successor checks the kernel flock owner. That check protects WAL ownership and does not authenticate the control socket peer.

## Package Structure

| File | What It Does |
|---|---|
| `mod.rs` | Module entry point. Re-exports `run_predecessor`, `run_successor`, protocol constants. |
| `protocol.rs` | Bincode-serialized `HandoffMessage` enum, `ExportSnapshot`, `Capabilities`, `AbortReason`, `HandoffTimeouts`. Wire format for the SEQPACKET socket. Also defines the 1-byte CTL wire protocol. |
| `predecessor.rs` | Predecessor state machine (`run_predecessor`). Drives the handoff from SIGHUP through Succeeded / Aborted / RevivedFromFailedHandoff. Handles freeze, cutover, revival. |
| `successor.rs` | Successor state machine (`run_successor`). Connects to the handoff socket, drives protocol exchange, calls `strategy_takeover`. Returns `TakeoverResult` with router + inherited fds. |
| `strategy/mod.rs` | `CutoverStrategy` trait. `PredecessorCutoverCtx` and `SuccessorTakeoverCtx` carry per-call state. `select()` picks the strategy for the running kernel. |
| `strategy/crh.rs` | `CrhStrategy` — the only active implementation. Predecessor: `take_ublk_server()`. Successor: `recover_handoff_devices()` with 64-wide parallelism. |
| `strategy/piod.rs` | Placeholder for future `PiodStrategy` (kernel 6.16+, `UBLK_F_PER_IO_DAEMON`). Not implemented. |
| `listener_registry.rs` | `ListenerRegistry` (predecessor side: `register`/`snapshot`). `InheritedFds` (successor side: `from_kinds_and_fds`/`take`). Used for SCM_RIGHTS listener inheritance. |
| `fdpass.rs` | `sendmsg_with_fds` and `recvmsg_with_fds`. Wraps `sendmsg(2)`/`recvmsg(2)` to attach/extract `SCM_RIGHTS` ancillary data. Max 64 fds per call. Also `send_msg`/`recv_msg`, the only send and receive of the handoff socket, and `send_exports`/`recv_exports`. |
| `metrics.rs` | Atomic counters per outcome kind. Stall histogram (cumulative, Prometheus conventions). `render_prometheus()` for future HTTP exposure. |
| `fault.rs` | Test fault injection (`--features test-fault-injection`). Reads `GLIDEFS_INJECT_FAILURE` env var; panics the process at named injection points to simulate crashes. |

## Configuration

| Parameter | Default | What It Controls |
|---|---|---|
| `HandoffTimeouts.warming` | 120 s | Upper bound for S to finish WARMING. P uses this as part of the accept/HELLO timeout. Increase for large caches on slow S3. |
| `HandoffTimeouts.ready_wait` | 180 s | Max time P waits for READY after HelloAck. Combined with `warming` for the outer connect timeout. |
| `HandoffTimeouts.cutover_wait` | 30 s | Max time S waits for CUTOVER after READY, and for PREDS_DEAD after CUTOVER. |
| `HandoffTimeouts.alive_wait` | 60 s | Max time P waits for ALIVE after PREDS_DEAD before triggering revival. Set generously to absorb slow device recovery at high cardinality. |
| `HandoffTimeouts.commit_wait` | 30 s | Max time S waits for COMMIT after sending ALIVE; on expiry S exits with its gates held and P (which never got to send COMMIT) revives. |
| `fdpass::DATAGRAM_BYTES` | 64 KiB | Receive buffer: no message is larger. The export list is split into `Exports` messages of 32 KiB, so it does not bound the node's exports. |
| Handoff socket path | `/run/glidefs/handoff.sock` | `AF_UNIX SOCK_SEQPACKET` socket for the two-process protocol. Configurable via CLI `--handoff-socket`. |
| CTL socket path | `/run/glidefs/handoff.ctl.sock` | Byte-command socket for triggering handoff without SIGHUP. |

## Failure Modes

| Failure | What Actually Happens | Recovery |
|---|---|---|
| Successor binary not found or fails to exec | `spawn_successor` returns Err; predecessor logs and stays SERVING; freeze cleared | No handoff; operator retries after fixing binary path |
| Successor times out connecting | accept timeout fires; `Aborted{timeout}`; freeze cleared | Predecessor stays SERVING; stale socket removed on next attempt |
| Version mismatch (old P / new S or vice versa) | P sends Abort(VersionMismatch), returns Aborted; freeze cleared | No handoff; operator must align versions |
| S cannot adopt an export P lists (no head, unreadable or silent head, another size or token) | S sends Abort(ExportMismatch) naming volume and cause; P returns Aborted; freeze cleared | No handoff; fix what the cause names |
| A volume S serves fenced holds unpublished writes | `glidefs_superseded_dropped_blocks_total` rises and an ERROR log names the volume and count | Those writes can never be published; the handoff goes on |
| Export created or removed while S warms | Not a failure: P fences the export set at HELLO and S adopts the snapshot | None |
| S crashes during WARMING (before READY) | P hits READY timeout; Aborted; freeze cleared | Predecessor stays SERVING uninterrupted |
| S sends Abort(WarmingFailed) | P receives Abort, returns Aborted; freeze cleared | Predecessor stays SERVING; inspect successor logs |
| `freeze_all()` fails (WAL fsync error) | P sends Abort(FreezeFailed), calls `unfreeze_all()` | Predecessor stays SERVING; investigate WAL/disk |
| Predecessor cutover fails | P detects error; calls `revive_after_failed_handoff()`; `unfreeze_all()` | `RevivedFromFailedHandoff` — brief stall, no I/O errors if revival succeeds |
| S crashes after PREDS_DEAD (before ALIVE or COMMIT) | Socket EOF; P calls `revive_after_failed_handoff()` + unfreeze | `RevivedFromFailedHandoff` — P reattaches QUIESCED devices and resumes |
| ALIVE timeout (S hung in recovery) | alive_wait (60 s) expires; P kills and reaps S, reopens the gates, then calls `revive_after_failed_handoff()` | Same as above; S is dead before P serves again |
| COMMIT send fails after ALIVE | `Failed::CommitSend`: P reaps S, revives, unfreezes; S held every gate, so it acknowledged no write | `RevivedFromFailedHandoff`, no write lost |
| No COMMIT reaches S (P died or hung after ALIVE) | `commit_wait` expires or EOF: S keeps its gates held and exits | Nothing is served until the supervisor's cold restart replays the WALs |
| `revive_after_failed_handoff()` fails, or S cannot be reaped after PREDS_DEAD | `NotServed`: gates stay cut, ERROR log "NOT serving its devices", control-socket verdict `F...`, daemon exits non-zero | See "After `NotServed`" below |
| Revival counts a still-LIVE device as missing | `revive_after_failed_handoff` compares the exports' devices with the ones `recover_quiesced_devices` brought back; a device that never went QUIESCED (still live) is not "brought back", so it counts as missing | Fails closed: a false `NotServed` (gates cut, daemon exits for operator action), never a false "serving" |
| Listener fd count mismatch in HelloAck | S logs warn, uses `InheritedFds::default()` | S calls `bind()` fresh; clients see 1 RST per listener, then reconnect |

## Observed Performance

Single ublk device, 4K random write under `fio --verify=crc32c`:

| Metric | Result |
|---|---|
| Total handoff (SIGHUP → predecessor exit) | ~500 ms |
| Kernel stall (CUTOVER → ALIVE) | ~250 ms |
| p50 write latency during handoff | 20 µs |
| p99 write latency during handoff | 42 µs |
| p99.9 write latency during handoff | 261 µs |
| p99.99 write latency during handoff | 3.2 ms |
| Worst single I/O during handoff | 197 ms |
| fio errors | 0 |
| crc32c verify failures | 0 |

## Fault Injection Grid (verified)

| Inject point | Predecessor outcome | Post-fio result |
|---|---|---|
| `s_crash_after_warming` | stays SERVING (Abort before READY) | 0 errors, 0 corrupt |
| `s_crash_after_ready` | RevivedFromFailedHandoff | 0 errors, 0 corrupt |
| `s_crash_after_cutover` | RevivedFromFailedHandoff via `recover_quiesced_devices` | 0 errors, 0 corrupt |

## Known Limitations

- **`handoff_sequential_50_crh` / `handoff_multi_export_5_crh` stress failures**: 50 sequential handoffs or 5-export parallel handoffs under continuous fio write+verify produce occasional `bad magic header 0` verify failures in the first ~10 s. The handoff protocol completes correctly each time — WAL tail-replay fires and replays thousands of entries per handoff. The race is in in-flight ublk-bio handling during the QUIESCED → reissue kernel transition, not in the userspace state machine.
- **PIOD strategy**: not implemented. Kernel 6.16+ with `UBLK_F_PER_IO_DAEMON` would eliminate the QUIESCED transition, reducing the stall floor to sub-millisecond. The wire protocol has an extension point (`StrategyMsg`, `Capabilities.piod`). See `strategy/piod.rs` for the implementation guide.
- **Dry-run mode**: successor performs full WARMING through READY, then P sends Abort(dry-run-complete). Successor exits cleanly. Useful for canary validation (`glidefs handoff --dry-run`), which waits for the outcome and exits non-zero with the reason on stderr if the handoff would abort.
