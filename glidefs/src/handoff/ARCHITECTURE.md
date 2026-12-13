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
   ├── set_all_caches_freeze(true) ◄─── freeze starts here, not at CUTOVER
   │   (prevents WAL truncate race during entire WARMING window)
   │
   ├── bind /run/glidefs/handoff.sock
   ├── fork+exec glidefs --handoff-from <sock> --config <path>
   │                                          │
   │                              connect to handoff.sock
   │   ◄── HELLO {version=1, caps, pid} ──────┤
   │                                          │
   ├── HELLO_ACK {version, caps, strategy,    │
   │   exports[], listener_kinds[]}           │   WARMING:
   │   + SCM_RIGHTS: dup'd listener fds ─────►│     open foyer
   │                                          │     replay WAL
   │                                          │     build ExportRouter
   │                                          │     prefetch S3 metadata
   │                                          │     pause schedulers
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
   │                                          │     recover_devices_by_id()
   │                                          │       START_USER_RECOVERY ioctl
   │                                          │       FETCH_REQ per tag (×64 parallel)
   │                                          │       END_USER_RECOVERY ioctl
   │   ◄── ALIVE {recovered_count} ───────────┤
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

An ALIVE timeout no longer leaves a slow successor replaying beside the revived predecessor. A zero-copy write counts as in flight while it holds the data file's rotation gate (`BlockHandler::cut_for_handoff`); the zero-copy entries check the gate under that guard. A freeze that cannot cut within 30 s fails (Abort(FreezeFailed), gates reopen); it never proceeds past a flush in flight.

The cache has a second gate of the same kernel type, the flush gate (`WriteCache::flush_gate`, `handoff_phase::flush_enter`): every path that PUTs to the store (`flush_dirty_inner`, which both the background `flush_packs` and the snapshot/drain `flush_until_no_skips` call; `flush_to_s3`; `snapshot_owned`; `sync_manifest`; the attach stamp) holds a guard from it. `set_all_caches_phase` freezes it for every phase but Idle, `freeze_all` cuts it with the write gate, and the successor's starts frozen. So the predecessor issues no PUT and runs no rotation once PREDS_DEAD is sent (`thm_no_put_after_preds_dead`).

The successor adopts each export, ublk or NBD, only after `HandoffCoordinator::takeover_exports`: WAL tail replay, flush-file recovery, manifest reload, and `handoff_phase::takeover_verdict` (the replay reached the snapshot's `last_wal_seq`; the manifest is the store's, or absent while the warmed one is empty). A refusal fails the takeover; the predecessor revives. The snapshot's token is adopted only when it equals the store's (`fence_kernel::adopt_seed`). The fencing token travels in `ExportSnapshot` (`generation`, `lease_revision`; protocol version 2) so the successor syncs under the predecessor's token.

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

`NotServed` means the predecessor holds its gates cut because the successor may still be replaying (or the devices did not come back). The daemon logs at ERROR level (`handoff failed and this daemon is NOT serving its devices; exiting for operator action`), answers the `glidefs handoff` CLI with `F` and the reason (so a deploy gate fails), skips the drain (the flush gate is cut) and exits non-zero. The unit (`deploy/systemd/glidefs.service`: `Restart=on-failure`, `RestartSec=10`, `KillMode=mixed`, `StartLimitBurst=1` per 60 s) then restarts it: `KillMode=mixed` SIGKILLs the rest of the cgroup, which kills an unreaped successor, and the cold start scans the kernel for QUIESCED ublk devices and runs `recover_quiesced_devices` against the device map and each export's `export.json` (`cli/server.rs`, "Recovering this node's exports from local device map"), replaying each WAL. If the restart lands inside a 60 s start-limit window of an earlier start, systemd refuses it (`start-limit-hit`): the unit stays `failed`, the devices stay QUIESCED and I/O to them stalls until an operator runs `systemctl reset-failed glidefs && systemctl start glidefs`. The unit's restart policy is unchanged by this fix.

What fires: the ERROR log line, the non-zero exit (the unit goes `failed`, `systemctl status`), and the CLI's non-zero exit. `glidefs_handoff_outcome_total{result="failed"}` is also incremented, but `handoff::metrics::render_prometheus` is not wired to any endpoint yet and the process exits right after, so no Prometheus metric or alert fires from this repo; an alert on `glidefs.service` entering `failed` is the platform's to add.

## Concepts & Terminology

| Term | What It Controls | NOT |
|---|---|---|
| **WARMING** | The window where S does all slow startup: foyer open, WAL replay, S3 prefetch, ExportRouter build. P serves I/O normally throughout. | Not the stall window — guests see no I/O impact here. |
| **freeze** | Per-export write gate (`gate.rs`, the proven `handoff_phase` kernel: `Serving` -> `Frozen` -> `Cut`). `freeze_all()` freezes every handler (no new write is admitted: `write`, `trim`, `write_zeroes` and the zero-copy entries wait at the gate, held not failed), cuts it once every write admitted before the freeze has completed, then fsyncs the WAL. PREDS_DEAD is sent only after every cut. Distinct from `freeze_in_progress`. | Not the same as the ublk QUIESCED state (a kernel concept). |
| **freeze_in_progress** | A WriteCache flag set from SIGHUP through end-of-handoff (success or revival). Prevents flush_scheduler from calling `wal.truncate()`. | Not the write-blocking freeze — that's `freeze_all()` called after READY. |
| **QUIESCED** | Kernel ublk device state after the predecessor drops its UblkServer. In-flight bios queue in the kernel; no userspace daemon is processing them. | Not a glidefs application state — it's a kernel ublk state machine value. |
| **CRH** (Cooperative Recovery Handoff) | The only implemented strategy. Uses `UBLK_F_USER_RECOVERY`: predecessor drops UblkServer, kernel QUIESCES devices, successor recovers via `START_USER_RECOVERY`+FETCH_REQ+`END_USER_RECOVERY`. | Not the same as crash recovery — CRH requires both processes to cooperate. |
| **PIOD** (Per-IO Daemon) | Reserved future strategy for kernel 6.16+. Per-tag daemon tracking eliminates the QUIESCED transition entirely. | Not implemented in any current build. |
| **ExportSnapshot** | The predecessor's in-memory export view transferred to S in HELLO_ACK: `(name, size_bytes, readonly, last_wal_seq, ublk_dev_id)`. S verifies its warmed router matches this set. | Not the full in-memory state — dirty blocks and pending S3 ops are not transferred; S rebuilds from disk. |
| **stall window** | The interval from P's `predecessor_cutover()` call through S's ALIVE send. Guest I/O is queued in the kernel (QUIESCED). | Not the full handoff duration (~500 ms); just the QUIESCED kernel window (~20–250 ms). |
| **listener fd inheritance** | P dups its bound NBD/HTTP listener fds and ships them via SCM_RIGHTS in HELLO_ACK. S uses these instead of calling `bind()` fresh — preserving in-flight TCP connections. | Not a future feature — fully implemented and active when listeners are registered. |

## Core Mechanism

### Protocol transport

Messages travel over an `AF_UNIX SOCK_SEQPACKET` socket at `/run/glidefs/handoff.sock`. SEQPACKET preserves message boundaries (no framing needed), delivers in-order, and supports ancillary `SCM_RIGHTS` data in the same call. Each message is bincode-serialized and fits in a 64 KiB receive buffer (handles ~1,000 exports at ~60 bytes/export + overhead).

A separate byte-level control socket at `/run/glidefs/handoff.ctl.sock` accepts single-byte commands from `glidefs handoff` CLI and `POST /admin/handoff`: `H` (handoff), `D` (dry-run). Responses: `A` (accepted), `B` (busy), `U` (unsupported). This separates triggering from the handoff protocol itself.

After `A` the daemon keeps the connection open until the handoff has an outcome, then sends `K` (ok: handoff succeeded, or dry run passed) or `F` followed by the reason up to EOF (aborted, revived, or failed). `glidefs handoff` waits for it (`--timeout-secs`, default 300) and exits non-zero on `F`, on a timeout, or on EOF with no verdict (a daemon older than the CLI sends none). `POST /admin/handoff` reads only the `A` and hangs up; the handoff runs regardless. A real handoff that succeeds sends `K` just before the predecessor exits.

### Export-set fence

The successor builds its router from the node's device maps, then sends HELLO, and the predecessor snapshots its exports for HELLO_ACK. Warming takes seconds to tens of seconds; the predecessor keeps serving `PUT` and `DELETE /api/exports/{name}` throughout. Left alone, an export created in that time is missing from the successor (an abort at best; at worst a live ublk device no handler claims), and one removed in it is warmed on the successor and registered again by the serve loop.

So the export set is fenced, once, at the one moment that decides it:

- `ExportRouter::lifecycle` is a `RwLock`. `PUT` (create/attach/resize) and `DELETE` hold it shared for their whole run, so an export is created with its head (which holds its definition) written and its device registered, or not at all.
- On HELLO the predecessor takes it exclusive (`fence_export_set`, 30 s; if a create or remove is stuck longer, the handoff aborts and the predecessor serves on). It then re-applies the Warming phase to every cache (exports created since the handoff began missed it, and a checkpoint there would truncate the WAL the successor is about to open), and takes the snapshot. The snapshot is now final.
- The fence is held until the predecessor aborts or revives (released) or exits (never released, so a request queued behind it cannot run once the successor serves; its client sees a reset and retries against the successor).
- The successor makes its router equal the snapshot (`HandoffCoordinator::adopt_snapshot`) before it sends READY: a listed export it did not warm is warmed from its head, read at the pool the predecessor lists (`ExportSnapshot.pool`); a warmed export that is not listed is forgotten without writing anything (its local files are deleted too if `export.json` is gone, which means a purge); an export listed at a different size (resized) is forgotten and warmed again. Only an export it cannot warm at all is an `ExportMismatch`.

Why every crash point is safe. All the successor's work is in its own memory plus WAL/cache files it opens exactly as warming already does; nothing it does before PREDS_DEAD changes durable state, so a successor crash or abort leaves the predecessor serving (the fence is dropped with the abort). A predecessor crash drops the fence with the process and cold-start recovery runs as before. The window between the snapshot and the freeze needs nothing new: no export can appear or go, and writes to the listed exports are covered by the freeze and `replay_wal_tail` as before. Cost: a create or remove that arrives between HELLO and the end of the handoff waits for it (successor reconcile plus freeze plus cutover, normally a second or two), instead of running. No kernel models this transition, so there is nothing to add to a proof; the end-to-end tests below are the proof.

Proofs: `handoff_export_churn_warm_window_crh`, `handoff_export_churn_frozen_crh`, `handoff_dry_run_outcome_crh` in `tests/handoff_durability.rs`, run on both ublk transports in CI's kernel-devices job.

### Freeze-in-progress timing invariant

`set_all_caches_freeze(true)` is called **before** forking the successor — not at `freeze_all()`. Without this, a checkpoint firing between `WriteCache::open` (during S's WARMING) and `PREDS_DEAD` would call `wal.truncate()` and drop WAL entries that S's `replay_wal_tail` needs to pick up after `PREDS_DEAD`. The flag is cleared (`false`) only after the handoff fully completes or is aborted, so `flush_scheduler` can safely truncate again.

Two separate caches hold this flag simultaneously: P's (which still appends to the WAL during WARMING) and S's (which opens the same WAL file during WARMING, protected by the parent-process whitelist in `Wal::open`).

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
   ├── set_all_caches_freeze(true)
   ├── bind socket, fork+exec successor
   │
   WAITING_HELLO
   │
   ├── timeout (warming + ready_wait) ──► Aborted{timeout}; unfreeze; SERVING
   ├── recv Hello
   │     version mismatch ──────────────► send Abort, Aborted; unfreeze; SERVING
   │     no common strategy ────────────► send Abort, Aborted; unfreeze; SERVING
   │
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
   │
   ├── set_all_caches_freeze(false)
DEAD (exit 0)                        Succeeded
```

| From | Event | To | Guard | What Actually Happens |
|---|---|---|---|---|
| SERVING | SIGHUP / CLI | WAITING_HELLO | — | `set_all_caches_freeze(true)`, socket bound, successor forked |
| WAITING_HELLO | recv Hello | WAITING_READY | version match, common strategy, export-set fence taken | Warming phase re-applied; HelloAck (final snapshot) + SCM_RIGHTS listener fds sent |
| WAITING_HELLO | fence not taken in 30 s | SERVING | — | Abort(Other) sent; a create or remove is stuck |
| WAITING_HELLO | timeout / bad version | SERVING | — | Abort sent; freeze cleared |
| WAITING_READY | recv Ready (dry_run=false) | FROZEN | — | `freeze_all()` called (blocks writes, fsyncs WALs) |
| WAITING_READY | recv Abort / timeout | SERVING | — | freeze cleared; predecessor resumes normally |
| FROZEN | freeze_all OK | FROZEN | — | Cutover sent; `predecessor_cutover()` drops UblkServer → QUIESCED |
| FROZEN | freeze fails | SERVING | — | Abort(FreezeFailed); `unfreeze_all()` |
| FROZEN | cutover fails | SERVING | — | `revive_after_failed_handoff()` + unfreeze |
| WAITING_ALIVE | recv Alive | DEAD | — | `set_all_caches_freeze(false)`; exit 0 |
| WAITING_ALIVE | error / timeout / Abort | SERVING | — | `revive_after_failed_handoff()` + unfreeze; RevivedFromFailedHandoff |

### Successor

```
STARTED (--handoff-from <socket>)
   │
   ├── connect to handoff socket
   ├── WARMING (slow startup — all of it before we talk to P):
   │     open foyer cache
   │     replay WAL
   │     build ExportRouter (handlers for every export on this node's device maps)
   │     prefetch S3 chunk metadata
   │
   ├── send Hello{version, caps, pid, dry_run}
   ├── recv HelloAck + SCM_RIGHTS fds
   │     version mismatch ──────────────► exit with error
   │     recv Abort ────────────────────► exit with error
   │
   ├── adopt_snapshot(): router := exactly the listed exports
   │     listed, not warmed ─────────────► warm from its head (at the listed pool)
   │     warmed, not listed ─────────────► forget (write nothing)
   │     resized ────────────────────────► forget, warm again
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

### `freeze_in_progress` set at SIGHUP, not at `freeze_all`

The flag must cover the entire WARMING + READY-wait + freeze + cutover window. If the flush_scheduler fires a checkpoint between S's `WriteCache::open` and `freeze_all()`, it calls `wal.truncate()` — silently dropping entries S's `replay_wal_tail` is counting on. This manifests as `bad magic header 0` in fio verify. Setting the flag at SIGHUP is the only safe placement.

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

- Protocol version must be exactly `PROTOCOL_VERSION = 1` (both directions)
- Negotiated capabilities must include at least one common strategy
- Successor's warmed router must contain every export named in `ExportSnapshot`
- `WAL::open` parent-process whitelist: lockfile PID must equal `getppid()`

**What passes through unchecked:**

- `ExportSnapshot.last_wal_seq`: carried in HelloAck but not yet verified by S (debug-aid field; S doesn't abort on mismatch)
- Successor binary identity: P execs whatever path is configured; no signature check
- Successor PID in HELLO: logged only; P doesn't verify it matches the forked child
- Listener fd count vs `listener_kinds` length: mismatch triggers a warn+rebind, not an abort

**Security posture:**

The handoff socket is created at `/run/glidefs/handoff.sock` (mode 0600, owned by the daemon user). Only a process running as the same user can connect. The predecessor verifies the WAL flock via `getppid()` — a stray third process holding a valid cookie can't hijack the WAL.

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
| `fdpass.rs` | `sendmsg_with_fds` and `recvmsg_with_fds`. Wraps `sendmsg(2)`/`recvmsg(2)` to attach/extract `SCM_RIGHTS` ancillary data. Max 64 fds per call. |
| `metrics.rs` | Atomic counters per outcome kind. Stall histogram (cumulative, Prometheus conventions). `render_prometheus()` for future HTTP exposure. |
| `fault.rs` | Test fault injection (`--features test-fault-injection`). Reads `GLIDEFS_INJECT_FAILURE` env var; panics the process at named injection points to simulate crashes. |

## Configuration

| Parameter | Default | What It Controls |
|---|---|---|
| `HandoffTimeouts.warming` | 120 s | Upper bound for S to finish WARMING. P uses this as part of the accept/HELLO timeout. Increase for large caches on slow S3. |
| `HandoffTimeouts.ready_wait` | 180 s | Max time P waits for READY after HelloAck. Combined with `warming` for the outer connect timeout. |
| `HandoffTimeouts.cutover_wait` | 30 s | Max time S waits for CUTOVER after READY, and for PREDS_DEAD after CUTOVER. |
| `HandoffTimeouts.alive_wait` | 60 s | Max time P waits for ALIVE after PREDS_DEAD before triggering revival. Set generously to absorb slow device recovery at high cardinality. |
| `RECV_BUF_BYTES` | 64 KiB | Receive buffer per message. Limits effective max exports to ~1,000 (60 bytes/export). Hardcoded. |
| Handoff socket path | `/run/glidefs/handoff.sock` | `AF_UNIX SOCK_SEQPACKET` socket for the two-process protocol. Configurable via CLI `--handoff-socket`. |
| CTL socket path | `/run/glidefs/handoff.ctl.sock` | Byte-command socket for triggering handoff without SIGHUP. |

## Failure Modes

| Failure | What Actually Happens | Recovery |
|---|---|---|
| Successor binary not found or fails to exec | `spawn_successor` returns Err; predecessor logs and stays SERVING; freeze cleared | No handoff; operator retries after fixing binary path |
| Successor times out connecting | accept timeout fires; `Aborted{timeout}`; freeze cleared | Predecessor stays SERVING; stale socket removed on next attempt |
| Version mismatch (old P / new S or vice versa) | P sends Abort(VersionMismatch), returns Aborted; freeze cleared | No handoff; operator must align versions |
| S cannot warm an export P lists (head unreadable) | S sends Abort(ExportMismatch); P returns Aborted; freeze cleared | No handoff; fix the export's definition |
| Export created or removed while S warms | Not a failure: P fences the export set at HELLO and S adopts the snapshot | None |
| S crashes during WARMING (before READY) | P hits READY timeout; Aborted; freeze cleared | Predecessor stays SERVING uninterrupted |
| S sends Abort(WarmingFailed) | P receives Abort, returns Aborted; freeze cleared | Predecessor stays SERVING; inspect successor logs |
| `freeze_all()` fails (WAL fsync error) | P sends Abort(FreezeFailed), calls `unfreeze_all()` | Predecessor stays SERVING; investigate WAL/disk |
| Predecessor cutover fails | P detects error; calls `revive_after_failed_handoff()`; `unfreeze_all()` | `RevivedFromFailedHandoff` — brief stall, no I/O errors if revival succeeds |
| S crashes after PREDS_DEAD (before ALIVE) | Socket EOF; P calls `revive_after_failed_handoff()` + unfreeze | `RevivedFromFailedHandoff` — P reattaches QUIESCED devices and resumes |
| ALIVE timeout (S hung in recovery) | alive_wait (60 s) expires; P kills and reaps S, reopens the gates, then calls `revive_after_failed_handoff()` | Same as above; S is dead before P serves again |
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
