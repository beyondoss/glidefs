# ublk Architecture

Takes I/O commands from the Linux ublk kernel driver over io_uring, dispatches them to a `BlockHandler`, and commits results back to the kernel — exposing a `/dev/ublkbN` block device for each named export.

The userspace side is a fixed-size **worker pool**: queues from thousands of devices are multiplexed across `K = min(num_cpus, 32)` worker threads, each owning one io_uring and one async executor. There is no per-device thread — on either transport. The user-copy transport runs queues on these workers; the zero-copy transport runs them on a second, equally bounded set of workers paired with them (see [Zero-copy transport](#zero-copy-transport)).

## Data Flow

```
                        ┌─────────────────────────────────────────┐
                        │           Linux Kernel (ublk)           │
                        │                                         │
                        │  /dev/ublkbN ──► io_uring SQE (cmd) ──► │
                        │               ◄── io_uring CQE (result)─│
                        └─────────────────────────┬───────────────┘
                                                  │  cdev fd per device
                                                  │  (registered as fixed file)
                ┌─────────────────────────────────┴──────────────────────────────┐
                │                                                                │
   ┌────────────▼────────────┐                                     ┌─────────────▼─────────┐
   │     Worker thread 0     │   ...    K − 1 more like this  ...  │   Worker thread K−1   │
   │  ┌───────────────────┐  │                                     │  ┌─────────────────┐  │
   │  │ io_uring (shared) │  │                                     │  │   io_uring      │  │
   │  │  fixed-file table │  │                                     │  │  (independent)  │  │
   │  │  (sparse, 4096)   │  │                                     │  └─────────────────┘  │
   │  └───────────────────┘  │                                     │                       │
   │  ┌───────────────────┐  │                                     │   QueueExecutor       │
   │  │  QueueExecutor    │  │                                     │   65 536 task slots   │
   │  │   ├─ io_task(D0,Q1,T0)                                     │   (bitmap-driven)     │
   │  │   ├─ io_task(D0,Q1,T1)         each task slot belongs      │                       │
   │  │   ├─ io_task(D1,Q2,T0)         to one (device, queue, tag) │                       │
   │  │   └─ … hosted queues for many devices                      │                       │
   │  └───────────────────┘  │                                     │                       │
   └────────────┬────────────┘                                     └─────────────┬─────────┘
                │ async dispatch (futures suspend on tokio work)                 │
                └─────────────────────────┬──────────────────────────────────────┘
                                          ▼
                              ┌─────────────────────────┐
                              │     BlockHandler        │
                              │ (WriteCache / S3 /      │
                              │  local-SSD read/write)  │
                              └─────────────────────────┘
```

Cross-thread wakeup (per worker):

```
tokio runtime ──► TaskWaker::wake()
              ──► WakeupBits::set(idx)    [fetch_or on AtomicU64]
              ──► write(efd, 1)           [worker's eventfd]
              ──► io_uring PollAdd CQE    [unblocks io_uring_enter on the worker]
              ──► QueueExecutor::tick()   [polls all set bits]
```

Error paths:

```
AddQueue fails        ──► ready oneshot returns Err ──► add_device returns Err
I/O dispatch error    ──► negative errno to kernel ──► caller sees EIO/EINVAL/etc.
Daemon crash          ──► kernel transitions devices to QUIESCED
                       ──► next daemon recover_quiesced_devices() reattaches
Worker pool drop      ──► all io_uring fds close ──► kernel quiesces all attached devices
```

## Concepts & Terminology

| Term | What It Controls | NOT |
|------|------------------|-----|
| `UblkServer` | Lifecycle of all devices (add, recover, remove); owns the `WorkerPool`; persists export→ID mapping | Does not handle I/O — only control plane |
| `ZcPool` / ZC worker | Up to `K` lazily started threads, one per `WorkerPool` worker index, each owning one `DEFER_TASKRUN` io_uring that multiplexes the zero-copy queues placed on it | Not per queue or per device — a ZC queue is two table slots on a worker, not a thread |
| `WorkerPool` | A fixed set of `K` worker threads; routes per-queue messages to a worker | Not a thread-per-device pool — worker count is decoupled from device count |
| `Worker` | One OS thread, one io_uring, one `QueueExecutor`, one `EventFd`; hosts many queues from many devices | Not pinned to a device — it serves any queue routed to it |
| `WorkerRing` | `Rc<RefCell<IoUring<…>>>` shared inside one worker; sparse fixed-file table holds all hosted cdev fds | Not `Send` — pinned to its worker thread |
| `UblkDevice` | A data record of `{dev_id, dev_path, hosted_queues}`; lives in `UblkServer` | Not a thread — has none |
| `HostedQueue` | A single ublk queue (one `(dev, qid)`) installed inside a worker; owns its task-slot range | Not aware of other queues on the same worker |
| `QueueExecutor` | Single-threaded async executor inside a worker; polls futures when their bit is set | Not tokio — fully custom, no work stealing |
| `WakeupBits` | Runtime-sized atomic bitmask (`Box<[AtomicU64]>`); one bit per task slot | Not a queue — duplicates collapse (OR is idempotent) |
| `TaskWaker` | A worker-scoped waker carrying `(bits, idx, eventfd)`; wakes a single task slot | Not device-scoped — `idx` is global within the worker |
| `KernelFeatures` | Probed once at `UblkServer::new`: which ublk kernel features are available | Not per-device |
| `QUEUE_DEPTH` | 64 — max inflight I/Os per queue; also number of per-tag tasks | Not configurable at runtime |
| `IO_BUF_BYTES` | 512 KB — per-tag bounce buffer | Not the block size |
| `DeviceMode` | Whether to `Add` a fresh device or `Recover` an already-QUIESCED one | |

## Core Mechanism

### Worker pool

`K = min(host CPUs, 32)` worker threads are spawned at `UblkServer` construction, **partitioned across NUMA nodes**. `K` counts the NUMA topology's CPUs (`numa::worker_count`), never `available_parallelism`: that honours the cgroup `CPUQuota=` and sized a 72-CPU host at 2 workers (a hard 512-queue / 128-device ZC cap). Each worker:

1. Builds its own `io_uring` ring (`SINGLE_ISSUER`, sparse fixed-file table of `MAX_FIXED_FILES = 4096` slots).
2. Builds a `QueueExecutor` with a runtime-sized `WakeupBits` (`WORKER_WAKEUP_WORDS = 1024` → 65 536 task slots).
3. Owns one `EventFd` registered with the ring via `PollAdd`.
4. Is pinned to a CPU within its owning NUMA node via `sched_setaffinity`.
5. Sits in an event loop: drain the `mpsc::Receiver<WorkerMsg>` between executor ticks, then `io_uring_enter` until the next CQE or eventfd wake.

### NUMA partitioning

`SysfsTopology` probes `/sys/devices/system/node/online` + each node's `cpulist` once at startup. The pool divides workers as `per_node = max(1, K / num_nodes)` and spawns each node's slice pinned to that node's CPUs. On a single-socket host (the common dev case) this collapses to one node holding all workers — behavior identical to the pre-NUMA pool. On 2-socket AWS bare metal (i3.metal, i4i.metal, m6id.metal, etc.) each socket gets its own slice, and every worker's `io_uring` lives on the same socket as its CPU.

`UblkServer` resolves `cache_dir`'s backing NVMe NUMA node once via `numa::numa_node_for_path` (stat → `st_dev` → walk `/sys/dev/block/<major>:<minor>` for `device/numa_node`) and passes it as `preferred_node` on every `add_device` / `recover`. The pool's `worker_for(name, qid, preferred_node)`:

- If `preferred_node = Some(n)` and the topology knows node `n`: hash within that node's worker slice. Every io_uring submission stays socket-local to the NVMe.
- If `preferred_node = None` (single-node host, `numa_node = -1`, ZFS pool across sockets): hash across all workers globally — matches pre-NUMA behavior.

```
worker_idx = (FNV1a(export_name) ^ qid_seed(qid)) mod  workers_in_preferred_node
                                              (or)    total_workers
```

The `qid_seed` ensures a device's `nr_queues` queues land on distinct workers (so per-device parallelism is preserved) within whichever bucket is being indexed.

### Adding a queue (control plane → worker)

`UblkServer::add_device` does the entire control-plane sequence on one `spawn_blocking` thread (control-plane uring is thread-local), then for each `qid in 0..nr_queues`:

1. Allocate a contiguous task-slot range of size `QUEUE_DEPTH` in the chosen worker's `QueueExecutor`.
2. Send `WorkerMsg::AddQueue { dev, qid, handler, slot_base, ready }` over the mpsc channel.
3. The worker registers the device's cdev fd into the next free slot of its sparse fixed-file table (via `register_files_update`), constructs a `UblkQueue::new(qid, &dev, &worker_ring)`, calls `ctrl.configure_queue`, then spawns `QUEUE_DEPTH` `io_task(q, tag)` futures, each carrying a `TaskWaker { bits, idx: slot_base + tag, efd }`.
4. The worker replies via the `ready` oneshot. If the executor is at capacity (`SpawnError::AtCapacity`) the worker fails soft — no panic, the error is propagated back to the API caller.

### Per-tag I/O task

Each tag's persistent future loops until shutdown:

```
submit_io_prep_cmd(tag)        // tell kernel we're ready
loop {
    get_iod(tag)               // read command descriptor
    dispatch_io(op, ...)       // async: may suspend on tokio (S3, write cache)
    submit_io_commit_cmd(tag)  // commit result + fetch next (combined SQE)
}
```

`submit_io_commit_cmd` combines result commit and next-command fetch into one kernel round-trip.

When a future suspends on tokio work, its `TaskWaker` will be invoked from a tokio worker thread; that wake flips a bit in the worker's `WakeupBits` and writes the worker's eventfd, which unblocks the worker's `io_uring_enter`.

### Wakeup path

Single mechanism — every waker always signals the eventfd by construction:

1. `TaskWaker::wake()` sets bit `idx` in the worker's `WakeupBits` via `fetch_or` (lock-free, O(1)).
2. Writes `1` to the worker's eventfd.

The eventfd is registered with the worker's io_uring via `PollAdd`. The write produces a CQE, which unblocks `io_uring_enter`. Duplicate wakes safely coalesce: `fetch_or` is idempotent, the eventfd counter just increments, and `tick()` drains everything in one pass via atomic swap-with-zero.

### Panic isolation

`QueueExecutor::tick` polls each task inside `catch_unwind`. A panic in one device's task is reported and the task is dropped; co-tenants on the same worker keep running. This is essential at the worker-pool topology: a bug serving one export must not take out every export hosted on that worker.

### Zero-copy transport

On kernels with `UBLK_F_AUTO_BUF_REG + UBLK_F_SUPPORT_ZERO_COPY` (>= 6.15; usable >= 6.17) a device is created zero-copy and the kernel DMAs bio pages straight to and from the cache file. The data plane is different enough that it cannot share the user-copy worker's ring: the kernel auto-registers each bio into the **ring's registered-buffer table**, and the ring must be `SINGLE_ISSUER | DEFER_TASKRUN`. So zero-copy queues run on **ZC workers** (`zc_pool.rs` → `ublk-core/src/zc.rs`):

```
UblkQueue (hosted by user-copy worker i, as always)
  └─ io_task(tag 0) ── ZcPool::add_queue(prefer i) ──► ZC worker j   (j = i, or next with room)
  └─ io_task(tag 1..)  returns immediately                │  one thread, one ring, many queues
                                                          ▼
                              ring: sparse buffer table (ZC_BUF_TABLE = 16384 entries)
                                    sparse fixed-file table (ZC_MAX_QUEUES = 256 entries)
                                    io-wq capped (ZC_IOWQ_BOUNDED / ZC_IOWQ_UNBOUNDED)
                              queue in slot s owns buffer indices [s*64, s*64+64), cdev at fixed file s
```

- **One thread, one ring per worker, not per queue.** The previous design spawned a thread and a ring per `(device, queue)`: 4 threads, 4 rings and ~4 io-wq workers per device, i.e. ~10,000 threads and ~5.5 MB (much of it kernel memory) per VM at ~1,400 devices. Now thread count, ring memory and io-wq workers are `O(K)`; an idle device costs table slots and its armed FETCH commands, no thread.
- **Placement** reuses the user-copy hash (`worker_for(export, qid, numa_node)`), so a device's queues still land on distinct workers and keep the XOR-with-qid parallelism. A ring's buffer table caps it at 256 queues (`IORING_MAX_REG_BUFFERS = 16384` / 64 tags); a full worker spills the queue to the next one on the same node, then other nodes. Capacity is `K * 256` queues (8192 at `K = 32`, i.e. 2048 four-queue devices).
- **`user_data`** carries `(queue slot, tag, op)`; every CQE is routed by slot. A slot is reused only after every SQE submitted for the old queue has returned its CQE, so a late CQE cannot reach the next tenant.
- **Queue end**: the kernel's `STOP_DEV` aborts each armed FETCH. When the worker has seen all of them it clears the queue's fixed-file slot (the kernel's `DEL_DEV` waits for that reference), unmaps the io_desc area and fires `done`, which completes tag 0's `io_task` — and `UblkQueue::Drop` — exactly as on the user-copy path. (Fixed-file slot updates are only safe on kernels >= 6.13 — per-slot rsrc nodes — which zero-copy implies.)
- **Quiesce/handoff** needs the *ring* closed, not just the queue forgotten (io_uring cannot cancel an armed ublk uring_cmd). `WorkerPool::shutdown` therefore, after the user-copy workers exit, calls `ZcPool::shutdown`, which stops and joins every ZC worker; returning means every ZC ring is closed. Dropping a cancelled `io_task_zero_copy` only tells its worker to stop serving that queue.
- **Never block in `dispatch` / `after_*`**: they run on the ZC worker thread shared by every queue on it. Blocking work belongs on the deferred path (tokio dispatch runtime), as before.
- **io-wq punts**: `READ_FIXED`/`WRITE_FIXED` complete inline only if the file supports non-blocking I/O. Measured on 6.12 (ext4): buffered `WRITE_FIXED` to the cache file is **always** punted to an io-wq worker (ext4 has no buffered-write nowait), and so is every op on the per-queue scratch memfd (shmem lacks `FMODE_NOWAIT`); cache-file reads and `/dev/zero` reads are not. A nowait `/dev/zero` read may come back short, and io_uring completes the rest itself only for regular files: the worker submits it again (`InFlight::on_chunk`). An uncapped ring grows a kernel worker per blocked request (~5,100 `iou-wrk` threads at 1,385 devices), so each ring caps io-wq with `IORING_REGISTER_IOWQ_MAX_WORKERS`.

A ZC queue is placed on its worker inside `AddQueue`, before `ready` fires (`place_zero_copy`); a full pool (`K * 256` queues) or a failed arm answers the `AddQueue` with an error and the device add fails cleanly. Registrations run at most 16 at a time (`REGISTER_PERMITS`), bounding the blocking threads (and their control-ring io-wq workers) a burst of creates can hold.

Host-level budget (`K` ZC workers, default `min(cpus, 32)`): `K` threads + the shared dispatch runtime (`cpus` threads), `K` rings (~1 MB each: SQ 4096, CQ 32768, 16384-entry buffer table), at most `K * (16 + 4)` io-wq workers. Per device: 4 scratch memfds (sparse; 64 x 128 KiB virtual each; a cold read lands its bytes in its tag's slot and `after_read` punches the slot out when the read completes, so resident scratch is bounded by in-flight cold reads, not by devices or by their age. The memfds are shmem: unreclaimable without swap and charged to glidefs's cgroup, which is why they are never left holding data) and nothing else that scales with the thread or ring count.

### Completion honesty

A completion the guest sees comes from `glidefs_kernels::completion_kernel`, never from a count of the chunks submitted. `zc.rs` keeps each tag's chunk lengths and puts the chunk index in bits 48..62 of the CQE user data; every data CQE is folded with `on_chunk(len, res)` and the I/O ends with `finish`: the length only if every chunk moved every byte, else the first error (`-EIO` for a short chunk). USER_COPY's `pread`/`pwrite` return goes through `copy_result`. A ZC worker that exits for any cause but a requested shutdown (SQ push failure, `io_uring_enter` failure, a panic caught around the loop) calls every queue's `done` with `exit_result`'s negative result; `run_zero_copy` then marks the export degraded and returns the error.

### CLEAN claims of a ZC write

`pre_write` fills the write's range once and makes CLEAN only the blocks the write brings whole (`backfill_kernel::covers_whole`); the promote under the rotation gate then refuses a part-covered block a flush evicted since (`BlockEvicted`), and `zc_prepare_write` fills again. The commit in `after_write` makes the blocks DIRTY. The blocks a write made CLEAN live in a `write_cache::claim::ClaimSet` (the only way to make one) that travels with the rotation gate in the inflight slot's keepalive (`ZcWriteHold`); `after_write` settles it with the write's result (`claim_kernel::zc_write_fate`) and `finalize` drops it on every outcome, which gives the blocks of a failed write back (CLEAN to NOT_PRESENT). Otherwise a failed write would leave its block CLEAN and every later writer of it would wait for a commit that never comes.

### Recovery binding

`probe_quiesced_glidefs` and `recover_quiesced_devices` call `ublk_ctrl_kernel::add_verdict` / `scan_verdict` with the device's ownership mark (`ublksrv_flags`), state and the `export_name` its run-dir JSON records: a parked device is recovered onto an export only when it carries glidefs's mark (`OWNER_MARK`, written into `ublksrv_flags` at `ADD_DEV`, so it is on the device in every state; the name is no signal: a handle opened by id reads `none`), QUIESCED and records that export. The run dir is 0755 and the JSON is written via a temp file and rename. `UblkCtrl::start_user_recover` waits out `-EBUSY` for at most 30 s through `ublk_ctrl_kernel::ctrl_verdict`; for every other control command `-EBUSY` is an error.

### Sparse fixed-file table

A worker's io_uring registers a sparse fixed-file table of `MAX_FIXED_FILES` slots. Each `UblkQueue` allocates exactly one slot for its cdev fd via `register_files_update`. SQEs use `types::Fixed(cdev_slot)` so the kernel reads/writes the right device. When a queue is removed, its slot is released (via `release_cdev_slot`) and may be reused. This is what lets a single shared ring serve many devices without conflict.

### Device persistence

`UblkServer` stores an `export_name → device_id` map to `ublk_devices.json` in `cache_dir`. On restart, the preferred device ID is passed to the kernel so `/dev/ublkbN` stays stable across daemon restarts. Stale IDs in the map are harmless — the kernel auto-assigns a new ID if the preferred one is taken. The previous run's map is read once (`startup_ids`), not per add.

The file is written **off the `UblkServer` mutex** (`device_map.rs`, decisions in `glidefs_kernels::device_map_kernel`, Verus). The mutex holder only records the new map and a change number (`DeviceMap::record`: a copy, no I/O); a writer task writes the newest snapshot, one write for every change that arrived while the last one ran. A caller that must not answer before its change is on disk awaits `Flush::wait` with the mutex dropped: `register_device` (the 201 names a device the file lists) and `remove_device` (the device is gone from the file before `kill_dev`). A flush resolves only when a write of at least its change landed (`covered`), and the writer stops only when none is past the last write (`needs_write`). Before, every add and delete rewrote the whole file with `std::fs::write` under the mutex: 7.8 ms (add) and 9.5 ms (take) on average at 50 creates/s on ext4, 76% of the mutex's hold time, a create waiting p50 311 ms / p95 3.8 s for it.

### Adding a device: reserve, register, commit

The router's `ublk_server` mutex is held only for table work, never across the kernel's `ADD_DEV`/`START_DEV` (8-20 ms each at `nr_queues=1`, which capped creates and made `/api/stats`, list and delete queue behind them). An add runs in its own task (a dropped request cannot strand a reservation) in three steps; every decision is `glidefs_kernels::ublk_reserve_kernel` (Verus, with `ublk_admit_kernel::admit`):

1. **Reserve** (`UblkServer::reserve_device`, under the mutex): the name's entry must be `Absent` (a name that has a device, a reservation, or a device still being torn down (`Closing`) is refused, never two devices for one name) and its queue slots must fit. A grant inserts a `Pending` entry whose slots count in `queues_held` at once, so the 507 `ublk_capacity` stays exact while the register runs. No kernel call runs under the lock: the probe for a parked device moved into the register.
2. **Register** (`Reservation::register`, no lock): the probe for a QUIESCED device the previous run parked for this name (`probe_quiesced_glidefs`), then `UblkDevice::recover` with the parked device's own queue count (its guest holds it open; another count waits for a detach), or `UblkDevice::register` when nothing is parked there, on the pool and features the reservation owns. A parked device that cannot be read is an error, never a reason to add a second one. The kernel device id is published into the reservation (`placed`) as soon as there is one. `register_caught` is what the router calls: a **panic** (in the async part, or in the blocking control thread, typed `RegisterPanicked`) deletes the kernel device `placed` names (`kill_dev_by_id`, unless the register was recovering a parked one, which stays: `after_failed_build`) before the error is returned, so a panic never settles as a clean release over a live device; a delete that fails is counted (`UNREGISTER_FAILURES`) and named in the error.
3. **Commit** (`UblkServer::commit_device`, under the mutex, then the device-map `Flush` awaited with it dropped): `settle` publishes a built device under its `Pending` entry (`Live`), releases the reservation of a failed register (counted: `glidefs_ublk_reservation_releases_total`; the creator gets the register's own error, e.g. the 507 or 500), and takes down a built device nothing reserves. A reservation dropped without a settle (its future cancelled, or its task unwinding) is released by `Reservation`'s `Drop`: it queues `(name, token)` on the server's `abandoned` list, counts `glidefs_ublk_reservations_abandoned_total` and wakes the waiters; the next operation under the lock (`reserve`, `take_or_wait`, `commit`, `blockers`) reaps it by token.

What each operation does with a `Pending` name: a second add is refused at once; `get_device_path`, `snapshot_dev_ids` and the list read only `Live` entries, so they report nothing for it; a delete (`take_or_wait`) **waits**, for at most 60 s (`wait_step`, then a loud `still being created or torn down` error and the delete is retried), for the commit (the router's `ublk_settled` `Notify`, woken after every commit and created before the lock is dropped; it lives in the router so a server swap cannot strand a waiter) and then takes the device or finds nothing, so a delete that returns has no device coming up behind it. Chosen over cancelling the register because a cancel would let the delete return while the device is still being built and torn down, and a retry of the same name would meet a half-gone device. Every reservation carries a token minted at reserve: the commit publishes or releases only the `Pending` entry holding its own token (`settle`'s `own`), so a register that outlives its table (or meets another add's reservation) can never publish or free someone else's. The router swaps the `UblkServer` out (handoff cutover, shutdown, **and** the revival after a failed handoff) only when nothing blocks it (`blockers`: no register running and no device being torn down; `replace_ublk_server_idle`, decided by `wait_step`), waiting at most 60 s and then failing loudly; `UblkServer::shutdown` refuses a pool still shared. A recovery (`recover_quiesced_devices`, `recover_devices_by_id`) inserts a device only over an `Absent` name (`recover_may_insert`): a name with a reservation is skipped, since its register will publish its own. These run with the lock held throughout, so no commit can change the entry between the check and the insert. A delete that takes a device moves the name to `Closing` (`take_or_wait`) and the router ends it with `unregister_closing` (the teardown runs in its own task, then `finish_teardown` and a wake-up, whether it succeeded or went to the background teardown), so a create of the name never races the kernel teardown of the device it replaces and a cancelled delete cannot leave the name `Closing`.

Capacity arithmetic: `reserve` judges `held` against `capacity` exactly (Verus), but `held` itself is computed in `queues_held`: live devices' queues plus pending slots, and on the ZC transport `max(that, pool slots in use + pending)`. The pool already counts the queues a running register has placed, so that sum counts them twice: it never admits past the pool, and may refuse (507) within (running registers x their queues) slots of capacity. With no register running it is exact (measured: 2100 creates at concurrency 64 against 8192 slots gave 2048 x 201 and 52 x 507).

The lock is still held, per create, across `load_persisted_indices` (first call only, a read of one small file; no kernel call). A second PUT of a name whose register is running gets `already registered, being registered, or being torn down` (a 500).

## State Machines

### Device add lifecycle

```
add_device(name, handler)
        │
        ▼
spawn_blocking {                       // control-plane uring is thread-local
        UblkCtrlBuilder.build()        // /dev/ublkbN allocated
        UblkDev::new(...)              // shared device record (Arc)
        for qid in 0..nr_queues:
                send AddQueue → worker_for(name, qid)   // mpsc::blocking_send
                await ready oneshot                      // recv_blocking
                if Err(SpawnError::AtCapacity):
                        abort_device()                   // STOP+DEL, ready oneshots all fail
                        return Err
        ctrl.start_dev()
        ctrl.disarm_drop()             // ownership transferred; don't STOP+DEL on Drop
}
        │
        ▼
UblkDevice { dev_id, dev_path, hosted_queues } registered in UblkServer
add_device returns PathBuf (/dev/ublkbN)
```

### Recovery lifecycle (crash/restart)

```
[daemon restarts; some ublk devices are in QUIESCED state]
        │
        ▼
recover_quiesced_devices(get_handler)
        │ scan /sys/class/ublk-char/ for ublk devices owned by "glidefs"
        │ probe each in parallel (buffer_unordered(RECOVERY_CONCURRENCY))
        │ scan_verdict: QUIESCED && placed && not registered -> recover; DEAD, or QUIESCED naming an export nobody owes -> reclaim;
        │ QUIESCED with no readable export record -> left alone (logged, counted)
        │ LIVE, unmarked (counted, never touched), or an export that already has a device -> skip
        │
        ▼
for each match (in parallel):
        spawn_blocking {
                START_USER_RECOVERY(dev_id)
                for qid in 0..nr_queues:
                        send AddQueue → worker_for(name, qid)
                END_USER_RECOVERY(dev_id)
        }
persist_devices()   (records; the writer task writes it)
returns { recovered, parked }

[orphan sweep]
        │
        ▼
for each device scan_verdict answered Kill (nothing else reaches this list):
        claim the id (try_claim_id; a register holding it wins) -> re-read -> reclaim_verdict -> kill_dev + del_dev  (parallel, ORPHAN_SWEEP_CONCURRENCY)
```

**A parked device is deleted only on a positive fact** (`thm_a_scan_deletes_a_parked_device_only_when_it_names_an_export_nobody_owes`): its record names an export that was purged or detached, or that is not this node's. A recovery that fails deletes nothing (`after_failed_build`): no `STOP_DEV`, no `DEL_DEV`. The export is withheld as unreadable and the withheld retry tries again (`glidefs_ublk_recover_failures_total`, logged at error); a device that cannot be identified is `glidefs_ublk_scan_unknown_devices_total`. When a queue's FETCHes are already armed, only `STOP_DEV` or this process's exit can end them, so the process holds the half-recovered device (`HalfRecovered`) until a purge or detach deletes it or a restart recovers it. On Linux 6.12, `START_USER_RECOVERY` after a recovery that armed no queue answers `-EINVAL`, so the retry keeps failing and the device stays parked until the daemon restarts or the volume is detached.

### Worker lifecycle

```
WorkerPool::new(K, topology) → for each NUMA node, spawn (K / num_nodes) threads:

        bind CPU affinity (one CPU from this node's cpulist)
        build io_uring + sparse fixed-file table
        build QueueExecutor + WakeupBits
        register EventFd via PollAdd
        loop {
                drain mpsc::Receiver<WorkerMsg>:
                        AddQueue { ... }     → install queue, reply ready
                        RemoveQueue { ... }  → drain inflight, deregister cdev slot
                        Shutdown             → break
                exe.tick()
                if no hosted queues and no Shutdown:
                        io_uring_enter(URING_IDLE_SECS)   // block until next signal
                else:
                        io_uring_enter(0)                 // poll
        }
        all io_uring fds close → kernel quiesces all attached devices
```

## Why It Behaves This Way

### Why a worker pool instead of one thread per device

Per-device threading is `O(N)` in OS threads, io_urings, and registered virtual memory. At 1000 devices × 4 queues × 64 tags × 512 KB = 128 GB of virtual address space and ~5000 threads. The worker pool collapses this to `K` threads and `K` rings — the io_uring fixed-file table is sized for the device count, but everything else is `O(K)`.

### Why a custom executor instead of tokio for the I/O tasks

The ublk protocol pins one io_uring per submitter (`SINGLE_ISSUER`). Tokio's work-stealing scheduler would move futures across threads, breaking that invariant. `QueueExecutor` pins all futures to one thread and uses `Rc<RefCell<…>>` for the ring, making the single-issuer constraint a type-system property.

### Why the eventfd is in every waker

The alternative — a condvar — would require the worker thread to check a flag after every `io_uring_enter` timeout. With eventfd-in-every-waker, any tokio future completing immediately unblocks `io_uring_enter`, keeping latency low. The kernel handles the race between the tokio thread's `write` and the worker thread's `PollAdd` safely.

### Why hash queues across workers instead of binding a device to one worker

A device's queues need to run concurrently to use its full `nr_queues × queue_depth` parallelism. Pinning a device to one worker would cap single-device throughput at one CPU. The XOR-with-qid distribution ensures the 4 queues of a single device land on 4 distinct workers (when `K ≥ 4`), preserving per-device parallelism while still multiplexing many devices into `K` worker threads.

### Why NUMA-aware placement

AWS bare metal (and most multi-socket servers) wires each NVMe to one socket's PCIe root complex. Without NUMA awareness ~half of all io_uring submissions cross the inter-socket interconnect (UPI on Intel, Infinity Fabric on AMD), adding latency to every submission/completion pair. Confining each device's queues to workers on its NVMe's socket eliminates that cross-socket traffic.

On hardware where the kernel can't identify the backing device's node (single-socket boxes, virtualized storage, ZFS pools spanning sockets — `numa_node = -1`) the pool falls back to a global hash, which is identical to the pre-NUMA layout. The code path is the same either way; only the modulus differs.

### Why `spawn` returns `Result<(), SpawnError>` instead of panicking

`WORKER_WAKEUP_WORDS = 1024` → 65 536 task slots per worker. With 4 queues × 64 tags per device, that allows ~256 devices on a single worker before saturation. If the hash distribution piles devices onto one worker faster than expected, the API should return an error to the caller (`add_device` → 500) rather than panic the worker thread, which would take out every co-tenant queue.

### Why shutdown does not call kill_dev

`kill_dev` (UBLK_CMD_STOP_DEV) blocks until inflight bios drain, which requires the userspace COMMIT loop. Calling it while VM writers hold dirty bios deadlocks: the bios won't drain because the userspace daemon is exiting and can't COMMIT. With `UBLK_F_USER_RECOVERY` (always on), simply dropping the worker pool — closing all io_uring fds — causes the kernel to transition each device to QUIESCED. The next daemon recovers them in seconds. A worker thread that panicked while stopping is counted (`task::record_panic`) and fails `WorkerPool::shutdown` (`task::worker_stop_result`, `mut_worker_panic_forgiven`); `UblkServer::shutdown` still releases every device and returns that error last, so a caller does not report a clean stop. `kill_dev` is reserved for explicit `remove_device` (operator removed an export), where the caller is responsible for ensuring nothing is using it.

## Package Structure

| File | What It Does |
|------|-------------|
| `mod.rs` | `UblkServer`: add/remove/recover devices; owns the `WorkerPool`; records the export→device-ID map for `device_map.rs`; probes `KernelFeatures` at startup; orphan sweep on recovery |
| `device_map.rs` | `DeviceMap`: writes `ublk_devices.json` off the server mutex (atomically: tmp, fsync, rename, directory fsync), coalescing changes and retrying a failed write with backoff; `Flush` is what a caller awaits for its change to be on disk; `load` reads the previous run's map and fails on an unusable one |
| `worker_pool.rs` | `WorkerPool` + `Worker` + `WorkerMsg`: fixed-size thread pool, mpsc message routing, CPU affinity, runtime-sized `WakeupBits`, hash-based queue assignment |
| `zc_pool.rs` | `ZcPool`: lazily started ZC worker threads paired by index with `WorkerPool` workers; queue placement with spill-over; `shutdown` closes every ZC ring |
| `../../../ublk-core/src/zc.rs` | `run_zc_worker`: the multiplexed zero-copy io_uring loop (slots, buffer-index ranges, CQE routing, retire, io-wq cap) |
| `device.rs` | `UblkDevice` record + `QueueExecutor` + `WakeupBits` + `TaskWaker` + per-tag `io_task` I/O loop + `dispatch_io` / `handle_io` |

## Configuration

| Constant / Option | Default | What It Controls at Runtime |
|------------------|---------|----------------------------|
| `K` (workers) | `min(host CPUs, 32)` | Number of worker threads; each owns one io_uring |
| `WORKER_WAKEUP_WORDS` | 1024 | `WakeupBits` size per worker → 65 536 task slots per worker |
| `MAX_FIXED_FILES` | 4096 | io_uring sparse fixed-file slots per worker (one slot per hosted cdev fd) |
| `QUEUE_DEPTH` | 64 | Inflight I/O capacity per queue; also the per-tag task count (and the ZC per-queue buffer-index width, `ZC_MAX_QUEUE_DEPTH`) |
| `ZC_MAX_QUEUES` | 256 | Zero-copy queues one ZC worker hosts (`ZC_BUF_TABLE / 64`) |
| `ZC_IOWQ_BOUNDED` / `ZC_IOWQ_UNBOUNDED` | 16 / 4 | Cap on kernel io-wq workers per ZC ring (regular files / everything else) |
| `IO_BUF_BYTES` | 512 KB | Per-tag bounce buffer |
| `URING_IDLE_SECS` | 2 s | `io_uring_enter` timeout when a worker has no hosted queues |
| `RECOVERY_CONCURRENCY` | 16 | Parallel reattaches at startup |
| `ORPHAN_SWEEP_CONCURRENCY` | 16 | Parallel kill+del for unowned ublk-char devices |
| `UblkServer::nr_queues` | from `[servers.ublk].nr_queues` (config) | Queues of a device whose export names none; an export's `ublk_queues` (PUT field, recorded in `export.json`, replayed at startup) overrides it per device |
| `UblkServer::cache_dir` | None | Directory for `ublk_devices.json`; if unset, device IDs are ephemeral |

## Failure Modes

| Failure | What Actually Happens | Recovery |
|---------|----------------------|---------|
| A register fails after its reservation (ADD_DEV, START_DEV or AddQueue error, or a panic) | `commit_device` -> `Settle::Release`: the `Pending` entry and its slots go back under the lock (`glidefs_ublk_reservation_releases_total`); the creator gets the register's error; a failure inside `UblkDevice::register` rolls the device back as before; a *panic* in it deletes the kernel device it had placed (`kill_dev_by_id`) before the release, so no device is left up, and the error says so (a delete that fails is counted in `UNREGISTER_FAILURES` and named in the error) (red under `mut_failed_register_keeps_slots`) | Retry the create; nothing leaked |
| The task of an add is cancelled or unwinds with its reservation still armed | `Reservation::drop` queues the name for release and wakes waiters; the next operation under the lock releases it (`glidefs_ublk_reservations_abandoned_total`). The add itself runs in its own task, so a dropped request never reaches this; it is the backstop for a task that is dropped at runtime shutdown | None; nothing stays `Pending` |
| A delete or second add meets a name whose register is running, or whose device is being torn down | Second add: refused at once (`already registered, being registered, or being torn down`). Delete: waits for the settle (or the end of the other delete's teardown), then takes the device or finds nothing; **bounded**: after 60 s (`ublk_reserve_kernel::wait_step`, red under `mut_wait_never_gives_up`) it fails with `still being created or torn down` and the reservation is untouched, so a register that never ends is an error, never a hang | Retry the delete |
| A built device finds no reservation of its own (the entry is absent, a device, or another add's token) | `Settle::TearDown`: the device is taken down and the create fails (red under `mut_register_under_no_reservation`, `mut_publish_under_other_reservation`); every swap waits for idle, so this is a backstop | Retry the create |
| A register or the device-map write after it does not end | The add waits at most 60 s for both together (`ublk_reserve_kernel::deadline_step`, red under `mut_wait_ignores_deadline`), then fails with `did not finish in 60s` and `glidefs_ublk_add_deadline_expired_total`. A register still running keeps its **name reserved** (`late_step` = `Hold`, red under `mut_release_before_late_register_returns`; the register runs in its own task that owns the reservation): when it returns, a device it built is deleted, never published, and the name released (`glidefs_ublk_late_register_cleanups_total`). A map write that does not end takes the device down through the delete path | The creator retries after the name is released; a register that never returns holds its name (and a swap fails loudly at 60 s) until the host is restarted (the restart scan reclaims every marked DEAD device and every QUIESCED one naming an export nobody owes, `scan_verdict`) |
| A swap of the server (shutdown, cutover, revival) while a register runs or a device is being torn down | Waits for the settle (`wait_step`, 60 s deadline); at the deadline the swap fails with `ublk server not swapped: N register(s) or teardown(s) still running` and leaves the server alone | The caller retries or aborts the cutover |
| `register_files_update` fails on AddQueue | `ready` oneshot returns `Err`; `add_device` rolls back the device | Caller retries; no leaked kernel device |
| `QueueExecutor::spawn` at capacity | `SpawnError::AtCapacity` returned via `ready` oneshot; `add_device` aborts | Caller sees 500; operator distributes load or raises `WORKER_WAKEUP_WORDS` |
| A task panics inside `tick()` | `catch_unwind` captures it; task is dropped; co-tenants keep running | The kernel sees no COMMIT for that tag and may eventually timeout the I/O |
| I/O dispatch error (handler returns `Err`) | Negative errno sent to kernel; kernel propagates to application | Application retries; no device state corruption |
| Queue capacity reached (`K * 256` slots on the ZC transport, or `[servers.ublk] max_devices` x the default `nr_queues` if lower) | `UblkServer::add_device` refuses before any kernel device exists with `DeviceCapacity`; the PUT answers **507** `ublk_capacity`, tears the export down (`cleanup_failed_create`), and never answers 201 without a device. Any other registration failure is a 500. The check counts **queue slots**: the slots held (`queues_held`: the registered devices' queues, or on the ZC transport `ZcPool::queues_in_use` if larger, so a device taken for removal still counts until its queues end) plus the new device's queues (the export's `ublk_queues`, or a recovered device's own) must fit, through `ublk_admit_kernel::admit`. `GET /api/stats` `ublk_queues` / `ublk_queue_capacity` are those two numbers, so the orchestrator stops placing exports before GlideFS refuses; how many devices fit depends on their queues | Delete an export to free its slots (slots return when `STOP_DEV` ends the queues) |
| An export asks for `ublk_queues` outside 1..=4 (`ublk_admit_kernel::MAX_DEVICE_QUEUES`, the most the orchestrator's placement assumes one device spreads over) | `PUT /api/exports/{name}` answers a typed **400** `ublk_queues_invalid` before any export, definition or device exists (`queues_request_ok`); the field's absence means the server's default. Before, any count above zero was accepted and a 5-queue ask surfaced as a 507 on a pool that had room for the node's real devices | The caller sends 1 to 4 |
| A registration fails after its queues went to workers (a queue refused, a worker gone, `START_DEV` fails) | `register_inner` reads every queue's answer, then `rollback` runs a `teardown::Teardown`: `RemoveQueue` to each dispatched queue, `STOP_DEV` (aborts the FETCHes), wait for every ack, then `DEL_DEV_ASYNC` with the daemon's cdev fd still open, then close the fd and ask the kernel until the device number is free, in the order `ublk_admit_kernel::teardown_step` allows (a delete never runs before the stop and every removal). Before, the early return left queues hosted and `DEL_DEV` waited in the kernel for ever (`ublk_ctrl_del_dev`, `wait_event(ublk_idr_wq, ublk_idr_freed(idx))`). A recovering device that fails to place is not: it is left parked (above) | The PUT fails (500), the export is torn down, the device and its slots are gone before the error is returned, or (next row) handed to the background |
| Many devices are deleted at once (a node churning hundreds of sandboxes a second) | `Teardown::step` issues `DEL_DEV_ASYNC` **before** it closes the daemon's cdev fd, then closes it, then `CtrlOps::gone` asks `GET_DEV_INFO` until `-ENODEV` (bounded, then the step fails and the background retries; the slots stay held). Why: the kernel's `ublk_ctrl_del_dev` (7.0 `ublk_drv.c`) drops the device's last reference while still holding the global `ublk_ctl_mutex`, which `ADD_DEV` and every other delete also take; the release of that last reference (`ublk_cdev_rel` -> `blk_mq_free_tag_set` -> `srcu_barrier`) waits an SRCU grace period, 2-8 ms, so with the fd closed first every delete held the mutex ~4.8 ms (measured on a loaded i7i.metal: the mutex owner asleep in `srcu_barrier` in every sampled delete, held 95% of the time by a sleeping task, 118 deletes/s and `ADD_DEV` waits of 8-81 ms mean). With our fd open the kernel's put is not the last, the mutex is held ~0.3 ms, and the release runs in our own `close(2)`, outside the mutex and in parallel across teardown threads. Red under `mut_teardown_closes_before_delete` (`the_char_device_handle_closes_after_the_delete_not_before`). Every decision is `ublk_admit_kernel` (Verus): `del_mode` (async only on a kernel that has the opcode), `close_before_delete` (only for the synchronous delete), `del_verdict` (only `-EOPNOTSUPP` on the async opcode is a fallback; `-ENODEV`/`-ENOENT` mean the device does not exist; any other failure is counted and retried), `deleted` (an async delete is done only once the kernel reports the device released, so its slots and number are reused only then; red under `mut_async_delete_counts_as_deleted`). A kernel without `DEL_DEV_ASYNC` answers it `-EOPNOTSUPP`: that teardown and every later one use the synchronous `DEL_DEV` with the handle closed first, counted (`glidefs_ublk_del_async_unsupported_total`, `glidefs_ublk_del_sync_total`) and logged at error. A delete the kernel took is never sent again (`ublk_admit_kernel::issue_delete`; the kernel frees the device number only at its release, so a retry after the number was reused would delete a new device): a retry, and a synchronous delete interrupted by `-EINTR` (`DelVerdict::Interrupted`), only polls for the release (`a_retry_after_an_unreleased_delete_only_polls_and_never_deletes_a_reused_id`, red under `mut_reissue_delete_on_retry`); a poll that fails with an error other than busy is `glidefs_ublk_del_release_probe_failed_total` | Delete throughput is no longer capped by one SRCU wait per device; a device the kernel still has after the bounded wait (another handle open) fails the step visibly (`glidefs_ublk_teardown_attempts_failed_total`, `glidefs_ublk_del_unreleased_total`) and is retried in the background with its slots held; on a kernel without the async opcode the delete is the slower synchronous one, visibly (counters above) |
| A teardown cannot finish inline: `STOP_DEV` or `DEL_DEV` fails (rollback or DELETE), a worker's inbox stays full, or a worker never answers `RemoveQueue` | The inline run is bounded (`INLINE_BUDGET`, 30 s); then `Teardown::detach` hands the device to a `ublk-teardown-<id>` thread that retries with `ublk_admit_kernel::backoff_ms` (2 ms doubling to a 2 s cap) until `DEL_DEV` succeeds (`-ENOENT`/`-ENODEV` count as deleted, `ublk_admit_kernel::gone_errno`). The caller fails visibly (the PUT answers 500, the DELETE errors) and never hangs. Every queue the pool has already freed stays counted by `zc_queues_in_use` (so by `admit` and `GET /api/stats` `ublk_devices`) until the delete has happened (`teardown_holds_slots`), so a device that is still in the kernel never lets a create over-admit. Counted: `glidefs_ublk_teardowns_backgrounded_total`, `glidefs_ublk_teardowns_pending`, `glidefs_ublk_teardown_attempts_failed_total`; logged at error on hand-off and each failed command, at info on completion | None needed; a `glidefs_ublk_teardowns_pending` that stays above zero means `DEL_DEV` keeps failing. A restart's orphan scan still removes what a crash left |
| `RemoveQueue` cannot be queued during `unregister` (worker inbox full) | The teardown retries `try_send` until there is room (a dropped removal is a queue that stays hosted and a `DEL_DEV` that waits for ever); a closed inbox means the worker is gone with its ring. The wait is bounded by `INLINE_BUDGET`, after which the DELETE fails and the background teardown carries on | None needed |
| ZC worker full / `ZcPool::add_queue` fails | tag 0's `io_task` logs and returns; the kernel `START_DEV` waits for FETCHes that never arrive | Capacity is `K * 256` queues; spill-over tries every worker before failing; the device-capacity check above keeps `add_device` from reaching it |
| `ADD_DEV` at a persisted id fails because another device holds it (`-EEXIST`; before, the legacy opcode's retry answered `-EOPNOTSUPP` in its place): the id was freed and taken again, or the host rebooted and its devices were created in another order | `ublk-core`'s `UblkCtrlInner::new` marks a handle whose `ADD_DEV` failed as not owning a device (`forget_unadded`), so its `Drop` issues no `DEL_DEV`. Before, the drop deleted the other device, or blocked in `ublk_ctrl_del_dev` for as long as it stayed open (hang in `device_stability`, 2026-12) | The persisted id is a hint: an `-EEXIST` adds the device again at any id, once (`ublk_ctrl_kernel::add_id_after`; counted as `glidefs_ublk_id_hint_taken_total`), and the other device keeps serving (`test_ublk_taken_id_hint_adds_at_any_id_and_leaves_live_device_alone`). The control command's legacy-opcode retry runs only after the ioctl-encoded opcode answered `-EOPNOTSUPP` (`legacy_retry`; ublk_drv.c's `default:` arm for an opcode it does not know, so a pre-encoding kernel, 6.0 and up, still works), so a kernel without `CONFIG_BLKDEV_UBLK_LEGACY_OPCODES` no longer turns a real error (`-EEXIST`, `-ENOMEM`, `-EINVAL`) into `-EOPNOTSUPP` (`UringIOError(-95)`); a failed legacy retry returns its own error and logs the encoded attempt's |
| Daemon crash (`kill -9`) | All io_uring fds close → kernel quiesces every attached device | `recover_quiesced_devices()` reattaches all devices within seconds of next start |
| Daemon graceful exit (SIGTERM) | Worker pool dropped; same path as crash. **`kill_dev` is intentionally not called.** | Same as crash |
| Worker thread panics outside `tick()` | Worker join handle reports the error on shutdown | Pool exits; daemon restarts via systemd; recovery reattaches devices |
| `kill_dev()` fails during explicit `remove_device` | Warning logged; best-effort cleanup; export is removed from the API | Orphan sweep on the next daemon start kills the leftover kernel device |
| The device-map write fails (cache dir full, read-only, missing; `fsync` or `rename` error) | The file is written to a temporary `ublk_devices.json.<pid>.<n>.tmp` (unique per write), fsynced, renamed over the map and the directory fsynced, so a crash leaves the old map or the new one, never a torn one; a stray temporary is removed at startup. A failed attempt marks nothing written (`device_map_kernel::written_after`), is logged at error and counted (`glidefs_ublk_device_map_write_failures_total`), and the writer retries the same snapshot with `ublk_admit_kernel::backoff_ms` (2 ms doubling to 2 s), at most `attempts::bound(Site::DeviceMapWrite)` (8) tries. On give-up (`attempts::next_try`) every flush waiting on a change up to that snapshot resolves with `WriteError` (counted in `glidefs_ublk_device_map_give_ups_total`): `register_device` takes the device down again and returns the error, `remove_device` returns it before the kill; a newer change starts a fresh set of tries. A synchronous caller with no runtime makes one try and its flush carries the result | A rising `glidefs_ublk_device_map_give_ups_total` means `cache_dir` is unwritable; creates and deletes fail with the write error until it is fixed |
| `ublk_devices.json` exists at startup and cannot be read, does not check or does not parse | `device_map::load` (`device_map_kernel::load_verdict`): the load fails, counted (`glidefs_local_file_damaged_total`), and the file stays. It names which exports this node serves, so booting without it would serve nothing in silence. An absent file is a first start | Move the file aside, start, attach each volume again |

## Graceful handoff (Cooperative Recovery Handoff)

Beyond crash recovery, the ublk subsystem participates in graceful zero-downtime daemon restart via the `crate::handoff` module. Two extra entry points exist:

| Function | Where | Why |
|----------|-------|-----|
| `UblkServer::snapshot_dev_ids()` | `mod.rs` | Called by predecessor's `handoff_snapshot()` to populate the export → kernel-dev_id mapping the successor needs to skip the kernel-scan in `for_each_dev_id`. |
| `UblkServer::recover_devices_by_id(ids, get_handler)` | `mod.rs` | Successor-side fast-path recovery. Skips `for_each_dev_id` (the cold-start scan), takes a known list of `(dev_id, export_name)` from the handoff snapshot, polls each device for QUIESCED state with backoff, then runs the same parallel `recover()` loop as `recover_quiesced_devices`. |

The QUIESCED probe is the largest contributor to the ~250 ms kernel-stall window: it has to absorb the latency between the predecessor's UblkServer drop and the kernel's `ublk_ch_release`-driven state transition. A future optimization (task 3.2) calls `START_USER_RECOVERY` directly and retries on `-EBUSY` instead, eliminating the probe round-trips.

See `glidefs/src/handoff/ARCHITECTURE.md` for the full protocol.

## FUA on every transport

The device advertises `UBLK_ATTR_FUA`, so a write descriptor can carry `UBLK_IO_F_FUA` in `op_flags`. Every transport decodes the descriptor with the one `glidefs_kernels::durability::decode_io` (USER_COPY, need-get-data and zero-copy): ublk-core hands `ZcTarget::dispatch` and `after_write` the descriptor's whole `op_flags`, and the target decodes the operation and the FUA bit. A FUA write is admitted by `durability::write_admit` with `sync_after`, and the zero-copy commit runs the handler's FLUSH before it completes. The zero-copy pre-write and commit both call `write_admit`, so a fenced or degraded export refuses a zero-copy write the way it refuses a USER_COPY one.

## Discard and write-zeroes on every transport

`device_params` advertises discard on a 128 KiB grid (GlideFS's block), one range per request, at most 128 MiB each; a write-zeroes is at most 16 MiB. Both carry no payload, so neither takes a buffer. The copy transport calls `BlockHandler::trim` and `write_zeroes` from its queue; the zero-copy target sends both through `dispatch_cold`, FUA bit included, because emptying a block is a change to the cache file and the WAL that the kernel cannot make for us. A device handed over to a new daemon keeps the limits it was created with until it is created again.
