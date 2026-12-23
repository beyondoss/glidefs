# Crash-replay harness

Checks theorem D against the real `glidefs` binary, empirically, at every crash point it samples:

> After any crash, every write that was acked and then covered by an acked FLUSH, or that was written with FUA,
> reads back unchanged (or as a later write to the same block).

A FAIL is evidence about glidefs, not a harness error. The harness never changes glidefs.

## Run it

```sh
tests/crash_replay/run-aws.sh --beyond <checkout of beyond with proof/aws/up.sh> -- --ops 60000 --points 100
```

One command: spot node (`proof/aws/up.sh`), ship this tree, build glidefs (`ci` profile, `glidefs/ublk`), run all
scenarios with zero-copy on and off, copy the results to `./crash-replay-results/<stamp>/`, tear down
(`proof/aws/down.sh`, always, also on error and interrupt). `node-hours.txt` in the results has the cost.
The node's kernel needs `dm-log-writes` and `ublk_drv` (zero-copy needs `UBLK_F_AUTO_BUF_REG`): the beyond host image's
7.0 aws kernel has all three.

On a machine that already has them (root): `python3 tests/crash_replay/crash_replay.py run --glidefs <bin>
--ublk-cleanup <bin> --out <dir> [--scenarios mixed,flush,norot,flushnorot,fua] [--zc on,off] [--ops N] [--points N]`.
It needs `dmsetup`, `losetup`, `mkfs.ext4`, `fsfreeze`, `inotifywait` and python3 (stdlib only).
The harness owns every ublk device on the host while it runs (`ublk_cleanup --filter ""` between states).

`--s3-fault-rate F` makes the stub answer a fraction `F` of the recording run's S3 requests `503 SlowDown` before they touch the store
or the journal (a faulted request leaves no mark, so the crash states stay exact); replay always uses a clean store. The oracle is unchanged:
glidefs may be slow under 503s, never wrong. Draws are seeded but taken in request arrival order, so a faulted run is not reproducible under concurrency (the seed fixes the generator, not which request gets a fault). GET, HEAD, PUT, DELETE, bulk delete and LIST are all faulted. Any INVALID row, or a driver error while recording, fails the run; an fs that will not mount at a crash point is a FAIL.

**Nightly.** `.github/workflows/crash-replay.yml` runs it every night on a GitHub runner (clean, and `--s3-fault-rate 0.1`), fails the job on
any FAIL or RECOVERY_FAIL, and fails (never skips) when `dm_log_writes` or `ublk_drv` is missing or fewer than ten scenario rows printed.

## How it works

```
                 driver (O_DIRECT writes, libaio RWF_DSYNC = bare FUA, fsync = FLUSH; logs every ack)
                    |
   /dev/ublkbN  <-- glidefs (real binary, zero-copy on or off, rotation forced by a small flush_threshold)
                    |  cache dir                                  |  S3
   ext4 on dm-log-writes (loop on a scratch file)          in-process S3 stub (conditional PUT, journalled)
```

* **One time order.** Every ack the driver sees becomes a mark (`a<n>`) in the dm-log-writes log, through the
  dm ioctl (about 20 us), under the lock that numbers events. The S3 stub marks every mutation (`s3:<n>`) before it
  applies it and answers, so a crash point has an exact S3 state, with no mark lag. The cache dir's rotation
  (`.flushing` appears / is deleted) is marked `rot` / `rotend`.
* **Crash states.** dm-log-writes models a volatile write cache: a write that completed but was not flushed is logged
  at the position of the flush that makes it durable. So the log prefix up to a point is what the device was
  *guaranteed* to hold there. For a point `p`, policy `min` is that prefix (all entries before the last FLUSH entry, plus
  FUA writes after it); `rand` also persists a random half of the rest of the flush epoch, up to the first FUA write after the point (a legal
  reordering: a write logged behind a completed FUA write may depend on it; the oracle asks no more of it, so it can only find more). The image is rebuilt from the base image
  (taken, frozen, after glidefs is up) plus the log, mounted (ext4 replays its journal), and glidefs is started on it
  with the S3 state at `p`, under a new boot id (`new_boot`): a power loss is followed by a boot, and glidefs tells the two apart.
* **WAL cuts.** The first write of the WAL's first page after each checkpoint empties it is a point of its own, under policy `all` (every write
  logged by then is on the disk, nothing reordered): the page is there and the commit of the file's shorter length is not.
* **Points.** All acked FLUSH and FUA marks are candidates, plus raw log entries; 30% are acked FLUSH/FUA marks,
  50% fall inside rotation windows (rotation start to `.flushing` delete: D-1's window), the rest are uniform.
  `--points` is how many; sampling, not exhaustion (a state costs about 1.3 s: restart plus a full read-back).
* **Oracle.** The driver owns disjoint blocks per thread, so per-block write order is the seq order. At a point whose
  latest ack mark is event `e`, a block must read back a write with `seq >= need`, where `need` is the latest write that
  is FUA-acked by `e` or acked before an acked FLUSH's start (the FLUSH had been issued after that write's ack). Zero
  is allowed only if nothing is required. Anything else (corrupt, another block's data, stale) is a violation.
  The oracle only ever asks for less than was guaranteed at the point, so it cannot false-FAIL on timing.
* **Verdicts.** `PASS`; `FAIL` (a block violates D; `fail-<entry>-<policy>.json` has the trace: crash point, whether it
  is inside a rotation window, and per failing block the write that had to survive, what made it durable, what read
  back); `RECOVERY_FAIL` (glidefs would not start or read on the replayed cache); `INVALID` (the replayed fs would not
  mount, or an infrastructure error: not counted as either).
* **Controls.** Each run ends with an `fsync` of the device (a FLUSH; `sync(2)` sends the device none when no filesystem or dirty page is on it) and a final point whose oracle requires *every* acked write: it must PASS
  (`control` in the summary). Before the daemon serves a state the harness checks that it picked the transport asked
  for and that the ublk queue has `fua=1`, `write_cache=write back`; a stale quiesced device would otherwise be
  recovered with another run's transport.

## Scenarios (what each isolates)

| scenario | workload | rotation | isolates |
|---|---|---|---|
| `mixed` | 75% writes, 10% FUA, 15% FLUSH | `flush_threshold` 64 | the theorem itself |
| `flush` | writes + FLUSH, no FUA | on | FLUSH coverage across a rotation (D-1) |
| `norot` | as `mixed` | never | `mixed`'s control: same workload, no rotation window |
| `fua` | 50% bare-FUA writes, no FLUSH | never | FUA alone (D-2), zero-copy on vs off |

D-1 is decided by `mixed`/`flush` FAILing inside rotation windows while `norot` passes. D-2 by `fua` failing with zero-copy
on and passing with it off. FUA writes use libaio with `RWF_DSYNC`: a synchronous `pwrite` with `O_DSYNC` on a block device
makes the kernel send FUA and then a FLUSH, which hides a daemon that drops FUA (a guest filesystem's journal commit sends
the bare FUA bio).

## Not covered

* S3 is a stub (no multipart, no eventual-consistency); its durability is perfect, as S3's is.
* The cache fs is ext4 `data=ordered`; another fs (or `data=writeback`) would move the window.
* The guest above glidefs is a raw block writer, not a filesystem; a guest-fs oracle would exercise the same daemon paths
  with kernel-originated FUA/PREFLUSH mixes.
* Sampled points, not every point. Raise `--points` (cost grows linearly).

## v5.1 metadata ops (G4): `tests/g4_crash_replay/`

The python harness above crashes the daemon under a block workload. The v5.1 layout adds metadata operations (head register, promote,
packs, create/fork, purge, GC) whose crash rows are DESIGN-v5.1 s13. `tests/g4_crash_replay` replays them through the production
`ExportRouter` with the same discipline: the store journals every landed mutation; for every prefix k of an operation's journal (a crash
before, between and after every mutation, and a reply lost after any) a fresh node starts on the state at k, checks what a reader may see,
retries the operation as the caller would, and retries again (idempotent). Each prefix also runs against both states the cache directory can be
in against the head's writer mark (`Dir` in `main.rs`): `Owns` (the directory holds the id the mark names) and `Ahead` (a detach had cleared the mark
and the next attach persisted a fresh id but died before its seize's CAS: the directory is ahead of the head). `Ahead` must recover with no
`CacheLost` and leave the directory and the head in agreement, so a later attach does not trip on a stale id. Mutants `mut_attach_dir_ahead_refused`
(a directory ahead of a clear mark is a lost cache) and `mut_attach_mark_not_persisted` (the seize sets a mark the directory never gets) turn it red.

```sh
cargo test -p glidefs --features test-utils --test g4_crash_replay                  # wired ops: green
cargo test -p glidefs --features g4-gate --test g4_crash_replay                     # + TODO entries: RED until the lanes wire them
```

| op | status |
|---|---|
| promote (promote_plan: base PUT, recheck, index) | replays green |
| promote refused, rollback (DELETE-if own base) | replays green |
| cut (packs, manifest, owner marker, index) | replays green |
| tag (cut + index entry) | replays green |
| snapshot delete | replays green |
| create / fork (create_kernel Creating head) | RED (`w3_fork_of_base_replays_at_every_prefix`: a create whose manifest PUT landed answers 409 to its own retry) |
| head attach/seize, flush commit, resize (W1) | TODO, fails |
| packs at may_name slots (W2) | TODO, fails |
| cut recheck / owner marker (W4), purge with inc tomb (W4) | TODO, fails |
| gc_pass (W5) | TODO, fails |

A wiring PR deletes its TODO entry and adds the op to `OPS` with a replay in the same change. Not covered: a torn PUT (S3 PUTs are atomic),
the node's local WAL and cache (the python harness), two live processes at once (the Stateright harness).
