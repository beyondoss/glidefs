# Handoff failure-mode runbook

For oncall responders dealing with a glidefs handoff that didn't go cleanly. Each section names the symptom you'd see in logs/metrics and what to do.

## Symptom: `handoff failed` log line

The structured log line looks like:
```
ERROR glidefs::cli::server: handoff failed error=<some error>
```

This means the predecessor's handoff coordination errored before completing. The predecessor is still alive and SERVING. **No I/O impact.** Investigate the error string, fix root cause, retry handoff.

Common errors:
- `failed to bind handoff socket: permission denied` — `/run/glidefs/` not writable. Fix unit's `RuntimeDirectory=glidefs`.
- `accept failed` — successor process died before connecting. Check successor's stderr/stdout (inherited from parent in current setup).
- `timeout waiting for successor HELLO` — successor hung in startup. Check whether the binary path is correct and executable.

## Symptom: `handoff complete outcome=Aborted`

Predecessor explicitly aborted before any destructive action. **No I/O impact.** Reason in the log.

Possible reasons (`AbortReason` variants in `handoff::protocol`):
- `VersionMismatch` — predecessor and successor binaries disagree on protocol version. Indicates mixed-version deploy. Roll back the unmatched binary. Protocol version 4 added COMMIT (the successor serves nothing until the predecessor sends it): a daemon running version 3 cannot hand off to this release, so the first deploy of it is a restart. Version 5 sends the export list in several messages (before, a node with more than a few hundred exports could not be handed off at all): a daemon running version 4 cannot hand off to it either, so restart once.
- `NoCommonStrategy` — neither side advertises a usable cutover strategy. Currently impossible (CRH always available); would indicate a build with PIOD-only and the other side unaware.
- `WarmingFailed` — successor's WARMING (foyer open, S3 prefetch, router build) errored. Detail string says why. Common cause: bad config file or unreachable S3.
- `ExportMismatch` — the successor could not adopt an export the predecessor lists. Each entry is `name: cause` (no head, a head that could not be read or did not answer in 10 s, another device size, a token below the predecessor's). Fix what the cause names.
- `export recovery still pending on predecessor: <names>` — the predecessor is retrying a withheld export that a successor would not find: a static export that never opened on this node, or one that is open and lacks only its block device. Resolve its error (or purge it) and retry. Any other withheld export does not block a handoff.
- `FreezeFailed` — predecessor failed to fsync a WAL during freeze. Usually disk-error territory — check `dmesg` and SSD health.

## Symptom: `handoff complete outcome=RevivedFromFailedHandoff`

The successor crashed AFTER the predecessor dropped its UblkServer. Predecessor's `revive_after_failed_handoff` reattached its own QUIESCED devices and continues SERVING. **Brief (≤5s) VM-visible stall, no errors, no data loss.**

Investigation:
- Check whether the successor logged anything before exit (it shares the predecessor's stdout/stderr when spawned via fork+exec).
- If successor was killed by OOM, check `dmesg | grep -i 'killed process'`.
- If the failure is reproducible, file an issue with the successor's last log lines + handoff stage in the predecessor's log (e.g., "after PREDS_DEAD, before ALIVE").

## Symptom: predecessor exited but no successor process

This is the dangerous case — the daemon is GONE. Kernel ublk devices are QUIESCED. VMs see I/O hang.

Recovery: `systemctl restart glidefs`. The new daemon's cold-start `recover_quiesced_devices()` reattaches everything within seconds.

Root cause investigation:
- Check `journalctl -u glidefs` for the predecessor's last 100 lines. Look for `Shutdown complete` (clean exit) vs panic.
- If the spawned successor process is gone too, check `dmesg` for OOM, segfault, or kernel-killed indications.

## Symptom: `WAL is locked by another process` on cold start

The cache uses two files, `<name>.wal.lock` and `<name>.wal.handoff.lock`.
A cold start or purge must obtain exclusive kernel locks on both before
changing cache files. During a handoff the successor can take the free
slot when the other belongs to its direct parent. This check requires
visibility of the parent's lock in `/proc/locks`.

Inspect the kernel locks on both files and the service logs. The decimal
PID in the primary file is a diagnostic hint. It can be stale or reused
after a restart. Never remove either file to clear a held lock. A new
file would have a different inode and would no longer coordinate with
the active owner. Wait for an in-progress handoff or shutdown to finish
before retrying. Stop writers before changing between the older single
lock implementation and this version. Mixed-version handoff is unverified.

## Symptom: export changes wait during handoff

The successor first prepares storage and shared caches with no volume
open. Creates, deletes and resizes remain available until HELLO. At
HELLO the predecessor waits up to 30 seconds for active export changes
and boot retries to finish. It then closes flush admission and waits up
to 30 seconds for active flushes before pausing checkpoint truncation
and sending the final export list. A flush timeout aborts the handoff.
Check the named volume and storage latency before retrying.

The successor opens the listed volumes and prefetches their metadata
while the predecessor continues serving device I/O.

New changes wait through volume recovery and cutover. Check
`fence_held_ms` in the handoff logs. On abort or dry run, changes resume
only after the successor exits and flushes reopen. If the child still
holds a WAL slot and cannot be reaped, the predecessor reports
`NotServed` and exits for supervisor recovery. After a successful
cutover check the new daemon's export state before retrying an
interrupted request.

## Symptom: orphan ublk devices (`/dev/ublkbN` exists but no daemon)

After a particularly bad failure, you might end up with kernel ublk devices that no daemon is driving. They appear in `ls /dev/ublkb*` but `cat /proc/<glidefs_pid>/fd/...` shows no daemon has them open.

Recovery options:

1. **Best**: restart the daemon. `recover_quiesced_devices()` finds and reattaches them.
2. **Cleanup**: `sudo glidefs ublk_cleanup` (filters to `name="glidefs"` by default — safe with running daemons since it can't acquire control of devices another process holds).
3. **Manual** (last resort): `sudo glidefs ublk_cleanup --filter ""` deletes EVERY ublk device on the host regardless of name, including any in active use by another daemon. **DO NOT USE if any glidefs is running** — you will rip devices out from under it.

## Symptom: VM I/O EBUSY errors during handoff

The handler's write gate (`handoff/gate.rs`) gates writes during the handoff freeze window, but a refused write is **held**, not failed: EBUSY would expose the handoff to guests. A held write runs when the gate reopens (an aborted or revived handoff), or is cancelled when the predecessor hands the device over and the kernel requeues it for the successor.

If you see EBUSY during a handoff today, it's either from:
- A different code path (not handoff) returning EBUSY.
- An older build that still had the gate.

Check the `glidefs --version` of the running daemon.

## Symptom: post-handoff fio verify failure

The handoff itself completed OK (`handoff complete outcome=Succeeded`), but workload-level verification (fio --verify=crc32c, application-level checksums) reports mismatches.

This is **data corruption** and should be treated as critical.

Investigation steps:
1. Check both predecessor's and successor's logs for `tail-replayed WAL entries` lines around the handoff. Successor MUST have run `replay_wal_tail` for every export.
2. Confirm the successor's `freeze_in_progress` flag was true during WARMING (the `set_all_caches_freeze(true)` call in `run_server_as_successor`). If false, the successor's flush_scheduler may have rotated the data file out from under the predecessor, breaking the cross-process file-handle sharing.
3. Confirm the predecessor's `freeze_in_progress` flag was true during the freeze step (set by `freeze_all`). If not, predecessor's checkpoint may have truncated the WAL the successor needed to replay.

If all three are confirmed correct in logs and you still see corruption: file a critical bug. Include the failing fio offsets, both daemons' full logs, and the WAL contents (`hexdump -C cache/<export>.wal`).

## Symptom: handoff stalls applications for >5s

Acceptable target: sub-50ms p99 stall, 200ms p99.9. Anything past 5s is a regression.

Check `glidefs_handoff_stall_duration_seconds` histogram (when task 5.1 ships) for the breakdown. Common causes:
- Foyer cache initialization is slow on the successor (huge SSD, first open after format)
- S3 chunk prefetch is timing out
- WAL replay is enormous (millions of entries) — usually only an issue if the predecessor's flush_scheduler was deadlocked

Mitigation: increase `HandoffTimeouts` budget or investigate the slow stage.

## Upgrading a volume whose head is an older fmt (fmt 2 to 3)

A head written before the writer mark (fmt 2) is refused at decode (`head::Error::LegacyHead`, `glidefs_head_fmt_refused_total{fmt="2"}`, alert `GlidefsLegacyHead`). Do not hand off to a binary that reads fmt 3 only while such a volume is attached. On the OLD binary detach the volume first (so every acknowledged write is published and nothing holds it), then rewrite its head on the new one. This tree has no command that rewrites a legacy head yet; this release cannot roll one back (it cannot decode it).
