# The GlideFS simulator

Runs the production GlideFS code for several nodes, a fake S3 and a fake DynamoDB in one OS process, decides everything around them from a seed, and
looks for a story that breaks a promise. A failing story replays exactly, and is cut down to its shortest form.

It covers what no other test does: the real code (not a model), across nodes, with timing and failures chosen on purpose. Kernels are proven and
protocols are modelled elsewhere (`kernels/`, `models/`); the bugs left live in the code between two proven decisions (#436, #438, bugs 23, 26, 31).

## Layers

Each layer knows only the one below it. A dependency upward is a bug in the design, not a convenience.

```
  5  run      seeds, processes, shrink, exam          sim/glidefs/src/{main,shrink,exam}.rs
  4  check    promises, judged from the history       sim/glidefs/src/check/      + glidefs::fsck (stored data)
  3  plan     what to try, as plain data              sim/glidefs/src/{plan,gen}.rs
  2  world    nodes, cloud, control plane; executes   sim/glidefs/src/world/      -> history.rs
  1  simos    a deterministic Linux                   sim/os/                     knows nothing of GlideFS
  -----------------------------------------------------------------------------------------------
  0  GlideFS  the production code, unmodified         glidefs/, kernels/
```

| Data | Made by | Read by | Rule |
|---|---|---|---|
| `Plan` | `gen` (from a seed), `shrink`, a file | `world` | Pure data. Removing any step leaves a valid plan: a step whose target does not exist is skipped, never an error |
| `History` | `world` | `check` | Append-only facts: what was asked, what was answered, what failed, when. No verdicts |
| `Violation` | `check` | `run` | Names the promise, the events and the step. Its `key` (promise + kind) is what `shrink` preserves |

`check` never sees a `Plan`, a `Node` or the cloud's internals, only the history and a listing of what is stored. So a checker cannot excuse a bug because
it knows what the world meant to do.

## Layer 1: the seam is libc

The code under test calls libc. In the simulator's binary, libc's thread, futex, clock, entropy, poll and file functions are ours (`sim/os/src/hooks*.rs`),
bound by the static linker. **GlideFS is not changed for the simulator, and has no `cfg(sim)`**: what is tested is what ships.

*Why not a facade in GlideFS (a `trait Clock`, a `trait Fs`, a scheduler of our own)?* It would touch the write path, hold only as long as every new call
remembers to use it, and leave the libraries (tokio, parking_lot, rayon, foyer) outside. Under libc they are all inside, including the next one added.

* **Threads.** Every simulated thread is a real OS thread; exactly one holds the baton and runs. It gives the baton up only inside a hook, and the seed picks
  who is next. Tokio runs its normal multi-threaded runtime on top.
* **Time** is virtual: it creeps at each hooked call and jumps to the next deadline when every thread sleeps. Hours of leases and backoff cost milliseconds.
* **Entropy** is the seed's: `HashMap` order and `rand` repeat.
* **A `Proc`** is what a crash kills together, with its own wall-clock skew. `kill` never schedules its threads again: no destructor runs, like `SIGKILL`.
* **Disk** (`disk.rs`). The files are real (tmpfs); the layer records what was synced. After a power loss a directory holds every synced byte, any seeded
  subset of the unsynced ones (torn at 512 bytes, in order within a sector), and a directory entry only if its directory was synced or the seed says it survived.

**What a run may learn from the machine is simulated, constant or refused.** A leak here shows as two plays of one seed that differ, and only when the
machine differs between them: the kernel's process number goes into a lockfile, so stories differed when the numbers gained a digit. So: a process
number is its `Proc`'s; processors and memory are a fixed machine's; `/proc` and `/sys` are not there; file times are the run's first moment and
inode numbers count from 1 in the order seen (and a file the run makes is numbered anew, though the filesystem may hand it a deleted one's); free space is a disk's (all or none), and a full real filesystem ends the run; a story works in its own
directory, which `getcwd` calls `.`, with an environment of its own and one malloc arena. Devices are not there either, and a real path cannot be
asked for (`realpath`, `readlink`).

**The heap follows from the seed.** Addresses decide which futexes share a bucket, so anything from outside that sizes or orders an allocation
parts two plays, rarely. The simulator shares the heap with the code under test, so its own tables keyed by the machine's numbers are sorted vectors
(`disk::Numbered`), never a tree or a hash map. The fingerprint takes each new thread's closure and stack address, so a leak shows at once.
`glidefs-sim repeat <seed|file>` plays one story many times and says at which door two plays first part (`--no-trace` to compare results alone: a
trace moves addresses). A new door is a new symbol, which `symbols.txt` must answer for: "harmless" means the
same answer in every play, not merely that nothing blocks.

Not explored: two threads interleaving between hooked calls (bare atomics are loom's job), the kernel block device, io_uring, a real network.
One simulation per OS process, because killed threads and their memory are left behind.

**Rule for shared state.** A node can be killed at any hooked call. State shared by nodes (the cloud, the history) is locked only around code that makes no
hooked call (no file, sleep, log line or channel send); otherwise a killed node dies holding the lock and the world hangs.

## Layer 2: the world

* **Cloud** (`world/cloud.rs`): one store and one table, strongly consistent, conditional writes as S3's and DynamoDB's. Each node reaches it through its own `Link`,
  where requests wait, fail, or land and lose their reply. A narrow link (`LinkFault::Narrow`) has a rate that every transfer on it shares, so parts sent
  together slow each other down: it may make an answer late, never an error. The production `DdbMetaStore` talks to the fake table through its transport trait (`DdbApi`).
* **Node** (`world/node.rs`): one `Proc` running the production `ExportRouter` behind the production request handler (`block::api`), and one disk that
  outlives it. Guest I/O (`world/guest.rs`) goes to `BlockHandler`, as the NBD server's does, or along ublk's zero-copy path into the cache file. That path's
  `dispatch` needs a queue only a ublk worker can make, so its arms are walked again in `guest.rs`, naming the line of each: a change to an arm is made in both.
  Across a handoff the kernel keeps what a guest asked and was not answered and gives it to the successor (`UBLK_F_USER_RECOVERY_REISSUE`,
  `block/ublk/device.rs`), so such a request is sent again, once the successor serves, until a daemon answers or dies other than by handing off. While the successor starts, the guest's requests still reach the old daemon (`Node::takes_io`), so one can arrive as it freezes.
  A guest discards on both paths (`BlockHandler::trim`), split as the block layer splits it for the device (at block boundaries, 128 MiB at most),
  from 512-byte offsets. A `WRITE_FIXED` lands a page at a time, and holds the file's write lock meanwhile (`simos::writing`): a read may see part
  of it, a punch or a zeroing waits for all of it, as under the inode's lock.
* **Control plane** (`world/control.rs`): the caller GlideFS is built for: one record per volume (pool, incarnation, placement generation, lease), as Beyond's
  orchestrator and instd keep it. It is an honest caller: a story it cannot produce is not a bug. Honest is not tidy, and each of these is a plan's step:
  * The network keeps a request (`Hold`): its caller stops waiting (instd's client gives up, `command_timeout_secs`), and it may arrive much later (`Deliver`).
  * A request arrives a second time, or after later requests of its volume (`Deliver`): instd sends a create, detach or purge again when it did not record the answer. It may go out beside the caller's next request, so that two are
    in flight at once.
  * A node loses its cache's disk and keeps instd's state, and with it the name it gives GlideFS (`holder=`), in half of the lost disks.
  * instd dies for good, or the row is deleted (`GiveUp`): an unfinished create, cut, detach or purge is never asked again.
  * A failed detach is asked again later, by the next detach or a restarted instd's recovery (`compute/instd/src/volume/recovery.rs`).

  What it does without being asked: a guest whose disk is not there waits while the act under way ends, or while instd replays a create or attaches the
  volume again on a machine that restarted (`Control::sweep`, at once and then every 30 s); an order for a machine that is off waits until it is back.
  Before this, two guest steps in three met no volume and did nothing.

  A late or repeated request is judged by the API contract (`../ARCHITECTURE.md`, "Management API"): a stale token is refused, a purge of a name that is
  not there is Ok, an attach never creates, a cut under a closed tag cuts nothing. Left out, as neither instd nor a network does it: a request changed on
  the way, one sent to another node, one never sent.
* **Operator** (`world/bless.rs`): `glidefs bless --image` and `glidefs gc --abandon-bless`, run on the collector's machine and link, each in a `Proc` of
  its own, so a kill, a stall or a link fault of that machine hits them. Two blesses may run at once, of one name too. An image is a few KiB of stamped
  pages, some shared between images. An abandon keeps to what `gc --help` allows: it is skipped while a collector or a bless of the base runs, and neither
  starts until it ends. Settle abandons what an unfinished bless left, once its lease has passed (`../ARCHITECTURE.md`, "Garbage Collection"). The two
  entries are the CLI's own code on stores the caller built (`run_bless_for_test`, `abandon_bless_for_test`, feature `test-utils`).
  Left out: `bless --oci`, `--layered` and `POST /api/bless`, which pull from a registry over TCP (they would need the pull step passed in by
  production code); faults on the image file; base deletion, which GlideFS does not have ("Bases are never deleted, by design").
* **Lanes.** A plan's steps run in lanes: one per volume for guest I/O, one for control, one for GC, one for the operator's blesses, one for chaos. Steps in a lane run in order; lanes race. A step aimed at a moment of another lane's names it (`plan::When`): that step's begin or end, or the k-th storage request or disk sync a machine makes since. Estimated gaps drift apart; a named moment does not.
* **Settle.** After the plan, every fault heals, dead nodes restart, writes stop, GC runs past its grace. Then promises about "eventually" are judged.

## Layer 4: the promises

| Rule | File | Promise |
|---|---|---|
| Data | `check/data.rs` | A read returns the newest write, or one racing it. A process that dies while its machine runs on (kill, `SIGTERM`, handoff) loses nothing answered Ok; a write it left unanswered is there or not, and stays so once read or flushed over. Kept is not durable: after a power loss each page holds its last flushed write or a later one, and once read it is settled. If the disk was lost, or the volume moves, it holds what was published, after the loss is accepted (`cache_lost`). Excused, each as `../ARCHITECTURE.md` ("A restart is not a power loss", "WAL") has it: an open that may find no usable `.boot` record (two failed syncs, a flipped `.boot`, failing reads) or a flipped WAL record may lose what was not flushed; one flipped WAL record that no later one witnesses, read by the open after a power loss, may also lose what was flushed and not yet published (`world/tail.rs` reads the witness off the file, not through GlideFS's replay); a process killed after a failed sync that no guest was told of may claim nothing of its earlier writes by a later flush. A failed sync excuses only the volume whose file it was, and only the open that follows (`SyncFailed`: the disk reports each sync that did fail). A page a power cut tore is legal only if each 512-byte sector is a whole one of that page (`Torn`) |
| Local rot | `check/data.rs` | GlideFS does not check the local copy of a data block when it reads it (the drive's error correction covers it, as for ext4). So a page may read as its value with flipped bits where a data file was hit (`Rotted`): on that disk, and once it may have uploaded it, wherever the volume and its copies are read. A flipped bit anywhere else is refused or has no effect |
| Ownership | `check/ownership.rs` | Once a newer owner has attached, nothing an older owner does afterwards is ever read or published |
| Owners | `check/owners.rs` | After a snapshot owner tag's close is answered Ok, the tag's listing only shrinks, and no cut sent afterwards gets a sequence it does not list |
| Copies | `check/copies.rs` | A snapshot or fork holds what the volume held at one moment between its request and its answer, and never changes. A retried fork may adopt the child its first attempt stored, so the window starts at the first send |
| Published bases | `check/data.rs` | A bless or promote answered Ok fixes what the name holds: its forks read that content, and no later Ok of the name is for other content (`base_replaced`; `../ARCHITECTURE.md`, "A bless never replaces another writer's base"). A bless refused, killed or unanswered promises nothing. What it left in the store is the Storage rule's: gone once abandoned |
| Storage | `check/storage.rs` | Everything a live name needs exists and is intact, always (one documented leftover: the index entry of a snapshot whose delete was never answered Ok). Everything else is gone after settle, but a pack its volume's writer may still name (the slot rule, `../ARCHITECTURE.md`). Judged by `glidefs::fsck`, which shares no code with GC. A node that answered a purge Ok does not withhold the volume at settle (`withholds_a_purged_volume`) and keeps none of its files (`files_of_a_purged_volume`; an empty lock file may return after a power cut). What was answered as deleted is not in the store: no head of a purged volume (`head_of_a_purged_volume`), no index entry of a deleted snapshot (`lists_a_deleted_snapshot`) |
| Trim | `check/data.rs`, `check/trim.rs` | A trim answered Ok empties the whole 128 KiB blocks in its range, which then read zeros under every rule above (crashes, handoff, forks, snapshots); the rest of the range and everything outside it does not change. Unanswered, or unflushed at a power loss, each block (each sector after a power loss) is old or empty. A block of an unanswered trim is emptied whole or not at all, and a write beside a trim is not torn (`trim_half_applied`, `trim_tore_a_write`: only where one write is certainly the newest, the same machine took and answers it, and nothing has let a block be a mix). The discard itself asks the store for nothing. A full disk refuses no trim of whole blocks (one with FUA is also a flush, which may fail). Of a drained volume `stored_bytes` counts exactly the blocks a read finds data in, and after a compaction has looked at every chunk, a chunk with no data names no pack |
| Progress | `check/progress.rs` | Every operation answers by its deadline; after settle every volume attaches, writes and reads. Every refusal is one the contract names. A handoff may delay a guest's request, never fail it; a slow or cut store link excuses no guest flush; a refused attach or promote excuses no later guest error; a damaged device map excuses nothing before the next start |

Every 4 KiB page written carries its write's id, so the history holds ids and a read says exactly which write it saw.

A rule must be shown to fail: each has a unit test over a hand-written history that breaks it, and the **exam** (`exam.rs`) switches fixed bugs back on
(`mut_*` features) and requires the simulator to find each one, with no hint about where it is.

## What a story must reach

Code that never runs in a story is not checked, however green the run. Production decides this list, not convenience: each line is something production does
that a small, polite story would not. `gen::reach` counts each one in every run, and a run in which one stays at zero says so.

| Production does | So a story must | Part |
|---|---|---|
| Serves guests over ublk, writing straight to the cache file (`pre_write_sync`, `zc_promote_for_write_with`, `commit_after_zc_write_with`) | Draw per story whether guest writes take that path or `BlockHandler::write`, driving the steps in `block/ublk/device.rs`'s order | node |
| Flushes at `DEFAULT_FLUSH_THRESHOLD` (1,024 blocks), compacts, sends packs over 5 MiB in parts | Draw a small flush threshold, and sometimes bytes that do not compress | generator, node |
| Collects garbage while guests write | Draw the grace of each `Act::Gc`, from zero up. The collector can be killed in the middle | storage |
| Stores equal content once | Write the same bytes twice, so an upload meets a deletion of the same content | generator, data rule |
| Replaces a node whose guest is still running | Let the old holder's guest keep writing and flushing after a takeover, and the old node's calls overlap the new one's | control, ownership rule |
| Loses power between emptying the WAL and syncing it | Write past one sector of the log, flush twice, publish, cut the power. The disk (`os/src/disk.rs`) may keep the zeros of a cut inside a page under the old length | disk, generator |
| Restarts the daemon under running guests: upgrade (handoff), stop (SIGTERM), crash | Do all three, and re-attach only when Beyond's instd would | node, control |
| Uploads many parts at once over a slow uplink (the lab, v0.12.0) | Send a big volume's first snapshot over a narrow link shared by all its parts | cloud, progress rule |
| Uses DynamoDB heads on AWS and S3 heads elsewhere | Draw the head store. S3 and DynamoDB fail separately | cloud |
| Forks blessed bases | Bless a base and fork it | control |
| Frees what a guest deletes, and compacts it away | Discard aligned and not, inside one block, across the chunk edge, whole chunks and volumes; over blocks never written, inherited, being uploaded and just evicted; delete and write again; aim deletes and writes at a compaction's requests, a cut, a handoff, a kill, a power loss, a failed sync and a full disk (`gen.rs`, the `Trim*` shapes) | generator, look |
| Reads what disks and networks damage | Flip bits, fail reads, cut bodies short: the answer is an error, never wrong bytes (but the local rot the data rules allow) | disk, cloud |
| Keeps data for years | At settle, read every volume, snapshot and base on a node with an empty disk | node, copies rule |

The measure is GlideFS's own history. For each past data-loss, fencing, collection and hang bug, either the exam finds it or this file names the test that
does. A bug that needs the ublk driver, the NBD wire or an interleaving of bare atomics is not the simulator's.

## Layer 5: running it

```
glidefs-sim run --seeds 0..1000 [--jobs N]   # each seed in its own process; prints failures, writes them to failures/
glidefs-sim replay <file|seed>               # same story, readable
glidefs-sim shrink <file>                    # the shortest plan with the same violation key
sim/lab.py exam                              # every reintroduced bug must be found (EXAM.md)
```

A failure is three files: the plan with its seed and violation (`.json`), the whole story as a person reads it with GlideFS's own log lines where they
happened (`.txt`), and its events (`.events.jsonl`). A seed alone replays only on the same build; the plan is what a regression test keeps. Read the
`.txt` first: `>>` marks the event that broke the promise, `*` the steps the violation names, `|` a line GlideFS logged.

`sim/lab.py run A..B` does it on E2B machines: one build for each state of the tree, kept, then many machines, every failure brought home to
`~/.cache/glidefs-sim/runs/`, and one `summary.txt`. `sim/lab.py replay` and `shrink` use the same kept build, so a second look takes seconds.

`sim/lab.py gaps [--log FILE]` names every log statement of GlideFS that no story of a run reached, those a real daemon's log has most often first:
the situations below are the ones somebody thought of, this list is the code's own. `run --calm` plays the same stories with no fault, no second
holder and no late request, and lists every warning and error GlideFS gave all the same: each is a stand-in's fault, GlideFS's, or no warning at all.
On 12-25, 1,400 stories reached 252 of 888 statements; the startup, the real devices and the container images are most of the rest.

**The audit** (`world/look.rs`) is what judges stored bytes. At settle each attached volume of a story that deletes is drained; where its flush threshold is small, a background
flush is provoked, for the compaction that follows it, and drained again. Then `stored_bytes` is asked of the node and every pack index its head names
is read from the true store, and every range the story wrote is read. What may differ legally, and so is not judged: a bit flipped anywhere (a block of
zeros may no longer be one), a read that failed, and a lost or damaged pack (the reads and `fsck` tell that).

Not covered by the trim rules: a store request a discard makes from a task it spawns (only its own task is watched); whether the disk gets emptier;
a sector of an unflushed write or trim holding a mix of two older values; atomicity across machines.

A green run says only that what was tried held, so a run also says what it tried: for each kind of step how many found something to act on and why the
others did not (a step that did nothing says why in the story), and which situations of the table above never came up. A run of 1,000 stories or more in
which a situation never came up, or half the steps of a kind did nothing, fails (`TESTED TOO LITTLE`). In 12-2026 70% of guest I/O had been skipped
through thousands of green stories.
Every failure is one of three things, and the triage says which: a GlideFS bug (fix it, keep the shrunk plan as a test), a simulator bug (fix the layer that
lied), or a promise GlideFS never made (correct the rule here and in `ARCHITECTURE.md`, with the contract's text). Never a retry, never an ignore list.
