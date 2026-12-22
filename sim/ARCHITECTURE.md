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
  subset of the unsynced ones (torn at 512 bytes), and a directory entry only if its directory was synced or the seed says it survived.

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
  where requests wait, fail, or land and lose their reply. The production `DdbMetaStore` talks to the fake table through its transport trait (`DdbApi`).
* **Node** (`world/node.rs`): one `Proc` running the production `ExportRouter` behind the production request handler (`block::api`), and one disk that
  outlives it. Guest I/O (`world/guest.rs`) goes to `BlockHandler`, as the NBD server's does, or along ublk's zero-copy path into the cache file. That path's
  `dispatch` needs a queue only a ublk worker can make, so its arms are walked again in `guest.rs`, naming the line of each: a change to an arm is made in both.
* **Control plane** (`world/control.rs`): the caller GlideFS is built for: one record per volume (pool, incarnation, placement generation, lease), as Beyond's
  orchestrator and instd keep it. It is an honest caller: a story it cannot produce is not a bug.
* **Lanes.** A plan's steps run in lanes: one per volume for guest I/O, one for control, one for GC, one for chaos. Steps in a lane run in order; lanes race.
* **Settle.** After the plan, every fault heals, dead nodes restart, writes stop, GC runs past its grace. Then promises about "eventually" are judged.

## Layer 4: the promises

| Rule | File | Promise |
|---|---|---|
| Data | `check/data.rs` | A read returns the newest write, or one racing it. A process that dies while its machine runs on (kill, `SIGTERM`, handoff) loses nothing answered Ok; a write it left unanswered is there or not, and stays so once read or flushed over. Kept is not durable: after a power loss each page holds its last flushed write or a later one, and once read it is settled. If the disk was lost, or the volume moves, it holds what was published, after the loss is accepted (`cache_lost`). Excused, each as `../ARCHITECTURE.md` ("A restart is not a power loss", "WAL") has it: an open that may find no usable `.boot` record (two failed syncs, a flipped `.boot`, failing reads) or a flipped WAL record may lose what was not flushed; a process killed after a failed sync that no guest was told of may claim nothing of its earlier writes by a later flush |
| Local rot | `check/data.rs` | GlideFS does not check the local copy of a data block when it reads it (the drive's error correction covers it, as for ext4). So a page may read as its value with flipped bits where a data file was hit (`Rotted`): on that disk, and once it may have uploaded it, wherever the volume and its copies are read. A flipped bit anywhere else is refused or has no effect |
| Ownership | `check/ownership.rs` | Once a newer owner has attached, nothing an older owner does afterwards is ever read or published |
| Copies | `check/copies.rs` | A snapshot or fork holds what the volume held at one moment between its request and its answer, and never changes. A retried fork may adopt the child its first attempt stored, so the window starts at the first send |
| Storage | `check/storage.rs` | Everything a live name needs exists and is intact, always (one documented leftover: the index entry of a snapshot whose delete was never answered Ok). Everything else is gone after settle, but a pack its volume's writer may still name (the slot rule, `../ARCHITECTURE.md`). Judged by `glidefs::fsck`, which shares no code with GC |
| Progress | `check/progress.rs` | Every operation answers by its deadline; after settle every volume attaches, writes and reads. Every refusal is one the contract names |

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
| Restarts the daemon under running guests: upgrade (handoff), stop (SIGTERM), crash | Do all three, and re-attach only when Beyond's instd would | node, control |
| Uses DynamoDB heads on AWS and S3 heads elsewhere | Draw the head store. S3 and DynamoDB fail separately | cloud |
| Forks blessed bases | Bless a base and fork it | control |
| Reads what disks and networks damage | Flip bits, fail reads, cut bodies short: the answer is an error, never wrong bytes (but the local rot the data rules allow) | disk, cloud |
| Keeps data for years | At settle, read every volume, snapshot and base on a node with an empty disk | node, copies rule |

The measure is GlideFS's own history. For each past data-loss, fencing, collection and hang bug, either the exam finds it or this file names the test that
does. A bug that needs the ublk driver, the NBD wire or an interleaving of bare atomics is not the simulator's.

## Layer 5: running it

```
glidefs-sim run --seeds 0..1000 [--jobs N]   # each seed in its own process; prints failures, writes them to failures/
glidefs-sim explore --seed S --stories N     # stories that learn from each other (below); failures named by their place in the campaign
glidefs-sim replay <file|seed>               # same story, readable
glidefs-sim shrink <file>                    # the shortest plan with the same violation key
glidefs-sim exam                             # every reintroduced bug must be found
```

### `explore`: a story that reached something new is varied

`run` draws every plan blind. `explore` (`explore.rs`, `gen/vary.rs`) keeps a pool of plans whose stories showed something no story of the
campaign had. Half of each round's plans are fresh from `gen`, half are the pool's, varied.

* **What a story showed** (`gen::signal`), from its history alone: each `gen::reach` situation with its count bucketed (1, 2, 3-4, 5-8, ...),
  and each ordered pair "B happened after A on the same volume or node". A collector run or the setup is about the whole story, so it pairs with
  everything. No line coverage, nothing in GlideFS. A story that did not end shows nothing: where it was cut off is the clock's doing.
* **The pool** holds 128 plans at most. A parent is the one of two drawn that showed the rarest thing. A plan whose last 32 variations showed
  nothing new leaves; a full pool drops the one that has gone longest without paying.
* **Variations** (one to three of: drop, repeat or swap steps; take a stretch or a lane of another pool plan; move a fault or collector run;
  change a gap, a node or a volume; change the schedule seed) are pure functions of two plans and an rng. A step is moved or copied whole.
* **Determinism.** Same seed, stories and build: the same stories in the same order for any `--jobs`. A round is 64 plans, all drawn before any
  runs, and taken in by their place in it. A shorter campaign is a longer one's beginning. Nothing is kept between campaigns.
* Campaign S draws its fresh plans from seeds S million on, so it can be compared with `run --seeds` of the same range (`sim/exam.sh`, `SEED` and
  `EXPLORE`).

**Measured, and not found to pay.** Nine put-back bugs, seeds 0 to 2, 1,000 stories a cell, on this tree. Of the six that `run` misses at seed
0, `run` found three (in 3 of 18 cells) and `explore` two (in 4 of 18): within chance. The other three are found by both within 7 stories, in the
first round, which is all fresh. A story of `explore`'s costs more (2.4 against 2.9 a second on 4 cores, 8 against 16 on 32). By the rule that a
part finding no more bugs per story is removed, `explore` should go.

A failure file is the plan, the seed and the violation. A seed alone replays only on the same build; the plan is what a regression test keeps.
Every failure is one of three things, and the triage says which: a GlideFS bug (fix it, keep the shrunk plan as a test), a simulator bug (fix the layer that
lied), or a promise GlideFS never made (correct the rule here and in `ARCHITECTURE.md`, with the contract's text). Never a retry, never an ignore list.
