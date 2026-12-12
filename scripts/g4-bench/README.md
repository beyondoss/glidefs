# g4-bench

`g4-bench.sh [--before main] [--after layout-v51] [--n 30]`: create, wake and GC, n>=30 each, p50/p95 and S3 requests per op, the same harness
(`g4_bench.rs.in`) built against each ref. In-process: `InMemory` behind a counting store with modelled S3 latency (get 20 / head 15 / put 30 / del 20 /
list-page 60 ms); no AWS store is called (AWS is only the build/run machine). Requests are counted as S3 bills them: each multipart create, part and
complete is a PUT; a LIST is one request per 1000-key page. Each wake runs on a fresh node (new router, empty cache dir and caches; construction is outside the timed window).

Baseline 2026-12-11, n=30, raw output in `raw/`: main 6b53cb00, layout-v51 1d31ec7f.

| op | main p50 / p95 ms | layout-v51 p50 / p95 ms | requests per op (main / v51) |
|---|---|---|---|
| create | 50.5 / 51.2 | 49.8 / 50.9 | 3.0 / 3.0 |
| wake (cold node) | 72.1 / 72.7 | 72.0 / 72.9 | 4.9 / 4.9 |
| GC pass (50 vols x 25 live, 5 dead, 3 snaps) | 845.1 / 848.5 | 843.6 / 846.7 | 1800 / 1800 |

Identical on both refs: nothing of v5.1 is wired into these paths yet. Rerun after each wiring lane; a diff is the lane's effect.
Full-stack wake (instd + orchestrator, 2 nodes): perf1208/wake-anywhere baseline (cross p50 1.322 s, p95 1.417 s, n=30), a costlier separate run.

## Failure modes

| failure | outcome |
|---|---|
| n < 30 | `--n` below 30 is refused by both the script and the binary |
| a bench op returns an error | `unwrap()` panics, the run exits non-zero, no numbers are written |
| a woken volume reads other bytes | assertion fails, run aborts |
| the GC pass deletes other than exactly the dead packs | assertion fails, run aborts |
| a ref's API drifts from the harness (W5 changes the GC seed calls) | compile error on that ref, loud; port `gc_arm` |
| build or run fails in `g4-bench.sh` | `set -e` aborts; an EXIT trap removes the ref worktrees |
| background work inside a timed window | counted into that arm (the model flag is global); arms run one at a time |
