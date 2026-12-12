# g4-bench

`g4-bench.sh [--before main] [--after layout-v51] [--n 30]`: create, wake and GC, n>=30 each, p50/p95 and S3 requests per op, the same harness
(`g4_bench.rs.in`) built against each ref. Baseline 2026-12-12 (main c94eddf9 vs layout-v51 b52786f9, model 20/15/30/20/60 ms, n=30): create
p50 47.6 ms / p95 48.6 ms, 3.0 requests; wake p50 63.9 / p95 64.0 ms, 4.9 requests; GC pass (50 vols x 25 live, 5 dead, 3 snaps) p50 2.44 s,
2050 requests. Identical on both refs today: nothing of v5.1 is wired into these paths yet. Rerun after each wiring lane; a diff is the lane's effect.
Full-stack wake (instd + orchestrator, 2 nodes): perf1208/wake-anywhere baseline (cross p50 1.322 s, p95 1.417 s, n=30), a costlier separate run.
