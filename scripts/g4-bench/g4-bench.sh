#!/usr/bin/env bash
# G4 before/after bench: create, wake and GC (n>=30, p50/p95, S3 requests per op) on two refs with the SAME harness.
#
#   scripts/g4-bench/g4-bench.sh [--before main] [--after layout-v51] [--n 30] [--model-ms 20,15,30,20,60] [--out DIR]
#
# For each ref: a worktree of origin/<ref>, the one harness file copied in as glidefs/examples/g4_bench.rs from g4_bench.rs.in (G4_PROMOTE_REQ filled for that
# ref's promote signature), built and run. Prints both runs and a diff table. Needs a machine that builds glidefs (run it on AWS:
# `MR_SCRIPT=scripts/g4-bench/g4-bench.sh ~/.cache/tmp/model-run-aws.sh ...`, or via model-run-aws.sh --worktree). The arms run over an
# in-process counting store with modelled S3 latency (default: the GCCOST model, get 20 / head 15 / put 30 / del 20 / list-page 60 ms),
# so the numbers are layout cost under one latency model; `--model-ms 0,0,0,0,0` gives raw CPU cost.
# The full-stack (instd + orchestrator, 2 nodes) wake number is a separate, costlier measurement: perf1208/wake-anywhere/harness
# (driver.sh + job-run.sh, WA_N=30) with PROOF_GLIDEFS_BIN set to a host build of each ref.
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(git -C "$HERE" rev-parse --show-toplevel)
BEFORE=main AFTER=layout-v51 N=30 MS=20,15,30,20,60 OUT=${G4_BENCH_OUT:-$HOME/.cache/g4-bench/$(date -u +%Y%m%dT%H%M%S)}
while [ $# -gt 0 ]; do case $1 in --before) BEFORE=$2; shift 2;; --after) AFTER=$2; shift 2;; --n) N=$2; shift 2;; --model-ms) MS=$2; shift 2;; --out) OUT=$2; shift 2;; *) echo "unknown $1" >&2; exit 2;; esac; done
[ "$N" -ge 30 ] || { echo "n must be >= 30" >&2; exit 2; }
mkdir -p "$OUT"
trap 'for w in "$OUT"/wt-*; do [ -d "$w" ] && git -C "$REPO" worktree remove --force "$w"; done' EXIT
git -C "$REPO" fetch -q origin "$BEFORE" "$AFTER"
run() { # label ref
  local label=$1 ref=$2 wt=$OUT/wt-$1
  git -C "$REPO" worktree add -q --detach "$wt" "origin/$ref"
  local req=''; grep -q 'request_id: Option<&str>' "$wt/glidefs/src/block/router.rs" && req=', Some("r")'
  local pr='\1'; [ -f "$wt/glidefs/src/block/pack_ref.rs" ] && pr='glidefs::block::pack_ref::PackRef::Chunk(\1)'
  sed -e "s|G4_PROMOTE_REQ|$req|" -e "s|G4_PACK_REF(\([a-z]*\))|$pr|" "$HERE/g4_bench.rs.in" > "$wt/glidefs/examples/g4_bench.rs"
  grep -q 'fn with_cond_delete' "$wt/glidefs/src/block/router.rs" || sed -i -e '/G4:COND-BEGIN/,/G4:COND-END/d' -e '/G4:COND$/d' "$wt/glidefs/examples/g4_bench.rs"
  local tgt=${CARGO_TARGET_DIR:-$wt/glidefs/target}
  ( cd "$wt/glidefs" && CARGO_TARGET_DIR=$tgt cargo build -q --release --features test-utils --example g4_bench )
  echo "== $label ($ref @ $(git -C "$wt" rev-parse --short HEAD))" | tee "$OUT/$label.txt"
  "$tgt/release/examples/g4_bench" --n "$N" --model-ms "$MS" --out "$OUT/$label.keys" | tee -a "$OUT/$label.txt"
  git -C "$REPO" worktree remove --force "$wt"
}
run before "$BEFORE"
run after "$AFTER"
echo; echo "== diff (before=$BEFORE after=$AFTER)"
python3 - "$OUT/before.keys" "$OUT/after.keys" <<'PY'
import sys,re
def load(p):
    d={}
    for l in open(p):
        k,_,v=l.strip().partition("="); d[k]=v
    return d
a,b=load(sys.argv[1]),load(sys.argv[2])
print(f"{'key':34} {'before':>12} {'after':>12} {'after/before':>13}")
for k in a:
    if k.endswith(("_p50_ms","_p95_ms","_requests_per_op")):
        x=float(a[k].split()[0]); y=float(b.get(k,'nan').split()[0])
        print(f"{k:34} {x:12.1f} {y:12.1f} {y/x if x else float('nan'):13.2f}")
PY
echo "raw: $OUT"
