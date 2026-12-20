#!/usr/bin/env bash
# sweep-mutants.sh <worktree> [--changed <base-ref>] [--only <regex>] [--name <label>] [--type c8i.2xlarge]: the dynamic half of
# gate-mutants.py. For every registry row (scripts/gates/mutants.tsv) with a Rust test it builds the tree with the mutant on and demands
# the registered test goes RED; the clean build of the kernels group must be green. Runs on AWS (model-run-aws.sh: one spot builder per
# group, torn down on exit), never on the runner: a glidefs variant is a full rebuild.
#   --changed <base>  only rows whose cfg-site file, Cargo.toml row or registry row changed vs <base> (the PR gate); default: every row
#   --only <regex>    only mutants matching it
# A glidefs row's filter is passed per variant (@TF=, an env var model-run-aws.sh appends to the test args); a glidefs variant is `--lib` only. Built with `test-utils,ublk`, so a ublk-gated test is a leg too.
# A models: leg builds glidefs-models with the mutant (models/Cargo.toml forwards it to the kernels) and filters the same way.
# Needs MODEL_RUN_AWS (default ~/.cache/tmp/model-run-aws.sh) and MR_LAUNCH_TREE (a beyond tree that has proof/aws/up.sh).
set -euo pipefail
wt=$(cd "${1:?usage: sweep-mutants.sh <worktree> [--changed base] [--only re] [--name label]}" && pwd); shift
changed="" only="." name="gfs-mut-$(git -C "$wt" rev-parse --short HEAD)" type=c8i.2xlarge
while [ $# -gt 0 ]; do case "$1" in --changed) changed=$2; shift 2;; --only) only=$2; shift 2;; --name) name=$2; shift 2;; --type) type=$2; shift 2;; *) echo "unknown arg $1" >&2; exit 2;; esac; done
MR=${MODEL_RUN_AWS:-$HOME/.cache/tmp/model-run-aws.sh}; export MR_LAUNCH_TREE=${MR_LAUNCH_TREE:?a beyond tree with proof/aws/up.sh}
t=${TMPDIR:-$HOME/.cache/tmp}; mkdir -p "$t"; sel=$(mktemp "$t/sweep.XXXXXX"); trap 'rm -f "$sel"' EXIT
python3 - "$wt" "$changed" "$only" >"$sel" <<'PY'
import sys, re, subprocess, os
wt, base, only = sys.argv[1:4]
rows = [l.rstrip("\n").split("\t") for l in open(f"{wt}/scripts/gates/mutants.tsv") if l.strip() and not l.startswith("#")]
want = None
if base:
    diff = subprocess.check_output(["git", "-C", wt, "diff", "--name-only", f"{base}...HEAD"]).decode().split()
    full = subprocess.check_output(["git", "-C", wt, "diff", f"{base}...HEAD", "--", "kernels/Cargo.toml", "glidefs/Cargo.toml", "models/Cargo.toml", "scripts/gates/mutants.tsv"]).decode()
    sites = {}
    for f in subprocess.check_output(["git", "-C", wt, "ls-files", "*.rs"]).decode().split():
        for m in re.finditer(r'feature\s*=\s*"(mut_\w+)"', open(f"{wt}/{f}", errors="replace").read()): sites.setdefault(m.group(1), set()).add(f)
    want = {r[0] for r in rows if (sites.get(r[0], set()) & set(diff)) or r[0] in full}
for r in rows:
    if r[2] not in ("-", "verus-only") and re.search(only, r[0]) and (want is None or r[0] in want):
        # A row's rust column is one leg or several joined by `+`: one selected line per leg.
        for leg in r[2].split("+"): print("\t".join([r[0], r[1], leg]))
PY
nk=$(awk -F'\t' '$3=="kernels"' "$sel" | wc -l); ng=$(awk -F'\t' '$3 ~ /^glidefs:/' "$sel" | wc -l); nm=$(awk -F'\t' '$3 ~ /^models:/' "$sel" | wc -l)
echo "sweep: $nk kernels mutants, $ng glidefs mutants, $nm model mutants"; rc=0
if [ "$nk" -gt 0 ]; then
  args=(--variant ""); while IFS=$'\t' read -r m _ _; do args+=(--expect-red "$m"); done < <(awk -F'\t' '$3=="kernels"' "$sel")
  "$MR" --worktree "$wt" --name "$name-k" --type "$type" "${args[@]}" -- -p glidefs-kernels -- || rc=1
fi
if [ "$ng" -gt 0 ]; then
  args=(); while IFS=$'\t' read -r m _ r; do args+=(--expect-red "$m@TF=${r#glidefs:}"); done < <(awk -F'\t' '$3 ~ /^glidefs:/' "$sel")
  "$MR" --worktree "$wt" --name "$name-g" --type "$type" --features test-utils,ublk "${args[@]}" -- -p glidefs --lib -- --test-threads=8 || rc=1
fi
if [ "$nm" -gt 0 ]; then
  args=(); while IFS=$'\t' read -r m _ r; do args+=(--expect-red "$m@TF=${r#models:}"); done < <(awk -F'\t' '$3 ~ /^models:/' "$sel")
  "$MR" --worktree "$wt" --name "$name-m" --type "$type" "${args[@]}" -- -p glidefs-models -- --test-threads=1 || rc=1
fi
[ $rc = 0 ] && echo "sweep-mutants OK: every registered mutant went red" || echo "SWEEP-MUTANTS-RED: a mutant stayed green (see the BAD lines)"
exit $rc
