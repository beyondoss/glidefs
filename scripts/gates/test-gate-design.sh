#!/usr/bin/env bash
# test-gate-design.sh [--mutants]: gate-design.py on a fixture repo. Green: one live rule (kernel fn, production caller, model caller, test, mutant) and
# one open rule, an exact request budget. Red: a missing kernel fn, a production caller or a model actor that does not call the kernel, a missing test,
# an unregistered / non-Verus / foreign mutant, an empty backend, a resolving open row, an open row with no tracker, a live row
# lost, a deleted row, a kernel AHEAD at a release, a missing budget, a budget that accepts fewer requests.
# --mutants: the mutants of the gate itself (T8.4): with GATE_DESIGN_MUTANT set, this self-test must go red for each of them.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
if [ "${1:-}" = "--mutants" ]; then
  for m in mut_gate_ignores_model_column mut_budget_at_most; do
    if GATE_DESIGN_MUTANT=$m bash "$here/test-gate-design.sh" >/dev/null 2>&1; then echo "FAIL: $m left the self-test green"; exit 1; fi
    echo "red ok: $m turns test-gate-design.sh red"
  done
  echo "test-gate-design --mutants OK"; exit 0
fi
t=${TMPDIR:-$HOME/.cache/tmp}; mkdir -p "$t"; d=$(mktemp -d "$t/designgate.XXXXXX"); trap 'rm -rf "$d"' EXIT
cd "$d"; git init -q; git config user.email t@t; git config user.name t
mkdir -p kernels/src glidefs/src/block models/src scripts/gates
cp "$here/_parse.py" scripts/gates/
echo 'pub mod k;' > kernels/src/lib.rs
printf 'pub fn f() -> bool { cfg!(feature = "mut_a") }\npub fn g() {}\n' > kernels/src/k.rs
printf 'use glidefs_kernels::k as kk;\nuse glidefs_kernels::k::{self as k2, g};\nfn aliased() { let _ = kk::f(); }\nfn aliased_self() { let _ = k2::f(); }\nfn prod_caller() { let _ = k::f(); }\n#[cfg(test)]\nmod tests { fn t() { k::g(); } }\nfn only_in_tests() {}\n' > glidefs/src/p.rs
printf 'use glidefs_kernels::k::f;\nstruct Actor;\nimpl Actor { fn step(&self) { let _ = f(); } fn other(&self) {} }\nfn restates() { let _ = 1; }\n' > models/src/m.rs
cat > glidefs/src/block/api.rs <<'RS'
#[cfg(test)]
mod tests {
    const X_UNATTRIBUTED: &str = "x";
    const BUDGET_WARM: &[(&str, (usize, usize, usize, usize, usize))] = &[("op", (1, 0, 1, 0, 0))];
    const BUDGET_COLD: &[(&str, (usize, usize, usize, usize, usize))] = &[("op", (2, 0, 1, 0, 0))];
    fn check_budget(g: (usize, usize, usize, usize, usize), w: (usize, usize, usize, usize, usize)) { assert!(g == w); if g != w { panic!(); } }
    #[tokio::test]
    async fn request_budget() { check_budget((1, 0, 1, 0, 0), (1, 0, 1, 0, 0)); }
    #[test]
    fn a_test() {}
}
RS
M=scripts/gates/mutants.tsv; printf 'mut_a\ty\tkernels\t-\nmut_b\t-\tkernels\t-\nmut_c\ty\t-\tGAPS:C2\nmut_d\ty\tkernels\t-\n' > $M
printf 'mut_a = []\n' > kernels/Cargo.toml; echo 'fn z() { cfg!(feature = "mut_d"); }' > glidefs/src/z.rs; echo 'fn y() { cfg!(feature = "mut_b"); cfg!(feature = "mut_c"); }' >> kernels/src/k.rs
R=scripts/gates/DESIGN-RULES.tsv
LIVE=$(printf 'R1\ts1\tk::f\tglidefs/src/p.rs::prod_caller\tmodels/src/m.rs::Actor::step\ta_test\tmut_a\ts3\ty\t-\ta rule')
OPEN=$(printf 'R2\ts2\t-\t-\t-\t-\t-\t-\tn\tCONF:2\tan open rule')
printf '%s\n%s\n' "$LIVE" "$OPEN" > $R
touch scripts/gates/gate-design.py; printf '# none\n' > kernels/AHEAD.toml
git add -A; git commit -qm base
g() { python3 "$here/gate-design.py" "$d" HEAD "$@"; }
out=$(g) && echo "$out" | grep -q 'gate-design OK' && echo "$out" | grep -q '2 rules, 1 live, 1 open' || { echo "FAIL: fixture not green"; echo "$out"; exit 1; }
red() { if out=$(g ${3:-}); then echo "FAIL: $1 stayed green"; exit 1; fi; echo "$out" | grep -q "$2" || { echo "FAIL: $1 wrong reason"; echo "$out"; exit 1; }; echo "red ok: $1"; git checkout -q -- . ; git reset -q; git clean -fdq; }
row() { printf '%s\n%s\n' "$1" "$OPEN" > $R; }
F() { echo "$LIVE" | awk -F'\t' -v OFS='\t' -v c="$1" -v v="$2" '{$c=v; print}'; }
row "$(F 3 k::nope)"; red "a kernel fn that does not exist" 'KERNEL-MISSING R1'
row "$(F 4 glidefs/src/p.rs::aliased)"; g | grep -q 'gate-design OK' && echo "green ok: a caller through a module alias" || { echo "FAIL: an aliased kernel call must be green"; exit 1; }; git checkout -q -- .
row "$(F 4 glidefs/src/p.rs::aliased_self)"; g | grep -q 'gate-design OK' && echo "green ok: a caller through a self alias" || { echo "FAIL: a self-aliased kernel call must be green"; exit 1; }; git checkout -q -- .
row "$(F 4 glidefs/src/p.rs::only_in_tests)"; red "a production caller with no kernel call" 'PROD-NOCALL R1'
row "$(F 4 glidefs/src/p.rs::gone)"; red "a production caller that does not exist" 'PROD-MISSING R1'
row "$(F 5 models/src/m.rs::restates)"; red "a model fn that restates the transition" 'MODEL-NOCALL R1'
row "$(F 5 models/src/m.rs::Actor::other)"; red "a model method of the right type that does not call the kernel" 'MODEL-NOCALL R1'
row "$(F 5 glidefs/src/p.rs::prod_caller)"; red "a model column outside models/src" 'MODEL-MISSING R1'
row "$(F 6 no_such_test)"; red "a test that does not exist" 'TEST-MISSING R1'
row "$(F 7 mut_zz)"; red "a mutant not in the registry" 'MUTANT-UNREGISTERED R1'
row "$(F 7 mut_b)"; red "a mutant Verus does not sweep" 'MUTANT-NOT-VERUS R1'
row "$(F 7 mut_c)"; red "a mutant with no Rust test" 'MUTANT-NO-RUST-TEST R1'
row "$(F 7 mut_d)"; red "a mutant of another module" 'MUTANT-ELSEWHERE R1'
row "$(F 8 '')"; red "an empty backend column" 'BACKEND-EMPTY R1'
printf '%s\n%s\n' "$LIVE" "$(echo "$LIVE" | awk -F'\t' -v OFS='\t' '{$1="R2"; $9="n"; $10="CONF:2"; print}')" > $R; red "an open row whose columns all resolve" 'ROW-RESOLVES R2'
printf '%s\n%s\n' "$LIVE" "$(echo "$OPEN" | awk -F'\t' -v OFS='\t' '{$10="-"; print}')" > $R; red "an open row with no tracker" 'NO-TRACKER R2'
PARTIAL=$(echo "$LIVE" | awk -F'\t' -v OFS='\t' '{$1="R2"; $5="-"; $9="n"; $10="T-8.2-writer"; print}')
printf '%s\n%s\n' "$LIVE" "$PARTIAL" > $R; g | grep -q 'gate-design OK' && echo "green ok: an open row with its model column still open" || { echo "FAIL: a partial open row is green"; exit 1; }
printf '%s\n%s\n' "$LIVE" "$(echo "$PARTIAL" | awk -F'\t' -v OFS='\t' '{$4="glidefs/src/p.rs::only_in_tests"; print}')" > $R; red "an open row whose filled column does not resolve" 'PROD-NOCALL R2'
printf '%s\n' "$LIVE" > $R; red "a deleted row" 'ROW-DELETED R2'
printf '%s\n%s\n%s\n' "$LIVE" "$OPEN" "$(echo "$OPEN" | awk -F'\t' -v OFS='\t' '{$1="R3"; $10="CONF:3"; print}')" > $R
g | grep -q 'gate-design OK' && echo "green ok: a new rule may land open with a tracker" || { echo "FAIL: a new open row with a tracker must be green"; exit 1; }; git checkout -q -- .
printf '%s\n%s\n' "$(echo "$LIVE" | awk -F'\t' -v OFS='\t' '{$9="n"; $10="CONF:1"; $5="-"; print}')" "$OPEN" > $R; red "a live row lost" 'LIVE-LOST R1'
printf '[[ahead]]\nfn = "k::f"\ntracker = "Q-1"\nwired_by = "x"\nsince = "2026-12-12"\n' > kernels/AHEAD.toml
out=$(g) && echo "green ok: an AHEAD kernel before a release" || { echo "FAIL: AHEAD is fine off a release"; echo "$out"; exit 1; }
red "a rule kernel AHEAD at a release" 'AHEAD-AT-RELEASE R1' --release
sed -i 's/fn check_budget/fn check_budget_renamed/' glidefs/src/block/api.rs; red "a budget test with no check_budget" 'BUDGET-MISSING'
sed -i 's/const X_UNATTRIBUTED/const Y/;s/X_UNATTRIBUTED//' glidefs/src/block/api.rs; red "X folded into the budget (no separate line)" 'BUDGET-MISSING'
sed -i 's/assert!(g == w); if g != w { panic!(); }/assert!(g.0 <= w.0 \&\& g.2 <= w.2);/' glidefs/src/block/api.rs; red "a budget that accepts fewer requests" 'BUDGET-AT-MOST'
echo "test-gate-design OK"
