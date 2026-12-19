#!/usr/bin/env bash
# test-gate-mutants.sh: gate-mutants.py on a fixture repo. Green: one mutant forwarded, cfg'd, registered with a kernels test.
# Red: an unregistered mutant, an unforwarded one, a vacuous one, an undeclared cfg, a filter naming no test, a stale row, a hand list
# in CI, an unused kernel module, a tracked gap added vs base, and a new mutant with no red Rust test.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); t=${TMPDIR:-$HOME/.cache/tmp}; mkdir -p "$t"; d=$(mktemp -d "$t/mutgate.XXXXXX"); trap 'rm -rf "$d"' EXIT
cd "$d"; git init -q; git config user.email t@t; git config user.name t
mkdir -p kernels/src glidefs/src scripts/gates .github/workflows
printf '[features]\nmut_a = []\n' > kernels/Cargo.toml; printf '[features]\nmut_a = ["glidefs-kernels/mut_a"]\n' > glidefs/Cargo.toml
echo 'pub mod purge_gate;' > kernels/src/lib.rs
echo 'pub fn f() { if cfg!(feature = "mut_a") { return; } }' > kernels/src/purge_gate.rs
echo 'fn g() { purge_gate::f(); }' > glidefs/src/a.rs
echo 'name: x' > .github/workflows/rust.yml
R=scripts/gates/mutants.tsv; printf 'mut_a\ty\tkernels\t-\n' > $R
touch scripts/gates/gate-mutants.py
printf '# ahead of wiring\n' > kernels/AHEAD.toml
git add -A; git commit -qm base
g() { python3 "$here/gate-mutants.py" "$d" HEAD; }
out=$(g) && echo "$out" | grep -q 'gate-mutants OK' || { echo "FAIL: fixture not green"; echo "$out"; exit 1; }
red() { if out=$(g); then echo "FAIL: $1 stayed green"; exit 1; fi; echo "$out" | grep -q "$2" || { echo "FAIL: $1 wrong reason"; echo "$out"; exit 1; }; echo "red ok: $1"; git checkout -q -- . ; git reset -q; git clean -fdq; }
printf 'mut_b = []\n' >> kernels/Cargo.toml; red "a mutant with no registry row" 'NO-ROW mut_b'
printf 'mut_b = []\n' >> kernels/Cargo.toml; printf 'mut_b\ty\tkernels\t-\n' >> $R; echo 'fn h() { if cfg!(feature = "mut_b") {} }' >> kernels/src/purge_gate.rs
red "a kernels mutant glidefs does not forward" 'NOT-FORWARDED mut_b'
printf 'mut_b = []\n' >> kernels/Cargo.toml; printf 'mut_b = ["glidefs-kernels/mut_b"]\n' >> glidefs/Cargo.toml; printf 'mut_b\ty\tkernels\t-\n' >> $R
red "a mutant no code consults" 'VACUOUS mut_b'
echo 'fn h() { if cfg!(feature = "mut_typo") {} }' >> kernels/src/purge_gate.rs; red "a cfg on an undeclared feature" 'UNDECLARED-CFG mut_typo'
printf 'mut_a\ty\tglidefs:a_test_that_was_renamed\t-\n' > $R; red "a filter naming no test" 'NO-TEST mut_a'
printf 'mut_a\ty\tkernels\t-\nmut_gone\ty\tkernels\t-\n' > $R; red "a stale row" 'STALE-ROW mut_gone'
printf 'mut_a\ty\t-\t-\n' > $R; red "a mutant with no Rust test and no tracker" 'NO-TRACKER mut_a'
printf 'mut_a\ty\tkernels\t-\n' > $R; echo '      - run: for f in mut_a; do :; done' >> .github/workflows/rust.yml; red "a hand-written mutant list in CI" 'CI-HAND-LIST'
echo 'pub mod orphan;' >> kernels/src/lib.rs; echo 'pub fn o() {}' > kernels/src/orphan.rs; red "a kernel no production code calls" 'KERNEL-UNUSED orphan'
ent() { printf '[[ahead]]\nfn = "%s"\ntracker = "Q-1"\nwired_by = "lane-x"\nsince = "2026-12-11"\n' "$1" > kernels/AHEAD.toml; git add -A; }
echo 'pub mod orphan;' >> kernels/src/lib.rs; echo 'pub fn o() {}' > kernels/src/orphan.rs; ent orphan
g | grep -q 'gate-mutants OK' && echo "green ok: a listed unused kernel" || { echo "FAIL: listed unused must be green"; exit 1; }
ent orphan::o; g | grep -q 'gate-mutants OK' && echo "green ok: a listed unused kernel fn" || { echo "FAIL: listed unused fn must be green"; exit 1; }
echo 'fn w() { orphan::o(); }' >> glidefs/src/a.rs; red "a listed kernel that gained a production caller" 'AHEAD-WIRED orphan::o'
echo 'pub mod orphan;' >> kernels/src/lib.rs; echo 'pub fn o() {}' > kernels/src/orphan.rs; ent ghost; red "a listed module that does not exist" 'AHEAD-MISSING ghost'
echo 'pub mod orphan;' >> kernels/src/lib.rs; echo 'pub fn o() {}' > kernels/src/orphan.rs; ent orphan::nope; red "a listed fn that does not exist" 'AHEAD-MISSING orphan::nope'
printf '[[ahead]]\nfn = "purge_gate"\n' > kernels/AHEAD.toml; red "an entry without tracker/wired_by/since" 'AHEAD-BAD purge_gate'
printf 'mut_a\tclaimed\tkernels\tGAPS:C2\n' > $R; red "a tracked gap added vs base" 'TRACKED-GREW mut_a'
git checkout -q -- .; printf 'mut_a\ty\t-\tGAPS:C2\n' > $R; git commit -qam gap
printf 'mut_a\ty\tkernels\t-\n' > $R
g | grep -q 'gate-mutants OK' && echo "green ok: a tracked gap burnt down" || { echo "FAIL: burning a gap down must be green"; exit 1; }
git checkout -q -- .
printf 'mut_n\ty\t-\tGAPS:C2\n' >> $R; printf 'mut_n = []\n' >> kernels/Cargo.toml; printf 'mut_n = ["glidefs-kernels/mut_n"]\n' >> glidefs/Cargo.toml; echo 'fn n() { if cfg!(feature = "mut_n") {} }' >> kernels/src/purge_gate.rs
red "a new mutant with no red Rust test" 'TRACKED-GREW mut_n'
printf 'mut_a\ty\tglidefs:\t-\n' > $R; red "an empty filter matches no test" 'NO-TEST mut_a'
printf 'mut_a\ty\tmodels:a_test_that_was_renamed\t-\n' > $R; red "a models leg naming no test" 'NO-TEST mut_a'
mkdir -p models; printf '[package]\nname = "m"\n' > models/Cargo.toml; printf 'mut_a\ty\t-+models:a_model_test\t-\n' > $R; red "a + joining a no-test leg" 'BAD-ROW mut_a'
mkdir -p models/tests; printf '[package]\nname = "m"\n[features]\nmut_a = ["glidefs-kernels/mut_a"]\n' > models/Cargo.toml; printf '#[test]\nfn a_model_test() {}\n' > models/tests/t.rs
printf 'mut_a\ty\tkernels+models:a_model_test\t-\n' > $R; git add -A
g | grep -q 'gate-mutants OK' && echo "green ok: a kernels leg joined to a models leg" || { echo "FAIL: kernels+models must be green"; exit 1; }
git checkout -q -- . ; git reset -q; git clean -fdq
printf 'mut_a\ty\tkernels\t-\n' > $R
out=$(python3 "$here/gate-mutants.py" "$d" no-such-ref 2>&1 || true); if echo "$out" | grep -q BAD-BASE; then echo "red ok: a bad base ref"; else echo "FAIL: bad base must fail"; exit 1; fi
out=$(python3 "$here/gate-mutants.py" "$d" 2>&1 || true); if echo "$out" | grep -q 'NO-BASE'; then echo "red ok: no base ref"; else echo "FAIL: no base must fail"; exit 1; fi
echo "test-gate-mutants OK"
