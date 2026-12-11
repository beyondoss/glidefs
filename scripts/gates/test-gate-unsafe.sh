#!/usr/bin/env bash
# test-gate-unsafe.sh: gate-unsafe.py on a fixture. Green: every unsafe has a SAFETY comment (above, same line, or inside).
# Red: a new unsafe with none, a stale baseline row, a baseline that grew against base.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); t=${TMPDIR:-$HOME/.cache/tmp}; mkdir -p "$t"; d=$(mktemp -d "$t/unsafegate.XXXXXX"); trap 'rm -rf "$d"' EXIT
cd "$d"; git init -q; git config user.email t@t; git config user.name t; mkdir -p src scripts/gates
cat > src/a.rs <<'R'
fn a() {
    // SAFETY: getpid has no preconditions.
    let p = unsafe { libc::getpid() };
    let q = unsafe { libc::getpid() }; // SAFETY: same.
    let r =
        // SAFETY: continued statement.
        unsafe { libc::getpid() };
    unsafe {
        // SAFETY: inside.
        libc::getpid();
    }
}
R
touch scripts/gates/unsafe-baseline.tsv; git add -A; git commit -qm base
g() { python3 "$here/gate-unsafe.py" "$d" HEAD; }
out=$(g) && echo "$out" | grep -q 'gate-unsafe OK' || { echo "FAIL: fixture not green"; echo "$out"; exit 1; }
red() { if out=$(g); then echo "FAIL: $1 stayed green"; exit 1; fi; echo "$out" | grep -q "$2" || { echo "FAIL: $1 wrong reason"; echo "$out"; exit 1; }; echo "red ok: $1"; git checkout -q -- . ; git reset -q; git clean -fdq; }
printf 'fn b() { unsafe { libc::getpid(); } }\n' >> src/a.rs; red "a new unsafe with no SAFETY" 'OVER-BASELINE src/a.rs'
printf 'unsafe fn c() {}\n' >> src/a.rs; red "an unsafe fn with no SAFETY/Safety doc" 'OVER-BASELINE src/a.rs'
printf 'struct S;\nunsafe impl Send for S {}\n' >> src/a.rs; red "an unsafe impl with no SAFETY" 'OVER-BASELINE src/a.rs'
printf 'macro_rules! m { () => { unsafe { libc::getpid() } }; }\n' >> src/a.rs; red "an unsafe block inside a macro with no SAFETY" 'OVER-BASELINE src/a.rs'
printf '/// # Safety\n/// caller holds the fd.\nunsafe fn c() {}\n// SAFETY: S owns nothing thread-bound.\nunsafe impl Send for S {}\nstruct S;\n' >> src/a.rs; g | grep -q 'gate-unsafe OK' || { echo "FAIL: documented unsafe fn/impl not green"; exit 1; }; echo "green ok: documented unsafe fn and impl"; git checkout -q -- . ; git clean -fdq
printf 'src/a.rs\t2\n' > scripts/gates/unsafe-baseline.tsv; red "a baseline row above the real count" 'STALE-BASELINE src/a.rs'
printf 'fn b() { unsafe { libc::getpid(); } }\n' >> src/a.rs; printf 'src/a.rs\t1\n' > scripts/gates/unsafe-baseline.tsv; red "a baseline that grew against base" 'BASELINE-GREW src/a.rs'
echo "test-gate-unsafe OK"
