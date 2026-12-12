# Rigor gates

Decisions live in pure kernels (`kernels/`, proven in Verus). These gates keep that true as the code changes. Each runs in CI (job
`Rigor gates`) and each has a fixture self-test (`test-gate-*.sh`) that shows it going red.

| Gate | Fails when | Data |
|---|---|---|
| `gate-sites.py` effect | a store delete/put or a local remove/rename sits in a fn that calls no kernel, or names no lock/CAS/fence | `sites.tsv` |
| `gate-sites.py` failloud | a Result on a store/S3/fs/channel effect is dropped (`let _ =`, `.ok()`, `.is_ok()` as a bool) or only logged | `sites.tsv` |
| `gate-sites.py` bound | an inline give-up bound (`for _ in 0..N`, `MAX_*` loop limit) is not a kernel item | `sites.tsv` |
| `gate-mutants.py` | a `mut_*` feature has no registry row, is not forwarded to `glidefs`, has no cfg site (vacuous), is cfg'd but undeclared, or names a test that does not exist; CI names a mutant by hand; a kernel module has no production caller and is not in `kernels/AHEAD.toml`; an `AHEAD.toml` entry has a production caller or names nothing | `mutants.tsv` |
| `gate-unsafe.py` | an `unsafe` block/fn/impl has no `// SAFETY:` comment (above it, on its line, or first inside) beyond the per-file backlog in `unsafe-baseline.tsv`; a baseline row is stale or grew | `unsafe-baseline.tsv` |
| `sweep-mutants.sh` (AWS) | a registered mutant leaves its test green | `mutants.tsv` |

## Rows

`sites.tsv`: `family file fn kind calls status ref why`. `status gap` is tracked work: `ref` is a tracker row (`GAPS:D2` = the 12-11 audit,
`UNREVIEWED` = the gate found it and nobody has read it yet). Gap rows only shrink against the base branch; fixing the site deletes the
row (a gap row on a guarded or gone site is STALE and fails). `status ok` says why the site is fine (>= 20 chars); an `ok` row for a
new effect site is refused: guard it.

`mutants.tsv`: `mutant verus rust ref`. `verus y` = CI runs `verify-kernels.sh --features <mutant>` and demands red; `claimed` = the
Cargo.toml comment claims a Verus red the sweep does not run yet (tracked). `rust kernels` = `cargo test -p glidefs-kernels` goes red;
`glidefs:<filter>` = `cargo test -p glidefs --features test-utils -- <filter>` goes red; `verus-only` = a spec-fn mutant no Rust test can see (verus must be `y`, ref says why; not Rust-red); `-` = no Rust test with teeth (tracked, never a
new row).

## Kernels ahead of wiring

A kernel may land before its production caller only if `kernels/AHEAD.toml` lists it (`[[ahead]]` with `fn` = `module` or `module::fn`, `tracker`, `wired_by`, `since`); that is the only way past `KERNEL-UNUSED`.
The gate fails `AHEAD-WIRED` when a listed entry gains a production caller (the wiring PR deletes the entry) and `AHEAD-MISSING` when it names nothing that exists.

## Run

    python3 scripts/gates/gate-sites.py . origin/main
    python3 scripts/gates/gate-mutants.py . origin/main
    scripts/gates/sweep-mutants.sh . --changed origin/main      # AWS; before reporting a PR ready

GlideFS has no `proof/properties.toml` (no property rows). Beyond's `claims` tool checks that every proven row names a mutant and every
refusal has a liveness partner; `mutants.tsv` is the mutant half of that. Rows with a stated proof, a mutant and a liveness partner are
the next format step (see the PR body).
