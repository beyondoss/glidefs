# Rigor gates

Decisions live in pure kernels (`kernels/`, proven in Verus). These gates keep that true as the code changes. Each runs in CI (job
`Rigor gates`) and each has a fixture self-test (`test-gate-*.sh`) that shows it going red.

| Gate | Fails when | Data |
|---|---|---|
| `gate-sites.py` effect | a store delete/put or a local remove/rename sits in a fn that calls no kernel, or names no lock/CAS/fence | `sites.tsv` |
| `gate-sites.py` failloud | a Result on a store/S3/fs/channel effect is dropped (`let _ =`, `.ok()`, `.is_ok()` as a bool) or only logged | `sites.tsv` |
| `gate-sites.py` bound | an inline give-up bound (`for _ in 0..N`, `MAX_*` loop limit) is not a kernel item | `sites.tsv` |
| `gate-mutants.py` | a `mut_*` feature has no registry row, is not forwarded to `glidefs`, has no cfg site (vacuous), is cfg'd but undeclared, or names a test that does not exist; CI names a mutant by hand; a kernel module has no production caller and is not in `kernels/AHEAD.toml`; an `AHEAD.toml` entry has a production caller or names nothing | `mutants.tsv` |
| `gate-design.py` | a design rule (`DESIGN-RULES.tsv`) is live without its kernel fn, production caller, model actor, test, Verus-swept mutant and backend clause all resolving; an open rule resolves (flip it); a lost live rule or a deleted rule vs base; at a release (`--release`) a rule's kernel is still in `kernels/AHEAD.toml`; the request-budget test (`request_budget` in `glidefs/src/block/api.rs`, T8.3) is missing or accepts fewer requests than its exact budget | `DESIGN-RULES.tsv` |
| `gate-correspondence.py` | a Site a model names has no row in `models/CORRESPONDENCE.md` (or is not in `correspondence::ALL`), a row or `ALL` entry no model names, the doc and `ALL` disagree, or two rows name one production line (rule 6.3) | `models/CORRESPONDENCE.md` |
| `gate-unsafe.py` | an `unsafe` block/fn/impl has no `// SAFETY:` comment (above it, on its line, or first inside) beyond the per-file backlog in `unsafe-baseline.tsv`; a baseline row is stale or grew | `unsafe-baseline.tsv` |
| `sweep-mutants.sh` (AWS) | a registered mutant leaves its test green | `mutants.tsv` |

## Performer types

`performer-types.txt` lists the opaque go-ahead types (`type<TAB>kernel fn<TAB>why`): an effect fn that takes one is GUARDED. A guard is the output of a decision
over observed state, never an echo of the caller's input, so `gate-sites.py` also checks every listed type defined under `kernels/src`:

The MINT-* and SEALED-IMPL checks read the Rust syntax tree, not text: `scripts/gates/mintcheck` (a small Rust bin on `verus_syn`, which parses `verus! { }`
bodies, built offline by `gate-sites.py`; `MINTCHECK_TARGET_DIR` moves its target dir) parses every `.rs` file, so no formatting, attribute order or file layout
hides a mint. A call inside a mint fn resolves to a fn of the same crate (`mk()`, `Self::mk()`, `Ty::mk()`, `module::mk()`, `self.mk()`, a helper in another file)
through any chain, and a helper that returns the type is part of the mint. A tool that does not build or a file that does not parse is red (`MINTCHECK-FAILED`, `PARSE`), never skipped.

* `MINT-NO-OBSERVATION`: a pub fn (no `self`) returns the type and takes no parameter: anyone can call it for a go-ahead.
* `MINT-ECHO`: a pub fn (no `self`) that returns the type, directly or through helpers, with no `if`/`match`/`?`/loop/`.then` in it (a seeded
  `if cfg!(feature = ..)` mutant arm ignored; a kernel fn that feeds a field of the value counts as its decision), whether bare or wrapped in `Option`/`Result`;
  or whose Option/Result answer is a boolean combination of its own bool parameters (`if has && !hot {Some(T)} else {None}`, a `match` or `.then` on
  them, a helper that is one), or whose first statement is an `if` that reads a bool parameter itself (`if has_map && unconfirmed == 0`, `if !has_map {return None}`; a bool handed to a decision fn is that fn's input and passes: a bool is a caller's fact, never an observation); or that branches on a verdict-enum parameter listed in the optional 4th column of `performer-types.txt` for the type (`match v`, `v == X`, `if let P = v`, `matches!(v, ..)`); or whose every branch builds the same value (`if c {Tok} else {Tok}`, `if c {mk()} else {mk()}`): the "decision" is its arguments.
  Make it return `Option`/`Result` on a check, or delist the type and list the effect rows.
* `MINT-TRAIT`: a trait impl for a listed type (or any trait impl whose fn returns it) other than Debug/Display/Drop/PartialEq/Eq/Hash/Ord/Serialize/Error, or a derive (any `#[derive]` or `cfg_attr(.., derive(..))`) of Default/Deserialize/Clone/Copy: `Tok::from(x)` / `Tok::default()` builds it with no decision. Exempt as `Type::trait` / `Type::derive`.
* `SEALED-IMPL`: an impl of `MarkerPut` anywhere but `StoreMarkers` in `glidefs/src/oci/blob_pool.rs`, unless a seeded mutant's (`#[cfg(feature = "mut_..")]`).
* `PERFORMER-TYPES-TEST`: the compiler is the Clone/Copy authority. `glidefs/tests/performer_types_unforgeable.rs` has one
  `assert_not_impl_any!(path::Type: Clone, Copy)` per listed type; a listed type missing there, a line for an unlisted type, or an assertion for a type that also has a
  `Type::derive` exemption is red. A type that cannot satisfy it (one the Stateright model keeps in its state) needs a reviewed `Type::derive` row instead, saying who takes it.
* `MINT-OUTSIDE`: a struct literal or tuple-struct call of a listed struct in another file: only the defining module builds it (a name that is also an
  enum variant anywhere in `kernels/src` or `models/src` is skipped: text cannot tell them apart).
* A fn that is a real identity or a lock-backed capability, not a verdict, is exempt by name in `performer-mints.txt` (`Type::fn` or `module::fn`, a reason of
  at least 20 chars). A method that takes `self` derives from its handle and is not checked for echo.

When the ratchet scans the base ref it judges the base's sites by this tree's `performer-types.txt`: delisting a type turns its old sites back to open debt, so
their restored `gap` rows are not `GAP-GREW`.

## Gated fns

`performer-gated.txt` lists the fns that OPEN a held gate (`file<TAB>fn<TAB>Type<TAB>why >= 20`). Each must exist in its file outside tests and take a parameter whose type names `Type`
(`GATED-NO-TOKEN`: a bool, or an overload that takes none; `GATED-MISSING`: renamed or deleted, so a bool path may have replaced it; `GATED-BAD-ROW`). The compiler then refuses a caller
that has no go-ahead; the gate keeps the signature from drifting back (`test-gate-sites.sh` has the red fixtures).

## Test-only fns

`gate-sites.py` drops a fn whose attribute is exactly `#[cfg(test)]`, `#[cfg(any(test, feature = "test-utils"))]` or `#[cfg(feature = "test-utils")]` before it looks for sites: that code is compiled out of the binary. Any other spelling (`not(test)`, `all(..)`, another feature) or a `cfg(test)` statement inside a fn exempts nothing. The exemption holds only while `test-utils` reaches no production build, so `TESTUTILS-PROD` fails when a `Cargo.toml` reaches it from `default` or a non-dev dependency asks for it.

## Atomic file replace

An `fs_write` effect is guarded, with no kernel call, when its fn is an atomic replace: `NamedTempFile::new_in` beside the target, `.sync_all()` before `.persist(`, and a `.sync_all()` after it (the directory). A plain `fs::write`, or a replace missing either sync, stays a site (`test-gate-sites.sh`).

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

## Design rules and the request budget (T8)

`DESIGN-RULES.tsv`: `id section kernel prod model test mutants backend live ref rule`. `live y` = every column resolves, checked by `gate-design.py`
(the production caller's and the model actor's bodies, outside cfg(test), call the kernel fn: the body walk proves the call is present, not that it
is reached; the mutant column is the real check). `live n` = tracked (`ref` names the tracker row); an open row only leaves that state. The 80 seed rows
are the 12-12 conformance audit (layout-v51 e538b334). `backend`: `s3`, `ddb`, or `-` for a rule no backend changes.

`request_budget` (`glidefs/src/block/api.rs`) drives a sandbox's life through the HTTP API in the order instd sends it and asserts the EXACT
(GET, HEAD, PUT, LIST, DELETE) of each op, warm and cold. A PR that changes a request count changes a number there, deliberately. X (T7.6, the
unattributed request of the AWS cycle) is a separately named line, never folded in.

The gate's own mutants (`mut_gate_ignores_model_column`, `mut_budget_at_most`) are env switches on `gate-design.py` (`GATE_DESIGN_MUTANT`), not cargo
features; `test-gate-design.sh --mutants` demands each turns the self-test red.
