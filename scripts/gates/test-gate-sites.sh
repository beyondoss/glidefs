#!/usr/bin/env bash
# test-gate-sites.sh: gate-sites.py on a fixture repo. Green: one guarded effect, one ok failloud, one tracked gap. Red: a new
# unguarded effect, a new swallowed error, a new give-up bound, a gap row added vs base, a stale row, an ok row with no reason.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); t=${TMPDIR:-$HOME/.cache/tmp}; mkdir -p "$t"; d=$(mktemp -d "$t/sitesgate.XXXXXX"); trap 'rm -rf "$d"' EXIT
cd "$d"; git init -q; git config user.email t@t; git config user.name t
mkdir -p kernels/src glidefs/src scripts/gates
echo 'pub fn verdict() {}' > kernels/src/purge_gate.rs; echo 'pub mod purge_gate;' > kernels/src/lib.rs
cat > glidefs/src/a.rs <<'RS'
fn guarded(s: &S) { let g = s.lock(); let v = purge_gate::verdict(); s.object_store.delete(&p).await?; }
fn quiet(tx: &T) { let _ = tx.send(1).await; }
fn tracked(s: &S) { let _ = s.object_store.delete(&m).await; }
#[cfg(test)]
mod tests { fn t(s: &S) { let _ = s.object_store.delete(&m).await; } }
RS
rows=scripts/gates/sites.tsv
printf 'failloud\tglidefs/src/a.rs\tquiet\tlet_discard\t1\tok\t-\tchannel closed means the peer is gone, nobody to tell\n' > $rows
printf 'failloud\tglidefs/src/a.rs\ttracked\tlet_discard\t1\tgap\tGAPS:D3\tknown audit row\n' >> $rows
printf 'effect\tglidefs/src/a.rs\ttracked\tstore_delete\t1\tgap\tGAPS:A1\tknown audit row\n' >> $rows
printf '# fixture: no gate-opening fn\n' > scripts/gates/performer-gated.txt   # a missing file is red (GATED-NO-FILE), so the fixture carries one
touch scripts/gates/gate-sites.py   # the base has the gate (else the run is a bootstrap)
git add -A; git commit -qm base
# the compiler test of the performer types (glidefs/tests/performer_types_unforgeable.rs) names every listed type; the fixtures regenerate it from the list
sync_pt() { [ -n "${NOSYNC:-}" ] && return 0; mkdir -p glidefs/tests; if [ -f scripts/gates/performer-types.txt ]; then awk -F'\t' '!/^#/ && NF {print "assert_not_impl_any!(glidefs_kernels::x::" $1 ": Clone, Copy);"}' scripts/gates/performer-types.txt > glidefs/tests/performer_types_unforgeable.rs; else rm -f glidefs/tests/performer_types_unforgeable.rs; fi; }
g() { sync_pt; python3 "$here/gate-sites.py" "$d" HEAD; }
out=$(g); echo "$out" | grep -q 'effect 2 sites (1 guarded, 0 ok, 1 gap, 0 new)' && echo "$out" | grep -q 'gate-sites OK' || { echo "FAIL: fixture not green"; echo "$out"; exit 1; }
red() { if out=$(g); then echo "FAIL: $1 stayed green"; exit 1; fi; echo "$out" | grep -q "$2" || { echo "FAIL: $1 wrong reason"; echo "$out"; exit 1; }; echo "red ok: $1"; git checkout -q -- . ; git reset -q; git clean -fdq; }
echo 'fn fresh(p: &str) { std::fs::remove_dir_all(p).unwrap(); }' >> glidefs/src/a.rs; red "new effect site" 'NEW-SITE .*effect/fs_remove'
echo 'fn swallow(s: &S) { s.object_store.head(&p).await.is_ok() }' >> glidefs/src/a.rs; red "new is_ok bool on a store effect" 'NEW-SITE .*failloud/is_ok_bool'
# an Err arm of any pattern shape that only logs is a swallowed error (the arm matcher used to see `Err(ident)` only)
for shape in 'Err(E::Put(e))' 'Err(e @ E::Put { .. })' 'Err(E::A(x) | E::B(x))' 'Err(e) if e.retry()' 'Err(crate::x::E::Put { code, .. })'; do
  printf 'fn arm(s: &S) { match s.object_store.delete(&p).await { Ok(()) => {} %s => { warn!("x {:?}", 1); } } }\n' "$shape" >> glidefs/src/a.rs; red "log-only arm $shape" 'NEW-SITE .*failloud/log_only'
done
echo 'fn iflet(s: &S) { if let Err(E::Put(e)) = s.object_store.delete(&p).await { warn!("x {}", e); } }' >> glidefs/src/a.rs; red "log-only if-let nested Err" 'NEW-SITE .*failloud/log_only'
{ printf 'fn long(s: &S) { match s.object_store.delete(&p).await { Ok(()) => {}\n'; for i in $(seq 1 40); do printf '    Err(E::K%s) => return Err(1),\n' $i; done; printf '    Err(E::Put(e)) => { warn!("x {}", e); } } }\n'; } >> glidefs/src/a.rs; red "log-only nested arm far from its match" 'NEW-SITE .*failloud/log_only'
printf 'fn ret(s: &S) -> R { match s.tx.send(1).await { Ok(()) => Ok(()), Err(E::Put(e)) => { warn!("x {}", e); return Err(e); } Err(e @ E::Gone { .. }) if e.x() => { warn!("g"); Err(e) } } }\n' >> glidefs/src/a.rs
g | grep -q 'gate-sites OK' || { echo "FAIL: nested Err arms that return the error must be green"; exit 1; }; echo "green ok: nested Err arms that return the error"; git checkout -q -- .
echo 'fn retry(s: &S) { for _ in 0..3 { s.try_it(); } }' >> glidefs/src/a.rs; red "new inline give-up bound" 'NEW-SITE .*bound/for_bound'
echo 'fn kbound(s: &S) { for _ in 0..purge_gate::MAX { s.try_it(); } }' >> glidefs/src/a.rs
g | grep -q 'gate-sites OK' || { echo "FAIL: a kernel-owned bound must be green"; exit 1; }; echo "green ok: kernel-owned bound"; git checkout -q -- .
echo 'fn extra(s: &S) { let _ = s.object_store.put(&p, b).await; }' >> glidefs/src/a.rs
printf 'failloud\tglidefs/src/a.rs\textra\tlet_discard\t1\tgap\tUNREVIEWED\tnew\n' >> $rows; printf 'effect\tglidefs/src/a.rs\textra\tstore_put\t1\tgap\tUNREVIEWED\tnew\n' >> $rows
red "gap rows added vs base" GAP-GREW
# a gap whose call count went DOWN is a shrink (GAP-SHRANK, green); UP is growth; a new kind is growth
sed -i 's|^fn tracked.*|fn tracked(s: \&S) { let _ = s.object_store.delete(\&m).await; let _ = s.object_store.delete(\&m).await; }|' glidefs/src/a.rs
sed -i 's|tracked\tstore_delete\t1|tracked\tstore_delete\t2|; s|tracked\tlet_discard\t1|tracked\tlet_discard\t2|' $rows; git commit -qam "tracked has two calls"
sed -i 's|^fn tracked.*|fn tracked(s: \&S) { let _ = s.object_store.delete(\&m).await; }|' glidefs/src/a.rs
sed -i 's|tracked\tstore_delete\t2|tracked\tstore_delete\t1|; s|tracked\tlet_discard\t2|tracked\tlet_discard\t1|' $rows
out=$(g) && echo "$out" | grep -q 'GAP-SHRANK' && echo "$out" | grep -q 'gate-sites OK' || { echo "FAIL: a lower gap count must be green with GAP-SHRANK"; echo "$out"; exit 1; }; echo "green ok: gap shrink says GAP-SHRANK"
git reset -q --hard HEAD~1
sed -i 's|^fn tracked.*|fn tracked(s: \&S) { let _ = s.object_store.delete(\&m).await; let _ = s.object_store.delete(\&m).await; }|' glidefs/src/a.rs
sed -i 's|tracked\tstore_delete\t1|tracked\tstore_delete\t2|; s|tracked\tlet_discard\t1|tracked\tlet_discard\t2|' $rows
red "a gap whose call count grew" GAP-GREW
printf 'effect\tglidefs/src/a.rs\ttracked\tstore_put\t1\tgap\tGAPS:A1\tnew kind\n' >> $rows; red "a gap row of a new kind" GAP-GREW
printf 'effect\tglidefs/src/a.rs\tgone\tstore_delete\t1\tgap\tGAPS:A1\tx\n' >> $rows; red "stale row" STALE-ROW
printf 'effect\tglidefs/src/a.rs\ttracked\tstore_delete\t1\tgap\tsoon\tx\n' > $rows; red "gap without a tracker row" BAD-GAP-REF
sed -i 's/channel closed means the peer is gone, nobody to tell/fine/' $rows; red "ok row without a reason" BAD-OK-WHY
sed -i '/tracked/d' $rows; red "known gap row deleted while the site stays" NEW-SITE
printf 'failloud\tglidefs/src/a.rs\tquiet\tlet_discard\t1\tok\t-\tchannel closed means the peer is gone, nobody to tell\n' > $rows
printf 'failloud\tglidefs/src/a.rs\ttracked\tlet_discard\t1\tok\t-\tvisible: metric probe_delete_failed counts it; the next probe overwrites\n' >> $rows
printf 'effect\tglidefs/src/a.rs\ttracked\tstore_delete\t1\tgap\tGAPS:A1\tknown audit row\n' >> $rows
g | grep -q 'gate-sites OK' || { echo "FAIL: a failloud gap flipped to ok WITH a visible: reason must be green"; exit 1; }; echo "green ok: failloud gap moved to ok with a visible outcome"
sed -i 's/visible: metric probe_delete_failed counts it; the next probe overwrites/the probe object delete may fail; the next probe overwrites it/' $rows
red "a failloud gap flipped to ok with no visible outcome" ALLOW-GREW
git checkout -q -- .
printf 'effect\tglidefs/src/a.rs\ttracked\tstore_delete\t1\tok\t-\tthe delete is of the probe object this process wrote\n' > $rows
printf 'failloud\tglidefs/src/a.rs\tquiet\tlet_discard\t1\tok\t-\tchannel closed means the peer is gone, nobody to tell\n' >> $rows
printf 'failloud\tglidefs/src/a.rs\ttracked\tlet_discard\t1\tgap\tGAPS:D3\tknown audit row\n' >> $rows
red "an effect gap flipped to ok" ALLOW-GREW
echo 'fn extra(s: &S) { let _ = s.object_store.put(&p, b).await; }' >> glidefs/src/a.rs
printf 'failloud\tglidefs/src/a.rs\textra\tlet_discard\t1\tok\t-\tthe put is advisory and nobody reads it back\n' >> $rows
printf 'effect\tglidefs/src/a.rs\textra\tstore_put\t1\tgap\tUNREVIEWED\tnew\n' >> $rows
red "a new swallowed error added as ok" ALLOW-GREW
printf 'effect\tglidefs/src/a.rs\textra\tstore_put\t1\tok\t-\tthe delete is of the probe object this process wrote\n' >> $rows
git checkout -q -- .
printf 'struct A; struct B;\nimpl A { fn cleanup(s: &S) { s.object_store.delete(&p).await?; } }\nimpl B { fn cleanup(s: &S) { let g = s.lock(); let v = purge_gate::verdict(); s.object_store.delete(&p).await?; } }\n' > glidefs/src/b.rs
git add glidefs/src/b.rs
red "same-named fns: the unguarded one is not hidden by the guarded one" 'NEW-SITE glidefs/src/b.rs.*cleanup#1'
mkdir -p glidefs/src/oci; printf 'impl MarkerPut for StoreMarkers { fn put_marker(&self) {} }\n#[cfg(feature = "mut_x")]\nimpl MarkerPut for NoPut { fn put_marker(&self) {} }\n' > glidefs/src/oci/blob_pool.rs; git add glidefs/src/oci/blob_pool.rs
g | grep -q 'gate-sites OK' || { echo "FAIL: StoreMarkers (in blob_pool.rs) and a cfg(mut_) impl must be green"; exit 1; }; echo "green ok: StoreMarkers and a mutant's impl"
printf 'impl glidefs_kernels::gc_liveness::MarkerPut for NoPut { fn put_marker(&self) {} }\n' > glidefs/src/c.rs; git add glidefs/src/c.rs
red "a no-op MarkerPut impl in production" SEALED-IMPL
# the bypasses a single-line regex missed: a header split across lines, `for &T`, `for &mut T`, generics, a same-named type elsewhere, and kernels/
for body in 'impl<S> glidefs_kernels::gc_liveness::MarkerPut\n    for NoPut<S> { fn put_marker(&self) {} }' 'impl MarkerPut for &NoPut { fn put_marker(&self) {} }' 'impl MarkerPut for &mut NoPut { fn put_marker(&self) {} }' 'impl MarkerPut for StoreMarkers { fn put_marker(&self) {} }'; do
  printf "$body\n" > glidefs/src/c.rs; git add glidefs/src/c.rs; red "MarkerPut impl bypass: ${body:0:40}" SEALED-IMPL
done
printf 'impl MarkerPut for NoPut { fn put_marker(&self) {} }\n' > kernels/src/n.rs; git add kernels/src/n.rs; red "a MarkerPut impl in kernels/" 'SEALED-IMPL kernels/src/n.rs'
mkdir -p glidefs/src/oci; printf 'impl MarkerPut for StoreMarkers { fn put_marker(&self) {} }\n' > glidefs/src/oci/blob_pool.rs; git add glidefs/src/oci/blob_pool.rs
red_base() { if out=$(python3 "$here/gate-sites.py" "$d" "$1"); then echo "FAIL: base $1 stayed green"; exit 1; fi; echo "$out" | grep -q "$2" || { echo "FAIL: base $1 wrong reason"; echo "$out"; exit 1; }; echo "red ok: $1"; }
red_base no-such-ref BAD-BASE
if out=$(python3 "$here/gate-sites.py" "$d"); then echo "FAIL: no base stayed green"; exit 1; fi; echo "red ok: no base ref"
echo 'fn olddebt(s: &S) { let _ = s.object_store.put(&p, b).await; }' >> glidefs/src/a.rs; git commit -qam "old unlisted site"   # a site on the base that no row lists: pre-existing debt
red "an old unlisted site stays NEW until listed" 'NEW-SITE .*olddebt' 2>/dev/null || true
printf 'failloud\tglidefs/src/a.rs\tolddebt\tlet_discard\t1\tgap\tUNREVIEWED\told debt found by the gate\n' >> $rows; printf 'effect\tglidefs/src/a.rs\tolddebt\tstore_put\t1\tgap\tUNREVIEWED\told debt found by the gate\n' >> $rows
g | grep -q 'gate-sites OK' || { echo "FAIL: listing a site that exists unlisted on the base must be green"; exit 1; }; echo "green ok: pre-existing unlisted site listed as gap"
git commit -qam "list old debt"
# documented limit: the key is a call count, so a different argument in the same fn/kind/count keeps the row and stays green
sed -i 's|delete(&m)|delete(\&other)|' glidefs/src/a.rs
g | grep -q 'gate-sites OK' && echo "green (documented key limit): a changed argument in the same fn/kind/count is not seen" || { echo "FAIL: key limit changed; update the docstring"; exit 1; }
git checkout -q -- .
# pass-through and kernel-performer effect sites (the two narrow gate exceptions)
git checkout -q -- .; git reset -q; git clean -fdq
printf 'impl Store for W {\n  async fn delete(&self, loc: &Path) -> R {\n    // forwarded\n    self.inner.delete(loc).await\n  }\n}\n' > glidefs/src/p.rs
git add -A; g | grep -q 'gate-sites OK' || { echo "FAIL: a pure pass-through must not be a site"; exit 1; }; echo "green ok: pass-through"
printf 'impl Store for W {\n  async fn delete(&self, loc: &Path) -> R {\n    self.inner.delete(loc).await?;\n    log();\n    Ok(())\n  }\n}\n' > glidefs/src/p.rs
git add -A; red "pass-through with an extra statement" 'NEW-SITE glidefs/src/p.rs.*store_delete'
printf 'impl Store for W {\n  async fn copy(&self, a: &Path, b: &Path) -> R {\n    self.inner.delete(b, a).await\n  }\n}\n' > glidefs/src/p.rs
git add -A; red "pass-through with another method name" 'NEW-SITE glidefs/src/p.rs.*store_delete'
printf 'impl Store for W {\n  async fn delete_stream(&self, a: S, b: S) -> R {\n    self.inner.delete_stream(b, a).await\n  }\n}\n' > glidefs/src/p.rs
git add -A; red "pass-through with swapped args" 'NEW-SITE glidefs/src/p.rs.*store_delete'
git checkout -q -- .; git reset -q; git clean -fdq
printf 'pub struct Decided;\n' > kernels/src/dec.rs; echo 'pub mod dec;' >> kernels/src/lib.rs
printf 'Decided\tdec::decide\tthe kernel decided this delete under its own facts\n' > scripts/gates/performer-types.txt
printf 'fn perform(s: &S, d: &Decided) { s.object_store.delete(&d.p).await?; }\n' > glidefs/src/q.rs
git add -A; g | grep -q 'gate-sites OK' || { echo "FAIL: a performer of a listed kernels/src type must be guarded"; exit 1; }; echo "green ok: kernel performer"
printf 'fn perform(s: &S, d: &Other) { s.object_store.delete(&d.p).await?; }\n' > glidefs/src/q.rs
git add -A; red "performer of an unlisted type" 'NEW-SITE glidefs/src/q.rs.*store_delete'
printf 'pub struct Elsewhere;\n' > glidefs/src/types.rs
printf 'Elsewhere\tdec::decide\tdefined outside kernels so it must not count\n' > scripts/gates/performer-types.txt
printf 'fn perform(s: &S, d: &Elsewhere) { s.object_store.delete(&d.p).await?; }\n' > glidefs/src/q.rs
git add -A; red "listed type defined outside kernels/src" 'NEW-SITE glidefs/src/q.rs.*store_delete'
# a head seize (bug 26) takes the cache-loss verdict's go-ahead: a fn that builds `FreshEvent::Seize` without one is a new site (a bypass of the verdict), with one it is guarded
git checkout -q -- .; git reset -q; git clean -fdq
printf 'pub struct AttachGo { m: u128 }\n' > kernels/src/dec.rs; echo 'pub mod dec;' >> kernels/src/lib.rs
printf 'AttachGo\tdec::attach_go\tthe go-ahead to seize a head, minted only from a cache-loss verdict that is not CacheLost\n' > scripts/gates/performer-types.txt
printf 'async fn seize(h: &H, go: AttachGo) { step_fresh(&f, &FreshEvent::Seize { mark: go.m }); }\n' > glidefs/src/q.rs
git add -A; g | grep -q 'gate-sites OK' || { echo "FAIL: a seize that takes the go-ahead must be guarded"; exit 1; }; echo "green ok: a seize with the verdict's go-ahead"
printf 'async fn bypass(h: &H) { step_fresh(&f, &FreshEvent::Seize { mark: 0 }); }\n' > glidefs/src/q.rs
git add -A; red "a seize that skips the verdict (no go-ahead)" 'NEW-SITE glidefs/src/q.rs.*head_seize'
printf 'async fn bypass(h: &H, mark: u128) { step_fresh(&f, &FreshEvent::Seize { mark }); }\n' > glidefs/src/q.rs
git add -A; red "a seize that takes a bare mark, not the go-ahead" 'NEW-SITE glidefs/src/q.rs.*head_seize'
# test-only fns: an effect in a fn compiled only into a test build is no production site (cfg(test), cfg(any(test, feature = "test-utils")), cfg(feature = "test-utils")),
# and only those exact spellings exempt: a plain fn, cfg(not(test)), another feature, a cfg(test) STATEMENT inside a production fn stay sites
git checkout -q -- .; git reset -q; git clean -fdq
printf '#[cfg(test)]\nasync fn t1(s: &S) { s.object_store.delete(&p).await?; }\n#[cfg(any(test, feature = "test-utils"))]\n#[instrument(skip(self))]\npub async fn t2(s: &S) { s.object_store.delete(&p).await?; }\n#[cfg(feature = "test-utils")]\npub fn t3(s: &S) { let _ = s.object_store.delete(&p).await; }\n' > glidefs/src/t.rs
git add -A; g | grep -q 'gate-sites OK' || { echo "FAIL: effects in cfg(test) / test-utils fns must not be sites"; exit 1; }; echo "green ok: test-only fns are no sites"
for attr in '' '#[cfg(not(test))]' '#[cfg(any(test, feature = "other"))]' '#[cfg(all(test, unix))]' '#[cfg(feature = "test-utils-not")]' '#[cfg(any(feature = "test-utils", unix))]'; do
  printf '%s\nasync fn t1(s: &S) { s.object_store.delete(&p).await?; }\n' "$attr" > glidefs/src/t.rs; git add -A; red "a non-test fn ($attr) is a site" 'NEW-SITE glidefs/src/t.rs.*store_delete'
done
printf 'async fn prod(s: &S) {\n  #[cfg(test)]\n  { let x = 1; }\n  s.object_store.delete(&p).await?;\n}\n' > glidefs/src/t.rs; git add -A; red "a cfg(test) statement does not exempt its fn" 'NEW-SITE glidefs/src/t.rs.*store_delete'
printf 'async fn prod(s: &S) { s.object_store.delete(&p).await?; }\n#[cfg(test)]\nfn t(s: &S) { s.object_store.delete(&p).await?; }\n' > glidefs/src/t.rs; git add -A; red "a test-only fn does not exempt its production neighbour" 'NEW-SITE glidefs/src/t.rs.*prod'
git checkout -q -- .; git reset -q; git clean -fdq
# the exemption holds only while test-utils reaches no production build
printf '[features]\ndefault = ["a"]\na = ["test-utils"]\ntest-utils = []\n' > glidefs/Cargo.toml; git add -A; red "test-utils reachable from the default features" TESTUTILS-PROD
printf '[features]\ndefault = []\ntest-utils = []\n[dependencies]\nglidefs = { path = "../glidefs", features = ["test-utils"] }\n' > glidefs/Cargo.toml; git add -A; red "a non-dev dependency enables test-utils" TESTUTILS-PROD
printf '[features]\ndefault = ["a"]\na = ["glidefs/test-utils"]\n' > glidefs/Cargo.toml; git add -A; red "default reaches a dependency's test-utils through dep/feature" TESTUTILS-PROD
printf '[features]\ndefault = ["a"]\na = ["glidefs?/test-utils"]\n' > glidefs/Cargo.toml; git add -A; red "default reaches a dependency's test-utils through dep?/feature" TESTUTILS-PROD
printf '[features]\ndefault = []\ntest-utils = []\n[dev-dependencies]\nglidefs = { path = "../glidefs", features = ["test-utils"] }\n' > glidefs/Cargo.toml; git add -A
g | grep -q 'gate-sites OK' || { echo "FAIL: a dev-dependency may enable test-utils"; exit 1; }; echo "green ok: dev-dependency test-utils"
git checkout -q -- .; git reset -q; git clean -fdq
# mint check: a performer type a caller can mint without a decision is not a guard (#384: retired_dirs() took nothing, probe_file(pid, seq) echoed its arguments)
mintfix() { printf 'Tok\tdec::decide\tthe kernel decided this delete under its own facts\n' > scripts/gates/performer-types.txt; printf 'pub struct Tok { s: () }\n%s\n' "$1" > kernels/src/dec.rs; echo 'pub mod dec;' >> kernels/src/lib.rs; git add -A; }
mintfix 'pub fn decide(n: u32) -> Option<Tok> { if n > 3 { Some(Tok { s: () }) } else { None } }'
g | grep -q 'gate-sites OK' || { echo "FAIL: a performer minted by a deciding fn must be green"; exit 1; }; echo "green ok: a deciding mint"
git checkout -q -- .; git reset -q; git clean -fdq
# the successor's go-ahead to serve (CommitGoAhead): minted from the wait's verdict enum is green; from the caller's own bool (a flag that says COMMIT came) is a bypass
mintfix 'pub enum Wait { Serve, FailLoud } pub fn decide(w: Wait) -> Option<Tok> { match w { Wait::Serve => Some(Tok { s: () }), Wait::FailLoud => None } }'
g | grep -q 'gate-sites OK' || { echo "FAIL: a go-ahead minted from the wait verdict must be green"; exit 1; }; echo "green ok: a go-ahead from the verdict"
git checkout -q -- .; git reset -q; git clean -fdq
mintfix 'pub fn decide(committed: bool) -> Option<Tok> { if committed { Some(Tok { s: () }) } else { None } }'; red "a go-ahead minted from the caller's own COMMIT flag" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*own bool'
git checkout -q -- .; git reset -q; git clean -fdq
printf 'fn serve_without_commit() -> Tok { Tok { s: () } }\n' > glidefs/src/forge.rs; mintfix 'pub fn decide(n: u32) -> Option<Tok> { if n > 3 { Some(Tok { s: () }) } else { None } }'; git add -A; red "a serving path that builds the go-ahead itself, past the wait" 'MINT-OUTSIDE glidefs/src/forge.rs:1: the performer type Tok'
git checkout -q -- .; git reset -q; git clean -fdq
mintfix 'pub fn decide() -> Tok { Tok { s: () } }'; red "a mint that takes no observation" 'MINT-NO-OBSERVATION kernels/src/dec.rs: pub fn decide'
mintfix 'pub fn decide(pid: u32) -> Tok { let _ = pid; Tok { s: () } }'; red "a mint that echoes its argument" 'MINT-ECHO kernels/src/dec.rs: pub fn decide'
mintfix 'pub fn decide(ok: bool) -> Tok { if ok { Tok { s: () } } else { Tok { s: () } } }'; red "a mint that builds the same value on both branches" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*same value'
mintfix 'pub fn decide(has: bool, hot: bool) -> Option<Tok> { if has && !hot { Some(Tok { s: () }) } else { None } }'; red "an Option mint that is a bool echo" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*own bool'
# a removal go-ahead (MapRemoval) minted from a CONFIG bool beside an observed count (`has_map && unconfirmed == 0`, #390): the bool says a map should exist, the kernel never looked
mintfix 'pub fn decide(has_map: bool, unconfirmed: u64) -> Option<Tok> { if has_map && unconfirmed == 0 { Some(Tok { s: () }) } else { None } }'; red "an Option mint whose condition reads a config bool beside a count" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*own bool'
mintfix 'pub fn decide(unconfirmed: u64, has_map: bool) -> Option<Tok> { if !has_map { return None; } if unconfirmed == 0 { Some(Tok { s: () }) } else { None } }'; red "an Option mint that reads a config bool first" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*own bool'
# the same echo through a binding (`let ok = <bool param expr>; if ok {..}`) and through a `match` on the bool
mintfix 'pub fn decide(has_map: bool, unconfirmed: u64) -> Option<Tok> { let ok = has_map && unconfirmed == 0; if ok { Some(Tok { s: () }) } else { None } }'; red "an Option mint that reads a config bool through a let binding" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*own bool'
mintfix 'pub fn decide(has_map: bool) -> Option<Tok> { match has_map { true => Some(Tok { s: () }), false => None } }'; red "an Option mint that matches on the caller's own bool" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*own bool'
mintfix 'pub fn decide(has_map: bool, unconfirmed: u64) -> Option<Tok> { let gone = unconfirmed == 0; let ok = gone && has_map; match ok { true => Some(Tok { s: () }), false => None } }'; red "an Option mint that reads a config bool through two bindings and a match" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*own bool'
git checkout -q -- .; git reset -q; git clean -fdq
# the same decision over an OBSERVATION (a stat's Seen) is green, and so is a bool handed to a decision fn the kernel proves
mintfix 'pub enum Seen { Absent, Present } pub fn decide(seen: Seen, unconfirmed: u64) -> Option<Tok> { if seen == Seen::Present && unconfirmed == 0 { Some(Tok { s: () }) } else { None } }'
g | grep -q 'gate-sites OK' || { echo "FAIL: a removal minted from an observed Seen must be green"; exit 1; }; echo "green ok: a mint over an observation"
git checkout -q -- .; git reset -q; git clean -fdq
mintfix 'pub enum Seen { Absent, Present } pub fn decide(seen: Seen, unconfirmed: u64) -> Option<Tok> { let there = seen == Seen::Present; match (there, unconfirmed) { (true, 0) => Some(Tok { s: () }), _ => None } }'
g | grep -q 'gate-sites OK' || { echo "FAIL: a let and match over an observed Seen must be green"; exit 1; }; echo "green ok: a let + match over an observation"
git checkout -q -- .; git reset -q; git clean -fdq
mintfix 'fn ok(b: bool, n: u64) -> bool { b && n == 0 } pub fn decide(b: bool, n: u64) -> Option<Tok> { if ok(b, n) { Some(Tok { s: () }) } else { None } }'
g | grep -q 'gate-sites OK' || { echo "FAIL: a bool handed to a decision fn must be green"; exit 1; }; echo "green ok: a bool handed to a decision fn"
git checkout -q -- .; git reset -q; git clean -fdq
mintfix 'fn mk() -> Tok { Tok { s: () } } pub fn decide(ok: bool) -> Tok { if ok { mk() } else { mk() } }'; red "a mint that echoes through a helper on both branches" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*same value'
mintfix 'pub fn decide(ok: bool) -> Tok { match ok { true => Tok { s: () }, false => Tok { s: () } } }'; red "a mint that builds the same value in every arm" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*same value'
vmint() { printf 'Tok\tdec::decide\tthe kernel decided this delete under its own facts\tV\n' > scripts/gates/performer-types.txt; printf 'pub struct Tok { s: () }\n%s\n' "$1" > kernels/src/dec.rs; echo 'pub mod dec;' >> kernels/src/lib.rs; git add -A; }
vmint 'pub enum V { Go, No } pub fn judge(n: u32) -> V { if n > 3 { V::Go } else { V::No } } pub fn decide(v: V) -> Option<Tok> { match v { V::Go => Some(Tok { s: () }), V::No => None } }'; red "an Option mint that matches a verdict handed in" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*verdict'
vmint 'pub enum V { Go, No } pub fn judge(n: u32) -> V { if n > 3 { V::Go } else { V::No } } pub fn decide(v: V) -> Option<Tok> { if v == V::Go { Some(Tok { s: () }) } else { None } }'; red "an Option mint that compares a verdict handed in" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*verdict'
vmint 'pub enum V { Go, No } pub fn judge(n: u32) -> V { if n > 3 { V::Go } else { V::No } } pub fn decide(n: u32) -> Option<Tok> { match judge(n) { V::Go => Some(Tok { s: () }), V::No => None } }'
g | grep -q 'gate-sites OK' || { echo "FAIL: a mint that calls the deciding fn itself must be green"; exit 1; }; echo "green ok: a mint that decides from the facts"
mintfix 'pub fn decide(ok: bool) -> Tok { if ok { Tok { s: () } } else { panic!("no") } }'
g | grep -q 'gate-sites OK' || { echo "FAIL: a mint whose other branch refuses must be green"; exit 1; }; echo "green ok: a branch that refuses"
git checkout -q -- .; git reset -q; git clean -fdq
mintfix 'impl Default for Tok { fn default() -> Self { Tok { s: () } } }'; red "impl Default for a performer type" 'MINT-TRAIT kernels/src/dec.rs:.*impl Default'
mintfix 'impl From<u32> for Tok { fn from(_: u32) -> Tok { Tok { s: () } } }'; printf 'fn forge() -> Tok { Tok::from(1) }\n' > glidefs/src/forge.rs; git add -A; red "impl From for a performer type, called from another file" 'MINT-TRAIT kernels/src/dec.rs:.*impl From'
mintfix 'impl core::str::FromStr for Tok { type Err = (); fn from_str(_: &str) -> Result<Tok, ()> { Ok(Tok { s: () }) } }'; red "impl FromStr for a performer type" 'MINT-TRAIT kernels/src/dec.rs:.*impl FromStr'
mintfix 'pub struct Other; impl From<Other> for u8 { fn from(_: Other) -> u8 { 0 } } impl Mk for Other { fn mk() -> Tok { Tok { s: () } } }'; red "a trait impl of another type returning a performer type" 'MINT-TRAIT kernels/src/dec.rs:.*impl Mk'
mintfix 'impl core::fmt::Debug for Tok { fn fmt(&self, f: &mut core::fmt::Formatter) -> core::fmt::Result { Ok(()) } }'
g | grep -q 'gate-sites OK' || { echo "FAIL: Debug for a performer type must be green"; exit 1; }; echo "green ok: Debug impl"
git checkout -q -- .; git reset -q; git clean -fdq
printf 'Tok\tdec::decide\tthe kernel decided this delete under its own facts\n' > scripts/gates/performer-types.txt; printf '#[derive(Debug, Default)]\npub struct Tok { s: () }\n' > kernels/src/dec.rs; echo 'pub mod dec;' >> kernels/src/lib.rs; git add -A; red "a performer type deriving Default" 'MINT-TRAIT kernels/src/dec.rs:.*derives'
for dv in Clone Copy; do printf 'Tok\tdec::decide\tthe kernel decided this delete under its own facts\n' > scripts/gates/performer-types.txt; printf '#[derive(Debug, %s)]\npub struct Tok { s: () }\n' $dv > kernels/src/dec.rs; echo 'pub mod dec;' >> kernels/src/lib.rs; git add -A; red "a performer type deriving $dv" "MINT-TRAIT kernels/src/dec.rs:.*derives.*$dv"; done
mintfix 'impl Clone for Tok { fn clone(&self) -> Tok { Tok { s: () } } }'; red "a manual Clone for a performer type" 'MINT-TRAIT kernels/src/dec.rs:.*impl Clone'
# the #391 bypasses of the old text matching: a second #[derive], a derive on its own line, Self::mk(), a nested argument, a helper in another file, a Verus
# named return `-> (r: Tok)`. The parser reads the tree, so none of them is a formatting game.
printf 'Tok\tdec::decide\tthe kernel decided this delete under its own facts\n' > scripts/gates/performer-types.txt
printf '#[derive(Debug)]\n#[derive(\n    Clone,\n)]\npub struct Tok { s: () }\n' > kernels/src/dec.rs; echo 'pub mod dec;' >> kernels/src/lib.rs; git add -A; red "a second #[derive] that copies the performer type" 'MINT-TRAIT kernels/src/dec.rs:.*derives Clone'
printf 'Tok\tdec::decide\tthe kernel decided this delete under its own facts\n' > scripts/gates/performer-types.txt; printf '#[derive(Debug)]\n#[cfg_attr(not(test), derive(Copy, Clone))]\npub struct Tok { s: () }\n' > kernels/src/dec.rs; git add -A; red "a cfg_attr derive that copies the performer type" 'MINT-TRAIT kernels/src/dec.rs:.*derives Copy, Clone'
git checkout -q -- .; git reset -q; git clean -fdq
mintfix 'impl Tok { fn mk() -> Tok { Tok { s: () } } } pub fn decide(n: u32) -> Tok { let _ = n; Tok::mk() }'; red "a mint through Tok::mk()" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*no branch'
mintfix 'impl Tok { fn mk() -> Tok { Tok { s: () } } pub fn decide(n: u32) -> Tok { let _ = n; Self::mk() } }'; red "a mint through Self::mk()" 'MINT-ECHO kernels/src/dec.rs: pub fn Tok::decide .*no branch'
mintfix 'fn mk<X>(x: X) -> Tok { let _ = x; Tok { s: () } } fn f(n: u32) -> u32 { n } pub fn decide(n: u32) -> Tok { mk(f(n)) }'; red "a mint through a nested argument mk(f(x))" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*no branch'
mintfix 'pub fn decide(n: u32) -> Tok { crate::helper::mk(n) }'; printf 'use crate::dec::Tok;\npub fn mk(n: u32) -> Tok { let _ = n; Tok { s: () } }\n' > kernels/src/helper.rs; echo 'pub mod helper;' >> kernels/src/lib.rs; git add -A; red "a mint through a helper in another file" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*no branch'
mintfix 'pub fn decide(n: u32) -> Option<Tok> { let _ = n; Some(Tok { s: () }) }'; red "an Option mint with no branch at all" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*no branch'
mintfix 'fn mk(ok: bool) -> Option<Tok> { if ok { Some(Tok { s: () }) } else { None } } pub fn decide(ok: bool) -> Option<Tok> { mk(ok) }'; red "a bool echo through a helper" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*own bool'
mintfix 'pub fn decide(ok: bool) -> Option<Tok> { ok.then(|| Tok { s: () }) }'; red "a bool echo through .then" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*own bool'
mintfix 'x'; printf 'verus! {\npub struct Tok { s: () }\npub fn decide(n: u32) -> (r: Tok) ensures true { let _ = n; Tok { s: () } }\n}\n' > kernels/src/dec.rs; git add -A; red "a Verus named-return mint (-> (r: Tok))" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*no branch'
mintfix 'pub fn decide(n: u32) -> Tok { if n > 3 { Tok { s: () } } else { panic!("no") } }'
g | grep -q 'gate-sites OK' || { echo "FAIL: a mint whose other branch refuses must still be green"; exit 1; }; echo "green ok: a refusing branch (AST)"
git checkout -q -- .; git reset -q; git clean -fdq
mintfix 'fn pick(n: u32) -> u8 { if n > 3 { 1 } else { 0 } } pub fn decide(n: u32) -> Tok { Tok { s: pick(n) } }'; sed -i 's/pub struct Tok { s: () }/pub struct Tok { s: u8 }/' kernels/src/dec.rs; git add -A
g | grep -q 'gate-sites OK' || { echo "FAIL: a mint whose field is a kernel decision must be green"; exit 1; }; echo "green ok: a field that is a decision"
git checkout -q -- .; git reset -q; git clean -fdq
ok_mint='pub fn decide(n: u32) -> Option<Tok> { if n > 3 { Some(Tok { s: () }) } else { None } }'
# #416/#415 review: a config bool that reaches the decision through an `if` expression or a tuple pattern is still the caller's fact
mintfix 'pub fn decide(has_map: bool, unconfirmed: u64) -> Option<Tok> { let ok = if has_map { true } else { false }; if ok && unconfirmed == 0 { Some(Tok { s: () }) } else { None } }'; red "an Option mint that reads a config bool through let ok = if has_map {true} else {false}" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*own bool'
mintfix 'pub fn decide(has_map: bool, unconfirmed: u64) -> Option<Tok> { let (ok, _) = (has_map, unconfirmed); if ok { Some(Tok { s: () }) } else { None } }'; red "an Option mint that reads a config bool through let (ok, _) = (has_map, ..)" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*own bool'
mintfix 'pub fn decide(has_map: bool, unconfirmed: u64) -> Option<Tok> { let (n, ok) = (unconfirmed, has_map); let _ = n; match ok { true => Some(Tok { s: () }), false => None } }'; red "an Option mint that reads a config bool through the second tuple slot" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*own bool'
mintfix 'pub fn decide(has_map: bool, unconfirmed: u64) -> Option<Tok> { let (ok, n) = (unconfirmed == 0, unconfirmed); let _ = has_map; if ok && n == 0 { Some(Tok { s: () }) } else { None } }'
g | grep -q 'gate-sites OK' || { echo "FAIL: a tuple let whose bool slot reads only observed facts must be green"; exit 1; }; echo "green ok: a tuple let over observed facts"
git checkout -q -- .; git reset -q; git clean -fdq
# #415 review: items at any depth. An impl inside a fn body is an impl like any other.
mintfix 'pub fn helper() { impl Default for Tok { fn default() -> Self { Tok { s: () } } } }'; red "impl Default for a performer type inside a fn body" 'MINT-TRAIT kernels/src/dec.rs:.*impl Default'
mintfix 'pub fn helper() { { struct W; impl From<W> for Tok { fn from(_: W) -> Tok { Tok { s: () } } } } }'; red "impl From for a performer type in a nested block" 'MINT-TRAIT kernels/src/dec.rs:.*impl From'
printf 'fn forge() { struct X; impl MarkerPut for X { fn put_marker(&self) {} } }\n' > glidefs/src/forge.rs; mintfix "$ok_mint"; git add -A; red "a MarkerPut impl inside a fn body" 'SEALED-IMPL glidefs/src/forge.rs:.*impl MarkerPut for X'
printf '#[cfg(not(feature = "mut_x"))]\nimpl MarkerPut for X { fn put_marker(&self) {} }\n' > glidefs/src/forge.rs; mintfix "$ok_mint"; git add -A; red "a MarkerPut impl under cfg(not(mut_))" 'SEALED-IMPL glidefs/src/forge.rs:.*impl MarkerPut for X'
printf '#[cfg(any(unix, feature = "mut_x"))]\nimpl MarkerPut for X { fn put_marker(&self) {} }\n' > glidefs/src/forge.rs; mintfix "$ok_mint"; git add -A; red "a MarkerPut impl under cfg(any(unix, mut_))" 'SEALED-IMPL glidefs/src/forge.rs:.*impl MarkerPut for X'
printf '#[cfg(feature = "mut_x")]\nimpl MarkerPut for X { fn put_marker(&self) {} }\n' > glidefs/src/forge.rs; mintfix "$ok_mint"; git add -A
g | grep -q 'gate-sites OK' || { echo "FAIL: a seeded mutant's MarkerPut impl must be green"; exit 1; }; echo "green ok: a mutant's MarkerPut impl"
git checkout -q -- .; git reset -q; git clean -fdq
# #415 review: only exactly cfg(feature = "mut_..") marks a mutant; any other cfg containing mut_ is production code
mintfix '#[cfg(any(unix, feature = "mut_x"))] pub fn decide(pid: u32) -> Tok { let _ = pid; Tok { s: () } }'; red "a mint under cfg(any(unix, mut_)) is checked" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*no branch'
mintfix '#[cfg(not(feature = "mut_x"))] pub fn decide(pid: u32) -> Tok { let _ = pid; Tok { s: () } }'; red "a mint under cfg(not(mut_)) is checked" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*no branch'
mintfix '#[cfg(feature = "mut_x")] pub fn decide(pid: u32) -> Tok { let _ = pid; Tok { s: () } }'
g | grep -q 'gate-sites OK' || { echo "FAIL: a seeded mutant's mint must be skipped"; exit 1; }; echo "green ok: a seeded mutant's fn"
git checkout -q -- .; git reset -q; git clean -fdq
# a cfg!() that is not a seeded mutant's switch is a real branch of the fn: its then-arm is production
mintfix 'pub fn decide(n: u32) -> Tok { let _ = n; if cfg!(unix) { Tok { s: () } } else { Tok { s: () } } }'; red "cfg!(unix) with the same value on both arms" 'MINT-ECHO kernels/src/dec.rs: pub fn decide .*same value'
mintfix 'pub fn decide(n: u32) -> Tok { if cfg!(feature = "mut_x") { Tok { s: () } } else if n > 3 { Tok { s: () } } else { panic!("no") } }'
g | grep -q 'gate-sites OK' || { echo "FAIL: a cfg!(feature = mut_) arm beside a deciding branch must be green"; exit 1; }; echo "green ok: a mutant's cfg! arm"
git checkout -q -- .; git reset -q; git clean -fdq
# #415 review: a performer type built INSIDE another type's answer (`Load::Quarantine(SetAside { .. })`) is a mint of the fn that builds it, whatever the fn returns
mintfix 'pub enum L { A, B(Tok) } pub fn decide() -> L { L::B(Tok { s: () }) }'; red "a nested mint that takes no observation" 'MINT-NO-OBSERVATION kernels/src/dec.rs: pub fn decide builds the performer type Tok inside'
mintfix 'pub enum L { A, B(Tok) } pub fn decide(n: u32) -> L { let _ = n; L::B(Tok { s: () }) }'; red "a nested mint with no branch" 'MINT-ECHO kernels/src/dec.rs: pub fn decide builds the performer type Tok inside its answer with no branch'
mintfix 'pub enum L { A, B(Tok) } pub fn decide(n: u32) -> L { if n > 3 { L::B(Tok { s: () }) } else { L::B(Tok { s: () }) } }'; red "a nested mint that builds the same value on every branch" 'MINT-ECHO kernels/src/dec.rs: pub fn decide builds the performer type Tok inside its answer and builds the same value'
mintfix 'pub enum L { A, B(Tok) } pub fn decide(n: u32) -> L { if n > 3 { L::B(Tok { s: () }) } else { L::A } }'
g | grep -q 'gate-sites OK' || { echo "FAIL: a nested mint behind a branch must be green"; exit 1; }; echo "green ok: a nested mint behind a decision"
git checkout -q -- .; git reset -q; git clean -fdq
# the compiler test: every performer type is asserted not Clone and not Copy, or carries a reviewed `Type::derive` row
ok_mint='pub fn decide(n: u32) -> Option<Tok> { if n > 3 { Some(Tok { s: () }) } else { None } }'
mkdir -p glidefs/tests; mintfix "$ok_mint"; export NOSYNC=1
red "no compile test file for a listed performer type" 'PERFORMER-TYPES-TEST glidefs/tests/performer_types_unforgeable.rs: missing'
mintfix "$ok_mint"; mkdir -p glidefs/tests; printf 'assert_not_impl_any!(glidefs_kernels::dec::Tok: Clone);\n' > glidefs/tests/performer_types_unforgeable.rs; git add -A; red "a compile test that asserts only Clone" 'PERFORMER-TYPES-TEST .*the performer type Tok is not asserted'
mintfix "$ok_mint"; mkdir -p glidefs/tests; printf 'assert_not_impl_any!(glidefs_kernels::dec::Tok: Clone, Copy);\nassert_not_impl_any!(glidefs_kernels::dec::Gone: Clone, Copy);\n' > glidefs/tests/performer_types_unforgeable.rs; git add -A; red "a compile test that names a type the list does not" 'PERFORMER-TYPES-TEST .*asserts Gone'
mintfix "$ok_mint"; printf 'Tok::derive\tdata, not a licence: reviewed reason of at least twenty chars\n' > scripts/gates/performer-mints.txt; mkdir -p glidefs/tests; : > glidefs/tests/performer_types_unforgeable.rs; git add -A
g | grep -q 'gate-sites OK' || { echo "FAIL: an exempt performer type needs no assertion"; exit 1; }; echo "green ok: an exempt type is not asserted"
mkdir -p glidefs/tests; printf 'assert_not_impl_any!(glidefs_kernels::dec::Tok: Clone, Copy);\n' > glidefs/tests/performer_types_unforgeable.rs; git add -A; red "a type both asserted and exempt" 'PERFORMER-TYPES-TEST .*asserted and also exempt'
# the assertion is read from the AST: a comment, a string or a never-compiled cfg'd line asserts nothing
mintfix "$ok_mint"; mkdir -p glidefs/tests; printf '// assert_not_impl_any!(glidefs_kernels::dec::Tok: Clone, Copy);\n' > glidefs/tests/performer_types_unforgeable.rs; git add -A; red "a commented-out assertion" 'PERFORMER-TYPES-TEST .*the performer type Tok is not asserted'
mintfix "$ok_mint"; mkdir -p glidefs/tests; printf '#[cfg(any())]\nassert_not_impl_any!(glidefs_kernels::dec::Tok: Clone, Copy);\n' > glidefs/tests/performer_types_unforgeable.rs; git add -A; red "a #[cfg(any())] assertion" 'PERFORMER-TYPES-TEST .*the performer type Tok is not asserted'
mintfix "$ok_mint"; mkdir -p glidefs/tests; printf '#[cfg(any())]\nmod m {\n    assert_not_impl_any!(glidefs_kernels::dec::Tok: Clone, Copy);\n}\n' > glidefs/tests/performer_types_unforgeable.rs; git add -A; red "an assertion inside a #[cfg(any())] module" 'PERFORMER-TYPES-TEST .*the performer type Tok is not asserted'
mintfix "$ok_mint"; mkdir -p glidefs/tests; printf 'mod m {\n    assert_not_impl_any!(glidefs_kernels::dec::Tok: Clone, Copy);\n}\n' > glidefs/tests/performer_types_unforgeable.rs; git add -A
g | grep -q 'gate-sites OK' || { echo "FAIL: an assertion in a plain module must be green"; exit 1; }; echo "green ok: an assertion in a plain module"
mintfix "$ok_mint"; mkdir -p glidefs/tests; printf 'const S: &str = "assert_not_impl_any!(glidefs_kernels::dec::Tok: Clone, Copy);";\n/* assert_not_impl_any!(glidefs_kernels::dec::Tok: Clone, Copy); */\n' > glidefs/tests/performer_types_unforgeable.rs; git add -A; red "an assertion inside a string and a block comment" 'PERFORMER-TYPES-TEST .*the performer type Tok is not asserted'
mintfix "$ok_mint"; mkdir -p glidefs/tests; printf 'assert_not_impl_any!(\n    glidefs_kernels::dec::Tok:\n    Clone,\n    Copy\n);\n' > glidefs/tests/performer_types_unforgeable.rs; git add -A
g | grep -q 'gate-sites OK' || { echo "FAIL: a real assertion in any layout must be green"; exit 1; }; echo "green ok: an assertion spread over lines"
unset NOSYNC
git checkout -q -- .; git reset -q; git clean -fdq
mintfix 'pub fn decide(pid: u32) -> Tok { Tok { s: () } }'; printf 'dec::decide\tidentity of the process, not a verdict: nothing is decided by it\n' > scripts/gates/performer-mints.txt; git add -A
g | grep -q 'gate-sites OK' || { echo "FAIL: a listed mint exemption must be green"; exit 1; }; echo "green ok: an exempted mint"
git checkout -q -- .; git reset -q; git clean -fdq
mintfix 'pub fn decide(n: u32) -> Option<Tok> { if n > 3 { Some(Tok { s: () }) } else { None } }'; printf 'fn forge() -> Tok { Tok { s: () } }\n' > glidefs/src/forge.rs; git add -A
red "a performer type built outside its defining file" 'MINT-OUTSIDE glidefs/src/forge.rs:1: the performer type Tok'
# the fns that open a held gate take the go-ahead (performer-gated.txt): one that takes a parameter of the type is green; a bool (the bypass), a renamed or a deleted fn is red
gatedfix() { printf 'glidefs/src/gate.rs\trelease\tCommitGoAhead\tthe write gate opens only with the go-ahead the wait verdict minted\n' > scripts/gates/performer-gated.txt; printf '%s\n' "$1" > glidefs/src/gate.rs; git add -A; }
gatedfix 'pub fn release(&self, go: Option<&CommitGoAhead>) { self.apply(go); }'
python3 "$here/gate-sites.py" "$d" HEAD | grep -q 'gate-sites OK' || { echo "FAIL: a gate opened with the go-ahead must be green"; exit 1; }; echo "green ok: a gate that takes the go-ahead"
git checkout -q -- .; git reset -q; git clean -fdq
gatedfix 'pub fn release(&self, committed: bool) { self.apply(committed); }'; red "a write gate opened by a caller's bool" 'GATED-NO-TOKEN glidefs/src/gate.rs: fn release'
gatedfix 'pub fn open(&self, go: &CommitGoAhead) { self.apply(go); }'; red "the gated fn renamed away (a bool path may have replaced it)" 'GATED-MISSING glidefs/src/gate.rs: no fn release'
gatedfix 'pub fn release(&self, go: &CommitGoAhead) { self.apply(go); } pub fn release(&self, committed: bool) { self.apply(committed); }'; red "a second overload that takes a bool" 'GATED-NO-TOKEN glidefs/src/gate.rs: fn release'
printf 'glidefs/src/gate.rs\trelease\tCommitGoAhead\tshort\n' > scripts/gates/performer-gated.txt; git add -A; red "a gated row with no reason" 'GATED-BAD-ROW'
rm scripts/gates/performer-gated.txt; git add -A; red "a missing performer-gated.txt (it was a silent no-op)" 'GATED-NO-FILE'
git checkout -q -- .; git reset -q; git clean -fdq
# a store wrapper's own call forwarded under a bound on its wait is the caller's effect, not a site; one that changes, repeats or adds a call is
timed() { printf 'impl ObjectStore for B {\n async fn delete(&self, at: &Path) -> R { %s }\n}\n' "$1" > glidefs/src/t.rs; git add -A; }
timed 'let n = at.len() as u64; self.link.once("delete", at, n, self.inner.delete(at)).await'
g | grep -q 'gate-sites OK' || { echo "FAIL: a timed pass-through must be green"; exit 1; }; echo "green ok: a timed pass-through"
timed 'self.link.once("delete", at, 0, self.inner.delete(&other)).await'; red "a timed call of something else" 'NEW-SITE glidefs/src/t.rs.*store_delete'
timed 'self.link.once("delete", at, 0, self.inner.delete(at)).await; self.inner.delete(at).await'; red "a second call behind the timed one" 'NEW-SITE glidefs/src/t.rs.*store_delete'
timed 'self.link.retry("delete", at, 0, self.inner.delete(at)).await'; red "a wrapper that may do more than wait" 'NEW-SITE glidefs/src/t.rs.*store_delete'
timed 'let x = self.inner.delete(at).await; self.link.once("delete", at, 0, self.inner.delete(at)).await'; red "a call before the timed one" 'NEW-SITE glidefs/src/t.rs.*store_delete'
git checkout -q -- .; git reset -q; git clean -fdq
# an atomic file replace (temp file beside the target, synced, persisted, synced again) is no open fs_write; a plain fs::write, or a replace with a step missing, is
printf 'fn save(p: &P) { let tmp = tempfile::NamedTempFile::new_in(d)?; std::fs::write(tmp.path(), &j)?; tmp.as_file().sync_all()?; tmp.persist(p)?; std::fs::File::open(d)?.sync_all()?; }\n' > glidefs/src/t.rs
git add -A; g | grep -q 'gate-sites OK' || { echo "FAIL: an atomic replace must be guarded"; exit 1; }; echo "green ok: an atomic replace is guarded"
printf 'fn save(p: &P) { std::fs::write(p, &j)?; }\n' > glidefs/src/t.rs; git add -A; red "a plain fs::write is a site" 'NEW-SITE glidefs/src/t.rs.*fs_write'
printf 'fn save(p: &P) { let tmp = tempfile::NamedTempFile::new_in(d)?; std::fs::write(tmp.path(), &j)?; tmp.persist(p)?; std::fs::File::open(d)?.sync_all()?; }\n' > glidefs/src/t.rs; git add -A; red "a replace whose bytes are not synced before the rename is a site" 'NEW-SITE glidefs/src/t.rs.*fs_write'
printf 'fn save(p: &P) { let tmp = tempfile::NamedTempFile::new_in(d)?; std::fs::write(tmp.path(), &j)?; tmp.as_file().sync_all()?; tmp.persist(p)?; }\n' > glidefs/src/t.rs; git add -A; red "a replace whose rename is not synced after is a site" 'NEW-SITE glidefs/src/t.rs.*fs_write'
printf 'fn save(p: &P) { let tmp = tempfile::NamedTempFile::new_in(d)?; std::fs::write(tmp.path(), &j)?; tmp.as_file().sync_all()?; tmp.persist(p)?; std::fs::File::open(d)?.sync_all()?; std::fs::write(other, &k)?; }\n' > glidefs/src/t.rs; git add -A; red "a plain write beside an atomic replace in one fn is a site" 'NEW-SITE glidefs/src/t.rs.*fs_write'
printf 'fn save(p: &P) { let tmp = tempfile::NamedTempFile::new_in(d)?; std::fs::write(p, &j)?; tmp.as_file().sync_all()?; tmp.persist(p)?; std::fs::File::open(d)?.sync_all()?; }\n' > glidefs/src/t.rs; git add -A; red "a write to the final path, not the temp, is a site" 'NEW-SITE glidefs/src/t.rs.*fs_write'
printf 'fn save(p: &P) { let tmp = tempfile::NamedTempFile::new_in(d)?; std::fs::write(tmp.path(), &j)?; tmp.persist(p)?; tmp.as_file().sync_all()?; std::fs::File::open(d)?.sync_all()?; }\n' > glidefs/src/t.rs; git add -A; red "a sync only before the write is no sync before the rename" 'NEW-SITE glidefs/src/t.rs.*fs_write'
# AttachGo lists `Verdict` as a verdict enum a mint must not take: `attach_go(v: Verdict, ..)` is the caller's decision, `attach_go(mark, ..)` decides over the facts
git checkout -q -- .; git reset -q; git clean -fdq
amint() { printf 'AttachGo\tdec::attach_go\tthe go-ahead to seize a head, minted only from a cache-loss verdict that is not CacheLost\tVerdict\n' > scripts/gates/performer-types.txt; printf 'pub struct AttachGo { m: u128 }\npub enum Verdict { Ok, Lost }\npub fn verdict_of(mark: u128) -> Verdict { if mark == 0 { Verdict::Ok } else { Verdict::Lost } }\n%s\n' "$1" > kernels/src/dec.rs; echo 'pub mod dec;' >> kernels/src/lib.rs; sync_pt; git add -A; }
amint 'pub fn attach_go(v: Verdict, id: u128) -> Option<AttachGo> { match v { Verdict::Lost => None, _ => Some(AttachGo { m: id }) } }'; red "an AttachGo mint that takes the verdict (attach_go(v: Verdict, id))" 'MINT-ECHO kernels/src/dec.rs: pub fn attach_go .*verdict'
git checkout -q -- .; git reset -q; git clean -fdq
amint 'pub fn attach_go(mark: u128, id: u128) -> Option<AttachGo> { match verdict_of(mark) { Verdict::Lost => None, _ => Some(AttachGo { m: id }) } }'
python3 "$here/gate-sites.py" "$d" HEAD | tee /dev/stderr | grep -q "gate-sites OK" || { echo "FAIL: an AttachGo mint that decides over the head mark must be green"; exit 1; }; echo "green ok: an AttachGo decided over the facts"
# a test fixture's literal go-ahead (`attach_go_keeping_the_mark`) is no production mint: red in production code, green in a test-only fn or a tests/ dir
mkdir -p glidefs/tests
printf 'fn prod() { let g = attach_go_keeping_the_mark(); }\n' > glidefs/src/lit.rs; git add -A; red "a literal go-ahead in production code" 'LITERAL-MINT glidefs/src/lit.rs:1'
printf '#[cfg(feature = "test-utils")]\nfn fx() { let g = attach_go_keeping_the_mark(); }\n#[cfg(test)]\nmod t { fn y() { attach_go_keeping_the_mark(); } }\n' > glidefs/src/lit.rs; mkdir -p glidefs/tests; printf 'fn z() { attach_go_keeping_the_mark(); }\n' > glidefs/tests/z.rs; git add -A
python3 "$here/gate-sites.py" "$d" HEAD | grep -q 'gate-sites OK' || { echo "FAIL: a literal go-ahead in test-only code must be green"; exit 1; }; echo "green ok: a literal go-ahead in test code"
printf 'fn prod() { let g = attach_go_keeping_the_mark(); }\n#[cfg(test)]\nfn t() {}\n' > glidefs/src/lit.rs; git add -A; red "a literal go-ahead beside a test fn" 'LITERAL-MINT glidefs/src/lit.rs:1'
git checkout -q -- .; git reset -q; git clean -fdq
git rm -q --cached scripts/gates/gate-sites.py; git commit -qm nogate; git checkout -q HEAD~1 -- scripts/gates/gate-sites.py 2>/dev/null || true
python3 "$here/gate-sites.py" "$d" HEAD~1 | grep -q 'gate-sites OK' || { echo "FAIL: the bootstrap (base without the gate) must be green and say BOOTSTRAP"; exit 1; }; echo "green ok: bootstrap"
# a base whose sites cannot be scanned fails closed (BAD-BASE, never a pass): its tree lists a source file whose blob is gone
echo 'fn zz() {}' > glidefs/src/z.rs; git add -A; git commit -qm "z base"; blob=$(git rev-parse HEAD:glidefs/src/z.rs); git rm -q glidefs/src/z.rs; git commit -qm "z gone"
rm -f ".git/objects/${blob:0:2}/${blob:2}"
red_base HEAD~1 BAD-BASE
echo "test-gate-sites OK"
