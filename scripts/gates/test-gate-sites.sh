#!/usr/bin/env bash
# test-gate-sites.sh: gate-sites.py on a fixture repo. Green: one guarded effect, one ok failloud, one tracked gap. Red: a new
# unguarded effect, a new swallowed error, a new give-up bound, a gap row added vs base, a stale row, an ok row with no reason.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); d=$(mktemp -d "${TMPDIR:-$HOME/.cache/tmp}/sitesgate.XXXXXX"); trap 'rm -rf "$d"' EXIT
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
git add -A; git commit -qm base
g() { python3 "$here/gate-sites.py" "$d" HEAD; }
out=$(g); echo "$out" | grep -q 'effect 2 sites (1 guarded, 0 ok, 1 gap, 0 new)' && echo "$out" | grep -q 'gate-sites OK' || { echo "FAIL: fixture not green"; echo "$out"; exit 1; }
red() { if out=$(g); then echo "FAIL: $1 stayed green"; exit 1; fi; echo "$out" | grep -q "$2" || { echo "FAIL: $1 wrong reason"; echo "$out"; exit 1; }; echo "red ok: $1"; git checkout -q -- . ; }
echo 'fn fresh(p: &str) { std::fs::remove_dir_all(p).unwrap(); }' >> glidefs/src/a.rs; red "new effect site" 'NEW-SITE .*effect/fs_remove'
echo 'fn swallow(s: &S) { s.object_store.head(&p).await.is_ok() }' >> glidefs/src/a.rs; red "new is_ok bool on a store effect" 'NEW-SITE .*failloud/is_ok_bool'
echo 'fn retry(s: &S) { for _ in 0..3 { s.try_it(); } }' >> glidefs/src/a.rs; red "new inline give-up bound" 'NEW-SITE .*bound/for_bound'
echo 'fn kbound(s: &S) { for _ in 0..purge_gate::MAX { s.try_it(); } }' >> glidefs/src/a.rs
python3 "$here/gate-sites.py" "$d" HEAD | grep -q 'gate-sites OK' || { echo "FAIL: a kernel-owned bound must be green"; exit 1; }; echo "green ok: kernel-owned bound"; git checkout -q -- .
echo 'fn extra(s: &S) { let _ = s.object_store.put(&p, b).await; }' >> glidefs/src/a.rs
printf 'failloud\tglidefs/src/a.rs\textra\tlet_discard\t1\tgap\tUNREVIEWED\tnew\n' >> $rows; printf 'effect\tglidefs/src/a.rs\textra\tstore_put\t1\tgap\tUNREVIEWED\tnew\n' >> $rows
red "gap rows added vs base" GAP-GREW
printf 'effect\tglidefs/src/a.rs\tgone\tstore_delete\t1\tgap\tGAPS:A1\tx\n' >> $rows; red "stale row" STALE-ROW
printf 'effect\tglidefs/src/a.rs\ttracked\tstore_delete\t1\tgap\tsoon\tx\n' > $rows; red "gap without a tracker row" BAD-GAP-REF
sed -i 's/channel closed means the peer is gone, nobody to tell/fine/' $rows; red "ok row without a reason" BAD-OK-WHY
sed -i '/tracked/d' $rows; red "known gap row deleted while the site stays" NEW-SITE
printf 'effect\tglidefs/src/a.rs\ttracked\tstore_delete\t1\tok\t-\tthe delete is of the probe object this process wrote\n' > $rows
printf 'failloud\tglidefs/src/a.rs\tquiet\tlet_discard\t1\tok\t-\tchannel closed means the peer is gone, nobody to tell\n' >> $rows
printf 'failloud\tglidefs/src/a.rs\ttracked\tlet_discard\t1\tok\t-\tthe probe object delete may fail; the next probe overwrites it\n' >> $rows
python3 "$here/gate-sites.py" "$d" HEAD | grep -q 'gate-sites OK' || { echo "FAIL: a tracked gap moved to ok must be green"; exit 1; }; echo "green ok: tracked gap moved to ok"
echo 'fn extra(s: &S) { s.object_store.delete(&p).await?; }' >> glidefs/src/a.rs
printf 'effect\tglidefs/src/a.rs\textra\tstore_delete\t1\tok\t-\tthe delete is of the probe object this process wrote\n' >> $rows
red "a new effect ok row (guard the site)" ALLOW-GREW
echo "test-gate-sites OK"
