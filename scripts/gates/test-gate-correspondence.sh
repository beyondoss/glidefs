#!/usr/bin/env bash
# test-gate-correspondence.sh: gate-correspondence.py on a copy of the real models/. Green as is. Red: a model transition with no row, a row
# for no model transition, two rows on one production line, a
# production line that moved, one that is gone.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); root=$(cd "$here/../.." && pwd); t=${TMPDIR:-$HOME/.cache/tmp}; mkdir -p "$t"; d=$(mktemp -d "$t/corrgate.XXXXXX"); trap 'rm -rf "$d"' EXIT
mkdir -p "$d/models"; cp -r "$root/models/src" "$root/models/tests" "$root/models/CORRESPONDENCE.md" "$d/models/"
(cd "$root" && git ls-files -z glidefs kernels | grep -z "\.rs$" | tar --null -T - -cf -) | tar -C "$d" -xf -
g() { python3 "$here/gate-correspondence.py" "$d"; }
out=$(g) && echo "$out" | grep -q 'gate-correspondence OK' || { echo "FAIL: copy of models/ not green"; echo "$out"; exit 1; }
red() { if out=$(g); then echo "FAIL: $1 stayed green"; exit 1; fi; echo "$out" | grep -q "$2" || { echo "FAIL: $1 wrong reason"; echo "$out"; exit 1; }; echo "red ok: $1"; cp "$root/models/CORRESPONDENCE.md" "$d/models/"; cp "$root/models/src/gc.rs" "$d/models/src/"; }
printf 'fn x() { let _ = Site::GcInventedStep; }\n' >> "$d/models/src/gc.rs"; red "a model transition with no row" 'NO-ROW GcInventedStep'
grep -v '^| `GcListChunks`' "$root/models/CORRESPONDENCE.md" > "$d/models/CORRESPONDENCE.md"; red "a model transition whose row is gone" 'NO-ROW GcListChunks'
python3 - "$d/models/CORRESPONDENCE.md" <<'P'
import re, sys
f = sys.argv[1]; s = open(f).read()
for n in ("GcScanAfter", "GcListChunks"):
    s = re.sub(r"(\| `%s` \|.*\| `)[^`]*(` \|)" % n, r"\g<1>glidefs/src/cli/gc.rs:1\g<2>", s)
open(f, "w").write(s)
P
red "two rows on one production line" 'SHARED-LINE glidefs/src/cli/gc.rs:1'
f=glidefs/src/block/wal.rs a='match replay_action(false, rec.entry.sequence'
sed -i '1i // moved' "$d/$f"; red "a production line that moved" 'STALE-DOC WpReplayAction'
grep -vF "$a" "$root/$f" > "$d/$f"; red "a production line that is gone" 'NO-ANCHOR WpReplayAction'
