#!/usr/bin/env python3
"""gate-correspondence.py <tree> [--self-test]: DESIGN-v5.2-delta rule 6.3 (models/CORRESPONDENCE.md).
Every model transition (a `Site::X` a model names in models/src or models/tests) has exactly one row in models/CORRESPONDENCE.md, and each row
is exactly one production transition (a distinct `file:line`). Red when:
  NO-ROW      a Site a model names is not in `ALL` (models/src/correspondence.rs) or has no row in the doc
  ORPHAN-ROW  a row (or an `ALL` entry) no model names, or an enum variant missing from `ALL`
  SHARED-LINE two rows name the same production line (two transitions, one site)
  STALE-DOC   the doc's row set differs from `ALL`, or a row's line number is not its anchor's
  NO-ANCHOR   a row's production line is gone from its file
`cargo test -p glidefs-models --test correspondence` renders the doc (`UPDATE_CORRESPONDENCE=1` rewrites it); this gate needs no build."""
import sys, os, re, subprocess
sys.dont_write_bytecode = True
if "--self-test" in sys.argv:
    sys.exit(subprocess.call(["bash", os.path.join(os.path.dirname(os.path.abspath(__file__)), "test-gate-correspondence.sh")]))
tree = sys.argv[1]
rd = lambda f: open(os.path.join(tree, f), errors="replace").read()
corr = rd("models/src/correspondence.rs")
enum = re.search(r"pub enum Site \{(.*?)\n\}", corr, re.S).group(1)
variants = set(re.findall(r"^\s+([A-Z][A-Za-z0-9]*),", re.sub(r"//[^\n]*", "", enum), re.M))
allb = re.search(r"pub const ALL: &\[Site\] = &\{(.*?)\n\};", corr, re.S).group(1)
all_sites = set(re.findall(r"\b([A-Z][A-Za-z0-9]*)\b", re.sub(r"use Site::\*;", "", allb)))
used = set()
for d in ("models/src", "models/tests"):
    for f in sorted(os.listdir(os.path.join(tree, d))):
        if f.endswith(".rs") and f != "correspondence.rs":
            used |= set(re.findall(r"\bSite::([A-Z][A-Za-z0-9]*)", rd(f"{d}/{f}")))
rows = re.findall(r"^\| `([A-Za-z0-9]+)` \|.*\| `([^`:]+:\d+)` \|$", rd("models/CORRESPONDENCE.md"), re.M)
doc = {n for n, _ in rows}
bad = []
for n in sorted(used - variants): bad.append(f"NO-ROW {n}: named by a model, not a Site variant")
for n in sorted((used & variants) - all_sites): bad.append(f"NO-ROW {n}: named by a model, not in correspondence::ALL")
for n in sorted(used - doc): bad.append(f"NO-ROW {n}: named by a model, no row in models/CORRESPONDENCE.md")
for n in sorted(variants - all_sites): bad.append(f"ORPHAN-ROW {n}: a Site variant missing from correspondence::ALL")
for n in sorted(all_sites - used): bad.append(f"ORPHAN-ROW {n}: in ALL, named by no model")
for n in sorted(doc ^ all_sites): bad.append(f"STALE-DOC {n}: the doc and ALL disagree")
# `Name => s!("what", FILE or "file", "anchor")`; an anchor's line is the first that holds it (`line_of`).
site_src = corr + rd("models/src/handoff_sites.rs")
files = dict(re.findall(r'const ([A-Z_]+): &str = "([^"]+)";', site_src))
STR = r'"((?:[^"\\]|\\.)*)"'
cited, seen = dict(rows), set()
for n, what, f, const, anchor in re.findall(r"\b([A-Z][A-Za-z0-9]*) => s!\(\s*" + STR + r"\s*,\s*(?:" + STR + r"|([A-Z_]+))\s*,\s*" + STR, site_src):
    seen.add(n)
    path, text = f or files[const], re.sub(r"\\(.)", r"\1", anchor)
    line = next((i for i, l in enumerate(rd(path).split("\n"), 1) if text in l), None)
    if line is None: bad.append(f"NO-ANCHOR {n}: `{text}` is not in {path}")
    elif cited.get(n) not in (None, f"{path}:{line}"): bad.append(f"STALE-DOC {n}: the doc says {cited[n]}, the anchor is at {path}:{line}")
for n in sorted(all_sites - seen): bad.append(f"NO-ANCHOR {n}: this gate cannot read its row")
by = {}
for n, site in rows: by.setdefault(site, []).append(n)
for site, ns in sorted(by.items()):
    if len(ns) > 1: bad.append(f"SHARED-LINE {site}: {', '.join(ns)} (one production transition per row)")
if bad:
    print("\n".join(bad)); print(f"gate-correspondence RED ({len(bad)})"); sys.exit(1)
print(f"gate-correspondence OK ({len(rows)} rows, {len(used)} model sites)")
