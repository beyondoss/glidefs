#!/usr/bin/env python3
"""gate-unsafe: every `unsafe { }` block, `unsafe fn`, `unsafe impl` and `unsafe extern` carries a SAFETY comment.

Ratchet: `unsafe-baseline.tsv` (`file<TAB>count`) lists the unaudited backlog per file. A file may not exceed its row (an unlisted
file has 0), a row above the file's real count is STALE (lower it), and a row may not grow against the base ref. Fixing a site
means lowering or deleting its row in the same PR.

Accepted: a `// SAFETY:` (or `/// # Safety` for an unsafe fn/trait) in the contiguous comment/attribute lines directly above the
statement holding the unsafe, or on the same line, or the first comment inside the block. A statement may start up to 3 lines above
(`let x =\n unsafe {`). Usage: gate-unsafe.py [root] [base-ref] [--list]. Test code (tests/, examples/, #[cfg(test)]) is checked too.
"""
import os, re, sys
args = [a for a in sys.argv[1:] if not a.startswith("--")]
root = args[0] if args else "."
base = args[1] if len(args) > 1 else None
UNS = re.compile(r'\bunsafe\b(?!\s*\))')
def code_part(l):
    # strip string literals and line comments (rough)
    l = re.sub(r'"(\\.|[^"\\])*"', '""', l)
    return l.split("//")[0]
def has_safety(s): return "SAFETY" in s or re.search(r"#\s*Safety", s) is not None
bad = []; total = 0; per = {}
for dp, dn, fn in os.walk(root):
    dn[:] = [d for d in dn if d not in ("target", ".git", "node_modules")]
    for f in fn:
        if not f.endswith(".rs"): continue
        p = os.path.join(dp, f); L = open(p, errors="replace").read().split("\n")
        inblock = False
        for i, l in enumerate(L):
            s = l.strip()
            if inblock:
                if "*/" in s: inblock = False
                continue
            if s.startswith("/*") and "*/" not in s: inblock = True; continue
            c = code_part(l)
            if not UNS.search(c): continue
            if re.search(r'#!?\[.*unsafe', c): continue  # attributes like unsafe(no_mangle) handled below
            total += 1
            ok = has_safety(l)
            # first comment inside the block
            if not ok:
                for j in range(i + 1, min(i + 3, len(L))):
                    t = L[j].strip()
                    if t.startswith("//"): ok = has_safety(t); break
                    if t: break
            # contiguous comment/attr lines above, hopping over up to 3 continuation lines of the same statement
            if not ok:
                j = i - 1; hop = 0
                while j >= 0:
                    t = L[j].strip()
                    if t.startswith("//") or t.startswith("#[") or t.startswith("*") or t.startswith("/*"):
                        if has_safety(t): ok = True; break
                        j -= 1; continue
                    if t == "" : break
                    if hop < 3 and not t.endswith((";", "}", "{")) or (hop < 3 and t.endswith("{") and False):
                        hop += 1; j -= 1; continue
                    break
            if not ok:
                bad.append(f"{p}:{i+1}: {s[:90]}"); k = os.path.relpath(p, root); per[k] = per.get(k, 0) + 1
def load(txt):
    r = {}
    for l in txt.split("\n"):
        if l.strip() and not l.startswith("#"):
            f, c = l.split("\t"); r[f] = int(c)
    return r
bp = os.path.join(root, "scripts/gates/unsafe-baseline.tsv")
cur = load(open(bp).read()) if os.path.exists(bp) else {}
red = []
for f, n in sorted(per.items()):
    if n > cur.get(f, 0): red.append(f"OVER-BASELINE {f}: {n} unsafe sites without SAFETY, baseline {cur.get(f, 0)} (write the SAFETY comment)")
for f, n in sorted(cur.items()):
    if per.get(f, 0) < n: red.append(f"STALE-BASELINE {f}: row {n}, real {per.get(f, 0)} (lower or delete the row)")
if base:
    import subprocess
    r = subprocess.run(["git", "-C", root, "show", f"{base}:scripts/gates/unsafe-baseline.tsv"], capture_output=True, text=True)
    old = load(r.stdout) if r.returncode == 0 else None
    if old is not None:
        for f, n in sorted(cur.items()):
            if n > old.get(f, 0): red.append(f"BASELINE-GREW {f}: {old.get(f, 0)} -> {n}")
if "--list" in sys.argv:
    for b in bad: print(b)
elif "--write-baseline" in sys.argv:
    open(bp, "w").write("# file<TAB>count of unsafe sites without a SAFETY comment; only shrinks (gate-unsafe.py)\n" + "".join(f"{f}\t{n}\n" for f, n in sorted(per.items())))
for r in red: print(r)
print(f"gate-unsafe: {total} unsafe sites, {len(bad)} without SAFETY ({sum(cur.values())} baselined)")
if red: sys.exit(1)
print("gate-unsafe OK")
