#!/usr/bin/env python3
"""gate-sites.py <tree> [<base-ref>] [--tsv out] [--self-test]: GlideFS's site ratchet (12-11). Three families, one engine, one file
(scripts/gates/sites.tsv). Decisions belong to a pure kernel (kernels/src/*.rs, proven in Verus); a shell reads facts, calls the
kernel, acts. This gate keeps a new inline decision, a swallowed error, or an inline give-up bound from merging.
  effect     a destructive or overwriting effect: store delete/put, local remove/rename. GUARDED when its enclosing fn calls a kernel
             (a `glidefs_kernels::` path or a `<kernel module>::` call) AND names how the facts it read stay current to the act (a lock,
             a CAS/If-Match/etag, a fence). Both are a text check; the reviewer still reads the fn.
  failloud   a Result thrown away on an effect: `let _ = <effect>`, `.ok()` and `.is_ok()/.is_err()` as a bool on a store/S3/fs/channel
             effect. Never GUARDED: handle the error, or list the site with a reason.
  bound      an inline give-up bound (`for _ in 0..N`, a MAX_*/ATTEMPTS/RETRIES loop limit). GUARDED only when the bound is a kernel item.
A site is keyed (family, file, enclosing fn, kind, call count in that fn): a new call in a fn changes its key, so it cannot hide
behind an old listing. The row's status:
  gap   tracked work: ref = the tracker row (GAPS:<id> = the 12-11 audit, a bead/PR id, or UNREVIEWED = found by this gate, not yet
        read), why = the one line. The gap set only shrinks vs <base-ref>; fixing a site deletes its row (a gap row on a site that is
        now guarded or gone is STALE).
  ok    reviewed and fine: why = what makes it fine (>= 20 chars). effect rows are as strict as beyond's (a new `ok` vs <base-ref>
        is ALLOW-GREW unless it was a gap there: guard the site); a new failloud/bound `ok` row (or a gap flipped to ok) must carry why = `visible: metric|error ...`, the outcome a reviewer sees.
  performer  an effect fn that only executes what a kernel decided: its row says `performer`, ref = `<kernel module>::<Type>[::Variant]`, and the fn's
        signature takes that type (not raw keys). It needs no lock/CAS word: the kernel judged the facts. The gate checks the ref names a kernel
        module and the signature names the type; the reviewer reads that the fn decides nothing.
Limits (documented, not hidden; the reviewer reads the fn): the key is a COUNT of calls per fn, so it cannot see an argument: swapping what a
`delete(..)` deletes, in a fn that keeps the same kind and count, keeps its row and its verdict (test-gate-sites.sh "key limit"). GUARDED is a
text check: release_marker (content_store.rs) counts as guarded because it names a kernel and a `.lock(`, though that lock guards the owed list,
not the delete. Neither is a gate finding; a proof or a review owns them.
Beyond's dev/.scripts/gate-effect-sites.py is the model (scan, key, ratchet); EFFECTS and the families here are GlideFS's own."""
import sys, os, re, subprocess, collections
args = [a for a in sys.argv[1:] if not a.startswith("--")]
if "--self-test" in sys.argv:
    sys.exit(subprocess.call(["bash", os.path.join(os.path.dirname(os.path.abspath(__file__)), "test-gate-sites.sh")]))
tree = args[0]; tsv = sys.argv[sys.argv.index("--tsv") + 1] if "--tsv" in sys.argv else None
if tsv: args = [a for a in args if a != tsv]
base = args[1] if len(args) > 1 else None
ROWS = "scripts/gates/sites.tsv"
SKIP = re.compile(r"(^|/)(tests|benches|examples|fuzz|loom-tests|bin)/|_test\.rs$|_tests\.rs$|/tests\.rs$|_model\.rs$|/build\.rs$|test_utils|/testing/|^kernels/")
SRC = re.compile(r"^(glidefs/src|glidefs/ublk-core|oci-registry/src|ext4/src)/.*\.rs$")
VERB = (r"(?:\.await\b|\b(?:fs|File|OpenOptions|tokio::fs)::\w+\(|\.(?:delete|put|put_opts|put_multipart|head|get|get_opts|list|copy|rename|write|write_all|"
        r"read|read_exact|sync_all|sync_data|set_len|flush|abort|send|remove|create|create_dir_all|metadata|persist|unlink)\w*\()")
EFFECTS = {
    "store_delete": r"\.delete\(|\.delete_stream\(|\.delete_(?:manifest|snapshot|all_snapshots|export_definition|own_image_entry|chunk_pack|marker|index_entry|layer_subtree|if_match)\(|\.purge_(?:s3_state|prefix)\(",
    "fs_remove": r"\bremove_file\(|\bremove_dir_all\(|\bremove_dir\(",
    "fs_write": r"\bfs::write\(",
    "fs_rename": r"\bfs::rename\(|\.rename\(",
    "store_put": r"\.put\(|\.put_opts\(",
}
FAILLOUD = {
    "let_discard": r"\blet\s+_\s*=\s*[^;{}]*?" + VERB + r"[^;]*;",
    "ok_discard": r"[^;{}]*?" + VERB + r"[^;]*?\.ok\(\)",
    "is_ok_bool": r"[^;{}]*?" + VERB + r"[^;]*?\.is_(?:ok|err)\(\)",
}
# an `Err` arm or `if let Err` on an effect whose body only logs: the failure is not returned, counted or cleaned up (log_only)
LOGMAC = re.compile(r"\b(?:tracing::)?(?:warn|error|info|debug|trace)!\(")
ESCAPE = re.compile(r"\breturn\b|\?|\bErr\(|\bbreak\b|\bcontinue\b|\bpanic!|\bunreachable!|\.inc\(|\bmetrics?\b|\bcounter|\bfail\w*\(|\bbail!|\.store\(|\bset\(|\bsend\(|\bsend_replace\(|\b\w+ = ")
BOUNDS = {
    "for_bound": r"\bfor\s+_\w*\s+in\s+0\.\.(?:=)?\s*(?:\d\w*|[A-Z][A-Z0-9_]+)\b",
    "limit_const": r"\b(?:MAX|HOLD)_[A-Z_]*(?:ATTEMPT|RETR|ITER|TRIES)S?[A-Z_]*\b(?=\s*[<>=!]|\s*\))",
}
def kernel_modules(names):  # kernels/src/*.rs file names -> module names
    return sorted(f[len("kernels/src/"):-3] for f in names if re.match(r"^kernels/src/[^/]+\.rs$", f) and f != "kernels/src/lib.rs")
def kernel_re(mods): return re.compile(r"\bglidefs_kernels\b|\b(?:" + "|".join(mods or ["_no_kernels_"]) + r")::\w+")
LOCK = re.compile(r"\.lock\(|\block_(?:owned|for|shared|write|read)\w*|\b(?:read|write)_lock\b|_lock\b|\.(?:read|write)\(\)\.await|\bcas\w*\(|compare_and|\bPutMode::(?:Update|Create)|"
                  r"\bif_match|\bIfMatch|\betag\b|\be_tag\b|\bfence\w*|\bexpected_\w+|\bSemaphore|\.acquire\(")
def strip_logs(b):  # the body without its log macro calls (their `error = ?e` arguments are not an escape)
    while True:
        m = LOGMAC.search(b)
        if not m: return b
        d, j = 1, m.end()
        while j < len(b) and d: d += (b[j] == "(") - (b[j] == ")"); j += 1
        b = b[:m.start()] + b[j:]
sys.dont_write_bytecode = True   # the shared parser is imported, never compiled into the tree
from _parse import TOK, code, span, drop_tests, FNRE  # noqa: E402 (shared with gate-design.py)
def scan(read, files, MODS):
    KERNEL = kernel_re(MODS)
    """-> {(family, file, fn, kind, calls): (GUARDED|OPEN, [lines])}"""
    out = {}
    for f in files:
        if not SRC.match(f) or SKIP.search(f): continue
        t = drop_tests(code(read(f)))
        fns = [(m.start(), span(t, m.end()), m.group(1)) for m in FNRE.finditer(t)]
        dup = collections.Counter(x[2] for x in fns); seen = collections.Counter(); uf = []
        for s0, e0, n0 in fns:   # same-named fns in one file (two impls) are keyed name#ordinal, so one cannot hide the other
            seen[n0] += 1; uf.append((s0, e0, f"{n0}#{seen[n0]}" if dup[n0] > 1 else n0))
        fns = uf
        hits = collections.defaultdict(list)
        for fam, table in (("effect", EFFECTS), ("failloud", FAILLOUD), ("bound", BOUNDS)):
            for kind, rx in table.items():
                for m in re.finditer(rx, t):
                    if re.search(r"\bfn\s+\w*$", t[max(0, m.start() - 12):m.start()]): continue
                    if fam == "failloud" and kind != "let_discard": anchor = m.end()
                    else: anchor = m.start()
                    cand = [x for x in fns if x[0] <= anchor < x[1]]
                    if not cand: continue
                    s, e, fname = min(cand, key=lambda x: x[1] - x[0])
                    hits[(fam, fname, kind, s, e)].append((t.count("\n", 0, anchor) + 1, m.group(0)))
        for m in re.finditer(r"\bif\s+let\s+Err\(\s*\w+\s*\)\s*=\s*([^{;]*?)\{|\bErr\(\s*\w+\s*\)\s*=>\s*(\{)?", t):
            if m.group(1) is not None:
                if not re.search(VERB, m.group(1)): continue
                body = t[m.end():span(t, m.end())]
            else:
                pre = t[max(0, m.start() - 500):m.start()]; k = pre.rfind("match ")
                if k < 0 or not re.search(VERB, pre[k:]): continue
                if m.group(2): body = t[m.end():span(t, m.end())]
                else:
                    j = m.end(); d = 0
                    while j < len(t) and not (d == 0 and t[j] in ",}"): d += t[j] in "({[" ; d -= t[j] in ")}]"; j += 1
                    body = t[m.end():j]
            if not LOGMAC.search(body) or ESCAPE.search(strip_logs(body)): continue
            cand = [x for x in fns if x[0] <= m.start() < x[1]]
            if cand:
                s_, e_, fname = min(cand, key=lambda x: x[1] - x[0])
                hits[("failloud", fname, "log_only", s_, e_)].append((t.count("\n", 0, m.start()) + 1, m.group(0)))
        for (fam, fname, kind, s, e), ms in hits.items():
            body = t[s:e]
            if fam == "effect": v = "GUARDED" if KERNEL.search(body) and LOCK.search(body) else "OPEN"
            elif fam == "bound": v = "GUARDED" if any(re.search(r"(?:" + "|".join(MODS or ["_no_"]) + r")::\w+|_kernel::", m[1]) for m in ms) else "OPEN"
            else: v = "OPEN"
            out[(fam, f, fname, kind, len(ms))] = (v, sorted({l for l, _ in ms}), t[s:t.index("{", s)])
    return out
def tab(text):
    return [l.split("\t") for l in text.split("\n") if l.strip() and not l.startswith("#")]
def keyof(r): return (r[0], r[1], r[2], r[3], int(r[4]))
def lsfiles():
    return [f for f in subprocess.check_output(["git", "-C", tree, "ls-files", "-z"]).decode().split("\0") if f.endswith(".rs")]
rd = lambda f: open(os.path.join(tree, f), errors="replace").read()
def rdbase(f): return subprocess.check_output(["git", "-C", tree, "show", f"{base}:{f}"], stderr=subprocess.DEVNULL).decode(errors="replace")
nfiles = sum(1 for f in lsfiles() if SRC.match(f) and not SKIP.search(f))
sites = scan(rd, lsfiles(), kernel_modules(lsfiles()))
rows = tab(rd(ROWS)) if os.path.exists(os.path.join(tree, ROWS)) else []
bad = []
listed = {}
for r in rows:
    if len(r) < 8 or r[5] not in ("gap", "ok", "performer") or not r[4].isdigit(): bad.append(f"BAD-ROW {' '.join(r[:5])}: want family file fn kind calls status(gap|ok|performer) ref why"); continue
    if r[0] not in ("effect", "failloud", "bound"): bad.append(f"BAD-ROW {' '.join(r[:5])}: family {r[0]}"); continue
    if r[5] == "gap" and not re.match(r"^(GAPS:[A-D]\d+|UNREVIEWED|[A-Za-z]+-\d+|#\d+)$", r[6]): bad.append(f"BAD-GAP-REF {' '.join(r[:5])}: ref {r[6]!r} is not a tracker row (GAPS:D2, a bead id, #PR, or UNREVIEWED)")
    if r[5] == "performer":
        # a performer executes what a kernel decided: its parameter is the kernel's output type (ref = `<kernel module>::<Type>`, written in the
        # signature), so the facts it acts on were read and judged by the kernel, not here. Only an effect can be one.
        kmods = kernel_modules(lsfiles()); sg = sites.get(keyof(r)) if r[4].isdigit() else None
        if r[0] != "effect": bad.append(f"BAD-PERFORMER {' '.join(r[:5])}: only an effect row can be a performer")
        elif not re.match(r"^(\w+)::\w+", r[6]) or re.match(r"^(\w+)", r[6]).group(1) not in kmods: bad.append(f"BAD-PERFORMER {' '.join(r[:5])}: ref {r[6]!r} must name a kernel decision type `<kernel module>::<Type>`")
        elif sg is not None and not re.search(r"\b" + re.escape("::".join(r[6].split("::")[:2])) + r"\b", sg[2]): bad.append(f"BAD-PERFORMER {' '.join(r[:5])}: the fn's signature does not take {r[6]!r} (a performer's argument is the kernel's decided output, not raw keys)")
        if len(r[7].strip()) < 20: bad.append(f"BAD-OK-WHY {' '.join(r[:5])}: name the kernel decision it executes (>= 20 chars)")
    if r[5] == "ok" and len(r[7].strip()) < 20: bad.append(f"BAD-OK-WHY {' '.join(r[:5])}: say what makes it fine (>= 20 chars)")
    if keyof(r) in listed: bad.append(f"DUP-ROW {' '.join(r[:5])}")
    listed[keyof(r)] = r
verdict = {}
for k, (v, lines, _sig) in sites.items():
    verdict[k] = v if v == "GUARDED" else (listed[k][5].upper() if k in listed else "NEW")
for k in sorted(listed):
    if k not in sites: bad.append(f"STALE-ROW {' '.join(map(str, k))}: no such site any more; delete the row")
    elif sites[k][0] == "GUARDED": bad.append(f"STALE-ROW {' '.join(map(str, k))}: now guarded; delete the row")
new = sorted(k for k, v in verdict.items() if v == "NEW")
if nfiles == 0: bad.append("NO-SOURCES: the scan matched no source file (SRC is tied to directory names; a rename would otherwise pass with 0 sites)")
VIS = re.compile(r"^visible:\s*\S")   # a failloud/bound `ok` row says the visible outcome: `visible: metric <name>` or `visible: error <where>`
if not base: bad.append("NO-BASE: pass the base ref (origin/<base>); the ratchet cannot run without it")
else:
    try: subprocess.check_output(["git", "-C", tree, "rev-parse", "--verify", "-q", base + "^{commit}"], stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError: bad.append(f"BAD-BASE {base}: not a commit; the ratchet cannot run (fix the ref, never skip)"); base = None
if base:
    has_gate = subprocess.call(["git", "-C", tree, "cat-file", "-e", f"{base}:scripts/gates/gate-sites.py"], stderr=subprocess.DEVNULL) == 0
    if not has_gate:
        print(f"BOOTSTRAP: {base} has no scripts/gates/gate-sites.py; this PR introduces the gates, so there is no baseline. Every later PR reads {base}'s {ROWS}.")
    else:
        try: brows = tab(rdbase(ROWS))
        except subprocess.CalledProcessError: brows = None; bad.append(f"NO-BASE-ROWS: {base} has the gate but not {ROWS}; the ratchet cannot run")
    if has_gate and brows is not None:
        bfiles = [f for f in subprocess.check_output(["git", "-C", tree, "ls-tree", "-r", "-z", "--name-only", base]).decode().split("\0") if f.endswith(".rs")]
        try: bsites = scan(rdbase, bfiles, kernel_modules(bfiles))
        except Exception as e: bsites = {}; bad.append(f"BAD-BASE {base}: its sites could not be scanned ({type(e).__name__}); the ratchet cannot run (fail closed)")
        # the base's own sites, same scanner: an unlisted OPEN site there is old debt, not new work
        bgap = {keyof(r) for r in brows if len(r) > 5 and r[5] == "gap"}; bok = {keyof(r) for r in brows if len(r) > 5 and r[5] == "ok"}
        for k, r in sorted(listed.items()):
            ks = " ".join(map(str, k))
            if r[5] == "gap" and k not in bgap and not (k in bsites and bsites[k][0] == "OPEN" and k not in bok):
                # same (family, file, fn, kind) as a base gap row but fewer calls: the gap shrank, not grew; restamp the row, do not fail
                if any(b[:4] == k[:4] and b[4] > k[4] for b in bgap):
                    print(f"GAP-SHRANK {ks}: fewer calls than the base's gap row for the same fn/kind; restamp {ROWS} (not a failure)")
                else: bad.append(f"GAP-GREW {ks}: not a tracked gap, nor an open site, on {base}; fix the site (the gap set only shrinks)")
            if r[5] == "ok" and k not in bok:
                if k[0] == "effect": bad.append(f"ALLOW-GREW {ks}: not an ok row on {base} (a gap flipped to ok is the same); guard the site (kernel + lock/CAS)")
                elif not VIS.match(r[7].strip()): bad.append(f"ALLOW-GREW {ks}: a new {k[0]} ok row (or a gap flipped to ok) must say `visible: metric <name>` or `visible: error <where>`: the outcome a reviewer can see")
cnt = collections.Counter((k[0], v) for k, v in verdict.items())
print("gate-sites: " + "; ".join(f"{fam} {sum(n for (f, _), n in cnt.items() if f == fam)} sites ({cnt[(fam,'GUARDED')]} guarded, {cnt[(fam,'OK')] + cnt[(fam,'PERFORMER')]} ok, {cnt[(fam,'GAP')]} gap, {cnt[(fam,'NEW')]} new)" for fam in ("effect", "failloud", "bound")))
if tsv:
    with open(tsv, "w") as o:
        for k in sorted(sites): o.write("\t".join([verdict[k], *map(str, k), ",".join(map(str, sites[k][1]))]) + "\n")
for k in new: print(f"NEW-SITE {k[1]}:{sites[k][1][0]} in fn {k[2]}: {k[0]}/{k[3]} x{k[4]}: " + {"effect": "call a kernel on facts read under the same lock/CAS, then act", "failloud": "handle the error (return it, or fail visibly and clean up), or list the site with a reason", "bound": "the give-up bound is a kernel item (a proven liveness rank), not a literal"}[k[0]])
for b in bad: print(b)
if new or bad: print("GATE-SITES-RED"); sys.exit(1)
print("gate-sites OK")
