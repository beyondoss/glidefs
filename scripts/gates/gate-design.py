#!/usr/bin/env python3
"""gate-design.py <tree> [<base-ref>] [--release] [--self-test]: GlideFS's design-conformance gate (DESIGN-v5.2-delta T8.1, T8.3).
One row per design rule in scripts/gates/DESIGN-RULES.tsv:
  id  section  kernel  prod  model  test  mutants  backend  live  ref  rule
  kernel   module::fn in kernels/src/<module>.rs
  prod     <file>::[<Type>::]<fn>: the production caller. Its body, outside cfg(test), calls the kernel fn.
  model    models/src/<file>::[<Type>::]<fn>: the model actor. Its body calls the kernel fn (a model that restates a transition fails).
  test     the name of a #[test] / #[tokio::test] fn that drives the production path
  mutants  comma list; each is in mutants.tsv with verus=y and a Rust test (kernels | glidefs:<filter>), and its cfg site is in the kernel's module
  backend  the backend clauses the rule is checked on (s3, ddb, or `-` for a rule no backend can change)
  live     y = every column above resolves (checked); n = tracked: `ref` names the tracker row, and the row only leaves this state
A live row that stops resolving is red (a rule is not live because it was once). An open row that resolves is red (ROW-RESOLVES: flip it).
Vs <base-ref>: no live row going open (LIVE-LOST), no deleted row (ROW-DELETED: a withdrawn rule is a design amendment). A new rule may land open when its `ref` names the tracker (a column that cannot resolve yet, e.g. a model actor the T8.2 refactor has not reached).
--release: a rule's kernel listed in kernels/AHEAD.toml is red (AHEAD must be empty for rule kernels at a release tag).
Request budget (T8.3): glidefs/src/block/api.rs must hold the `request_budget` test, its BUDGET_WARM / BUDGET_COLD tables, the separately named
X_UNATTRIBUTED line, and a `check_budget` that compares EXACTLY (no `<=`, `>=`, min, max: a count below budget is a skipped fence and fails too).
Limit (stated): the body walk proves the call is PRESENT in the caller, not that it is reached or that its answer is obeyed; the mutant column is
the real check (a mutant of the kernel must turn the named production test red: scripts/gates/sweep-mutants.sh).
Mutants of this gate (GATE_DESIGN_MUTANT=<name>; test-gate-design.sh --mutants demands each turns the self-test red):
  mut_gate_ignores_model_column   the model column is not checked
  mut_budget_at_most              the budget test may accept fewer requests"""
import sys, os, re, subprocess, tomllib
sys.dont_write_bytecode = True   # the shared parser is imported, never compiled into the tree
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _parse import code, span, drop_tests, FNRE
args = [a for a in sys.argv[1:] if not a.startswith("--")]
if "--self-test" in sys.argv:
    sys.exit(subprocess.call(["bash", os.path.join(os.path.dirname(os.path.abspath(__file__)), "test-gate-design.sh")]))
tree = args[0]; base = args[1] if len(args) > 1 else None
RELEASE = "--release" in sys.argv
MUT = os.environ.get("GATE_DESIGN_MUTANT", "")
ROWS, MUTS = "scripts/gates/DESIGN-RULES.tsv", "scripts/gates/mutants.tsv"
API = "glidefs/src/block/api.rs"
rd = lambda f: open(os.path.join(tree, f), errors="replace").read()
def rdbase(f): return subprocess.check_output(["git", "-C", tree, "show", f"{base}:{f}"], stderr=subprocess.DEVNULL).decode(errors="replace")
bad = []
files = [f for f in subprocess.check_output(["git", "-C", tree, "ls-files", "*.rs"]).decode().split()]
cache = {}
def prod_text(f):  # comment- and string-free text without test code
    if f not in cache: cache[f] = drop_tests(code(rd(f)))
    return cache[f]
def fn_bodies(t, qual):
    """bodies of fn `name` (or `Type::name`: only inside `impl .. Type ..` blocks) in text t"""
    typ, _, name = qual.rpartition("::")
    out = []
    if typ:
        for im in re.finditer(r"\bimpl\b[^{;]*\{", t):
            if not re.search(rf"\b{re.escape(typ)}\b", t[im.start():im.end()]): continue
            e = span(t, im.end()); blk = t[im.end():e]
            out += [blk[m.end():span(blk, m.end())] for m in FNRE.finditer(blk) if m.group(1) == name]
    else:
        out = [t[m.end():span(t, m.end())] for m in FNRE.finditer(t) if m.group(1) == name]
    return out
def calls(t, bodies, mod, fn):
    """some body calls kernels::mod::fn: qualified, or bare when the file imports it"""
    imported = re.search(rf"\buse\b[^;]*\b{mod}\b[^;]*\b{fn}\b[^;]*;", t) is not None
    aliases = re.findall(rf"\buse\b[^;]*\b{mod}\s+as\s+(\w+)", t) + re.findall(rf"\buse\b[^;]*\b{mod}::\{{[^}}]*?\bself\s+as\s+(\w+)", t)   # `use ...::head_kernel as hk;`, `::head_kernel::{{self as hk, ..}}`
    pat = re.compile(rf"\b(?:{mod}" + "".join(f"|{re.escape(a)}" for a in aliases) + rf")::{fn}\b" + (rf"|(?<![\w:.]){fn}\s*\(" if imported else ""))
    return any(pat.search(b) for b in bodies)
kernel_fns = {}
def kernel_has(mod, fn):
    p = f"kernels/src/{mod}.rs"
    if p not in files: return False
    if p not in kernel_fns: kernel_fns[p] = {m.group(1) for m in re.finditer(r"\bfn\s+(\w+)", code(rd(p)))}
    return fn in kernel_fns[p]
tests = set()
for f in files:
    if f.startswith(("kernels/", "glidefs/", "models/")):
        for m in re.finditer(r"#\[(?:tokio::)?test[^\]]*\](?:\s*#\[[^\]]*\])*\s*(?:pub\s+)?(?:async\s+)?fn\s+(\w+)", code(rd(f))): tests.add(m.group(1))
mrows = {}
for l in rd(MUTS).split("\n"):
    r = l.split("\t")
    if l.strip() and not l.startswith("#") and len(r) >= 4: mrows[r[0]] = r
cfg_sites = {}
for f in files:
    if f.startswith(("kernels/src/", "glidefs/src/")):
        for m in re.finditer(r'feature\s*=\s*"(mut_\w+)"', re.sub(r"//[^\n]*", "", rd(f))): cfg_sites.setdefault(m.group(1), set()).add(f)
try: ahead = tomllib.loads(rd("kernels/AHEAD.toml")).get("ahead", [])
except (FileNotFoundError, tomllib.TOMLDecodeError): ahead = []
ahead_fns = {e.get("fn", "") for e in ahead}

def resolve(r, open_row=False):
    """-> (problems, complete): the problems of a row's columns; complete = no column is `-`. An open row may leave a column `-` (it is then not
    complete); every column it does fill must resolve. A live row must be complete."""
    rid, kern, prod, model, test, muts, backend = r[0], r[2], r[3], r[4], r[5], r[6], r[7]
    p = []
    complete = all(c not in ("-", "") for c in (kern, prod, model, test, muts, backend))
    skip = (lambda v: open_row and v == "-")
    km, _, kf = kern.partition("::")
    if not skip(kern) and (not kf or not kernel_has(km, kf)): p.append(f"KERNEL-MISSING {rid}: `{kern}` is no fn in kernels/src/<module>.rs")
    for col, val, root in (("prod", prod, "glidefs/"), ("model", model, "models/src/")):
        if col == "model" and MUT == "mut_gate_ignores_model_column": continue
        if skip(val): continue
        f, _, q = val.partition("::")
        if not q or f not in files or not f.startswith(root): p.append(f"{col.upper()}-MISSING {rid}: `{val}` is not <file under {root}>::<fn>"); continue
        t = prod_text(f); bodies = fn_bodies(t, q)
        if not bodies: p.append(f"{col.upper()}-MISSING {rid}: no fn `{q}` outside cfg(test) in {f}")
        elif kf and not calls(t, bodies, km, kf): p.append(f"{col.upper()}-NOCALL {rid}: `{q}` in {f} does not call {kern}" + (" (the model restates the transition)" if col == "model" else ""))
    if not skip(test) and test not in tests: p.append(f"TEST-MISSING {rid}: no test fn `{test}`")
    ms = [m for m in muts.split(",") if m and m != "-"]
    if not ms and not skip(muts): p.append(f"MUTANT-MISSING {rid}: a row names at least one mutant")
    for m in ms:
        mr = mrows.get(m)
        if not mr: p.append(f"MUTANT-UNREGISTERED {rid}: {m} is not in {MUTS}"); continue
        if mr[1] != "y": p.append(f"MUTANT-NOT-VERUS {rid}: {m} has verus={mr[1]} (needs y)")
        if not any(leg == "kernels" or leg.startswith("glidefs:") for leg in mr[2].split("+")): p.append(f"MUTANT-NO-RUST-TEST {rid}: {m} has rust={mr[2]} (needs kernels or glidefs:<test>)")
        if f"kernels/src/{km}.rs" not in cfg_sites.get(m, set()): p.append(f"MUTANT-ELSEWHERE {rid}: {m} has no cfg site in kernels/src/{km}.rs (it is not a mutant of {kern})")
    if not backend: p.append(f"BACKEND-EMPTY {rid}: backend clauses (s3, ddb, or `-`)")
    return p, complete

rows = {}
if not os.path.exists(os.path.join(tree, ROWS)): bad.append(f"NO-ROWS {ROWS}")
for l in (rd(ROWS).split("\n") if os.path.exists(os.path.join(tree, ROWS)) else []):
    if not l.strip() or l.startswith("#"): continue
    r = l.split("\t")
    if len(r) < 11 or r[8] not in ("y", "n"): bad.append(f"BAD-ROW {r[0]}: want id section kernel prod model test mutants backend live(y|n) ref rule"); continue
    if r[0] in rows: bad.append(f"DUP-ROW {r[0]}")
    rows[r[0]] = r
live = {i for i, r in rows.items() if r[8] == "y"}
for i, r in rows.items():
    probs, complete = resolve(r, open_row=r[8] == "n")
    bad += probs
    if r[8] == "n":
        if not re.match(r"^(GAPS:[A-D]\d+|[A-Za-z]+[-:]\S+|#\d+)$", r[9]): bad.append(f"NO-TRACKER {i}: an open row needs a tracker in ref")
        if complete and not probs: bad.append(f"ROW-RESOLVES {i}: every column resolves; set live=y")
    km, _, kf = r[2].partition("::")
    if RELEASE and (r[2] in ahead_fns or km in ahead_fns): bad.append(f"AHEAD-AT-RELEASE {i}: kernel {r[2]} is in kernels/AHEAD.toml at a release tag")

# request budget (T8.3)
if API not in files: bad.append(f"BUDGET-MISSING {API}")
else:
    a = code(rd(API)); raw = rd(API)
    for need in (r"\bfn\s+request_budget\b", r"\bconst\s+BUDGET_WARM\b", r"\bconst\s+BUDGET_COLD\b", r"\bfn\s+check_budget\b"):
        if not re.search(need, a): bad.append(f"BUDGET-MISSING {API}: no `{need}`")
    if "X_UNATTRIBUTED" not in raw: bad.append(f"BUDGET-MISSING {API}: X (T7.6) is not a separately named line (X_UNATTRIBUTED)")
    cb = fn_bodies(a, "check_budget")
    if cb and MUT != "mut_budget_at_most":
        if any(re.search(r"<=|>=|\bat_most\b|\.min\(|\.max\(|\bsaturating_sub\b", b) for b in cb): bad.append(f"BUDGET-AT-MOST {API}: check_budget accepts fewer requests; the budget is exact")
        if not any("!=" in b for b in cb): bad.append(f"BUDGET-AT-MOST {API}: check_budget has no exact comparison (`!=`)")

# ratchet vs base
if not base: bad.append("NO-BASE: pass the base ref (origin/<base>)")
elif subprocess.call(["git", "-C", tree, "rev-parse", "--verify", "-q", base + "^{commit}"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) != 0: bad.append(f"BAD-BASE {base}: not a commit; the ratchet cannot run")
elif subprocess.call(["git", "-C", tree, "cat-file", "-e", f"{base}:{ROWS}"], stderr=subprocess.DEVNULL) != 0:
    print(f"BOOTSTRAP: {base} has no {ROWS}; this PR introduces the gate, so there is no baseline. Every later PR reads {base}'s rows.")
else:
    brows = {l.split("\t")[0]: l.split("\t") for l in rdbase(ROWS).split("\n") if l.strip() and not l.startswith("#") and len(l.split("\t")) >= 11}
    for i in sorted(set(brows) - set(rows)): bad.append(f"ROW-DELETED {i}: a withdrawn rule is a design amendment, not a deleted row")
    for i in sorted(rows):
        if i in brows and brows[i][8] == "y" and rows[i][8] == "n": bad.append(f"LIVE-LOST {i}: was live on {base}")
nopen = len(rows) - len(live)
print(f"gate-design: {len(rows)} rules, {len(live)} live, {nopen} open (tracked); request budget checked")
for b in bad: print(b)
if bad: print("GATE-DESIGN-RED"); sys.exit(1)
print("gate-design OK")
