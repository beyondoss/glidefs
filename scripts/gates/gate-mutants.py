#!/usr/bin/env python3
"""gate-mutants.py <tree> [<base-ref>] [--self-test]: GlideFS's mutant registry gate (12-11). Static; the dynamic half is sweep-mutants.sh.
Every `mut_*` cargo feature is a mutant: the production decision as it was before a fix. A mutant earns its place by going red: in
Verus (the CI verus job sweeps every row marked `y`), and in a Rust test that calls the real kernel (the sweep runs it with the feature
on and demands a failure). scripts/gates/mutants.tsv is the registry: `mutant<TAB>verus<TAB>rust<TAB>ref`.
  verus  y        the CI verus job runs `verify-kernels.sh --features <mutant>` and demands red
         claimed  the Cargo.toml comment claims a Verus red that the sweep does not yet run (tracked: ref); promoting it is the work
         -        no Verus claim
  rust   kernels            `cargo test -p glidefs-kernels --features <mutant>` goes red
         glidefs:<filter>   `cargo test -p glidefs --features test-utils,<mutant> -- <filter>` goes red (filter names a test fn or module)
         models:<test fn>   `cargo test -p glidefs-models --features <mutant> -- <test fn>` goes red (models/Cargo.toml forwards the mutant to the kernels)
         a+b                a mutant with more than one red leg (kernels+models:.., glidefs:..+models:..): every leg must go red
         -                  no Rust test with teeth: tracked (ref), never a new row
Checks: the registry is exactly the declared mutants; every kernels mutant is forwarded by glidefs/Cargo.toml; every mutant has a cfg site
in the code (a mutant that changes nothing is vacuous) and every cfg'd feature is declared (a typo is silently off); a glidefs filter
names a real test; CI holds no hand-written mutant list; no kernel module is unused by production code unless listed in kernels/AHEAD.toml (a listed one that gains a caller, or names nothing, is red); vs <base-ref> the tracked set
(rust `-`, verus `claimed`) only shrinks and a new mutant arrives with a red Rust test."""
import sys, os, re, subprocess
args = [a for a in sys.argv[1:] if not a.startswith("--")]
if "--self-test" in sys.argv:
    sys.exit(subprocess.call(["bash", os.path.join(os.path.dirname(os.path.abspath(__file__)), "test-gate-mutants.sh")]))
tree = args[0]; base = args[1] if len(args) > 1 else None
REG = "scripts/gates/mutants.tsv"
rd = lambda f: open(os.path.join(tree, f), errors="replace").read()
def rdbase(f): return subprocess.check_output(["git", "-C", tree, "show", f"{base}:{f}"], stderr=subprocess.DEVNULL).decode(errors="replace")
bad = []
def feats(text):
    out = {}
    for m in re.finditer(r"^(mut_\w+)\s*=\s*\[([^\]]*)\]", text, re.M): out[m.group(1)] = m.group(2)
    return out
K, G = feats(rd("kernels/Cargo.toml")), feats(rd("glidefs/Cargo.toml"))
MODELS_TOML = rd("models/Cargo.toml") if os.path.exists(os.path.join(tree, "models/Cargo.toml")) else ""
declared = set(K) | set(G)
rows = {}
for l in rd(REG).split("\n"):
    if not l.strip() or l.startswith("#"): continue
    r = l.split("\t")
    if len(r) < 4 or r[1] not in ("y", "claimed", "-"): bad.append(f"BAD-ROW {r[0]}: want mutant verus(y|claimed|-) rust ref"); continue
    if r[0] in rows: bad.append(f"DUP-ROW {r[0]}")
    rows[r[0]] = r
for m in sorted(declared - set(rows)): bad.append(f"NO-ROW {m}: declared in Cargo.toml, not in {REG}: add a row (a new mutant arrives with a red Rust test)")
for m in sorted(set(rows) - declared): bad.append(f"STALE-ROW {m}: no such feature in kernels/ or glidefs/Cargo.toml")
# forwarded: a glidefs test can only turn on what glidefs forwards
for m in sorted(K):
    if f"glidefs-kernels/{m}" not in G.get(m, ""): bad.append(f"NOT-FORWARDED {m}: glidefs/Cargo.toml must have `{m} = [\"glidefs-kernels/{m}\"]` (a glidefs test cannot turn it on)")
# cfg sites: strip comments, find feature = "mut_x" / cfg!(feature = "mut_x")
files = [f for f in subprocess.check_output(["git", "-C", tree, "ls-files", "*.rs"]).decode().split() if f.startswith(("kernels/", "glidefs/", "models/", "oci-registry/", "ext4/"))]
used = {}; srcs = {}
for f in files:
    t = re.sub(r"//[^\n]*", "", rd(f)); srcs[f] = t
    for m in re.finditer(r'feature\s*=\s*"(mut_\w+)"', t): used.setdefault(m.group(1), set()).add(f)
for m in sorted(used.keys() - declared): bad.append(f"UNDECLARED-CFG {m}: used in {sorted(used[m])[0]} but declared in no Cargo.toml (silently off)")
for m in sorted(declared - used.keys()): bad.append(f"VACUOUS {m}: declared, but no cfg site in the code: turning it on changes nothing")
# glidefs filters name a real test
tests = set()
for f, t in srcs.items():
    for m in re.finditer(r"#\[(?:tokio::)?test[^\]]*\](?:\s*#\[[^\]]*\])*\s*(?:pub\s+)?(?:async\s+)?fn\s+(\w+)", t): tests.add((f, m.group(1)))
for m, r in sorted(rows.items()):
    rust = r[2]
    legs = rust.split("+")
    for leg in legs:
        if leg.startswith(("glidefs:", "models:")):
            flt = leg.split(":", 1)[1]; last = flt.split("::")[-1]
            if not flt or not any(n == last for _, n in tests): bad.append(f"NO-TEST {m}: filter `{flt}` names no test fn")
            if leg.startswith("models:") and f"glidefs-kernels/{m}" not in MODELS_TOML: bad.append(f"NOT-FORWARDED {m}: models/Cargo.toml must have `{m} = [\"glidefs-kernels/{m}\"]` (a model test cannot turn it on)")
        elif leg not in ("kernels", "-", "verus-only"): bad.append(f"BAD-ROW {m}: rust leg {leg!r}")
    if len(legs) > 1 and any(l in ("-", "verus-only") for l in legs): bad.append(f"BAD-ROW {m}: `+` joins kernels/glidefs:/models: legs only")
    if rust.startswith(("glidefs:", "models:")) or "+" in rust:
        pass
    elif rust == "verus-only":
        # A mutant of a spec fn: no executable decision differs, so no Rust test can see it. Verus is its red; the ref says why.
        if r[1] != "y": bad.append(f"BAD-ROW {m}: verus-only needs verus `y` (Verus must sweep it red)")
        if len(r[3]) < 20: bad.append(f"BAD-ROW {m}: verus-only needs a reason (>= 20 chars) in ref")
    if (rust == "-" or r[1] == "claimed") and not re.match(r"^(GAPS:[A-D]\d+|[A-Za-z]+-\d+|#\d+)$", r[3]): bad.append(f"NO-TRACKER {m}: rust `-` or verus `claimed` needs a tracker row in ref")
# A doc comment that says a mutant turns a test red must be that mutant's registered leg (the sweep runs only registered legs: #419 found a test
# that passed vacuously because its "red under mut_x" lived only in a comment). Scope: comment blocks in glidefs/ and models/ that sit on a
# test fn (or inside one); a `//!` block belongs to its file, so some leg of the mutant must name a test of that file. A mutant named next to
# "in the kernel(s)" is the kernel test's claim, not this test's. RED is the phrase list; widen it, never skip a file.
RED = re.compile(r"\bred (?:under|in|by|with|when)\b|\bgoes red\b|\bis red\b|\bred:|\bcaught by\b", re.I)
KERNEL_SIDE = re.compile(r"^[`\s)]*(?:in|is red in|are red in)\s+(?:the\s+)?kernels?\b|^[`\s)]*in `?kernels/", re.I)
legtests = {m: {leg.split(":", 1)[1].split("::")[-1] for leg in r[2].split("+") if leg.startswith(("glidefs:", "models:"))} for m, r in rows.items()}
for f in files:
    if not f.startswith(("glidefs/", "models/")): continue
    raw = rd(f).split("\n")
    ftests = {n for ff, n in tests if ff == f}
    i = 0
    while i < len(raw):
        if not re.match(r"\s*//", raw[i]): i += 1; continue
        j = i
        while j < len(raw) and re.match(r"\s*//", raw[j]): j += 1
        block = raw[i:j]; inner = block[0].lstrip().startswith("//!")
        text = " ".join(re.sub(r"^\s*//[/!]?\s?", "", b) for b in block)
        owner = None
        if inner: owner = "<file>"
        else:
            k = j
            while k < len(raw) and re.match(r"\s*#\[", raw[k]): k += 1
            m = re.match(r"\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+(\w+)", raw[k]) if k < len(raw) else None
            if m: owner = m.group(1)
            else:
                ind = len(raw[i]) - len(raw[i].lstrip())
                for k in range(i - 1, -1, -1):
                    m = re.match(r"(\s*)(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+(\w+)", raw[k])
                    if m and len(m.group(1)) < ind: owner = m.group(2); break
        if owner and (owner == "<file>" or owner in ftests):
            for clause in re.split(r"(?<=[.;])\s+", text):
                if not RED.search(clause): continue
                for mm in re.finditer(r"\b(mut_[a-z0-9_]+)\b", clause):
                    name = mm.group(1)
                    if name not in declared or KERNEL_SIDE.match(clause[mm.end():mm.end() + 60]): continue
                    have = legtests.get(name, set())
                    if owner == "<file>": ok = bool(have & ftests)
                    else: ok = owner in have
                    if not ok: bad.append(f"UNREGISTERED-CLAIM {name}: {f}:{i + 1} says {'a test of this file' if owner == '<file>' else owner} is red under it, but {REG} has no glidefs:/models: leg naming {'one' if owner == '<file>' else owner} (register the leg and run it red on AWS, or fix the comment)")
        i = j
# CI holds no hand-written mutant list
for wf in ("rust.yml",):
    p = f".github/workflows/{wf}"
    if os.path.exists(os.path.join(tree, p)) and re.search(r"\bmut_\w+", rd(p)): bad.append(f"CI-HAND-LIST {p}: a mutant named in the workflow; the sweeps read {REG}")
# every kernel module is called by production code
mods = sorted(f[:-3] for f in os.listdir(os.path.join(tree, "kernels/src")) if f.endswith(".rs") and f != "lib.rs")
prod = "\n".join(t for f, t in srcs.items() if f.startswith("glidefs/src/") and not re.search(r"/tests?(\.rs|/)|_test\.rs$", f))
inner = {m: "\n".join(t for f, t in srcs.items() if f.startswith("kernels/src/") and not f.endswith(f"/{m}.rs")) for m in mods}
# kernels/AHEAD.toml: [[ahead]] fn = "module" | "module::fn", tracker, wired_by, since. A kernel built before its wiring lands; the only way
# past KERNEL-UNUSED. Listed while it has a production caller is AHEAD-WIRED (the wiring PR deletes the entry); an entry naming nothing is AHEAD-MISSING.
import tomllib, datetime
try: ahead = tomllib.loads(rd("kernels/AHEAD.toml")).get("ahead", [])
except (FileNotFoundError, tomllib.TOMLDecodeError) as e: ahead = []; bad.append(f"AHEAD-BAD kernels/AHEAD.toml: {e}")
listed = set()
called = lambda m, f: bool(re.search(rf"\b{m}::{f}\b", prod) or re.search(rf"\b{m}::{f}\b", inner.get(m, "")))
for e in ahead:
    n = e.get("fn", "")
    if not all(isinstance(e.get(k), str) and e[k] for k in ("fn", "tracker", "wired_by", "since")) or not isinstance(e.get("since"), str) or not re.match(r"^\d{4}-\d{2}-\d{2}$", e["since"]):
        bad.append(f"AHEAD-BAD {n or e}: needs fn, tracker, wired_by, since (YYYY-MM-DD), all strings"); continue
    if n in listed: bad.append(f"AHEAD-BAD {n}: listed twice"); continue
    listed.add(n); m, _, f = n.partition("::")
    if m not in mods or (f and not re.search(rf"\bfn\s+{f}\b", srcs.get(f"kernels/src/{m}.rs", ""))): bad.append(f"AHEAD-MISSING {n}: no such kernel {'fn' if f else 'module'}; delete the entry"); continue
    if called(m, f if f else r"[\w{]"): bad.append(f"AHEAD-WIRED {n}: has a production caller; delete its entry from kernels/AHEAD.toml")
exempt = {n.split("::")[0] for n in listed}
for m in mods:
    if not re.search(rf"\b{m}::[\w{{]", prod) and not re.search(rf"\b{m}::[\w{{]", inner[m]) and m not in exempt: bad.append(f"KERNEL-UNUSED {m}: no production call (glidefs/src or another kernel names {m}::); if the wiring lands later, list it in kernels/AHEAD.toml")
tracked = lambda rs: {m for m, r in rs.items() if r[2] == "-" or r[1] == "claimed"}
if not base: bad.append("NO-BASE: pass the base ref (origin/<base>); the ratchet cannot run without it")
else:
    if subprocess.call(["git", "-C", tree, "rev-parse", "--verify", "-q", base + "^{commit}"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) != 0:
        bad.append(f"BAD-BASE {base}: not a commit; the ratchet cannot run (fix the ref, never skip)")
    elif subprocess.call(["git", "-C", tree, "cat-file", "-e", f"{base}:scripts/gates/gate-mutants.py"], stderr=subprocess.DEVNULL) != 0:
        print(f"BOOTSTRAP: {base} has no scripts/gates/gate-mutants.py; this PR introduces the gates, so there is no baseline. Every later PR reads {base}'s {REG}.")
    else:
        try: brows = {l.split("\t")[0]: l.split("\t") for l in rdbase(REG).split("\n") if l.strip() and not l.startswith("#") and len(l.split("\t")) >= 4}
        except subprocess.CalledProcessError: brows = None; bad.append(f"NO-BASE-ROWS: {base} has the gate but not {REG}; the ratchet cannot run")
        if brows is not None:
            for m in sorted(tracked(rows) - tracked(brows)):
                bad.append(f"TRACKED-GREW {m}: " + ("a new mutant has no red Rust test" if m not in brows else "tracked gap added vs " + base) + " (the tracked set only shrinks)")
n_rust = sum(1 for r in rows.values() if r[2] not in ("-", "verus-only")); n_y = sum(1 for r in rows.values() if r[1] == "y")
print(f"gate-mutants: {len(rows)} mutants ({len(K)} kernels, {len(G)} glidefs); rust-red registered {n_rust}, verus-swept {n_y}; tracked {len(tracked(rows))} "
      f"(rust none {sum(1 for r in rows.values() if r[2]=='-')}, verus-only {sum(1 for r in rows.values() if r[2]=='verus-only')}, verus claimed-unswept {sum(1 for r in rows.values() if r[1]=='claimed')})")
for b in bad: print(b)
if bad: print("GATE-MUTANTS-RED"); sys.exit(1)
print("gate-mutants OK")
