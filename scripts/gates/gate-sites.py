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
Two narrow effect exceptions, nothing broader:
  pass-through  a method whose whole body (comments/whitespace stripped) is exactly one call `self.<field>.<its own name>(<its own params, same
                order>)`, optionally `.await`, is not an effect site: the effect is the inner store's call site, guarded or tracked where its
                caller is. A branch, another call, or changed/reordered args keeps it a normal site.
  performer     an effect site is GUARDED, no lock/CAS word needed, when its fn takes a parameter whose type is listed in the reviewed
                allow-list scripts/gates/performer-types.txt (`type<TAB>kernel fn that produces it<TAB>why >= 20 chars`) AND that type is
                defined (struct/enum/type) under kernels/src. An unlisted type, or one defined outside kernels/src, stays NEW.
log_only (failloud) covers every Err arm shape: Err(e), Err(_), Err(P::V(..)), Err(e @ P { .. }), Err(A(x) | B(y)), `Err(e) if guard`, and `if let Err(<pattern>) = ..`; the arm's match scrutinee is found by walking back to its block, not by a text window.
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
    # a head seize (bug 26): the one write that attaches a writer to a head. The fn that builds it must take the cache-loss verdict's go-ahead (AttachGo).
    "head_seize": r"\bFreshEvent::Seize\b",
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
# A fn compiled only into a test build is no production site: `#[cfg(test)] fn`, or `#[cfg(any(test, feature = "test-utils"))] fn` /
# `#[cfg(feature = "test-utils")] fn` (the feature is never default and never on a non-dev dependency: TESTUTILS-PROD below checks that). Only an
# attribute that is EXACTLY one of those spellings exempts: `cfg(not(test))`, `cfg(any(test, feature = "other"))` and `cfg(all(..))` do not.
TESTONLY_ATTR = re.compile(r'#\[cfg\(\s*(?:any\(\s*test\s*,\s*feature\s*=\s*"test-utils"\s*\)|feature\s*=\s*"test-utils")\s*\)\]')
TESTONLY_FN = re.compile(r"#\[cfg\(test\)\]\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([a-z]+\))?\s+)?(?:(?:const|async|unsafe)\s+)*fn\s+\w+[^{;]*\{")
def drop_testonly_fns(raw):  # raw source text -> comment/string-free text without the fns compiled only for tests (line numbers kept)
    t = code(TESTONLY_ATTR.sub(lambda m: "#[cfg(test)]" + "\n" * m.group(0).count("\n"), raw))
    while True:
        m = TESTONLY_FN.search(t)
        if not m: return t
        e = span(t, m.end()); t = t[:m.start()] + "\n" * t[m.start():e].count("\n") + t[e:]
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
PERF = "scripts/gates/performer-types.txt"
CUTHOLD = "glidefs/src/block/cut_hold.rs"  # a performer type defined outside kernels/ since #394 moved it (kernels depend on no tokio); the same mint checks apply
def split_top(x):  # split on top-level commas
    out, d, cur = [], 0, ""
    for c in x:
        if c in "([{<": d += 1
        elif c in ")]}>": d -= 1
        if c == "," and d == 0: out.append(cur); cur = ""
        else: cur += c
    if cur.strip(): out.append(cur)
    return [o.strip() for o in out]
def sig_params(sig):  # -> [(name, type)] of a fn signature text (`fn name<..>(..) -> R`), self excluded; None if unparsable
    i = sig.find("(")
    if i < 0: return None
    d, j = 1, i + 1
    while j < len(sig) and d: d += (sig[j] == "(") - (sig[j] == ")"); j += 1
    ps = []
    for p in split_top(sig[i + 1:j - 1]):
        if re.fullmatch(r"(?:&\s*(?:'\w+\s+)?(?:mut\s+)?)?self(?:\s*:.*)?|mut\s+self", p, re.S): continue
        m = re.fullmatch(r"(?:mut\s+)?(\w+)\s*:\s*(.+)", p, re.S)
        if not m: return None
        ps.append((m.group(1), m.group(2)))
    return ps
TIMED = ("self.link.once", "bounded_pages")   # store calls of glidefs/src/block/bounded_store.rs that wait for the future they are given, once, and for no longer than the bound
def passthrough(name, sig, body):
    ps = sig_params(sig)
    if ps is None: return False
    def forwards(x):  # `self.<field>.<own name>(<own params, in order>)`
        m = re.fullmatch(r"\s*self\s*\.\s*\w+\s*\.\s*" + re.escape(name.split("#")[0]) + r"\s*\((.*?)\)\s*(?:\.\s*await)?\s*;?\s*", x, re.S)
        return bool(m) and [a.strip() for a in split_top(m.group(1))] == [n for n, _ in ps]
    if forwards(body): return True
    # The same call under a bound on its wait: the whole body, but for `let`s that call nothing on self, is one call of a TIMED fn whose last argument it is.
    m = re.fullmatch(r"\s*(?:let\s+\w+\s*=\s*(?:(?!\bself\b)[^;{])*;\s*)*(" + "|".join(map(re.escape, TIMED)) + r")\((.*)\)\s*(?:\.\s*await)?\s*", body, re.S)
    args = split_top(m.group(2)) if m else []
    return bool(args) and forwards(args[-1]) and not any(re.search(r"\bself\s*\.\s*inner\b", x) for x in args[:-1])
def performers(read, files, listread=None):  # listed types that are defined under kernels/src (the list is read by `listread`, default `read`)
    try: txt = (listread or read)(PERF)
    except Exception: return set()
    listed = {r[0].strip() for r in tab(txt) if len(r) >= 3 and len(r[2].strip()) >= 20}
    defd = set()
    for f in files:
        if (f.startswith("kernels/src/") or f == CUTHOLD) and f.endswith(".rs"):
            defd |= {m.group(1) for m in re.finditer(r"\b(?:struct|enum|type|union)\s+(\w+)", code(read(f)))}
    return listed & defd
class _M:  # a match-like record for one Err arm: start, end (after `=>` / `{`), group(1) = the `if let` scrutinee or None, group(2) = `{` or None
    def __init__(s, a, b, g1, g2): s.a, s.b, s.g = a, b, (g1, g2)
    def start(s): return s.a
    def end(s): return s.b
    def group(s, i): return s.g[i - 1]
ERRHEAD = re.compile(r"\bErr\(")
ARMTAIL = re.compile(r"(?:\s+if\s[^{;]*?)?\s*=>\s*(\{)?")
IFLET = re.compile(r"\bif\s+let\s+(?:\w+\s*@\s*)?$")
SCRUT = re.compile(r"\s*=\s*([^{;]*?)\{")
def err_arms(t):  # every `Err(<any pattern>) [if guard] =>` arm and `if let Err(<any pattern>) = x {`: Err(e), Err(_), Err(Path::V(..)), Err(e @ P { .. }), Err(A(x) | B(y))
    for m in ERRHEAD.finditer(t):
        j, d = m.end(), 1
        while j < len(t) and d: d += (t[j] == "(") - (t[j] == ")"); j += 1
        if d: continue
        if IFLET.search(t[max(0, m.start() - 24):m.start()]):
            r = SCRUT.match(t, j)
            if r: yield _M(m.start(), r.end(), r.group(1), None)
            continue
        r = ARMTAIL.match(t, j)
        if r: yield _M(m.start(), r.end(), None, r.group(1))
def match_scrutinee(t, i):  # the `match <scrutinee>` whose block holds the arm at i: walk back to the block's unmatched `{` (a long arm list is not a window)
    d, j = 0, i
    while j > 0 and i - j < 20000:
        j -= 1
        if t[j] == "}": d += 1
        elif t[j] == "{":
            if d == 0: break
            d -= 1
    else: return None
    head = t[max(0, j - 600):j]; k = head.rfind("match ")
    return head[k:] if k >= 0 and not re.search(r"[;{}]", head[k:]) else None
def ATOMIC_WRITE(body, at):  # the fs write at offset `at` of the fn body is one step of an atomic replace: it writes the TEMP file made beside the target (`NamedTempFile::new_in`), its bytes are synced before `.persist(` renames the temp over the target, and a sync follows the rename: a crash leaves the old file or the new one. Any other write in the same fn is not exempted.
    for nt in re.finditer(r"\blet\s+(?:mut\s+)?(\w+)\s*(?::[^=]*)?=[^;]*?\bNamedTempFile::new_in\(", body):
        tmp = nt.group(1)
        if nt.start() > at: continue
        p = body.find(f"{tmp}.persist(", at)
        if p < 0: continue
        if not re.match(r"fs::write\(\s*" + re.escape(tmp) + r"\b", body[at:]): continue   # the write must target the temp file, not the final path
        if ".sync_all()" in body[at:p] and ".sync_all()" in body[p:]: return True
    return False
def scan(read, files, MODS, listread=None):
    KERNEL = kernel_re(MODS); PERFT = performers(read, files, listread)
    """-> {(family, file, fn, kind, calls): (GUARDED|OPEN, [lines])}"""
    out = {}
    for f in files:
        if not SRC.match(f) or SKIP.search(f): continue
        t = drop_tests(drop_testonly_fns(read(f)))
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
                    hits[(fam, fname, kind, s, e)].append((t.count("\n", 0, anchor) + 1, m.group(0), anchor))
        for m in err_arms(t):
            if m.group(1) is not None:
                if not re.search(VERB, m.group(1)): continue
                body = t[m.end():span(t, m.end())]
            else:
                scrut = match_scrutinee(t, m.start())
                if scrut is None or not re.search(VERB, scrut): continue
                if m.group(2): body = t[m.end():span(t, m.end())]
                else:
                    j = m.end(); d = 0
                    while j < len(t) and not (d == 0 and t[j] in ",}"): d += t[j] in "({[" ; d -= t[j] in ")}]"; j += 1
                    body = t[m.end():j]
            if not LOGMAC.search(body) or ESCAPE.search(strip_logs(body)): continue
            cand = [x for x in fns if x[0] <= m.start() < x[1]]
            if cand:
                s_, e_, fname = min(cand, key=lambda x: x[1] - x[0])
                hits[("failloud", fname, "log_only", s_, e_)].append((t.count("\n", 0, m.start()) + 1, m.group(0), m.start()))
        for (fam, fname, kind, s, e), ms in hits.items():
            body = t[s:e]
            fm = FNRE.match(t, s); sig = fm.group(0) if fm else ""; inner = t[fm.end():e - 1] if fm else ""
            if fam == "effect" and passthrough(fname, sig, inner): continue
            if fam == "effect":
                ps = sig_params(sig) or []
                perf = any(re.search(r"\b" + re.escape(x) + r"\b", ty) for _, ty in ps for x in PERFT)
                atomic = kind == "fs_write" and all(ATOMIC_WRITE(body, x[2] - s) for x in ms)
                v = "GUARDED" if perf or atomic or (KERNEL.search(body) and LOCK.search(body)) else "OPEN"
            elif fam == "bound": v = "GUARDED" if any(re.search(r"(?:" + "|".join(MODS or ["_no_"]) + r")::\w+|_kernel::", m[1]) for m in ms) else "OPEN"
            else: v = "OPEN"
            out[(fam, f, fname, kind, len(ms))] = (v, sorted({l for l, *_ in ms}))
    return out
MINTS = "scripts/gates/performer-mints.txt"
HERE = os.path.dirname(os.path.abspath(__file__))
MINTCHECK_TARGET = os.environ.get("MINTCHECK_TARGET_DIR") or os.path.join(HERE, "mintcheck", "target")
SEALED = [("MarkerPut", "StoreMarkers", "glidefs/src/oci/blob_pool.rs")]   # `MarkerPut` (kernels/src/gc_liveness.rs) cannot be sealed across the crate boundary without sealing the store's own impl, so the gate seals it
_mc_bin = []
def mintcheck_bin():  # build the AST tool once per run (offline: its one dependency, verus_syn, is in the cargo registry the kernels already use); a failed build is a finding, never a skip
    if _mc_bin: return _mc_bin[0]
    env = dict(os.environ, CARGO_TARGET_DIR=MINTCHECK_TARGET, PATH=os.environ.get("PATH", "") + os.pathsep + os.path.expanduser("~/.cargo/bin"))   # a non-login shell may not have cargo on PATH
    r = subprocess.run(["cargo", "build", "--release", "--offline", "--quiet", "--manifest-path", os.path.join(HERE, "mintcheck", "Cargo.toml")], env=env, capture_output=True, text=True)
    if r.returncode: raise RuntimeError("mintcheck did not build: " + (r.stdout + r.stderr)[-800:])
    _mc_bin.append(os.path.join(MINTCHECK_TARGET, "release", "mintcheck")); return _mc_bin[0]
def mintcheck_ast(files, PERFT, ex, verdicts=None):
    """MINT-NO-OBSERVATION / MINT-ECHO / MINT-TRAIT / SEALED-IMPL over the Rust AST (scripts/gates/mintcheck, verus_syn): formatting, attribute order, helper
    shape and file layout cannot hide a mint. Files: M = defines performer types (its pub fns that return one are checked), T = trait impls and derives
    (test code skipped), S = sealed-trait impls (tests included)."""
    args = [f"--perf={','.join(sorted(PERFT))}", f"--exempt={','.join(sorted(ex))}"] + [f"--sealed={tr}:{ty}:{hf}" for tr, ty, hf in SEALED] + [f"--verdict={t}:{','.join(sorted(v))}" for t, v in (verdicts or {}).items() if v]
    for f in list(files) + ([PTEST] if PTEST not in files and os.path.exists(os.path.join(tree, PTEST)) else []):   # the compile test is read from the tree whether or not it is staged
        if not f.endswith(".rs"): continue
        fl = "S"
        if f == PTEST: fl += "P"
        if f.startswith("kernels/src/") or f == CUTHOLD: fl += "M"
        if not ((SKIP.search(f) and not f.startswith("kernels/")) or re.search(r"(^|/)(tests|benches|examples)/", f)): fl += "T"
        args.append(f"{fl}:{f}")
    try: r = subprocess.run([mintcheck_bin()] + args, env=dict(os.environ, MINTCHECK_ROOT=tree), capture_output=True, text=True, check=True)
    except (RuntimeError, subprocess.CalledProcessError, OSError) as e: return [f"MINTCHECK-FAILED: {str(e)[-600:]} (fail closed: the performer-type checks did not run)"]
    return [l for l in r.stdout.split("\n") if l.strip()]
PTEST = "glidefs/tests/performer_types_unforgeable.rs"
def performer_test_check(read, PERFT, ex, ast_lines=()):
    """The compiler, not a regex, says a performer type is not Clone or Copy: PTEST asserts `assert_not_impl_any!(path::Type: Clone, Copy)` for every performer
    type. Every type of the list is named there once, or carries a reviewed `<Type>::derive` row in performer-mints.txt (it is data, not a licence); a type
    named there that is not listed, or that is both asserted and exempt, is stale."""
    if not PERFT: return []
    try: read(PTEST)
    except Exception: return [f"PERFORMER-TYPES-TEST {PTEST}: missing; it must assert_not_impl_any!(.. : Clone, Copy) for every type of {PERF} ({', '.join(sorted(PERFT))})"]
    asserted = {l.split()[1]: True for l in ast_lines if l.startswith("ASSERTED ")}   # read from the Rust AST by mintcheck (flag P): comments, strings and cfg'd assertions are not assertions
    exempt = {T for T in PERFT if f"{T}::derive" in ex}
    out = []
    for T in sorted(PERFT - set(asserted) - exempt): out.append(f"PERFORMER-TYPES-TEST {PTEST}: the performer type {T} is not asserted `assert_not_impl_any!(.. {T}: Clone, Copy)`; add the line, or list {T}::derive in {MINTS} with a reason it is data")
    listed = {r[0].strip() for r in tab(read(PERF)) if r and r[0].strip()}
    for T in sorted(set(asserted) - listed): out.append(f"PERFORMER-TYPES-TEST {PTEST}: asserts {T}, which is not a performer type of {PERF}; delete the line")
    for T in sorted(set(asserted) & exempt): out.append(f"PERFORMER-TYPES-TEST {PTEST}: {T} is asserted and also exempt ({T}::derive in {MINTS}); drop the exemption")
    return out
def mint_check(read, files, PERFT):
    """A performer type is a go-ahead a DECISION made. It is not one when a pub fn can hand it out without deciding, or when code outside its
    defining file can build it. -> [message]. MINT-NO-OBSERVATION: a pub fn returning the type takes no parameter and no self. MINT-ECHO: a fn with no self returns the
    type bare (not Option/Result/tuple) from a body with no branch, so the answer is its input. MINT-OUTSIDE: a struct literal / tuple-struct
    call of the type in another file. Exempt per fn in performer-mints.txt (`Type::fn<TAB>why >= 20`)."""
    try: ex = {r[0].strip() for r in tab(read(MINTS)) if len(r) >= 2 and len(r[1].strip()) >= 20}
    except Exception: ex = set()
    out, structs, home = [], set(), {}
    try: verdicts = {r[0].strip(): set(re.split(r"[\s,]+", r[3].strip())) - {""} for r in tab(read(PERF)) if len(r) >= 4}   # the optional 4th column of performer-types.txt: the verdict enums a mint of this type must not take as input
    except Exception: verdicts = {}
    for f in files:
        if (f.startswith("kernels/src/") or f == CUTHOLD) and f.endswith(".rs"):
            for m in re.finditer(r"\b(struct|enum|type|union)\s+(\w+)", code(read(f))):
                if m.group(2) in PERFT:
                    home[m.group(2)] = f
                    if m.group(1) == "struct": structs.add(m.group(2))
    ast = mintcheck_ast(files, PERFT, ex, verdicts)
    out += [l for l in ast if not l.startswith("ASSERTED ")]
    if any(l.startswith("MINTCHECK-FAILED") for l in ast): return sorted(set(out))   # the AST tool did not run: its failure is the finding, not 26 "not asserted" rows it caused
    out += performer_test_check(read, PERFT, ex, ast)
    variants = {m.group(1) for f in files if f.endswith(".rs") and (f.startswith(("kernels/src/", "models/src/"))) for e in re.finditer(r"\benum\s+\w+[^{;]*\{", code(read(f)))
                for m in re.finditer(r"(?:^|[,{])\s*(?:#\[[^\]]*\]\s*)*(\w+)\s*(?=[,({}=]|$)", code(read(f))[e.end():span(code(read(f)), e.end())])}
    structs -= variants   # a name that is also an enum variant somewhere cannot be told from it by text
    if structs:
        rx = re.compile(r"(?<![\w:])(" + "|".join(sorted(structs)) + r")\s*(\{\s*(?:\}|\w+\s*[:,}])|\()")
        for f in files:
            if not f.endswith(".rs") or SKIP.search(f) and not f.startswith("kernels/"): continue
            if re.search(r"(^|/)(tests|benches|examples)/", f): continue
            t = drop_tests(code(read(f)))
            for m in rx.finditer(t):
                T = m.group(1)
                if home.get(T) == f: continue
                pre = t[max(0, m.start() - 12):m.start()]
                if re.search(r"\b(?:struct|enum|impl|for|let|use|mod|fn|&|ref)\s*$", pre) or re.search(r"\blet\s+(?:mut\s+)?$", pre): continue
                if m.group(2) == "(" and re.search(r"\bfn\s+\w*\s*$|->\s*$", pre): continue
                op = t[m.start(2)]; cl = {"{": "}", "(": ")"}[op]; k = m.start(2) + 1; d = 1
                while k < len(t) and d: d += (t[k] == op) - (t[k] == cl); k += 1
                if re.match(r"\s*(=>|=(?!=))", t[k:k + 4]): continue   # a pattern, not a construction
                out.append(f"MINT-OUTSIDE {f}:{t.count(chr(10), 0, m.start()) + 1}: the performer type {T} is built here, outside {home[T]}: only its defining module may mint it")
    return sorted(set(out))
# A literal go-ahead: a constructor that decides nothing and exists only for test fixtures (`#[cfg(feature = "test-utils")]` in the kernel). A call outside test
# code (a test dir, `#[cfg(test)]`, a `test-utils`-only fn) is a go-ahead minted with no decision: LITERAL-MINT.
TESTONLY_MINTS = re.compile(r"\b(attach_go_keeping_the_mark)\b")
def literal_mints(read, files):
    out = []
    for f in files:
        if not f.endswith(".rs") or re.search(r"(^|/)(tests|benches|examples)/|(^|/)build\.rs$", f): continue
        t = drop_tests(drop_testonly_fns(read(f)))
        for m in TESTONLY_MINTS.finditer(t):
            out.append(f"LITERAL-MINT {f}:{t.count(chr(10), 0, m.start()) + 1}: `{m.group(1)}` is a test fixture's go-ahead (it decides nothing) and is called outside test code: mint through the decision (`cache_loss::attach_go` over the head's mark and the cache's id)")
    return sorted(set(out))
GATED = "scripts/gates/performer-gated.txt"
def gated_check(read):
    """The fns that OPEN a held gate (the successor's write gates, the caches' flush gates) take the go-ahead, never a caller's bool. Each row of
    performer-gated.txt (`file<TAB>fn<TAB>Type<TAB>why >= 20`) names a fn that must exist in that file (outside tests) with a parameter whose type
    text names `Type`: a rename, a deleted fn or a signature that went back to `bool` is red."""
    try: txt = read(GATED)
    except Exception: return [f"GATED-NO-FILE {GATED}: missing or unreadable, so no gate-opening fn is guarded (a silent no-op is not a pass)"]
    out = []
    for r in tab(txt):
        if len(r) < 4 or len(r[3].strip()) < 20: out.append(f"GATED-BAD-ROW {' '.join(r[:3])}: want file fn Type why(>= 20 chars)"); continue
        f, fn, T = r[0], r[1], r[2]
        try: t = drop_tests(code(read(f)))
        except Exception: out.append(f"GATED-MISSING {f}: no such file"); continue
        sigs = [m.group(0)[:-1] for m in FNRE.finditer(t) if m.group(1) == fn]
        if not sigs: out.append(f"GATED-MISSING {f}: no fn {fn} (renamed or deleted: the gate that opens it is unguarded)"); continue
        for sg in sigs:
            ps = sig_params(sg)
            if ps is None or not any(re.search(r"\b" + re.escape(T) + r"\b", ty) for _, ty in ps):
                out.append(f"GATED-NO-TOKEN {f}: fn {fn} opens a held gate and takes no {T} parameter: a caller's bool must not open it")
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
    if len(r) < 8 or r[5] not in ("gap", "ok") or not r[4].isdigit(): bad.append(f"BAD-ROW {' '.join(r[:5])}: want family file fn kind calls status(gap|ok) ref why"); continue
    if r[0] not in ("effect", "failloud", "bound"): bad.append(f"BAD-ROW {' '.join(r[:5])}: family {r[0]}"); continue
    if r[5] == "gap" and not re.match(r"^(GAPS:[A-D]\d+|UNREVIEWED|[A-Za-z]+-\d+|#\d+)$", r[6]): bad.append(f"BAD-GAP-REF {' '.join(r[:5])}: ref {r[6]!r} is not a tracker row (GAPS:D2, a bead id, #PR, or UNREVIEWED)")
    if r[5] == "ok" and len(r[7].strip()) < 20: bad.append(f"BAD-OK-WHY {' '.join(r[:5])}: say what makes it fine (>= 20 chars)")
    if keyof(r) in listed: bad.append(f"DUP-ROW {' '.join(r[:5])}")
    listed[keyof(r)] = r
verdict = {}
for k, (v, lines) in sites.items():
    verdict[k] = v if v == "GUARDED" else (listed[k][5].upper() if k in listed else "NEW")
for k in sorted(listed):
    if k not in sites: bad.append(f"STALE-ROW {' '.join(map(str, k))}: no such site any more; delete the row")
    elif sites[k][0] == "GUARDED": bad.append(f"STALE-ROW {' '.join(map(str, k))}: now guarded; delete the row")
new = sorted(k for k, v in verdict.items() if v == "NEW")
bad += mint_check(rd, lsfiles(), performers(rd, lsfiles()))
bad += literal_mints(rd, lsfiles())
bad += gated_check(rd)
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
        try: bsites = scan(rdbase, bfiles, kernel_modules(bfiles), rd)   # the base's sites, judged by THIS tree's allow-list: a type this PR delists must not make its old sites look guarded (the ratchet would call the restored row new)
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
# SEALED-IMPL: now part of mintcheck_ast (above): `impl MarkerPut for X` anywhere but StoreMarkers in glidefs/src/oci/blob_pool.rs is red, unless a
# seeded mutant's (`#[cfg(feature = "mut_...")]` on the impl).
# TESTUTILS-PROD: a fn gated on feature `test-utils` is exempt above only because no production build turns the feature on. So it must not be
# reachable from a crate's `default` features, and no non-dev dependency may ask for it (a `[dependencies]` / `[target.*.dependencies]` entry with
# `features = [.., "test-utils"]`).
import tomllib
def feature_closure(feats, start):
    seen, todo = set(), list(start)
    while todo:
        f = todo.pop()
        if f in seen: continue
        seen.add(f)
        # `dep/feature` and `dep?/feature` turn a feature on in a dependency: kept in the closure as written (not followed), so `x/test-utils` is seen
        todo += [x for x in feats.get(f, []) if isinstance(x, str) and not x.startswith("dep:")]
    return seen
def dep_tables(doc):
    yield "dependencies", doc.get("dependencies", {}); yield "build-dependencies", doc.get("build-dependencies", {})
    for tn, tv in doc.get("target", {}).items():
        yield f"target.{tn}.dependencies", tv.get("dependencies", {})
for f in subprocess.check_output(["git", "-C", tree, "ls-files", "-z"]).decode().split("\0"):
    if not (f == "Cargo.toml" or f.endswith("/Cargo.toml")): continue
    try: doc = tomllib.loads(rd(f))
    except Exception: continue
    if any(x == "test-utils" or x.split("/")[-1] == "test-utils" for x in feature_closure(doc.get("features", {}), doc.get("features", {}).get("default", []))):
        bad.append(f"TESTUTILS-PROD {f}: feature `test-utils` is reachable from the default features: the fns the sites gate exempts as test-only would be compiled into production")
    for tn, tbl in dep_tables(doc):
        for dn, dv in tbl.items():
            if isinstance(dv, dict) and "test-utils" in dv.get("features", []):
                bad.append(f"TESTUTILS-PROD {f}: [{tn}] {dn} enables feature `test-utils` outside dev-dependencies: the test-only fns would be compiled into production")
cnt = collections.Counter((k[0], v) for k, v in verdict.items())
print("gate-sites: " + "; ".join(f"{fam} {sum(n for (f, _), n in cnt.items() if f == fam)} sites ({cnt[(fam,'GUARDED')]} guarded, {cnt[(fam,'OK')]} ok, {cnt[(fam,'GAP')]} gap, {cnt[(fam,'NEW')]} new)" for fam in ("effect", "failloud", "bound")))
if tsv:
    with open(tsv, "w") as o:
        for k in sorted(sites): o.write("\t".join([verdict[k], *map(str, k), ",".join(map(str, sites[k][1]))]) + "\n")
for k in new: print(f"NEW-SITE {k[1]}:{sites[k][1][0]} in fn {k[2]}: {k[0]}/{k[3]} x{k[4]}: " + {"effect": "call a kernel on facts read under the same lock/CAS, then act", "failloud": "handle the error (return it, or fail visibly and clean up), or list the site with a reason", "bound": "the give-up bound is a kernel item (a proven liveness rank), not a literal"}[k[0]])
for b in bad: print(b)
if new or bad: print("GATE-SITES-RED"); sys.exit(1)
print("gate-sites OK")
