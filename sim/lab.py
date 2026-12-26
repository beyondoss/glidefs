#!/usr/bin/env python3
"""Stories on E2B machines, with one build kept and every failure brought home. See ARCHITECTURE.md, "Layer 5".

  sim/lab.py run A..B [--vms 4] [--features f]   many stories; the results go to ~/.cache/glidefs-sim/runs/<name>/
  sim/lab.py replay <seed|file> [--features f]   one story, in full, with GlideFS's own log
  sim/lab.py shrink <file> [--features f]        the shortest plan that breaks the same promise; written beside the file
  sim/lab.py repeat <seed|file>                  one story some times (--times 12), and where two plays of it part
  sim/lab.py exam [bug ...] [--vms 3]            puts old bugs back, one at a time, and says which of them random stories find (EXAM.md)
  sim/lab.py build [--features f]                only build
  sim/lab.py gaps [run ...] [--log FILE]         the log statements of GlideFS no story reached in those runs (the newest one by default), those a
                                                 real daemon's log has first (`journalctl -u glidefs -o cat`, `-` for stdin)

`run` and `replay` take --calm: the same stories with nothing going wrong. A run of those ends with every warning and error GlideFS gave.

The program is built once for each state of the tree and kept, so a second look costs seconds. Needs the python package e2b and E2B_API_KEY.
"""
import argparse, atexit, collections, concurrent.futures as cf, datetime, hashlib, io, os, pathlib, queue, re, shlex, signal, subprocess, sys, tarfile, time
from e2b import Sandbox
from e2b.sandbox.commands.command_handle import CommandExitException

TREE = pathlib.Path(__file__).resolve().parent.parent
HOME = pathlib.Path(os.environ.get("GLIDEFS_SIM_HOME", pathlib.Path.home() / ".cache/glidefs-sim"))
TEMPLATE = os.environ.get("GFS_E2B_TEMPLATE", "glidefs-check-c4")
LIFE = 55 * 60
# What a machine of 4 vCPU and 8 GB costs, used or not. Every command ends by saying what it spent.
DOLLARS_AN_HOUR = 0.33
SPENT = []


def git(*args, text=True):
    return subprocess.run(["git", "-C", str(TREE), *args], check=True, capture_output=True, text=text).stdout


def files():
    """Every file of the tree as it is now, committed or not."""
    return sorted(f for f in set(git("ls-files", "-z", "--cached", "--others", "--exclude-standard").split("\0")) if f and (TREE / f).is_file())


def state(features):
    h = hashlib.sha256(features.encode())
    for f in files():
        if not f.endswith((".md", ".py", ".sh", ".tsv")):
            h.update(f.encode() + b"\0" + hashlib.sha256((TREE / f).read_bytes()).digest())
    return h.hexdigest()[:16]


class Machine:
    """One machine, gone when done with. Waits while the account is full."""

    def __enter__(self):
        for _ in range(60):
            try:
                self.since = time.time()
                self.box = Sandbox.create(TEMPLATE, timeout=LIFE, metadata={"glidefs-sim": "lab"})
                return self
            except Exception as e:
                if "429" not in str(e) and "RateLimit" not in type(e).__name__:
                    raise
                time.sleep(20)
        sys.exit("no machine came free in 20 minutes")

    def __exit__(self, *_):
        self.box.kill()
        SPENT.append(time.time() - self.since)

    def sh(self, command, say=None):
        """The status and what was printed."""
        out = []
        def hear(s):
            out.append(s)
            if say:
                say(s)
        try:
            r = self.box.commands.run(command, user="user", timeout=LIFE - 60, on_stdout=hear, on_stderr=hear)
            return r.exit_code, "".join(out)
        except CommandExitException as e:
            return e.exit_code, "".join(out)

    def put(self, path, data):
        """Several machines are filled over one line at once, so a file may take minutes, and now and then fails."""
        for last in (False, False, True):
            try:
                return self.box.files.write(path, data, request_timeout=300)
            except Exception:
                if last:
                    raise

    def put_program(self, program):
        self.put("/tmp/sim.gz", program.read_bytes())
        status, out = self.sh("mkdir -p /tmp/lab && gunzip -c /tmp/sim.gz > /tmp/lab/glidefs-sim && chmod +x /tmp/lab/glidefs-sim")
        if status:
            sys.exit(out)

    def bring(self, what, to):
        """The files `what` names in /tmp/lab, into the directory `to`."""
        self.sh(f"cd /tmp/lab && tar -czf /tmp/back.tgz {what}")
        with tarfile.open(fileobj=io.BytesIO(bytes(self.box.files.read("/tmp/back.tgz", format="bytes", request_timeout=300)))) as t:
            t.extractall(to, filter="data")


def kept(features):
    return HOME / "bin" / f"{state(features)}.gz"


def put_tree(m):
    """The template holds an older tree and its build: only what changed is sent, and cargo builds only that."""
    m.sh("bash -c " + shlex.quote("cd /work/glidefs && find . -type f -not -path './.git/*' -printf '%P\\0' | xargs -0 sha256sum > /tmp/there"))
    there = dict(reversed(l.split("  ", 1)) for l in m.box.files.read("/tmp/there").splitlines())
    here = files()
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as t:
        for f in here:
            if there.get(f) != hashlib.sha256((TREE / f).read_bytes()).hexdigest():
                t.add(TREE / f, arcname=f, recursive=False)
    m.put("/tmp/tree.tgz", buf.getvalue())
    m.box.files.write("/tmp/gone", "\n".join(sorted(set(there) - set(here))) + "\n")
    # `-m`: a file that changed is new, whatever its age here.
    status, out = m.sh("cd /work/glidefs && tar -xzmf /tmp/tree.tgz && xargs -r -d '\\n' rm -f < /tmp/gone")
    if status:
        raise RuntimeError(out)


def compile(m, features, to):
    """Build the machine's tree; the program is `to`, on the machine."""
    status, out = m.sh("bash -c " + shlex.quote(f""". /work/env.sh && cd /work/glidefs &&
        cargo build -p glidefs-sim {"--features " + shlex.quote(features) if features else ""} 2>&1 | grep -E -A14 '^error' ;
        test "${{PIPESTATUS[0]}}" = 0 && mkdir -p /tmp/lab && strip -o {to} /work/target/debug/glidefs-sim"""))
    if status:
        raise RuntimeError(out or f"the build ended with status {status}")


def build(features):
    program = kept(features)
    if not program.exists():
        print("building (once for this state of the tree)", file=sys.stderr)
        with Machine() as m:
            put_tree(m)
            try:
                compile(m, features, "/tmp/lab/glidefs-sim")
            except RuntimeError as e:
                sys.exit(str(e))
            m.sh("gzip -1 -c /tmp/lab/glidefs-sim > /tmp/built.gz")
            program.parent.mkdir(parents=True, exist_ok=True)
            part = program.with_suffix(".part")
            part.write_bytes(bytes(m.box.files.read("/tmp/built.gz", format="bytes", request_timeout=300)))
            part.rename(program)
    return program


def run(a):
    first, end = map(int, a.seeds.split(".."))
    program = build(a.features)
    where = HOME / "runs" / f"{datetime.datetime.now():%m%d-%H%M%S}-{first}-{end}-{os.getpid()}"
    where.mkdir(parents=True)
    edges = [first + (end - first) * i // a.vms for i in range(a.vms + 1)]

    def part(i):
        with Machine() as m:
            m.put_program(program)
            status, out = m.sh(f"cd /tmp/lab && mkdir failures && GLIDEFS_SIM_CALM={int(a.calm)} GLIDEFS_SIM_AIM={a.aim} ./glidefs-sim run --seeds {edges[i]}..{edges[i + 1]} --twice-one-in {a.twice_one_in}; s=$?; mv said.tsv said{i}.tsv; exit $s")
            (where / f"part{i}.log").write_text(out)
            m.bring(f"failures said{i}.tsv", where)
        return status, out

    with cf.ThreadPoolExecutor(a.vms) as pool:
        parts = list(pool.map(part, [i for i in range(a.vms)]))
    said = summary([out for _, out in parts], where) + (complaints(where) if a.calm else reached([where]))
    (where / "summary.txt").write_text(said)
    print(said + f"\neverything: {where}")
    # 0 and 1 are answers; anything else means stories were not judged.
    bad = [s for s, _ in parts if s not in (0, 1)]
    return 2 if bad else int(any(s for s, _ in parts))


def summary(outs, where):
    """One account of the parts: what was tried, what was not, and every failure by kind."""
    lines = [l for out in outs for l in out.splitlines()]
    stories = sum(int(m[1]) for l in lines if (m := re.match(r"(\d+) stories in ", l)))
    failed = sum(int(m[1]) for l in lines if (m := re.search(r"simulated, (\d+) failed", l)))
    text = [f"{stories} stories, {failed} failed"]
    kinds = {}
    for f in sorted((where / "failures").glob("*.txt")):
        rule = next((l for l in f.read_text().splitlines() if l.startswith("VIOLATION")), f"VIOLATION {f.stem}")
        kinds.setdefault(rule.split(": ")[0], []).append((f, rule))
    for kind, all in sorted(kinds.items(), key=lambda k: -len(k[1])):
        text.append(f"\n{kind[10:]}: {len(all)}")
        text += [f"  {f.name}\n    {rule.split(': ', 1)[-1][:300]}" for f, rule in all]
    done, why, reach, stories_with = {}, {}, {}, {}
    kind = None
    for l in lines:
        if m := re.match(r"(.+): (\d+) of (\d+) planned were done$", l):
            kind = m[1]
            d, p = done.get(kind, (0, 0))
            done[kind] = (d + int(m[2]), p + int(m[3]))
        elif m := re.match(r"  (\d+) skipped: (.+)", l):
            why.setdefault(kind, {}).setdefault(m[2], 0)
            why[kind][m[2]] += int(m[1])
        elif m := re.match(r"  reached (.+): (\d+)$", l):
            reach[m[1]] = reach.get(m[1], 0) + int(m[2])
        elif m := re.match(r"  stories with (.+): (\d+)$", l):
            stories_with[m[1]] = stories_with.get(m[1], 0) + int(m[2])
        elif l.startswith("never reached: ") and l != "never reached: nothing":
            for w in l[15:].split(", "):
                reach.setdefault(w, 0)
    text.append("\nWhat was tried")
    for k, (d, p) in done.items():
        text.append(f"  {k}: {d} of {p} done ({100 * d // max(p, 1)}%)" + ("   TOO FEW" if d * 2 < p else ""))
        text += [f"    {n} skipped: {w}" for w, n in sorted(why.get(k, {}).items(), key=lambda x: -x[1])[:6]]
    text.append("  never happened: " + (", ".join(sorted(w for w, n in reach.items() if n == 0)) or "nothing on the list"))
    text.append("  rarest: " + ", ".join(f"{w} ({n})" for w, n in sorted(((w, n) for w, n in reach.items() if n), key=lambda x: x[1])[:12]))
    deletes = sorted((w for w in reach if re.search("trim|compact", w)), key=lambda w: -stories_with.get(w, 0))
    if deletes:
        text.append("\n  deletes and compaction, stories that reached each:")
        text += [f"    {stories_with.get(w, 0):6}  {w}" for w in deletes]
    return "\n".join(text) + "\n"


def said(runs):
    """What GlideFS said in those runs: by log statement, the stories and lines it was in, the first story's seed and its words there."""
    all = {}
    for f in (f for r in runs for f in sorted(r.glob("said*.tsv"))):
        for l in f.read_text().splitlines():
            place, stories, lines, seed, text = l.split("\t", 4)
            s, n, first, words = all.get(place, (0, 0, int(seed), text))
            all[place] = (s + int(stories), n + int(lines), *min((first, words), (int(seed), text)))
    return all


def message(text):
    """The message of a log macro whose arguments begin at `text`: the first string that is an argument of its own, not a field's value."""
    depth, before, i = 0, "(", 0
    while i < len(text):
        c = text[i]
        if c == '"':
            end = re.compile(r'(?:[^"\\]|\\.)*"', re.S).match(text, i + 1).end()
            if depth == 0 and before in "(,":
                return re.sub(r"\\\n\s*", "", text[i + 1:end - 1]).replace('\\"', '"')
            i, before = end, '"'
            continue
        if c in ")]}" and depth == 0:
            return None
        depth += (c in "([{") - (c in ")]}")
        if not c.isspace():
            before = c
        i += 1


def statements():
    """Every log statement of GlideFS that is not a test's: its place, level, module and message."""
    root = TREE / "glidefs/src"
    for f in sorted(root.rglob("*.rs")):
        parts = f.relative_to(root).with_suffix("").parts
        if any(p in ("tests", "testing", "bin") or p.endswith(("_tests", "_test")) for p in parts):
            continue
        code = re.split(r"#\[cfg\(test\)\]\nmod \w+ \{", f.read_text())[0]
        module = "::".join(("glidefs", *(p for p in parts if p not in ("mod", "lib", "main"))))
        for m in re.finditer(r"^(?!\s*//).*?(?<!\w)((?:tracing::)?(error|warn|info|debug)!\()", code, re.M):
            line = code.count("\n", 0, m.start(1)) + 1
            yield f"{f.relative_to(TREE)}:{line}", m[2], module, message(code[m.end():]) or ""


def reached(runs):
    places, spoke = [p for p, *_ in statements()], said(runs)
    return f"  log statements reached: {sum(p in spoke for p in places)} of {len(places)} (`lab.py gaps` names the others)\n"


def complaints(where):
    """Nothing went wrong in these stories, so each warning is a stand-in's fault, GlideFS's, or a warning that should not be one."""
    loud = [(s, n, p, seed, t) for p, (s, n, seed, t) in said([where]).items() if t.startswith(("WARN", "ERROR"))]
    return "\nWarnings and errors though nothing went wrong (stories, lines)\n" + "".join(
        f"  {s:>5} {n:>6} {p}  seed {seed}\n               {t[:260]}\n" for s, n, p, seed, t in sorted(loud, reverse=True))


def gaps(a):
    runs = [pathlib.Path(r) for r in a.runs] or [max((HOME / "runs").glob("*/said0.tsv"), key=lambda f: f.stat().st_mtime).parent]
    spoke, places = said(runs), list(statements())
    if not spoke:
        sys.exit("those runs kept nothing of what GlideFS said")
    real = collections.Counter()
    if a.log:
        by_module = collections.defaultdict(list)
        for place, _, module, text in places:
            if re.search(r"[A-Za-z]", re.sub(r"\{[^}]*\}", "", text)):
                by_module[module].append((place, re.compile(".*?".join(re.escape(t) for t in re.split(r"\{[^{}]*\}", text)), re.S)))
        line = re.compile(r" (?:ERROR|WARN|INFO|DEBUG) .*?(glidefs(?:::\w+)*): (.*)")
        for l in sys.stdin if a.log == "-" else open(a.log, errors="replace"):
            if m := line.search(re.sub(r"\x1b\[\d*m", "", l)):
                module = m[1]
                # A module inside its file's has no file of its own.
                while module not in by_module and "::" in module:
                    module = module.rsplit("::", 1)[0]
                real.update([next((p for p, t in by_module.get(module, []) if t.match(m[2])), "?")])
    never = [(real[p], level, p, text) for p, level, _, text in places if p not in spoke]
    print(f"{len(places) - len(never)} of {len(places)} log statements reached by stories, in {', '.join(r.name for r in runs)}")
    if a.log:
        print(f"{sum(real.values())} lines of the real log, {real['?']} not recognised")
    files = collections.defaultdict(lambda: [0, 0])
    for p, *_ in places:
        files[p.rsplit(":", 1)[0]][0] += p in spoke
        files[p.rsplit(":", 1)[0]][1] += 1
    print("\nby file (reached of all)")
    for f, (r, n) in sorted(files.items(), key=lambda x: x[1][0] - x[1][1]):
        print(f"  {r:>4} of {n:<4} {f}")
    print("\nnever reached" + (" (times in the real log)" if a.log else ""))
    for n, level, p, text in sorted(never, key=lambda x: (-x[0], x[2])):
        print(f"  {n:>7} {level:<5} {p}  {text[:160]}")


def one(a, command, back=None):
    program = build(a.features)
    target = pathlib.Path(a.target)
    with Machine() as m:
        m.put_program(program)
        name = a.target
        if target.is_file():
            name = target.name
            m.box.files.write(f"/tmp/lab/{name}", target.read_bytes())
        status, _ = m.sh(f"cd /tmp/lab && GLIDEFS_SIM_CALM={int(a.calm)} ./glidefs-sim {command.format(name)}", lambda s: (sys.stdout.write(s), sys.stdout.flush()))
        if back and status == 0:
            m.bring(shlex.quote(target.with_suffix(".min.json").name), target.parent)
    return status


def exam(a):
    """Each bug on one machine: build with it, run stories a chunk at a time, stop at the first failure that is the bug's doing."""
    rows = [l.split("\t") for l in (TREE / "sim/bugs.tsv").read_text().splitlines() if l and not l.startswith("#")]
    if unknown := set(a.bugs) - {r[0] for r in rows}:
        sys.exit(f"no bug named {', '.join(sorted(unknown))}; there are: {' '.join(r[0] for r in rows)}")
    rows = [r for r in rows if not a.bugs or r[0] in a.bugs]
    where = HOME / "exams" / f"{datetime.datetime.now():%m%d-%H%M%S}-{os.getpid()}"
    where.mkdir(parents=True)
    todo, answers = queue.Queue(), {}
    for r in rows:
        todo.put(r)

    def innocent(m, file, keys):
        """Whether the build without the bug keeps those promises through this failure's plan, as it was run and under 20 other schedules."""
        script = f"""cd /tmp/lab && rm -rf again && mkdir again && cp {file} again/0.json &&
            for n in $(seq 1000001 1000020); do sed -E 's/("seed": *)[0-9]+/\\1'$n'/g' {file} > again/$n.json; done;
            ls again/*.json | xargs -P 4 -I@ sh -c './control replay @ > @.out 2>/dev/null; true'; ! grep -lE '^VIOLATION ({keys})' again/*.out"""
        return m.sh("bash -c " + shlex.quote(script))[0] == 0

    def sit(m, bug, features, keys):
        compile(m, ",".join(f"glidefs/{f}" for f in features.split(",")), "/tmp/lab/glidefs-sim")
        m.sh("cd /tmp/lab && rm -rf failures && mkdir failures")
        seen, others = set(), {}
        start = time.time()
        for first in range(0, a.stories, 200):
            end = min(first + 200, a.stories)
            status, out = m.sh(f"cd /tmp/lab && GLIDEFS_SIM_AIM={a.aim} ./glidefs-sim run --seeds {first}..{end} --twice-one-in 0")
            if status not in (0, 1):
                raise RuntimeError(out[-2000:])
            names = m.sh("cd /tmp/lab && find failures -name '*.json'")[1].split()
            fresh = sorted(set(names) - seen, key=lambda n: int(re.search(r"-(\d+)\.json$", n)[1]))
            seen.update(names)
            for name in fresh:
                key = re.match(r"failures/([^-]+)-(.+)-(\d+)\.json", name)
                kind, seed = f"{key[1]}/{key[2]}", int(key[3])
                if not re.match(f"({keys})", kind):
                    others.setdefault(kind, []).append(seed)
                elif innocent(m, name, keys):
                    m.bring(name.replace(".json", ".*"), where / bug)
                    return "found", f"{kind} at story {seed + 1}, {time.time() - start:.0f} s"
                else:
                    others.setdefault(f"{kind} (the build without the bug fails that plan too)", []).append(seed)
        if seen:
            m.bring("failures", where / bug)
        return "MISSED", f"{a.stories} stories, {time.time() - start:.0f} s" + "".join(f"; {k} x{len(s)} (seed {s[0]})" for k, s in others.items())

    def worker(_):
        while not todo.empty():
            with Machine() as m:
                born = time.time()
                put_tree(m)
                compile(m, "", "/tmp/lab/control")
                # A machine lives 55 minutes, and a bug takes less than 15.
                while time.time() - born < 35 * 60:
                    try:
                        bug, features, keys = todo.get_nowait()
                    except queue.Empty:
                        return
                    (where / bug).mkdir()
                    try:
                        answers[bug] = sit(m, bug, features, keys)
                    except Exception as e:
                        answers[bug] = "NOT RUN", " ".join(str(e).split())[:600]
                    line = "\t".join((bug, *answers[bug]))
                    print(line, flush=True)
                    with open(where / "results.tsv", "a") as f:
                        f.write(line + "\n")

    with cf.ThreadPoolExecutor(a.vms) as pool:
        list(pool.map(worker, range(min(a.vms, len(rows)))))
    found = sum(v[0] == "found" for v in answers.values())
    print(f"\nfound {found} of {len(rows)} in {a.stories} stories each; missed: "
          + (", ".join(b for b, v in answers.items() if v[0] == "MISSED") or "none")
          + "".join(f"\nNOT RUN: {b}" for b, v in answers.items() if v[0] == "NOT RUN") + f"\neverything: {where}")
    return int(found < len(rows))


p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
sub = p.add_subparsers(dest="what", required=True)
s = sub.add_parser("exam")
s.add_argument("bugs", nargs="*")
s.add_argument("--vms", type=int, default=3)
s.add_argument("--stories", type=int, default=200, help="how many each bug gets; those found on 12-23 were found within 11, and a miss pays for all of them")
s.add_argument("--aim", default="", help="begin every story with this shape (gen.rs, `Shape`)")
for what in ("run", "replay", "shrink", "repeat", "build"):
    s = sub.add_parser(what)
    s.add_argument("--features", default="", help="old bugs to put back (cargo features)")
    s.add_argument("--calm", action="store_true", help="nothing goes wrong: no fault, no second holder, no late or repeated request")
    if what == "run":
        s.add_argument("seeds")
        s.add_argument("--vms", type=int, default=4)
        s.add_argument("--twice-one-in", type=int, default=20)
        s.add_argument("--aim", default="", help="begin every story with this shape (gen.rs, `Shape`)")
    elif what != "build":
        s.add_argument("target")
        if what == "repeat":
            s.add_argument("--times", type=int, default=12)
s = sub.add_parser("gaps")
s.add_argument("runs", nargs="*")
s.add_argument("--log", help="a real daemon's log")
a = p.parse_args()
atexit.register(lambda: SPENT and print(f"{sum(SPENT) / 3600:.1f} machine hours, about ${sum(SPENT) / 3600 * DOLLARS_AN_HOUR:.2f}", file=sys.stderr))
# Stopped from outside, it still gives its machines back.
signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
if a.what == "run":
    sys.exit(run(a))
if a.what == "gaps":
    sys.exit(gaps(a))
if a.what == "exam":
    sys.exit(exam(a))
if a.what == "build":
    sys.exit(print(build(a.features)))
commands = {"replay": "replay --logs {}", "shrink": "shrink --budget 5m {}", "repeat": f"repeat --times {getattr(a, 'times', 12)} --no-trace {{}}"}
sys.exit(one(a, commands[a.what], back=a.what == "shrink"))
