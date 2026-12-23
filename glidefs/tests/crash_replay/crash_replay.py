#!/usr/bin/env python3
"""Crash-replay harness for GlideFS theorem D (see README.md).

  crash_replay.py run --glidefs BIN --ublk-cleanup BIN --out DIR [--zc on|off] [--ops N] [--points N] ...

record: the SSD cache dir lives on ext4 over dm-log-writes; the REAL glidefs binary serves a ublk export (S3 = a
        an in-process S3 stub, journalled); a driver writes through /dev/ublkbN (O_DIRECT, FUA, FLUSH) and logs every ack.
replay: for each crash point, rebuild the cache device as of that point (everything before the last device FLUSH,
        plus a chosen subset of the writes after it), mount it, start the real glidefs on it, read every block
        back and check it against the oracle. Needs root (losetup, dmsetup, mount, ublk).

Stdlib only. Not a test the CI runs: it needs a kernel with dm-log-writes + ublk.
"""
import argparse
import bisect
import concurrent.futures as cf
import ctypes
import fcntl
import json
import mmap
import os
import random
import shutil
import signal
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
import zlib

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import s3stub  # noqa: E402

BS = 4096
MAGIC = b"CRSHREPL"
SHM = "/dev/shm/cr"
DM_NAME = "crashlog"
LOG_FLUSH, LOG_FUA, LOG_DISCARD, LOG_MARK = 1, 2, 4, 8


def sh(cmd, check=True, **kw):
    r = subprocess.run(cmd, shell=isinstance(cmd, str), capture_output=True, text=True, **kw)
    if check and r.returncode:
        raise RuntimeError(f"{cmd}: rc={r.returncode}\n{r.stdout}\n{r.stderr}")
    return r


# ---------------------------------------------------------------- dm-log-writes

class DM:
    """`dmsetup message <dev> 0 mark <text>` through the ioctl: ~20us, so every ack can be marked."""

    def __init__(self, name):
        self.fd = os.open("/dev/mapper/control", os.O_RDWR)
        self.name = name.encode()
        self.lock = threading.Lock()

    def mark(self, text):
        msg = struct.pack("<Q", 0) + b"mark " + text.encode() + b"\0"
        size = 312 + len(msg)
        hdr = struct.pack("<3IIIIiIIIQ128s129s7s", 4, 0, 0, size, 312, 0, 0, 0, 0, 0, 0, self.name, b"", b"")
        buf = bytearray(hdr + msg)
        with self.lock:
            fcntl.ioctl(self.fd, 0xC138FD0E, buf)


def rand_end(entries, p, epoch_end):
    """Where the writes `rand` may persist at a crash at entry `p` end: the first FUA write after `p`, or the end of the flush epoch.

    A FUA write is logged when it completes, and is durable then. A write logged behind it may have been issued because it was done (glidefs
    empties its WAL only once the commit of the checkpoint's rename has answered), so it cannot be on the disk without it."""
    after = (i for i in range(p + 1, epoch_end) if entries[i][2] & LOG_FUA and entries[i][4])
    return max(p, next(after, epoch_end))


WAL_MAGIC = b"GLWAL\0"


def wal_cuts(entries, read):
    """The entries that write the first page of a WAL just emptied: a page that starts with the WAL's magic and holds less than the one before it.
    The disk has the page then, and the commit of the shorter length may still be ahead: a moment random points all but never land on."""
    cuts, before = [], 0
    for i, (_, _, flags, off, dlen, _) in enumerate(entries):
        if flags & (LOG_MARK | LOG_DISCARD) or not dlen:
            continue
        page = read(off, min(dlen, 4096))
        if page.startswith(WAL_MAGIC):
            held = len(page.rstrip(b"\0"))
            if held < before:
                cuts.append(i)
            before = held
    return cuts


def parse_log(path):
    """-> list of (sector, nr_sectors, flags, data_off, data_len, name|None)."""
    fd = os.open(path, os.O_RDONLY)
    magic, _ver, n, ssz = struct.unpack("<QQQI", os.pread(fd, 28, 0))
    assert magic == 0x6A736677736872, "not a dm-log-writes log"
    out, pos = [], ssz
    for _ in range(n):
        sector, nr, flags, dlen = struct.unpack("<QQQQ", os.pread(fd, 32, pos))
        if flags & LOG_MARK:  # a mark's text sits in the entry's own sector, after the 32-byte header
            name = os.pread(fd, dlen, pos + 32).decode(errors="replace")
            out.append((sector, nr, flags, pos + 32, dlen, name))
            pos += ssz
            continue
        # a write's payload is nr_sectors * 512 bytes in the sectors after the header; a discard or a bare flush has none
        nbytes = 0 if flags & LOG_DISCARD else nr * 512
        off = pos + ssz
        out.append((sector, nr, flags, off, nbytes, None))
        pos = off + ((nbytes + ssz - 1) // ssz) * ssz
    os.close(fd)
    return out


# ---------------------------------------------------------------- block contents

def block_bytes(seq, block, thread):
    head = MAGIC + struct.pack("<QQQ", seq, block, thread)
    body = (struct.pack("<Q", seq * 0x9E3779B97F4A7C15 & (2**64 - 1)) * ((BS - 40) // 8))
    crc = zlib.crc32(head + body)
    return head + struct.pack("<Q", crc) + body


class AioFua:
    """A write with RWF_DSYNC through libaio. A synchronous pwrite with O_DSYNC on a block device makes the kernel
    send REQ_FUA *and then* a FLUSH (generic_write_sync), which would hide a daemon that drops FUA; the async path
    sends the bare FUA bio, which is what a guest filesystem's journal commit sends."""
    libc = ctypes.CDLL(None, use_errno=True)
    SYS_SETUP, SYS_GETEVENTS, SYS_SUBMIT = 206, 208, 209

    def __init__(self, fd):
        self.fd, self.ctx = fd, ctypes.c_ulong(0)
        if self.libc.syscall(self.SYS_SETUP, 8, ctypes.byref(self.ctx)):
            raise OSError(ctypes.get_errno(), "io_setup")
        self.ev = ctypes.create_string_buffer(32)

    def pwrite(self, buf, off):
        addr = ctypes.addressof(ctypes.c_char.from_buffer(buf))
        cb = ctypes.create_string_buffer(struct.pack("<QIIhhIQQqQII", 0, 0, 0x2, 1, 0, self.fd, addr, len(buf), off, 0, 0, 0))
        arr = (ctypes.c_void_p * 1)(ctypes.addressof(cb))
        if self.libc.syscall(self.SYS_SUBMIT, self.ctx, 1, arr) != 1:
            raise OSError(ctypes.get_errno(), "io_submit")
        if self.libc.syscall(self.SYS_GETEVENTS, self.ctx, 1, 1, self.ev, None) != 1:
            raise OSError(ctypes.get_errno(), "io_getevents")
        res = struct.unpack("<QQqq", self.ev.raw)[2]
        if res != len(buf):
            raise OSError(-res if res < 0 else 5, f"aio write returned {res}")


def decode_block(b):
    """-> ('zero',) | ('ok', seq, block) | ('bad', why)"""
    if b == bytes(BS):
        return ("zero",)
    if b[:8] != MAGIC:
        return ("bad", "magic")
    seq, block, _t, crc = struct.unpack("<QQQQ", b[8:40])
    if zlib.crc32(b[:32] + b[40:]) != crc:
        return ("bad", "crc")
    return ("ok", seq, block)


# ---------------------------------------------------------------- glidefs process

def new_boot(path):
    """Write a fresh boot id to `path`. Every crash state is what a power loss left, and the machine that reads it has booted since: under the
    recording's boot id glidefs takes the state for a restarted daemon's, whose files nothing cut, and refuses the unsynced tail a power loss tears."""
    with open(path, "w") as f:
        f.write(f"{uuid.uuid4()}\n")
    return path


def in_boot(boot, cmd):
    """`cmd`, run with the boot id in the file `boot` (a mount namespace of its own, so nothing else on the machine sees it)."""
    if boot is None:
        return cmd
    return ["unshare", "-m", "sh", "-ec", 'mount --bind "$1" /proc/sys/kernel/random/boot_id; shift; exec "$@"', "sh", boot, *cmd]


class Glidefs:
    def __init__(self, a, name, cache_dir, s3port, port, logfile, zc, create=False, boot=None):
        # `create`: the recording daemon has no static export (a v5.2 create must name its holder, which only the API's PUT carries,
        # `create_export` in the API); the replays recover the export the recording created, from the cache's pool record and the head.
        # `boot`: a file holding the boot id this daemon sees (`new_boot`), `None` the machine's own.
        self.a, self.name, self.port, self.logfile, self.create = a, name, port, logfile, create
        cfg = f"""
[cache]
dir = "{cache_dir}"
disk_size_gb = 1.0
memory_size_gb = 0.25
ssd_cache_size_gb = 0.5

[storage]
url = "s3://crash/p"

[aws]
endpoint = "http://127.0.0.1:{s3port}"
region = "us-east-1"
access_key_id = "x"
secret_access_key = "x"
allow_http = "true"

[servers.nbd]
api_address = "127.0.0.1:{port}"
block_size = 4096
flush_threshold = {a.flush_threshold}
max_connections = 16
api_max_connections = 16
max_exports = 4

{"" if create else f"""[[servers.nbd.exports]]
name = "{name}"
size_gb = {a.nblocks * BS / 2**30}
transport = "ublk"
"""}
[servers.ublk]
nr_queues = 1
"""
        # a QUIESCED device left by an earlier daemon would be recovered by this one with ITS transport and attributes
        sh([a.ublk_cleanup, "--filter", ""], check=False)
        self.zc = zc
        self.cfg = os.path.join(os.path.dirname(cache_dir), f"glidefs-{port}.toml")
        open(self.cfg, "w").write(cfg)
        env = dict(os.environ, RUST_LOG="info")
        if zc == "off":
            env["GLIDEFS_FORCE_USER_COPY"] = "1"
        self.logf = open(logfile, "ab")
        self.p = subprocess.Popen(in_boot(boot, [a.glidefs, "run", "-c", self.cfg]), env=env, stdout=self.logf, stderr=self.logf,
                                  stdin=subprocess.DEVNULL)
        self.dev = None

    def create_export(self, timeout=90):
        """PUT the export (intent=create, holder node 1 incarnation 1, class instance). A create is idempotent (a retry finds its own
        head), so a refused or unanswered one is repeated until `timeout`, then fails the run."""
        end, last = time.time() + timeout, None
        body = json.dumps({"size_gb": self.a.nblocks * BS / 2**30, "transport": "ublk"}).encode()
        while time.time() < end:
            if self.p.poll() is not None:
                raise RuntimeError(f"glidefs exited rc={self.p.returncode}")
            req = urllib.request.Request(
                f"http://127.0.0.1:{self.port}/api/exports/{self.name}?intent=create&holder=1:1&class=instance",
                data=body, method="PUT", headers={"Content-Type": "application/json"})
            try:
                urllib.request.urlopen(req, timeout=60).read()
                return
            except urllib.error.HTTPError as e:
                last = f"{e.code} {e.read().decode(errors='replace')[:200]}"
            except Exception as e:
                last = repr(e)
            time.sleep(0.5)
        raise RuntimeError(f"export create failed: {last}")

    def wait_ready(self, timeout=90):
        if self.create:
            self.create_export(timeout)
            self.create = False
        end = time.time() + timeout
        while time.time() < end:
            if self.p.poll() is not None:
                raise RuntimeError(f"glidefs exited rc={self.p.returncode}")
            try:
                body = urllib.request.urlopen(f"http://127.0.0.1:{self.port}/api/exports", timeout=3).read().decode()
                if "/dev/ublk" in body:
                    j = json.loads(body)
                    self.dev = _find_device(j)
                    if self.dev and os.path.exists(self.dev):
                        self.check_transport()
                        return self.dev
            except Exception:
                pass
            time.sleep(0.1)
        raise RuntimeError("glidefs not ready in time")

    def check_transport(self):
        """The run must be what it says it is: the transport asked for, on a device with a volatile cache and FUA."""
        want = "zero-copy transport" if self.zc == "on" else "USER_COPY transport"
        txt = open(self.logfile, errors="replace").read()
        if want not in txt:
            raise RuntimeError(f"glidefs did not select the {want} (a stale ublk device?)")
        q = f"/sys/block/{os.path.basename(self.dev)}/queue"
        got = (open(f"{q}/fua").read().strip(), open(f"{q}/write_cache").read().strip())
        if got != ("1", "write back"):
            raise RuntimeError(f"ublk queue fua/write_cache = {got}, want ('1', 'write back')")

    def kill(self):
        if self.p.poll() is None:
            self.p.kill()
        self.p.wait()
        self.logf.close()
        sh([self.a.ublk_cleanup, "--filter", ""], check=False)  # serial: no sibling daemon's device to spare


def _find_device(j):
    if isinstance(j, dict):
        for k, v in j.items():
            if k == "device" and isinstance(v, str) and "/dev/ublk" in v:
                return v
            r = _find_device(v)
            if r:
                return r
    elif isinstance(j, list):
        for v in j:
            r = _find_device(v)
            if r:
                return r
    return None


# ---------------------------------------------------------------- record

class Events:
    """Global event order: every write start/ack and flush start/ack takes the next number under one lock; acks are
    marked in the dm-log in that same lock, so mark order == event order."""

    def __init__(self, dm):
        self.lock, self.n, self.rows, self.dm = threading.Lock(), 0, [], dm

    def start(self):
        with self.lock:
            self.n += 1
            return self.n

    def ack(self, row):
        with self.lock:
            self.n += 1
            row["ack"] = self.n
            self.rows.append(row)
            self.dm.mark(f"a{self.n}")
            return self.n


def driver(a, dev, ev, zc_threads):
    fd = os.open(dev, os.O_RDWR | os.O_DIRECT)
    fdf = os.open(dev, os.O_RDWR | os.O_DIRECT)  # the FUA writes go through AioFua with RWF_DSYNC
    T = a.threads
    done = threading.Event()
    errors = []

    def worker(t):
        rng = random.Random(a.seed * 1000 + t)
        buf = mmap.mmap(-1, BS)
        aio = AioFua(fdf)
        mine = [b for b in range(a.nblocks) if b % T == t]
        for _ in range(a.ops // T):
            r = rng.random()
            try:
                if r < 1 - a.p_flush - a.p_fua:
                    b = rng.choice(mine)
                    s = ev.start()
                    buf[:] = block_bytes(s, b, t)
                    assert os.pwrite(fd, buf, b * BS) == BS
                    ev.ack({"k": "w", "seq": s, "b": b, "fua": 0, "start": s})
                elif r < 1 - a.p_flush:
                    b = rng.choice(mine)
                    s = ev.start()
                    buf[:] = block_bytes(s, b, t)
                    aio.pwrite(buf, b * BS)
                    ev.ack({"k": "w", "seq": s, "b": b, "fua": 1, "start": s})
                else:
                    s = ev.start()
                    os.fsync(fd)
                    ev.ack({"k": "f", "start": s})
            except Exception as e:  # an I/O error is itself a finding
                errors.append(repr(e))
                return

    ths = [threading.Thread(target=worker, args=(t,)) for t in range(T)]
    t0 = time.time()
    for th in ths:
        th.start()
    for th in ths:
        th.join()
    os.close(fd), os.close(fdf)
    return time.time() - t0, errors


def watch(cmd, handler, stop):
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    stop.append(p)
    for line in p.stdout:
        handler(line.rstrip("\n"))


def record(a, zc):
    out = os.path.join(a.out, f"zc-{zc}")
    shutil.rmtree(out, ignore_errors=True)
    os.makedirs(out)
    teardown()
    shutil.rmtree(SHM, ignore_errors=True)
    os.makedirs(SHM)
    img, logimg = f"{SHM}/data.img", f"{SHM}/log.img"
    sh(["truncate", "-s", f"{a.fs_mb}M", img])
    sh(["truncate", "-s", "8G", logimg])
    d = sh(["losetup", "-f", "--show", img]).stdout.strip()
    l = sh(["losetup", "-f", "--show", logimg]).stdout.strip()
    sz = sh(["blockdev", "--getsz", d]).stdout.strip()
    sh(f"echo '0 {sz} log-writes {d} {l}' | dmsetup create {DM_NAME}")
    sh(["mkfs.ext4", "-q", "-F", "-E", "nodiscard", f"/dev/mapper/{DM_NAME}"])
    mnt = "/mnt/cr-rec"
    os.makedirs(mnt, exist_ok=True)
    sh(["mount", f"/dev/mapper/{DM_NAME}", mnt])
    cache = f"{mnt}/cache"
    os.makedirs(cache)
    dm = DM(DM_NAME)
    journal = f"{out}/s3journal"
    os.makedirs(journal)
    st = s3stub.State(mark=dm.mark, journal_dir=journal, delay=a.s3_delay_ms / 1000,
                       fault_rate=a.s3_fault_rate, fault_seed=a.seed)
    srv = s3stub.serve(st, 19500)
    g = Glidefs(a, "crash", cache, 19500, 19000, f"{out}/glidefs-record.log", zc, create=True)
    watchers = []
    try:
        dev = g.wait_ready()
        time.sleep(1.5)
        logtxt = open(f"{out}/glidefs-record.log", errors="replace").read()
        zc_seen = "zero-copy transport" in logtxt
        sh(["fsfreeze", "-f", mnt])
        dm.mark("base")
        sh(["cp", "--sparse=always", img, f"{out}/base.img"])
        sh(["fsfreeze", "-u", mnt])
        n3 = [0]

        def on_cache(line):
            # "<path> <EVENT>"; only the rotated file matters
            path, _, evn = line.rpartition(" ")
            if not path.endswith(".flushing"):
                return
            dm.mark("rotend" if "DELETE" in evn else "rot")  # active -> .flushing is a rename

        threading.Thread(target=watch, daemon=True, args=(
            ["inotifywait", "-m", "-q", "-e", "moved_to,delete", "--format", "%w%f %e", cache], on_cache, watchers)).start()
        time.sleep(0.5)

        ev = Events(dm)
        secs, errors = driver(a, dev, ev, a.threads)
        dm.mark("end")
        # The control: after a FLUSH acked once the workload ended, everything acked must read back. sync(2) is not
        # that FLUSH: with no filesystem on the device and no dirty page-cache pages it sends the device nothing, and a
        # volatile-cache device may lose the writes since the last FLUSH (the contract the oracle checks everywhere else).
        cfd = os.open(dev, os.O_RDWR | os.O_DIRECT)
        os.fsync(cfd)
        os.close(cfd)
        dm.mark("synced")
        meta = {"zc": zc, "zc_logged": zc_seen, "secs": secs, "ops": a.ops, "iops": a.ops / secs, "errors": errors,
                "nblocks": a.nblocks, "threads": a.threads, "seed": a.seed, "s3_ops": st.n,
                "flush_threshold": a.flush_threshold}
        json.dump(meta, open(f"{out}/record.json", "w"))
        with open(f"{out}/events.jsonl", "w") as f:
            for r in ev.rows:
                f.write(json.dumps(r) + "\n")
        print(f"[{zc}] recorded {a.ops} ops in {secs:.1f}s ({a.ops/secs:.0f}/s), s3 ops {st.n}, s3 faults {st.faults}, errors {len(errors)}", flush=True)
        if errors:
            # A driver error under faults is the daemon failing a write the oracle would then misjudge: stop, never print and go on.
            raise SystemExit(f"[{zc}] {len(errors)} recording errors, first: {errors[0]!r}")
    finally:
        for p in watchers:
            p.kill()
        g.kill()
        srv.shutdown()
        sh(["umount", mnt], check=False)
        sh(["dmsetup", "remove", DM_NAME], check=False)
        sh(["losetup", "-d", d], check=False)
        sh(["losetup", "-d", l], check=False)
    sh(["cp", "--sparse=always", logimg, f"{out}/log.img"])  # shutil.move would write the 8 GiB sparse file out dense
    os.unlink(logimg)
    shutil.rmtree(f"{SHM}/data.img", ignore_errors=True)
    return out


def teardown():
    """Leftovers of an earlier (killed) run: the mount, the dm device, the loop devices on our scratch files."""
    sh("umount -l /mnt/cr-rec 2>/dev/null; dmsetup remove crashlog 2>/dev/null; true", check=False)
    for line in sh(["losetup", "-a"], check=False).stdout.splitlines():
        if SHM + "/" in line:
            sh(["losetup", "-d", line.split(":")[0]], check=False)


# ---------------------------------------------------------------- oracle

class Oracle:
    def __init__(self, events):
        self.w = {}          # block -> [(seq, ack, fua)] in seq order
        self.flushes = []    # (ack, start)
        self.kind = {}       # ack event -> 'w'|'f'|'fua'
        for r in events:
            if r["k"] == "w":
                self.w.setdefault(r["b"], []).append((r["seq"], r["ack"], r["fua"]))
                self.kind[r["ack"]] = "fua" if r["fua"] else "w"
            else:
                self.flushes.append((r["ack"], r["start"]))
                self.kind[r["ack"]] = "f"
        for v in self.w.values():
            v.sort()
        self.flushes.sort()
        self.seqs = {b: {s for s, _, _ in v} for b, v in self.w.items()}

    def required(self, e, final=False):
        """block -> seq that must (or a later one) read back, given the acks up to event e.
        final: the control state (a clean sync after the run): every acked write must read back."""
        cover = 0
        for ack, start in self.flushes:
            if ack > e:
                break
            cover = max(cover, start)
        if final:
            cover = 1 << 62
        req = {}
        for b, v in self.w.items():
            r = 0
            for seq, ack, fua in v:
                if ack <= e and fua or ack < cover:
                    r = max(r, seq)
            if r:
                req[b] = r
        return req

    def check(self, got, e, final=False):
        """got: block -> decoded. -> list of violations"""
        req = self.required(e, final)
        bad = []
        for b, d in got.items():
            need = req.get(b, 0)
            if d[0] == "bad":
                bad.append({"block": b, "need": need, "got": f"corrupt({d[1]})"})
            elif d[0] == "zero":
                if need:
                    bad.append({"block": b, "need": need, "got": "zero"})
            else:
                _, seq, blk = d
                if blk != b or seq not in self.seqs.get(b, ()):
                    bad.append({"block": b, "need": need, "got": f"foreign(seq={seq},blk={blk})"})
                elif seq < need:
                    bad.append({"block": b, "need": need, "got": f"stale(seq={seq})"})
        return bad


# ---------------------------------------------------------------- replay

def choose_points(a, entries, base_i, end_i, orc, rng):
    marks = {i: e[5] for i, e in enumerate(entries) if e[2] & LOG_MARK}
    strong, windows, win = [], [], None
    rot = None
    for i in range(base_i + 1, end_i):
        nm = marks.get(i)
        if nm == "rot":
            rot = i
        elif nm == "rotend":
            if rot is not None:
                windows.append((rot, i))
            rot = None
        elif nm and nm[0] == "a" and orc.kind.get(int(nm[1:])) in ("f", "fua"):
            strong.append(i)
    in_win = [i for i in strong if any(lo <= i <= hi for lo, hi in windows)]
    win_raw = []
    for lo, hi in windows:
        win_raw += [i for i in range(lo, hi + 1) if entries[i][4] and not entries[i][2] & LOG_MARK]
    raw = [i for i in range(base_i + 1, end_i) if entries[i][4] and not entries[i][2] & LOG_MARK]
    n = a.points
    pts = set()
    def take(pool, k):
        pool = list(pool)
        rng.shuffle(pool)
        pts.update(pool[:k])
    take(strong, n * 3 // 10)
    take(in_win, n * 3 // 10)
    take(win_raw, n * 2 // 10)
    take(raw, n - len(pts))
    return sorted(pts), len(windows)


def replay(a, zc):
    out = os.path.join(a.out, f"zc-{zc}")  # a.out is the scenario's directory
    rng = random.Random(a.seed)
    entries = parse_log(f"{out}/log.img")
    events = [json.loads(l) for l in open(f"{out}/events.jsonl")]
    orc = Oracle(events)
    base_i = next(i for i, e in enumerate(entries) if e[5] == "base")
    end_i = next(i for i, e in enumerate(entries) if e[5] == "end")
    synced_i = next(i for i, e in enumerate(entries) if e[5] == "synced")
    ack_idx = [(i, int(e[5][1:])) for i, e in enumerate(entries) if e[2] & LOG_MARK and e[5][0] == "a" and e[5][1:].isdigit()
               and base_i < i < end_i]
    ack_pos = [i for i, _ in ack_idx]
    s3_pos = [i for i, e in enumerate(entries) if e[2] & LOG_MARK and e[5].startswith("s3:")]
    flush_pos = [i for i, e in enumerate(entries) if e[2] & LOG_FLUSH]
    rot_marks = [(i, e[5]) for i, e in enumerate(entries) if e[2] & LOG_MARK and e[5] in ("rot", "rotend")]
    pts, nwin = choose_points(a, entries, base_i, end_i, orc, rng)
    jobs = []
    for p in pts:
        for pol in a.policies.split(","):
            jobs.append((p, pol))
    lfd = os.open(f"{out}/log.img", os.O_RDONLY)
    cuts = [i for i in wal_cuts(entries, lambda off, n: os.pread(lfd, n, off)) if base_i < i < end_i]
    rng.shuffle(cuts)
    jobs += [(p, "all") for p in cuts[:max(8, a.points // 4)]]
    jobs.append((synced_i, "min"))   # the control
    jobs.sort()
    print(f"[{zc}] log: {len(entries)} entries, {nwin} rotation windows, {len(pts)} points, {len(cuts)} WAL cuts, {len(jobs)} crash states", flush=True)

    bimg = f"{SHM}/B.img"
    shutil.rmtree(SHM, ignore_errors=True)
    os.makedirs(SHM)
    sh(["cp", "--sparse=always", f"{out}/base.img", bimg])
    bfd = os.open(bimg, os.O_RDWR)
    bpos = [base_i + 1]

    def apply(fd, i):
        sector, nr, flags, off, dlen, _ = entries[i]
        if flags & (LOG_MARK | LOG_DISCARD) or not dlen:
            return
        os.pwrite(fd, os.pread(lfd, dlen, off), sector * 512)

    slots = [threading.Semaphore(0)]
    free = []
    free_lock = threading.Condition()
    for k in range(1):  # one verification at a time: daemons would recover each other's QUIESCED ublk device (same export name)
        free.append(k)
    results = []
    res_lock = threading.Lock()
    start_lock = threading.Lock()
    ex = cf.ThreadPoolExecutor(1)
    futs = []
    t0 = time.time()

    def verify(k, p, pol, slot_img, jobno):
        t1 = time.time()
        res = {"entry": p, "policy": pol, "slot": k}
        mnt = f"/mnt/cr-s{k}"
        lo = None
        g = None
        srv = None
        e = max([ev for pos, ev in ack_idx if pos <= p], default=0)
        if p == synced_i:
            e = 1 << 62
        res["oracle_event"] = e
        try:
            sh([a.ublk_cleanup], check=False)
            lo = sh(["losetup", "-f", "--show", slot_img]).stdout.strip()
            os.makedirs(mnt, exist_ok=True)
            r = sh(["mount", lo, mnt], check=False)
            if r.returncode:
                # Every crash point is after the base image (a made fs), and ext4 replays its journal on any prefix the device
                # was guaranteed to hold: an fs that will not mount is a filesystem lost at the cut, not a harness fault.
                res.update(verdict="FAIL", why="fs mount failed: " + r.stderr.strip()[-200:], log=None)
                return res
            cut = bisect.bisect_left(s3_pos, p)
            st = s3stub.State()
            st.apply_journal(f"{out}/s3journal", cut)
            srv = s3stub.serve(st, 19600 + k)
            res["s3_ops"] = cut
            # no leftovers of an earlier run may change what this one sees
            logp = f"{a.out}/zc-{zc}/glidefs-replay-{jobno}.log"
            g = Glidefs(a, "crash", f"{mnt}/cache", 19600 + k, 19100 + k, logp, zc, boot=new_boot(f"{SHM}/boot_id"))
            try:
                g.wait_ready()
            except Exception as ex_:
                res.update(verdict="RECOVERY_FAIL", why=str(ex_), log=logp)
                return res
            res["recovery_s"] = round(time.time() - t1, 2)
            fd = os.open(g.dev, os.O_RDONLY | os.O_DIRECT)
            buf = mmap.mmap(-1, 1 << 20)
            got = {}
            for blk0 in range(0, a.nblocks, 256):
                n = min(256, a.nblocks - blk0)
                m = os.preadv(fd, [memoryview(buf)[: n * BS]], blk0 * BS)
                if m != n * BS:
                    res.update(verdict="RECOVERY_FAIL", why=f"short read {m}", log=logp)
                    return res
                for j in range(n):
                    got[blk0 + j] = decode_block(bytes(buf[j * BS:(j + 1) * BS]))
            os.close(fd)
            bad = orc.check(got, e, final=(p == synced_i))
            if bad:
                res.update(verdict="FAIL", missing=len(bad), log=logp)
                res["trace"] = trace(orc, events, bad[:8], e, entries, p, pol, rot_marks)
                with open(f"{out}/fail-{p}-{pol}.json", "w") as tf:
                    json.dump({**{k_: v_ for k_, v_ in res.items() if k_ != "trace"}, **res["trace"]}, tf, indent=1)
            else:
                res["verdict"] = "PASS"
                os.unlink(logp)
        except Exception as ex_:
            res.update(verdict="INVALID", why=repr(ex_))
        finally:
            if g:
                g.kill()
            if srv:
                srv.shutdown()
                srv.server_close()
            sh(["umount", "-l", mnt], check=False)
            if lo:
                sh(["losetup", "-d", lo], check=False)
            os.unlink(slot_img) if os.path.exists(slot_img) else None
            res["secs"] = round(time.time() - t1, 2)
        return res

    def done(f):
        r = f.result()
        with res_lock:
            results.append(r)
            with open(f"{out}/results.jsonl", "a") as rf:
                rf.write(json.dumps(r) + "\n")
            print(f"[{zc}] {len(results)}/{len(jobs)} entry={r['entry']} {r['policy']:>10} {r['verdict']}"
                  + (f" missing={r.get('missing')}" if r["verdict"] == "FAIL" else "")
                  + (f" ({r.get('why','')[:80]})" if r["verdict"] in ("INVALID", "RECOVERY_FAIL") or r.get("why") else "")
                  + f" {r['secs']}s", flush=True)
        with free_lock:
            free.append(r["slot"])
            free_lock.notify()

    open(f"{out}/results.jsonl", "w").close()
    for jobno, (p, pol) in enumerate(jobs):
        bar = max([i for i in flush_pos if i <= p], default=base_i)
        bar = max(bar, base_i + 1)
        while bpos[0] < bar:
            apply(bfd, bpos[0])
            bpos[0] += 1
        with free_lock:
            while not free:
                free_lock.wait()
            k = free.pop()
        slot_img = f"{SHM}/slot{k}.img"
        sh(["cp", "--sparse=always", bimg, slot_img])
        sfd = os.open(slot_img, os.O_RDWR)
        # dm-log-writes sinks a write that completed but was not flushed to the log position of the next flush, so the
        # prefix [0, p] is already the minimal state: what the device was guaranteed to hold at p. `min` is that
        # (before the last FLUSH entry everything; after it only the FUA writes). `rand` also persists a random half of
        # the rest of the epoch, including writes the log placed after p: a legal reordering within one flush epoch
        # (the oracle asks no more of it than of `min`, so it can only find more), up to the first FUA write after p (`rand_end`).
        nxt = bisect.bisect_right(flush_pos, p)
        epoch_end = flush_pos[nxt] if nxt < len(flush_pos) else p
        r = random.Random(f"{a.seed}:{p}:{pol}")
        for i in range(bar, rand_end(entries, p, epoch_end) + 1):
            fl = entries[i][2]
            if fl & (LOG_MARK | LOG_DISCARD) or not entries[i][4]:
                continue
            if (i <= p and (fl & LOG_FUA or pol == "all")) or (pol == "rand" and r.random() < 0.5):
                apply(sfd, i)
        os.close(sfd)
        f = ex.submit(verify, k, p, pol, slot_img, jobno)
        f.add_done_callback(done)
        futs.append(f)
    cf.wait(futs)
    ex.shutdown()
    summ = {v: sum(1 for r in results if r["verdict"] == v) for v in ("PASS", "FAIL", "RECOVERY_FAIL", "INVALID")}
    summ.update(zc=zc, states=len(jobs), points=len(pts), rotation_windows=nwin, wall_s=round(time.time() - t0),
                fail_in_rotation_window=sum(1 for r in results if r["verdict"] == "FAIL" and r.get("trace", {}).get("inside_rotation_window")),
                control=next((r["verdict"] for r in results if r["entry"] == synced_i), "missing"))
    json.dump(summ, open(f"{out}/summary.json", "w"), indent=1)
    print(f"[{zc}] SUMMARY {json.dumps(summ)}", flush=True)
    return summ


def trace(orc, events, bad, e, entries, p, pol, rot_marks):
    """The minimal story of a FAIL: the crash point, and for each failing block the write that had to survive, what
    made it durable (a FUA ack, or an acked FLUSH issued after the write's ack), and what read back."""
    k = bisect.bisect_right([i for i, _ in rot_marks], p)
    in_window = k > 0 and rot_marks[k - 1][1] == "rot"
    marks_before = [e_[5] for e_ in entries[max(0, p - 400):p + 1] if e_[2] & LOG_MARK][-4:]
    flushes = [(ack, start) for ack, start in orc.flushes if ack <= e]
    blocks = []
    for b in bad:
        need = b["need"]
        w = next(((s_, ack, fua) for s_, ack, fua in orc.w.get(b["block"], []) if s_ == need), None)
        by = None
        if w and w[2]:
            by = f"FUA write acked at event {w[1]}"
        elif w:
            f = next(((a_, s_) for a_, s_ in flushes if s_ > w[1]), None)
            by = f"FLUSH issued at event {f[1]}, acked at {f[0]} (the write was acked at {w[1]})" if f else None
        blocks.append({**b, "write": {"seq": need, "fua": bool(w and w[2]), "acked_at": w[1] if w else None}, "durable_by": by})
    return {"crash_entry": p, "policy": pol, "oracle_event": e, "inside_rotation_window": in_window,
            "last_marks_before_crash": marks_before, "failing_blocks_shown": len(blocks), "blocks": blocks}


# ---------------------------------------------------------------- main

# What each scenario isolates (README): `mixed` is the claim itself; the others attribute a FAIL.
SCENARIOS = {
    "mixed": {},                                                              # writes + FUA + FLUSH, rotation on
    "flush": {"p_fua": 0.0},                                                  # no FUA: FLUSH coverage across a rotation (D-1)
    "norot": {"flush_threshold": 1_000_000},                                  # mixed, rotation never fires: D-1's control
    "flushnorot": {"p_fua": 0.0, "flush_threshold": 1_000_000},               # FLUSH only, no rotation: must pass (zero-copy too)
    "fua": {"p_flush": 0.0, "p_fua": 0.5, "flush_threshold": 1_000_000},      # FUA only, no rotation (D-2)
}


def bad_states(summaries):
    """States that fail the run: FAIL, RECOVERY_FAIL and INVALID (a state the oracle could not judge is not a pass)."""
    return sum(s["FAIL"] + s["RECOVERY_FAIL"] + s["INVALID"] for s in summaries)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["run", "record", "replay"])
    ap.add_argument("--glidefs", required=True)
    ap.add_argument("--ublk-cleanup", dest="ublk_cleanup", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--scenarios", default="mixed,flush,norot,flushnorot,fua", help="comma list of " + "|".join(SCENARIOS))
    ap.add_argument("--zc", default="on,off", help="comma list of on|off")
    ap.add_argument("--ops", type=int, default=30000)
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--nblocks", type=int, default=16384)
    ap.add_argument("--p-flush", dest="p_flush", type=float, default=0.15)
    ap.add_argument("--p-fua", dest="p_fua", type=float, default=0.10)
    ap.add_argument("--flush-threshold", dest="flush_threshold", type=int, default=64,
                    help="dirty blocks that trigger a rotation + pack upload")
    ap.add_argument("--s3-delay-ms", dest="s3_delay_ms", type=float, default=10,
                    help="delay the stub adds to every PUT while recording (widens the rotation->upload window)")
    ap.add_argument("--s3-fault-rate", dest="s3_fault_rate", type=float, default=0.0,
                    help="fraction of S3 requests the stub answers 503 SlowDown (seeded; no effect on the store)")
    ap.add_argument("--fs-mb", dest="fs_mb", type=int, default=2048)
    ap.add_argument("--points", type=int, default=100)
    ap.add_argument("--policies", default="min,rand",
                    help="min: the log prefix (what the device was guaranteed to hold); rand: min plus a random half of the rest of its flush epoch (`all`, every write logged by the point, is run at the WAL's cuts)")
    ap.add_argument("--seed", type=int, default=1)
    a = ap.parse_args()
    a.out = os.path.abspath(a.out)
    os.makedirs(a.out, exist_ok=True)
    if os.geteuid():
        sys.exit("needs root")
    sh("modprobe dm_log_writes; modprobe ublk_drv", check=False)
    sh([a.ublk_cleanup], check=False)  # devices an earlier run left QUIESCED
    summaries = []
    for sc in a.scenarios.split(","):
        sa = argparse.Namespace(**vars(a))
        sa.out = os.path.join(a.out, sc)
        os.makedirs(sa.out, exist_ok=True)
        for k, v in SCENARIOS[sc].items():
            setattr(sa, k, v)
        for zc in a.zc.split(","):
            if a.cmd in ("run", "record"):
                record(sa, zc)
            if a.cmd in ("run", "replay"):
                r = replay(sa, zc)
                r["scenario"] = sc
                summaries.append(r)
    json.dump(summaries, open(f"{a.out}/summary.json", "w"), indent=1)
    # INVALID is a harness fault (the oracle could not judge the state): it fails the run, so an all-INVALID run never passes.
    bad = bad_states(summaries)
    print("== scenario zc states PASS FAIL RECOVERY_FAIL INVALID control")
    for s in summaries:
        print(f"== {s['scenario']:6} {s['zc']:3} {s['states']:5} {s['PASS']:5} {s['FAIL']:5} {s['RECOVERY_FAIL']:5} {s['INVALID']:5} {s['control']}")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
