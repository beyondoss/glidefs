#!/usr/bin/env python3
"""
Same-harness fio baseline for GlideFS I/O-path PRs. Runs ON the bench host against a local glidefs daemon
(see perf-baseline-aws.sh, which provisions the host and calls this once per transport).

Reuses scripts/ublk_bench.py for the export API (create_export / delete_export, flush_mode=manual, purge teardown).
One fresh export per job; RUNS fio runs per job; one TSV row per run (job, op, p50/p95 completion latency, iops, bw).

  perf_baseline.py --transport ublk --mode zc|copy --runs 30 --runtime 8 --out raw.tsv
"""
import argparse, json, os, subprocess, sys, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ublk_bench as ub  # noqa: E402

# name -> (fio args, ops reported, prefill bytes). Every job: io_uring, direct, iodepth 32, one job, same region (first 1 GiB).
COMMON = ["--ioengine=io_uring", "--direct=1", "--numjobs=1", "--time_based=1", "--group_reporting=1",
          "--percentile_list=50:95:99", "--output-format=json", "--offset=0"]
JOBS = {
    "randwrite_4k_fsync32": (["--rw=randwrite", "--bs=4k", "--iodepth=32", "--fsync=32", "--size=1G"], ["write"], 0),
    "randwrite_4k_dsync":   (["--rw=randwrite", "--bs=4k", "--iodepth=32", "--sync=dsync", "--size=1G"], ["write"], 0),
    "seqwrite_128k":        (["--rw=write", "--bs=128k", "--iodepth=32", "--size=1G"], ["write"], 0),
    "mixed_4k_70r30w":      (["--rw=randrw", "--rwmixread=70", "--bs=4k", "--iodepth=32", "--size=1G"], ["read", "write"], 1 << 30),
    "randread_4k_cached":   (["--rw=randread", "--bs=4k", "--iodepth=32", "--size=256M"], ["read"], 256 << 20),
}
HDR = ["mode", "job", "run", "op", "lat_p50_us", "lat_p95_us", "lat_p99_us", "iops", "bw_MBps", "sync_p50_us", "sync_p95_us"]


def fio(dev, args, runtime, ramp):
    cmd = ["sudo", "fio", "--name=b", f"--filename={dev}", f"--runtime={runtime}", f"--ramp_time={ramp}", *COMMON, *args]
    p = subprocess.run(cmd, capture_output=True, timeout=runtime + ramp + 120)
    if p.returncode:
        raise RuntimeError(f"fio rc={p.returncode} {p.stderr[:400]!r} {p.stdout[:400]!r}")
    s = p.stdout.decode()
    return json.loads(s[s.index("{"):])["jobs"][0]


def prefill(dev, nbytes):
    subprocess.run(["sudo", "fio", "--name=fill", f"--filename={dev}", "--direct=1", "--ioengine=io_uring", "--rw=write", "--bs=1M",
                    "--iodepth=16", f"--size={nbytes}", "--output-format=json"], check=True, capture_output=True, timeout=600)


def row(mode, job, run, op, j):
    o = j[op]
    pc = o["clat_ns"]["percentile"]
    sp = (j.get("sync") or {}).get("lat_ns", {}).get("percentile", {})
    f = lambda d, k: f"{d[k] / 1e3:.1f}" if k in d else ""
    return [mode, job, str(run), op, f(pc, "50.000000"), f(pc, "95.000000"), f(pc, "99.000000"),
            f"{o['iops']:.0f}", f"{o['bw_bytes'] / 1e6:.2f}", f(sp, "50.000000"), f(sp, "95.000000")]


def daemon_start(binary, mode, cfg, log):
    """A fresh daemon on a wiped cache dir; returns when /health/ready answers."""
    subprocess.run("sudo rm -rf /var/cache/glidefs-bench/*", shell=True, check=True)
    envs = ["GLIDEFS_FORCE_USER_COPY=1"] if mode == "copy" else []
    p = subprocess.Popen(["sudo", "env", *envs, "RUST_LOG=info", binary, "run", "-c", cfg], stdout=open(log, "a"), stderr=subprocess.STDOUT)
    for _ in range(120):
        if subprocess.run(["curl", "-sf", ub.API_DEFAULT + "/health/ready"], capture_output=True).returncode == 0:
            return p
        time.sleep(1)
    raise RuntimeError(f"daemon {binary} not ready, see {log}")


def daemon_stop(binary, p):
    subprocess.run(["sudo", "pkill", "-x", os.path.basename(binary)])
    p.wait(timeout=60)
    time.sleep(2)


def ab(a, out):
    """A/B on one host: per run, each ref in turn (A B A B ...) gets a fresh daemon, a fresh export and one fio run. Rows are labelled
    <mode>@<label> and written for both refs together, so a pair is either complete or absent."""
    refs = [x.split("=", 1) for x in a.ab.split(",")]  # label=binary
    log = os.path.expanduser(f"~/out/daemon-{a.mode}.log")
    for job in a.jobs.split(","):
        args, ops, fill = JOBS[job]
        for r in range(a.runs):
            rows = []
            for label, binary in refs:
                d = daemon_start(binary, a.mode, a.config, log)
                name = f"bench-{job.replace('_', '-')}"
                try:
                    dev = ub.create_export(a.api, name, a.transport, a.size_gb)["device"]
                    try:
                        if fill:
                            prefill(dev, fill)
                        fio(dev, args, 3, 1)
                        j = fio(dev, args, a.runtime, a.ramp)
                    finally:
                        ub.delete_export(a.api, name)
                finally:
                    daemon_stop(binary, d)
                rows += ["\t".join(row(f"{a.mode}@{label}", job, r, op, j)) + "\n" for op in ops]
            out.write("".join(rows)); out.flush()
        print(f"# {a.mode} {job}: {a.runs} pairs", file=sys.stderr, flush=True)


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--api", default=ub.API_DEFAULT)
    a.add_argument("--transport", default="ublk")
    a.add_argument("--mode", required=True, help="label for the TSV (zc | copy)")
    a.add_argument("--runs", type=int, default=30)
    a.add_argument("--runtime", type=int, default=8)
    a.add_argument("--ramp", type=int, default=2)
    a.add_argument("--jobs", default=",".join(JOBS))
    a.add_argument("--out", required=True)
    a.add_argument("--size-gb", type=int, default=4)
    a.add_argument("--ab", help="label=binary,label=binary: interleave these daemons run by run on this host (daemons managed here)")
    a.add_argument("--config", default="scripts/multi-device-bench.toml")
    a = a.parse_args()
    out = open(a.out, "a")
    if out.tell() == 0:
        out.write("\t".join(HDR) + "\n")
    if a.ab:
        return ab(a, out)
    for job in a.jobs.split(","):
        args, ops, fill = JOBS[job]
        name = f"bench-{job.replace('_', '-')}"
        e = ub.create_export(a.api, name, a.transport, a.size_gb)
        dev = e["device"]
        try:
            if fill:
                prefill(dev, fill)
            fio(dev, args, 3, 1)  # untimed warm pass: first-touch of the region, the first io_uring ring
            for r in range(a.runs):
                j = fio(dev, args, a.runtime, a.ramp)
                for op in ops:
                    out.write("\t".join(row(a.mode, job, r, op, j)) + "\n")
                out.flush()
            print(f"# {a.mode} {job}: {a.runs} runs", file=sys.stderr, flush=True)
        finally:
            ub.delete_export(a.api, name)


if __name__ == "__main__":
    main()
