#!/usr/bin/env python3
"""raw per-run TSV -> per (mode, job, op) summary: median/p95-spread across runs. usage: perf_summarize.py raw.tsv > summary.tsv"""
import csv, statistics as st, sys
from collections import defaultdict

def pct(xs, p):
    xs = sorted(xs); k = (len(xs) - 1) * p; lo = int(k); hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)

g = defaultdict(list)
for r in csv.DictReader(open(sys.argv[1]), delimiter="\t"):
    g[(r["mode"], r["job"], r["op"])].append(r)
cols = ["mode", "job", "op", "n", "lat_p50_us", "lat_p95_us", "lat_p95_us_run_p95", "lat_p95_us_run_cv_pct",
        "iops_p50", "iops_stdev", "iops_cv_pct", "bw_MBps_p50", "sync_p50_us", "sync_p95_us"]
print("\t".join(cols))
for (m, j, op), rs in sorted(g.items()):
    v = lambda k: [float(x[k]) for x in rs if x[k] != ""]
    p50, p95, iops, bw = v("lat_p50_us"), v("lat_p95_us"), v("iops"), v("bw_MBps")
    sd = lambda xs: st.stdev(xs) if len(xs) > 1 else 0.0
    cv = lambda xs: 100 * sd(xs) / st.mean(xs) if xs and st.mean(xs) else 0.0
    s50, s95 = v("sync_p50_us"), v("sync_p95_us")
    print("\t".join([m, j, op, str(len(rs)), f"{st.median(p50):.1f}", f"{st.median(p95):.1f}", f"{pct(p95, .95):.1f}", f"{cv(p95):.1f}",
                     f"{st.median(iops):.0f}", f"{sd(iops):.0f}", f"{cv(iops):.1f}", f"{st.median(bw):.1f}",
                     f"{st.median(s50):.1f}" if s50 else "", f"{st.median(s95):.1f}" if s95 else ""]))
