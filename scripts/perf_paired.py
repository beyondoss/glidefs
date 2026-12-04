#!/usr/bin/env python3
"""Paired A/B from an --ab raw TSV (modes <m>@A, <m>@B): per (mode, job, op, metric), the median of the per-pair ratio B/A and a 95% CI
(bootstrap of that median over the pairs, 10000 resamples, fixed seed). iops: <1 is a regression; latency: >1 is.
usage: perf_paired.py raw.tsv A B > paired.tsv"""
import csv, random, statistics as st, sys
from collections import defaultdict

raw, A, B = sys.argv[1:4]
g = defaultdict(dict)
for r in csv.DictReader(open(raw), delimiter="\t"):
    m, _, lab = r["mode"].partition("@")
    g[(m, r["job"], r["op"], int(r["run"]))][lab] = r
by = defaultdict(list)
for (m, j, op, run), d in sorted(g.items()):
    if A in d and B in d:
        by[(m, j, op)].append((d[A], d[B]))
rnd = random.Random(1)
print("\t".join(["mode", "job", "op", "pairs", "metric", "A_median", "B_median", "ratio_B_over_A", "ci95_lo", "ci95_hi", "excludes_1"]))
for (m, j, op), ps in sorted(by.items()):
    for k in ["iops", "lat_p50_us", "lat_p95_us", "sync_p50_us", "sync_p95_us"]:
        q = [(float(a[k]), float(b[k])) for a, b in ps if a[k] != "" and b[k] != "" and float(a[k]) > 0]
        if not q:
            continue
        ra = [b / a for a, b in q]
        meds = sorted(st.median(rnd.choices(ra, k=len(ra))) for _ in range(10000))
        lo, hi = meds[250], meds[9749]
        print("\t".join([m, j, op, str(len(q)), k, f"{st.median(a for a, _ in q):.1f}", f"{st.median(b for _, b in q):.1f}",
                         f"{st.median(ra):.4f}", f"{lo:.4f}", f"{hi:.4f}", "yes" if lo > 1 or hi < 1 else "no"]))
