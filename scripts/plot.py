"""Makes the graphs and the summary table from results/*.csv.

For every run it saves plots/<run>.png with three panels:
  1. read latency distribution
  2. write latency distribution
  3. time between reading and writing the same key
It also writes plots/summary.csv and plots/summary_p99.png (comparison across configs).

Usage: python3 scripts/plot.py
"""
import glob
import os
import re

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

os.makedirs("plots", exist_ok=True)
rows = []

for path in sorted(glob.glob("results/*.csv")):
    name = os.path.splitext(os.path.basename(path))[0]
    m = re.match(r"(lf|leaderless)_W(\d)R(\d)_writes([\d.]+)", name)
    if not m:
        continue
    mode, w, r, wr = m.group(1), m.group(2), m.group(3), float(m.group(4))
    df = pd.read_csv(path)
    reads, writes = df[df.op == "read"], df[df.op == "write"]
    replica_reads = reads[~reads.primary]

    fig, ax = plt.subplots(1, 3, figsize=(16, 4.2))
    for a, sub, title in ((ax[0], reads, "Read latency"), (ax[1], writes, "Write latency")):
        if len(sub):
            a.hist(sub.latency_ms, bins=40, color="#4C72B0")
            a.set_yscale("log")  # log scale makes the long tail visible
            for q, ls in ((0.5, "--"), (0.99, ":")):
                v = sub.latency_ms.quantile(q)
                a.axvline(v, color="black", ls=ls, label=f"p{int(q*100)} = {v:.0f} ms")
            a.legend()
        a.set_title(f"{title} (n={len(sub)})")
        a.set_xlabel("latency (ms)")
        a.set_ylabel("count (log)")
    iv = df[df.interval_ms >= 0].interval_ms
    if len(iv):
        ax[2].hist(iv.clip(upper=iv.quantile(0.99)), bins=40, color="#55A868")
        ax[2].axvline(iv.median(), color="black", ls="--", label=f"median = {iv.median():.0f} ms")
        ax[2].legend()
    ax[2].set_title("Time between read and write of the same key")
    ax[2].set_xlabel("interval (ms, clipped at p99)")
    ax[2].set_ylabel("count")
    label = "Leader-Follower" if mode == "lf" else "Leaderless"
    fig.suptitle(f"{label}  W={w} R={r}  writes={wr:.0%}")
    fig.tight_layout()
    fig.savefig(f"plots/{name}.png", dpi=120)
    plt.close(fig)

    def q(s, p):
        return round(s.quantile(p), 1) if len(s) else None

    rows.append({
        "config": f"{label} W{w}R{r}", "writes": wr,
        "read_p50": q(reads.latency_ms, .5), "read_p95": q(reads.latency_ms, .95), "read_p99": q(reads.latency_ms, .99),
        "write_p50": q(writes.latency_ms, .5), "write_p95": q(writes.latency_ms, .95), "write_p99": q(writes.latency_ms, .99),
        "replica_reads": len(replica_reads), "stale_reads": int(replica_reads.stale.sum()),
        "stale_acked": int(replica_reads.stale_acked.sum()),
        "stale_pct": round(100 * replica_reads.stale.mean(), 1) if len(replica_reads) else 0.0,
        "errors": int((~df.status.isin([200, 201, 404])).sum()),
        "median_interval_ms": round(iv.median(), 1) if len(iv) else None,
    })

summary = pd.DataFrame(rows)
summary.to_csv("plots/summary.csv", index=False)
print(summary.to_string(index=False))

if len(summary):
    fig, ax = plt.subplots(1, 3, figsize=(16, 4.2))
    for a, col, title in ((ax[0], "read_p99", "Read p99 (ms)"), (ax[1], "write_p99", "Write p99 (ms)"), (ax[2], "stale_pct", "Stale replica reads (%)")):
        summary.pivot(index="writes", columns="config", values=col).plot(kind="bar", ax=a)
        a.set_title(title)
        a.set_xlabel("write fraction")
    fig.tight_layout()
    fig.savefig("plots/summary_p99.png", dpi=120)
    print("saved plots/*.png and plots/summary.csv")
