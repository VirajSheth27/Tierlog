#!/usr/bin/env python3
"""Draw report charts and a summary table from results/.

    python3 experiments/charts.py            # uses the newest run of each experiment
    python3 experiments/charts.py --all-runs # (E3) pools every e3 run

Writes results/charts/*.png and results/summary.md. Needs matplotlib.
"""
import csv
import glob
import json
import os
import statistics
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
RES = os.path.join(ROOT, "results")
OUT = os.path.join(RES, "charts")
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"   # validated categorical slots 1-3
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
EBS_GB_MONTH, S3_GB_MONTH = 0.08, 0.023                 # us-east-1 list prices (gp3, S3 Standard)

plt.rcParams.update({
    "text.parse_math": False,
    "figure.dpi": 150, "savefig.dpi": 150, "font.size": 9.5, "axes.edgecolor": "#bbbbbb",
    "axes.labelcolor": INK, "xtick.color": INK2, "ytick.color": INK2, "axes.titlesize": 11,
    "axes.titleweight": "bold", "axes.titlecolor": INK, "axes.grid": True, "grid.color": GRID,
    "axes.axisbelow": True, "axes.spines.top": False, "axes.spines.right": False,
    "legend.frameon": False, "lines.linewidth": 2,
})

summary = []


def latest(exp):
    runs = sorted(glob.glob(os.path.join(RES, exp, "*")))
    runs = [r for r in runs if os.path.isdir(r)]
    return runs[-1] if runs else None


def load(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def save(fig, name):
    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, name)
    fig.tight_layout()
    fig.savefig(p, facecolor="white")
    plt.close(fig)
    print("wrote", os.path.relpath(p, ROOT))


def verdict(v):
    if not v:
        return "not run"
    return ("PASS" if v["pass"] else "FAIL") + f" ({v['missing_acked']} lost / {v['acked']:,} acked, {v['duplicate_records']} dup)"


def gb(b):
    return b / 1e9


# ---------------------------------------------------------------- E1
def e1():
    d = latest("e1")
    if not d:
        return
    fig, (a, b) = plt.subplots(1, 2, figsize=(9, 3.4))
    rows = []
    for ax, prefix, xs, title, xlabel in [
        (a, "partitions", [1, 3, 6, 12], "More partitions (3 brokers, rf=3, acks=all)", "partitions"),
        (b, "brokers", [1, 3, 6], "More brokers (12 partitions, rf=1, acks=1)", "brokers"),
    ]:
        pts = [(x, load(os.path.join(d, f"{prefix}-{x}", "summary.json"))) for x in xs]
        pts = [(x, s) for x, s in pts if s]
        if not pts:
            continue
        x = [p[0] for p in pts]
        y = [p[1]["acked_per_s"] / 1000 for p in pts]
        ax.plot(x, y, color=BLUE, marker="o", markersize=6)
        for xi, yi in zip(x, y):
            ax.annotate(f"{yi:.1f}k", (xi, yi), textcoords="offset points", xytext=(0, 7), ha="center", color=INK, fontsize=8.5)
        ax.set_xticks(x)
        ax.set_ylim(0, max(y) * 1.25)
        ax.set_title(title, loc="left", fontsize=10)
        ax.set_xlabel(xlabel)
        ax.set_ylabel("acknowledged records/s (thousands)")
        for xi, s in pts:
            rows.append(f"| {prefix} = {xi} | {s['acked_per_s']:,.0f} | {s['acked_mb_per_s']:.1f} | {s['latency']['p50_ms']:.1f} | {s['latency']['p99_ms']:.1f} |")
    save(fig, "e1_scaling.png")
    summary.append("## E1 Scaling\n\n| Setup | records/s | MB/s | p50 ms | p99 ms |\n|---|---|---|---|---|\n" + "\n".join(rows))


# ---------------------------------------------------------------- E2
def e2():
    d = latest("e2")
    if not d:
        return
    fig, ax = plt.subplots(figsize=(9, 3.4))
    rows = []
    for acks, color, label in [("1", ORANGE, "acks=1 (leader only)"), ("all", BLUE, "acks=all (every in-sync replica)")]:
        pts = []
        for p in sorted(glob.glob(os.path.join(d, f"latency-acks{acks}-rate*", "summary.json"))):
            s = load(p)
            if s:
                pts.append((s["target_rate_per_s"], s))
        pts.sort(key=lambda t: t[0])
        if not pts:
            continue
        x = [p[0] / 1000 for p in pts]
        ax.plot(x, [p[1]["latency"]["p99_ms"] for p in pts], color=color, marker="o", markersize=6, label=f"{label}, p99")
        ax.plot(x, [p[1]["latency"]["p50_ms"] for p in pts], color=color, marker="o", markersize=6, linestyle="--", label=f"{label}, p50")
        for r, s in pts:
            rows.append(f"| {acks} | {r:,.0f} | {s['acked_per_s']:,.0f} | {s['latency']['p50_ms']:.1f} | {s['latency']['p99_ms']:.1f} |")
    ax.set_xlabel("offered load (thousand records/s)")
    ax.set_ylabel("send → ack latency (ms)")
    ax.set_title("Safety costs latency: acks=all vs. acks=1", loc="left")
    ax.legend(fontsize=8, loc="upper left", bbox_to_anchor=(1.01, 1.0))
    save(fig, "e2_acks_latency.png")
    crash = []
    for acks in ("1", "all"):
        for v in sorted(glob.glob(os.path.join(d, f"crash-acks{acks}-trial*", "verify.json"))):
            crash.append(f"| {acks} | {os.path.basename(os.path.dirname(v)).split('-')[-1]} | {verdict(load(v))} |")
    summary.append("## E2 Safe vs. fast\n\n| acks | offered/s | acked/s | p50 ms | p99 ms |\n|---|---|---|---|---|\n" + "\n".join(rows)
                   + "\n\nLeader killed mid-run:\n\n| acks | trial | loss checker |\n|---|---|---|\n" + "\n".join(crash))


# ---------------------------------------------------------------- E3
def ack_times(acked_csv, partition):
    """Ack timestamps (ms) for one partition, sorted."""
    ts = []
    with open(acked_csv) as f:
        r = csv.reader(f)
        next(r)
        for row in r:
            if int(row[2]) == partition:
                ts.append(int(row[5]) / 1000)
    ts.sort()
    return ts


def outage_after(ts, t_kill, window_ms=60000):
    """Longest gap between consecutive acks in [t_kill - 1s, t_kill + window]."""
    import bisect
    i = max(bisect.bisect_left(ts, t_kill - 1000) - 1, 0)
    j = bisect.bisect_right(ts, t_kill + window_ms)
    seg = ts[i:j]
    return max((b - a for a, b in zip(seg, seg[1:])), default=float("nan"))


def e3():
    d = latest("e3")
    if not d or not os.path.exists(os.path.join(d, "kills.csv")):
        return
    kills = list(csv.DictReader(open(os.path.join(d, "kills.csv"))))
    ts = ack_times(os.path.join(d, "produce", "acked.csv"), 0)
    elect = [int(k["new_leader_ms"]) / 1000 for k in kills if int(k["new_leader_ms"]) >= 0]
    outage = [outage_after(ts, int(k["kill_unix_ms"])) / 1000 for k in kills]
    rejoin = [int(k["rejoin_isr_ms"]) / 1000 for k in kills if int(k["rejoin_isr_ms"]) >= 0]
    fig, (a, b) = plt.subplots(1, 2, figsize=(9.5, 3.4), gridspec_kw={"width_ratios": [1, 1.6]})
    n = range(1, len(kills) + 1)
    a.plot(list(n)[:len(elect)], elect, color=BLUE, marker="o", markersize=5, linewidth=0, label="new leader elected")
    a.plot(list(n), outage, color=ORANGE, marker="s", markersize=5, linewidth=0, label="client write outage")
    a.set_xlabel("leader kill #")
    a.set_ylabel("seconds after kill -9")
    a.set_ylim(0, max(outage + elect) * 1.2)
    a.set_title(f"{len(kills)} leader kills", loc="left")
    a.legend(fontsize=8)
    # throughput timeline with kill markers
    tsr = list(csv.DictReader(open(os.path.join(d, "produce", "timeseries.csv"))))[:-1]  # last second is partial
    t0 = int(tsr[0]["unix_ms"])
    b.plot([int(r["second"]) for r in tsr], [int(r["acked"]) for r in tsr], color=BLUE, linewidth=1.2)
    for k in kills:
        b.axvline((int(k["kill_unix_ms"]) - t0) / 1000, color=ORANGE, linewidth=0.8, alpha=0.7)
    b.set_xlabel("seconds since start (orange = leader killed)")
    b.set_ylabel("acked records/s")
    b.set_title("Throughput dips at each kill, then recovers", loc="left")
    save(fig, "e3_crash_recovery.png")
    med = lambda v: statistics.median(v) if v else float("nan")  # noqa: E731
    v = load(os.path.join(d, "verify.json"))
    cfg = open(os.path.join(d, "config.txt")).read().strip() if os.path.exists(os.path.join(d, "config.txt")) else ""
    summary.append(f"## E3 Crash recovery ({cfg})\n\n| Metric | median | max |\n|---|---|---|\n"
                   f"| time to new leader (s) | {med(elect):.2f} | {max(elect, default=float('nan')):.2f} |\n"
                   f"| client write outage, partition 0 (s) | {med(outage):.2f} | {max(outage, default=float('nan')):.2f} |\n"
                   f"| restarted broker back in ISR (s) | {med(rejoin):.2f} | {max(rejoin, default=float('nan')):.2f} |\n\n"
                   f"Loss checker: {verdict(v)}")


# ---------------------------------------------------------------- E4
def e4():
    d = latest("e4")
    if not d or not os.path.exists(os.path.join(d, "splits.csv")):
        return
    splits = list(csv.DictReader(open(os.path.join(d, "splits.csv"))))
    tsr = list(csv.DictReader(open(os.path.join(d, "produce", "timeseries.csv"))))[:-1]  # last second is partial
    t0 = int(tsr[0]["unix_ms"])
    fig, ax = plt.subplots(figsize=(9, 3.2))
    x = [int(r["second"]) for r in tsr]
    ax.plot(x, [int(r["acked"]) for r in tsr], color=BLUE, linewidth=1.3, label="acknowledged/s")
    ax.plot(x, [int(r["failed"]) for r in tsr], color=ORANGE, linewidth=1.3, label="refused or failed/s")
    for s in splits:
        ax.axvspan((int(s["isolate_unix_ms"]) - t0) / 1000, (int(s["heal_unix_ms"]) - t0) / 1000, color="#efefef", zorder=0)
    ax.set_xlabel("seconds since start (gray = leader isolated)")
    ax.set_ylabel("records/s")
    ax.set_title("Isolated leader: writes move to the new leader, none are lost", loc="left")
    ax.legend(fontsize=8)
    save(fig, "e4_network_split.png")
    rows = [f"| {s['trial']} | broker-{s['broker']} | {int(s['new_leader_ms'])/1000:.2f} | {int(s['rejoin_isr_ms'])/1000:.2f} |" for s in splits]
    summary.append("## E4 Network split\n\n| trial | isolated | new leader after (s) | back in ISR after heal (s) |\n|---|---|---|---|\n"
                   + "\n".join(rows) + f"\n\nLoss checker: {verdict(load(os.path.join(d, 'verify.json')))}")


# ---------------------------------------------------------------- E5 / E6 / E7
def e567():
    d = latest("e5e6e7")
    if not d:
        return
    on, off = load(os.path.join(d, "tiering-on", "storage.json")), load(os.path.join(d, "tiering-off", "storage.json"))
    if on and off:
        fig, (a, b) = plt.subplots(1, 2, figsize=(9, 3.3))
        labels = ["tiering off", "tiering on"]
        local = [gb(off["local_bytes_total"]), gb(on["local_bytes_total"])]
        remote = [gb(off["object_storage_bytes"]), gb(on["object_storage_bytes"])]
        a.bar(labels, local, color=BLUE, width=0.5, label="local disk (all 3 replicas)")
        a.bar(labels, remote, bottom=local, color=ORANGE, width=0.5, label="object storage (1 copy)",
              edgecolor="white", linewidth=2)
        for i in range(2):
            a.annotate(f"{local[i]:.2f} GB local", (i, local[i] + remote[i]), textcoords="offset points",
                       xytext=(0, 4), ha="center", fontsize=8.5, color=INK)
        a.set_ylim(0, max(l + r for l, r in zip(local, remote)) * 1.3)
        a.set_ylabel("GB stored")
        a.set_title("Measured storage, same workload", loc="left")
        a.legend(fontsize=8)
        # monthly cost projected from the measured ratio, per TB of logical data
        logical = on["rate"] * on["duration_s"] * on["record_bytes"] / 1e9
        def cost(s):
            return (gb(s["local_bytes_total"]) * EBS_GB_MONTH + gb(s["object_storage_bytes"]) * S3_GB_MONTH) / logical * 1000
        c = [cost(off), cost(on)]
        b.bar(labels, c, color=[INK2, BLUE], width=0.5)
        for i, v in enumerate(c):
            b.annotate(f"${v:,.0f}", (i, v), textcoords="offset points", xytext=(0, 4), ha="center", fontsize=9, color=INK)
        b.set_ylabel("$/month per TB of data")
        b.set_title("Projected cost (gp3 $0.08, S3 $0.023 /GB-mo)", loc="left")
        save(fig, "e5_storage.png")
        summary.append(f"## E5 Storage savings\n\nLogical data written: {logical:.2f} GB.\n\n| | local disk GB | object storage GB | $/month per TB |\n|---|---|---|---|\n"
                       f"| tiering off | {local[0]:.2f} | {remote[0]:.2f} | {c[0]:,.0f} |\n| tiering on | {local[1]:.2f} | {remote[1]:.2f} | {c[1]:,.0f} |\n\n"
                       f"Local disk reduced by {100 * (1 - local[1] / local[0]):.0f}%; projected storage cost reduced by {100 * (1 - c[1] / c[0]):.0f}%.")
    reads = [(lbl, load(os.path.join(d, "tiering-on", f))) for lbl, f in
             [("recent (local disk)", "read-local.json"), ("old, warm cache", "read-remote-warm.json"), ("old, cold (object storage)", "read-remote-cold.json")]]
    reads = [(l, r) for l, r in reads if r]
    if reads:
        fig, ax = plt.subplots(figsize=(6.5, 3))
        y = range(len(reads))
        p50 = [r["time_to_read_all"]["p50_ms"] for _, r in reads]
        p99 = [r["time_to_read_all"]["p99_ms"] for _, r in reads]
        ax.barh(list(y), p99, color=ORANGE, height=0.5, label="p99")
        ax.barh(list(y), p50, color=BLUE, height=0.5, label="p50")
        for i in y:
            ax.annotate(f"p50 {p50[i]:.0f} ms · p99 {p99[i]:.0f} ms", (p99[i], i), textcoords="offset points", xytext=(4, -3), fontsize=8.5, color=INK)
        ax.set_yticks(list(y), [l for l, _ in reads])
        ax.set_xlim(0, max(p99) * 1.6)
        ax.set_xlabel(f"time to read {reads[0][1]['records_per_trial']} records (ms)")
        ax.set_title("Reading old data from object storage", loc="left")
        ax.legend(fontsize=8, loc="lower right")
        save(fig, "e6_read_latency.png")
        summary.append("## E6 Reading old data\n\n| Read | first record p50 ms | 1,000 records p50 ms | p99 ms | MB/s |\n|---|---|---|---|---|\n"
                       + "\n".join(f"| {l} | {r['time_to_first_record']['p50_ms']} | {r['time_to_read_all']['p50_ms']} | {r['time_to_read_all']['p99_ms']} | {r['mean_mb_per_s']:.1f} |" for l, r in reads))
    ron, roff = load(os.path.join(d, "tiering-on", "replace.json")), load(os.path.join(d, "tiering-off", "replace.json"))
    if ron and roff:
        fig, (a, b) = plt.subplots(1, 2, figsize=(8, 3))
        labels = ["tiering off", "tiering on"]
        t = [roff["rejoin_ms"] / 1000, ron["rejoin_ms"] / 1000]
        mb = [roff["fetched_bytes"] / 1e6, ron["fetched_bytes"] / 1e6]
        for ax, vals, fmt, ylabel, title in [(a, t, "{:.1f} s", "seconds", "Time until back in every ISR"),
                                             (b, mb, "{:,.0f} MB", "MB copied from leaders", "Data the new broker copied")]:
            ax.bar(labels, vals, color=[INK2, BLUE], width=0.5)
            for i, v in enumerate(vals):
                ax.annotate(fmt.format(v), (i, v), textcoords="offset points", xytext=(0, 4), ha="center", fontsize=9, color=INK)
            ax.set_ylabel(ylabel)
            ax.set_title(title, loc="left")
        save(fig, "e7_broker_replacement.png")
        summary.append(f"## E7 Replacing a broker\n\n| | back in every ISR (s) | MB copied |\n|---|---|---|\n"
                       f"| tiering off | {t[0]:.1f} | {mb[0]:,.0f} |\n| tiering on | {t[1]:.1f} | {mb[1]:,.0f} |\n\n"
                       f"Loss checker after replacement: off {verdict(load(os.path.join(d, 'tiering-off', 'verify.json')))}; "
                       f"on {verdict(load(os.path.join(d, 'tiering-on', 'verify.json')))}")


# ---------------------------------------------------------------- E8
def e8():
    d = latest("e8")
    if not d or not os.path.exists(os.path.join(d, "crashes.csv")):
        return
    rows = list(csv.DictReader(open(os.path.join(d, "crashes.csv"))))
    t = load(os.path.join(d, "tiering.json")) or {}
    summary.append("## E8 Crash during a move\n\n| round | crash point | broker | crashed | back in ISR (s; 0 = restarted before it was removed) |\n|---|---|---|---|---|\n"
                   + "\n".join(f"| {r['round']} | {r['failpoint']} | {r['broker']} | {r['crashed']} | {int(r['rejoin_isr_ms'])/1000:.1f} |" for r in rows)
                   + f"\n\nOrphaned uploads cleaned up: {t.get('orphans_deleted', '?')}; remote segments committed: {t.get('remote_segments_committed', '?')}; "
                   f"upload errors: {t.get('upload_errors', '?')}.\n\nLoss checker (reads through object storage): {verdict(load(os.path.join(d, 'verify.json')))}")


if __name__ == "__main__":
    for f in (e1, e2, e3, e4, e567, e8):
        try:
            f()
        except Exception as ex:  # keep going: one broken run should not block the rest
            print(f"warning: {f.__name__} failed: {ex}", file=sys.stderr)
    os.makedirs(RES, exist_ok=True)
    with open(os.path.join(RES, "summary.md"), "w") as fh:
        fh.write("# TierLog experiment results\n\n" + "\n\n".join(summary) + "\n")
    print("wrote results/summary.md")
