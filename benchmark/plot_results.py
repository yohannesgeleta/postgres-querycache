#!/usr/bin/env python3
"""
Chart benchmark results across workloads.

Usage:
  python3 benchmark/plot_results.py                # results/runs/*.json (or results/*.json)
  python3 benchmark/plot_results.py results/runs/workload80_run*.json
  python3 benchmark/plot_results.py bench20.log                 # printed output of benchmark_workload.py

Each input is either a JSON file saved by benchmark_workload.py or the text
it prints (the "Baseline: {...}" / "Cached: {...}" blocks).
Writes results/workload_comparison.png (change with OUT=...).
"""
import glob
import json
import os
import re
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS = os.path.join(ROOT, "results")
OUT = os.getenv("OUT", os.path.join(RESULTS, "workload_comparison.png"))

# Validated categorical slots 1 and 2 (dataviz reference palette, light mode)
NO_CACHE = "#f47230"   # orange
CACHED = "#257de0"     # blue
TEXT = "#191919"
TEXT_2 = "#666666"
GRID = "#e5e5e5"


def _json_block(text, label):
    """Extract the JSON object that follows 'label:' in benchmark output."""
    start = text.find(label + ":")
    if start < 0:
        raise ValueError(f"'{label}:' not found")
    i = text.index("{", start)
    depth = 0
    for j in range(i, len(text)):
        depth += {"{": 1, "}": -1}.get(text[j], 0)
        if depth == 0:
            return json.loads(text[i:j + 1])
    raise ValueError(f"unterminated JSON after '{label}:'")


def load(path):
    with open(path) as f:
        text = f.read()
    max_size = None
    reset = awake = False
    try:
        data = json.loads(text)
        base, cached = data["baseline"], data["cached"]
        workload = data.get("workload", path)
        max_size = data.get("cache_size")
        reset = bool(data.get("reset_db"))
        awake = bool(data.get("keep_awake"))
    except (ValueError, KeyError):
        base, cached = _json_block(text, "Baseline"), _json_block(text, "Cached")
        m = re.search(r"workload\d+", os.path.basename(path))
        workload = m.group(0) if m else path
    name = re.sub(r"(\.jsonl)?(\.gz)?$", "", os.path.basename(workload))
    # Repeat percentage from the file name: workload80 -> 80, ..._rr01 -> 10
    pct = None
    m = re.search(r"workload(\d+)$", name)
    if m:
        pct = int(m.group(1))
    else:
        m = re.search(r"_rr(\d+)", name)
        if m:
            d = m.group(1)   # "rr01" means repeat ratio 0.1 (decimal point dropped)
            pct = round(float(d[0] + "." + d[1:]) * 100)
    read_only = base.get("total_writes", 1) == 0
    label = f"{pct}%" if pct is not None else name
    if read_only:
        label += "\n(read-only)"
    return {
        "label": label,
        "order": pct if pct is not None else 999,
        "read_only": read_only,
        "base_ms": base["avg_select_latency_s"] * 1000,
        "cached_ms": cached["avg_select_latency_s"] * 1000,
        "hit_ratio": cached["cache_hit_ratio"] * 100,
        "speedup": base["avg_select_latency_s"] / cached["avg_select_latency_s"],
        "cache_size": max_size,   # configured limit; unknown for log input
        "reset_db": reset,
        "keep_awake": awake,
    }


def style(ax, title):
    ax.set_title(title, loc="left", fontsize=11, color=TEXT, pad=10)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(TEXT_2)
    ax.tick_params(colors=TEXT_2, length=0, labelsize=9)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def bar(ax, x, h, color, width, label=None):
    bars = ax.bar(x, h, width, color=color, label=label,
                  edgecolor="white", linewidth=1.5)  # 2px surface gap
    for b in bars:
        b.set_capstyle("round")
    return bars


METRICS = ("base_ms", "cached_ms", "hit_ratio", "speedup")


def aggregate(runs):
    """Group runs by workload: mean, min and max of each metric."""
    groups = {}
    for r in runs:
        groups.setdefault(r["order"], []).append(r)
    out = []
    for order in sorted(groups):
        rs = groups[order]
        g = {"label": rs[0]["label"], "n": len(rs), "runs": rs}
        for m in METRICS:
            vals = [r[m] for r in rs]
            g[m] = {"mean": sum(vals) / len(vals), "min": min(vals), "max": max(vals)}
        out.append(g)
    return out


def stat_bars(ax, xs, stats, color, width, fmt, label=None):
    """Bars at the mean; when there are several runs, a whisker from the
    lowest to the highest run. The value label sits above the whisker."""
    means = [s["mean"] for s in stats]
    bar(ax, xs, means, color, width, label)
    if any(s["max"] > s["min"] for s in stats):
        ax.errorbar(xs, means,
                    yerr=[[s["mean"] - s["min"] for s in stats], [s["max"] - s["mean"] for s in stats]],
                    fmt="none", ecolor=TEXT_2, elinewidth=1, capsize=3, zorder=3)
    top = max(s["max"] for s in stats)
    for x, s in zip(xs, stats):
        t = ax.text(x, s["max"] + top * 0.02, fmt % s["mean"], ha="center", va="bottom",
                    fontsize=8, color=TEXT, zorder=4)
        t.set_bbox(dict(facecolor="white", edgecolor="none", pad=1))  # legible over gridlines


def main():
    paths = sys.argv[1:]
    if not paths:
        # Prefer repeated runs from run_benchmarks.sh when present
        paths = (sorted(glob.glob(os.path.join(RESULTS, "runs", "*.json")))
                 or sorted(glob.glob(os.path.join(RESULTS, "*.json"))))
    if not paths:
        sys.exit("No results found. Run benchmark_workload.py first, or pass files.")
    runs = [load(p) for p in paths]
    groups = aggregate(runs)
    labels = [g["label"] for g in groups]
    xs = list(range(len(groups)))
    n_runs = sorted({g["n"] for g in groups})

    plt.rcParams["font.family"] = "sans-serif"
    fig, axes = plt.subplots(1, 3, figsize=(12, 4.4), dpi=150)

    # 1) average SELECT latency, no cache vs cache
    ax = axes[0]
    style(ax, "Avg SELECT latency (ms)")
    w = 0.36
    stat_bars(ax, [x - w / 2 - 0.01 for x in xs], [g["base_ms"] for g in groups], NO_CACHE, w, "%.2f", "No cache")
    stat_bars(ax, [x + w / 2 + 0.01 for x in xs], [g["cached_ms"] for g in groups], CACHED, w, "%.2f", "With cache")
    ax.legend(frameon=False, fontsize=9, loc="upper right", labelcolor=TEXT)
    ax.set_ylim(0, max(max(g["base_ms"]["max"], g["cached_ms"]["max"]) for g in groups) * 1.35)

    # 2) cache hit ratio
    ax = axes[1]
    style(ax, "Cache hit ratio (%)")
    stat_bars(ax, xs, [g["hit_ratio"] for g in groups], CACHED, 0.5, "%.0f%%")
    ax.set_ylim(0, 100)

    # 3) speedup
    ax = axes[2]
    style(ax, "SELECT speedup (×; dashed 1.0 = no change)")
    ax.axhline(1.0, color=TEXT_2, linewidth=1, linestyle=(0, (4, 3)), zorder=1)
    stat_bars(ax, xs, [g["speedup"] for g in groups], CACHED, 0.5, "%.2fx")
    ax.set_ylim(0, max(1.2, max(g["speedup"]["max"] for g in groups) * 1.25))

    for ax in axes:
        ax.set_xticks(xs)
        ax.set_xticklabels(labels)
        ax.set_xlabel("Repeated SELECTs in workload", fontsize=9, color=TEXT_2, labelpad=6)

    sizes = {r["cache_size"] for r in runs if r["cache_size"]}
    note = "Workload = share of SELECTs that repeat an earlier query."
    if sizes:
        note += f" Cache limit: {', '.join(f'{s:,}' for s in sorted(sizes))} results."
    if all(r["reset_db"] for r in runs):
        note += " Database restored to its original state before every pass."
    else:
        note += " Database not reset between runs: each run adds rows, so later baselines run slower."
    if all(r["keep_awake"] for r in runs):
        note += " Background load kept Postgres from idling."
    if any(r["read_only"] for r in runs) and not all(r["read_only"] for r in runs):
        note += ("\nRead-only workload: no writes and a heavier query mix "
                 "(made by an older generator), so its latencies are not directly comparable.")
    if max(n_runs) > 1:
        n_txt = str(n_runs[0]) if len(n_runs) == 1 else f"{n_runs[0]}–{n_runs[-1]}"
        note += f"\nBars: mean of {n_txt} runs per workload. Whiskers: lowest to highest run."
    fig.suptitle("Query cache benchmark by workload", x=0.01, ha="left",
                 fontsize=13, color=TEXT, fontweight="bold")
    fig.text(0.01, 0.01, note, fontsize=8, color=TEXT_2, linespacing=1.5)
    fig.tight_layout(rect=(0, 0.01 + 0.033 * (note.count("\n") + 1), 1, 0.95))

    os.makedirs(os.path.dirname(OUT) or ".", exist_ok=True)
    fig.savefig(OUT, facecolor="white")
    print(f"Saved {OUT}")
    for g in groups:
        def fmt(m, f):
            s = g[m]
            return f % s["mean"] + (f" ({f % s['min']}–{f % s['max']})" if g["n"] > 1 else "")
        print(f"  {g['label'].replace(chr(10), ' '):>16} [{g['n']} run(s)]: no cache {fmt('base_ms', '%.3f')} ms, "
              f"cache {fmt('cached_ms', '%.3f')} ms, hit {fmt('hit_ratio', '%.1f')}%, "
              f"speedup {fmt('speedup', '%.2f')}x")


if __name__ == "__main__":
    main()
