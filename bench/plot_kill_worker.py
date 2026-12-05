"""Plots session times from kill_worker.py CSV files as a standalone SVG.

One column per scenario (no failure, kill after 75/50/25% of chunks): a bar for
the mean with an error bar of one standard deviation. Only PASS runs are used.
The first run of every series is dropped as a warm-up (cold page cache, fresh
images). A series starts at the first row of a file and after any idle gap of
more than WARMUP_GAP_S between two runs, so a file with appended series loses
each series' cold run. kill_worker.py stamps a row when the run ends, so the idle
gap is the time between two stamps minus the later run's own duration.

With --compare, each LABEL=FILE pair becomes one bar of runs without a failure,
for example the same setup before and after a code change; the label above each
bar shows how many times faster it is than the first one.

Usage (from the repository root):
    python3 bench/plot_kill_worker.py out.svg results1.csv [results2.csv ...]
    python3 bench/plot_kill_worker.py out.svg --compare "before=a.csv" "after=b.csv"
"""

import argparse
import csv
import datetime
import statistics
import sys
from html import escape

# Single series: slot 1 of the default categorical palette, light and dark step
COLORS = {
    "light": {"surface": "#ffffff", "text": "#191919", "muted": "#666666",
              "grid": "#e6e6e6", "bar": "#257de0", "dot": "#257de0"},
    "dark": {"surface": "#191919", "text": "#efefef", "muted": "#9c9c9c",
             "grid": "#333333", "bar": "#338ced", "dot": "#338ced"},
}

SCENARIOS = [("", "no failure"), ("0.75", "kill after 75%"),
             ("0.5", "kill after 50%"), ("0.25", "kill after 25%")]

# Between two runs of one series only the cluster restart passes (well under this);
# a longer idle gap starts a new series
WARMUP_GAP_S = 120


def warm_rows(path):
    """Rows of one CSV file without the first run of each series."""
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    previous = None
    for r in rows:
        stamp = datetime.datetime.fromisoformat(r["timestamp"])
        run_s = float(r["time_s"]) if r["time_s"] else 0.0  # empty for ERROR rows
        idle = None if previous is None else (stamp - previous).total_seconds() - run_s
        warm_up = idle is None or idle > WARMUP_GAP_S
        previous = stamp
        if not warm_up:
            yield r


def load_runs(paths):
    """Times per scenario, the first PASS row for the subtitle, and the count of skipped non-PASS runs."""
    times = {key: [] for key, _ in SCENARIOS}
    meta, skipped = None, 0
    for path in paths:
        for r in warm_rows(path):
            if r["kill_at"] not in times:
                continue
            if r["ok"] != "PASS":
                skipped += 1
                continue
            times[r["kill_at"]].append(float(r["time_s"]))
            meta = meta or r
    return times, meta, skipped


# Settings that must match across --compare files, so a bar differs only by the code
SETUP_KEYS = ("dataset", "size_mb", "workers", "worker_cpus", "worker_threads", "chunk_mb")

# Files written before kill_worker.py recorded the chunk size have no chunk_mb column;
# all of them were measured with the fixed 5 MiB chunks
LEGACY_CHUNK_MB = "5"


def chunk_mb(row):
    """Chunk size of a run; the default only for files without the column.

    An empty value in a file that has the column (e.g. an ERROR row) stays empty,
    so it is not mistaken for a 5 MiB run.
    """
    return row["chunk_mb"] if "chunk_mb" in row else LEGACY_CHUNK_MB


def setup(row):
    return tuple(chunk_mb(row) if k == "chunk_mb" else row.get(k, "") for k in SETUP_KEYS)


def load_compare(pairs):
    """(label, times, commit) per LABEL=FILE pair, using runs without a failure only.

    Exits if the files were measured with different settings, since the chart
    shows one setup for all bars and attributes the difference to the code.
    """
    columns, meta, skipped = [], None, 0
    setups = {}
    for pair in pairs:
        label, path = pair.split("=", 1)
        times, commits = [], set()
        for r in warm_rows(path):
            if r["kill_at"]:
                continue
            if r["ok"] != "PASS":
                skipped += 1
                continue
            times.append(float(r["time_s"]))
            commits.add(r["commit"])
            setups.setdefault(setup(r), set()).add(label)
            meta = meta or r
        columns.append((label, times, ", ".join(sorted(commits))))
    if len(setups) > 1:
        lines = [f"  {dict(zip(SETUP_KEYS, setup))}: {', '.join(sorted(labels))}"
                 for setup, labels in setups.items()]
        sys.exit("--compare files use different settings:\n" + "\n".join(lines))
    return columns, meta, skipped


def axis_step(value):
    """Grid step that gives at most about 8 lines up to `value`."""
    for step in (0.5, 1, 2, 5, 10, 20, 50):
        if value / step <= 8:
            return step
    return 100


def render(columns, meta, skipped, title, scenario, compare):
    """columns: (label, times, note) per bar; note is an extra muted line under the label."""
    width, height = 820, 460
    left, right, top, bottom = 64, 24, 96, 64
    plot_w, plot_h = width - left - right, height - top - bottom
    highest = max(statistics.mean(v) + (statistics.stdev(v) if len(v) > 1 else 0)
                  for _, v, _ in columns if v)
    step = axis_step(highest)
    y_max = step * (int(highest / step) + 1)

    def y(value):
        return top + plot_h * (1 - value / y_max)

    col_w = plot_w / len(columns)
    bar_w = 56
    total = sum(len(v) for _, v, _ in columns)

    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" '
           f'width="{width}" height="{height}" role="img" '
           f'aria-label="{escape(title)}, {escape(meta["dataset"])}">']
    styles = []
    for mode, c in COLORS.items():
        rule = (":root" if mode == "light" else "@media (prefers-color-scheme: dark) { :root")
        styles.append(
            f"{rule} {{ --surface: {c['surface']}; --text: {c['text']}; --muted: {c['muted']}; "
            f"--grid: {c['grid']}; --bar: {c['bar']}; --dot: {c['dot']}; }}"
            + (" }" if mode == "dark" else ""))
    out.append("<style>" + " ".join(styles) + """
      text { font-family: system-ui, -apple-system, 'Segoe UI', sans-serif; fill: var(--text); }
      .muted { fill: var(--muted); }
      .grid { stroke: var(--grid); stroke-width: 1; }
      .bar { fill: var(--bar); }
      .err line { stroke: var(--text); stroke-width: 2; stroke-linecap: round; }
      .bar:hover { opacity: 0.8; }
    </style>""")
    out.append(f'<rect width="{width}" height="{height}" fill="var(--surface)"/>')

    # Title and conditions
    out.append(f'<text x="{left}" y="34" font-size="18" font-weight="600">{escape(title)}</text>')
    runs = (f"{total} runs, all matching the reference" if not skipped
            else f"{total} runs matching the reference, {skipped} other runs left out")
    out.append(f'<text x="{left}" y="58" font-size="13" class="muted">'
               f'{escape(meta["dataset"])}, {meta["size_mb"]} MB, {meta["workers"]} Workers × '
               f'{float(meta["worker_cpus"]):g} CPU × {meta["worker_threads"]} threads, '
               f'{chunk_mb(meta)} MiB chunks, '
               f'{scenario}{runs}</text>')
    out.append(f'<text x="{left}" y="76" font-size="13" class="muted">'
               f'Bar: mean, whiskers: ± one standard deviation; the first run of each series is left out</text>')

    # Grid and y axis
    v = 0.0
    while v <= y_max + 1e-9:
        out.append(f'<line class="grid" x1="{left}" x2="{width - right}" y1="{y(v):.1f}" y2="{y(v):.1f}"/>')
        out.append(f'<text x="{left - 10}" y="{y(v) + 4:.1f}" font-size="12" class="muted" '
                   f'text-anchor="end">{v:g} s</text>')
        v += step

    baseline_mean = statistics.mean(columns[0][1]) if columns[0][1] else None
    for i, (label, values, note) in enumerate(columns):
        if not values:
            continue
        cx = left + col_w * (i + 0.5)
        mean = statistics.mean(values)
        sd = statistics.stdev(values) if len(values) > 1 else 0.0
        # Bar with a 4px rounded top, anchored to the baseline
        top_y, base_y = y(mean), y(0)
        r = 4
        x0, x1 = cx - bar_w / 2, cx + bar_w / 2
        path = (f"M{x0:.1f},{base_y:.1f} L{x0:.1f},{top_y + r:.1f} Q{x0:.1f},{top_y:.1f} {x0 + r:.1f},{top_y:.1f} "
                f"L{x1 - r:.1f},{top_y:.1f} Q{x1:.1f},{top_y:.1f} {x1:.1f},{top_y + r:.1f} L{x1:.1f},{base_y:.1f} Z")
        out.append(f'<path class="bar" d="{path}"><title>{escape(label)}: mean {mean:.2f} s '
                   f'± {sd:.2f} s, n = {len(values)}</title></path>')
        # Error bar: mean ± one standard deviation, with short caps
        lo, hi = y(max(0.0, mean - sd)), y(mean + sd)  # a time cannot go below 0
        cap = 10
        out.append(f'<g class="err"><title>{escape(label)}: σ = {sd:.3f} s</title>'
                   f'<line x1="{cx:.1f}" x2="{cx:.1f}" y1="{hi:.1f}" y2="{lo:.1f}"/>'
                   f'<line x1="{cx - cap:.1f}" x2="{cx + cap:.1f}" y1="{hi:.1f}" y2="{hi:.1f}"/>'
                   f'<line x1="{cx - cap:.1f}" x2="{cx + cap:.1f}" y1="{lo:.1f}" y2="{lo:.1f}"/></g>')
        # Direct label: mean and the change against the first column
        if i == 0 or baseline_mean is None:
            change = ""
        elif compare:
            change = f" ({baseline_mean / mean:.1f}× faster)" if mean < baseline_mean \
                else f" ({mean / baseline_mean:.1f}× slower)"
        else:
            change = f" (+{(mean / baseline_mean - 1) * 100:.0f}%)"
        label_y = y(mean + sd) - 12  # above the error bar
        out.append(f'<text x="{cx:.1f}" y="{label_y:.1f}" font-size="13" font-weight="600" '
                   f'text-anchor="middle">{mean:.2f} s{change}</text>')
        out.append(f'<text x="{cx:.1f}" y="{height - bottom + 22}" font-size="13" '
                   f'text-anchor="middle">{escape(label)}</text>')
        out.append(f'<text x="{cx:.1f}" y="{height - bottom + 40}" font-size="12" class="muted" '
                   f'text-anchor="middle">n = {len(values)}, σ = {sd:.2f} s{escape(note)}</text>')

    out.append("</svg>")
    return "\n".join(out)


def main():
    parser = argparse.ArgumentParser(description="Bar chart of kill_worker.py session times")
    parser.add_argument("out", help="output SVG file")
    parser.add_argument("files", nargs="*", help="CSV files of one setup (one bar per kill scenario)")
    parser.add_argument("--compare", nargs="+", metavar="LABEL=FILE",
                        help="one bar per file, runs without a failure only")
    args = parser.parse_args()
    if bool(args.files) == bool(args.compare):
        parser.error("give either CSV files or --compare LABEL=FILE pairs")

    if args.compare:
        columns, meta, skipped = load_compare(args.compare)
        columns = [(label, times, f", commit {commit}") for label, times, commit in columns]
        title = "Processing time without a failure"
        scenario = ""
    else:
        times, meta, skipped = load_runs(args.files)
        columns = [(label, times[key], "") for key, label in SCENARIOS]
        title = "Processing time with a Worker failure (kill -9)"
        scenario = f"commit {meta['commit']}, " if meta else ""
    if meta is None:
        sys.exit("no PASS runs in the given files")
    with open(args.out, "w") as f:
        f.write(render(columns, meta, skipped, title, scenario, bool(args.compare)))
    for label, times, _ in columns:
        if times:
            print(f"{label}: n={len(times)} mean={statistics.mean(times):.3f} s")


if __name__ == "__main__":
    main()
