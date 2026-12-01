"""Plots session times from kill_worker.py CSV files as a standalone SVG.

One column per scenario (no failure, kill after 75/50/25% of chunks): a bar for
the mean with an error bar of one standard deviation. Only PASS runs are used. The first run of the
first file is dropped as a warm-up (cold page cache, fresh images).

Usage (from the repository root):
    python3 bench/plot_kill_worker.py out.svg results1.csv [results2.csv ...]
"""

import csv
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

SCENARIOS = [("", "bez awarii"), ("0.75", "zabicie po 75%"),
             ("0.5", "zabicie po 50%"), ("0.25", "zabicie po 25%")]


def load_runs(paths):
    times = {key: [] for key, _ in SCENARIOS}
    meta = None
    for i, path in enumerate(paths):
        with open(path, newline="") as f:
            rows = list(csv.DictReader(f))
        if i == 0:
            rows = rows[1:]  # warm-up run
        for r in rows:
            if r["ok"] != "PASS" or r["kill_at"] not in times:
                continue
            times[r["kill_at"]].append(float(r["time_s"]))
            meta = meta or r
    return times, meta


def nice_max(value):
    step = 1.0
    return step * (int(value / step) + 1)


def render(times, meta):
    width, height = 820, 460
    left, right, top, bottom = 64, 24, 96, 64
    plot_w, plot_h = width - left - right, height - top - bottom
    y_max = nice_max(max(max(v) for v in times.values() if v))

    def y(value):
        return top + plot_h * (1 - value / y_max)

    col_w = plot_w / len(SCENARIOS)
    bar_w = 56
    total = sum(len(v) for v in times.values())

    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" '
           f'width="{width}" height="{height}" role="img" '
           f'aria-label="Czas analizy ch60.csv w zależności od momentu awarii workera">']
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
    out.append(f'<text x="{left}" y="34" font-size="18" font-weight="600">'
               f'Czas analizy przy awarii workera (kill -9)</text>')
    out.append(f'<text x="{left}" y="58" font-size="13" class="muted">'
               f'{escape(meta["dataset"])}, {meta["size_mb"]} MB, {meta["workers"]} workery × '
               f'{float(meta["worker_cpus"]):g} CPU × {meta["worker_threads"]} wątki, '
               f'commit {meta["commit"]}, {total} przebiegów, wszystkie zgodne z referencją</text>')
    out.append(f'<text x="{left}" y="76" font-size="13" class="muted">'
               f'Słupek: średnia, wąsy: ± odchylenie standardowe</text>')

    # Grid and y axis
    step = 1.0
    v = 0.0
    while v <= y_max + 1e-9:
        out.append(f'<line class="grid" x1="{left}" x2="{width - right}" y1="{y(v):.1f}" y2="{y(v):.1f}"/>')
        out.append(f'<text x="{left - 10}" y="{y(v) + 4:.1f}" font-size="12" class="muted" '
                   f'text-anchor="end">{v:g} s</text>')
        v += step

    baseline_mean = statistics.mean(times[""]) if times[""] else None
    for i, (key, label) in enumerate(SCENARIOS):
        values = times[key]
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
        out.append(f'<path class="bar" d="{path}"><title>{escape(label)}: średnio {mean:.2f} s '
                   f'± {sd:.2f} s, n = {len(values)}</title></path>')
        # Error bar: mean ± one standard deviation, with short caps
        lo, hi = y(mean - sd), y(mean + sd)
        cap = 10
        out.append(f'<g class="err"><title>{escape(label)}: σ = {sd:.3f} s</title>'
                   f'<line x1="{cx:.1f}" x2="{cx:.1f}" y1="{hi:.1f}" y2="{lo:.1f}"/>'
                   f'<line x1="{cx - cap:.1f}" x2="{cx + cap:.1f}" y1="{hi:.1f}" y2="{hi:.1f}"/>'
                   f'<line x1="{cx - cap:.1f}" x2="{cx + cap:.1f}" y1="{lo:.1f}" y2="{lo:.1f}"/></g>')
        # Direct label: mean and the change against the run without a failure
        change = "" if key == "" or baseline_mean is None else f" (+{(mean / baseline_mean - 1) * 100:.0f}%)"
        label_y = y(mean + sd) - 12  # above the error bar
        out.append(f'<text x="{cx:.1f}" y="{label_y:.1f}" font-size="13" font-weight="600" '
                   f'text-anchor="middle">{mean:.2f} s{change}</text>')
        out.append(f'<text x="{cx:.1f}" y="{height - bottom + 22}" font-size="13" '
                   f'text-anchor="middle">{escape(label)}</text>')
        out.append(f'<text x="{cx:.1f}" y="{height - bottom + 40}" font-size="12" class="muted" '
                   f'text-anchor="middle">n = {len(values)}, σ = {sd:.2f} s</text>')

    out.append("</svg>")
    return "\n".join(out)


def main():
    if len(sys.argv) < 3:
        sys.exit("usage: python3 bench/plot_kill_worker.py out.svg results.csv [more.csv ...]")
    times, meta = load_runs(sys.argv[2:])
    if meta is None:
        sys.exit("no PASS runs in the given files")
    with open(sys.argv[1], "w") as f:
        f.write(render(times, meta))
    for key, label in SCENARIOS:
        if times[key]:
            print(f"{label}: n={len(times[key])} mean={statistics.mean(times[key]):.3f} s")


if __name__ == "__main__":
    main()
