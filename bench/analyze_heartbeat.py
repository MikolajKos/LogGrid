"""Audit a #62 study directory, then regenerate statistics and SVG plots."""

import argparse
import csv
import json
import math
import random
import statistics as stats
from collections import Counter, defaultdict
from pathlib import Path

from heartbeat_study import THRESHOLDS, VARIANTS, schedule
from kill_worker import CSV_FIELDS, MAX_CLOCK_DRIFT_MS

LABELS = {"loggrid": "LogGrid", "default": "Flink default", "short": "Flink short"}
COLORS = {"loggrid": "#11665f", "default": "#ad4b20", "short": "#395ead"}
METRICS = ("job_ms", "wall_ms", "kill_cmd_ms", "detect_ms", "resume_ms", "recover_ms")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def verify(row, observation, fraction, baseline):
    """Independently check the time origin, population and retry evidence."""
    v = observation["variant"]
    label = f"{v} run {row['run']}"
    require(row["system"] == ("loggrid" if v == "loggrid" else "flink"), label)
    require(row["count"] == row["ref_count"] and not row["error"], label)
    done, total = row["chunks"].split("/")
    require(done == total and int(total) > 0, label)
    require(int(row["job_ms"]) > 0 and int(row["wall_ms"]) > 0, label)
    require(int(row["failures"]) == int(row["kill_count"]) == int(bool(fraction)), label)
    require(observation["baseline_job_ms"] == baseline, label)
    if fraction:
        detect, resume, recover = (int(row[k]) for k in ("detect_ms", "resume_ms", "recover_ms"))
        require(0 <= detect <= resume <= recover <= int(row["wall_ms"]), label)
        require(int(row["reclaimed"]) > 0 and abs(float(row["clock_drift_ms"])) <= MAX_CLOCK_DRIFT_MS, label)
        require(int(row["overhead_ms"]) == round(int(row["job_ms"]) - baseline), label)
    if v == "loggrid":
        require(row["failed_chunks"] == "0", label)
        return
    require(sorted(observation["readers"].values()) == [2, 2] and observation["slots_per_worker"] == 4, label)
    require(observation["job_end_ms"] - observation["job_start_ms"] == int(row["job_ms"]), label)
    if fraction:
        require(observation["observed_ms"] >= observation["target_ms"] == fraction * baseline, label)
        require(observation["victim"] in observation["readers"], label)
        lost = set(observation["lost"])
        attempts = sorted(observation["attempts"])
        require(len(lost) == len(observation["lost"]) == int(row["reclaimed"]) <= 2, label)
        require(lost <= set(range(4)), label)
        require(attempts == [[i, int(i in lost)] for i in range(4)], label)
        kill = int(row["t_kill_ms"])
        require(observation["job_start_ms"] <= kill <= observation["job_end_ms"] - recover, label)
        # The sidecar includes root exceptions. A concurrent exception can be earlier.
        events = [t for t, worker, _ in observation["exceptions"]
                  if worker == observation["victim"] and t >= kill]
        require(not events or kill + detect <= min(events), label)


def load(folder, repeat):
    """Match CSV to diagnostics in acquisition order, retaining the block pairing."""
    rows = {}
    for variant in VARIANTS:
        with (folder / f"{variant}.csv").open(newline="") as stream:
            reader = csv.DictReader(stream)
            require(reader.fieldnames == CSV_FIELDS, f"Unexpected CSV schema for {variant}")
            for number, row in enumerate(reader, 1):
                require(int(row["run"]) == number, f"Unexpected run ID in {variant}")
                rows[variant, number] = row
    observations = (folder / "observations.jsonl").read_text().splitlines()
    plan = iter(schedule(repeat))
    cells, setups, rejected = defaultdict(list), set(), Counter()
    attempt = 0
    for line in observations:
        o = json.loads(line)
        v = o["variant"]
        row = rows.pop((v, o["run"]))
        fraction = float(row["kill_at"]) if row["kill_at"] else None
        if not attempt:
            expected = next(plan, None)
        require((v, fraction, o["block"]) == expected and o["attempt"] == attempt, "Unexpected study order")
        require(int(row["warmup"]) == int(o["block"] == 0), "Wrong warm-up flag")
        if row["ok"].startswith("INVALID"):
            rejected[v, row["ok"]] += 1
            attempt += 1
            require(attempt <= 2, "Retry limit exceeded")
            continue
        require(row["ok"] == "PASS", row["ok"])
        attempt = 0
        setups.add(tuple(row[k] for k in ("commit", "dataset", "files", "size_mb", "workers", "worker_cpus",
                                           "worker_threads", "worker_mem_mb", "chunk_mb", "count", "errors", "chunks")))
        require((row["files"], row["workers"], row["worker_threads"], row["chunk_mb"]) ==
                ("1", "2", "2", "5") and float(row["worker_cpus"]) == 2, "Unexpected study settings")
        baseline = stats.mean(r["job_ms"] for r in cells[v, None]) if fraction else None
        verify(row, o, fraction, baseline)
        if o["block"]:
            values = {key: int(row[key]) for key in METRICS if row[key]}
            if fraction:
                values["overhead_ms"] = values["job_ms"] - baseline
                values["post_detect_ms"] = values["recover_ms"] - values["detect_ms"]
            else:
                values["throughput_mib_s"] = float(row["throughput_mib_s"])
            cells[v, fraction].append(values)
    require(not rows and not attempt and next(plan, None) is None, "Incomplete study")
    require(len(setups) == 1, "Mismatched settings or results")
    print("Verified", repeat * 12, "measurements + 3 warm-ups.", "Rejected:", dict(rejected))
    return cells


def interval(values, baseline=None):
    """Percentile bootstrap of the mean or a difference of independent means."""
    rng = random.Random(62)
    n = len(values)
    means = []
    for _ in range(10000):
        value = sum(rng.choices(values, k=n)) / n
        if baseline is not None:
            value -= sum(rng.choices(baseline, k=n)) / n
        means.append(value)
    limits = stats.quantiles(means, n=40, method="inclusive")
    return limits[0], limits[-1]


def summarize(cells):
    """Rows are in block order. Flink contrasts use within-block differences."""
    for fraction in (None, *THRESHOLDS):
        for v in (*VARIANTS, "default-minus-short"):
            paired = v == "default-minus-short"
            group = cells["default" if paired else v, fraction]
            for metric in group[0]:
                if paired and metric not in ("job_ms", "detect_ms", "resume_ms", "recover_ms"):
                    continue
                values = [r[metric] for r in group]
                if paired:
                    values = [x - y[metric] for x, y in zip(values, cells["short", fraction])]
                if metric == "overhead_ms":
                    low, high = interval([r["job_ms"] for r in group],
                                         [r["job_ms"] for r in cells[v, None]])
                else:
                    low, high = interval(values)
                yield [v, fraction, metric, len(values), *[round(x, 3) for x in
                       (stats.mean(values), stats.median(values), stats.stdev(values),
                        min(values), max(values), low, high)]]


def chart(cells, metric):
    """Dot plot with a dedicated strip for each profile and threshold."""
    detection = metric == "detect_ms"
    fractions = THRESHOLDS if detection else (None, *THRESHOLDS)
    title = "Failure detection after Docker kill" if detection else "Job duration by failure threshold"
    unit = "Logarithmic time axis" if detection else "Linear time axis"
    groups = {(v, f): [r[metric] for r in cells[v, f]] for f in fractions for v in VARIANTS}
    peak = max(map(max, groups.values()))
    if detection:
        require(min(map(min, groups.values())) > 0, "Detection plot requires strictly positive durations")
        lo = math.floor(math.log10(min(map(min, groups.values()))))
        hi = max(lo + 1, math.ceil(math.log10(peak)))
        ticks = [10**i for i in range(lo, hi + 1)]

        def x(ms):
            return 290 + 525 * (math.log10(ms) - lo) / (hi - lo)
    else:
        step = 10000 if peak > 30000 else 5000
        ticks = list(range(0, peak + step, step))

        def x(ms):
            return 290 + 525 * ms / ticks[-1]

    def duration(ms):
        return f"{ms:.1f} ms" if ms < 1000 else f"{ms / 1000:.2f} s"

    height = 184 + 134 * len(fractions)
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="1060" height="{height}" viewBox="0 0 1060 {height}">',
             f'<title>{title}</title>', '<rect width="100%" height="100%" fill="#ffffff"/>',
             '<g font-family="Arial, Helvetica, sans-serif" fill="#17283c">']

    def label(px, py, value, size=14, anchor="start", bold=400, color="#17283c"):
        parts.append(f'<text x="{px}" y="{py}" text-anchor="{anchor}" font-size="{size}" '
                     f'font-weight="{bold}" fill="{color}">{value}</text>')

    label(30, 40, title, 26, bold=700)
    n = len(next(iter(groups.values())))
    label(30, 68, f"One dot per run  /  {n} runs per row  /  Vertical mark shows the mean  /  {unit}", 15,
          color="#465b71")
    for pos, name in [(30, "Kill at"), (130, "Profile"), (925, "Mean"), (1030, "Median")]:
        label(pos, 108, name, 14, "end" if pos > 800 else "start", 700)
    for tick in ticks:
        pos = x(tick)
        parts.append(f'<path d="M {pos} 120 V {height-64}" stroke="#d7e1eb"/>')
        label(pos, 108, f"{tick} ms" if detection and tick < 1000 else f"{tick//1000} s", 13, "middle")
    for i, f in enumerate(fractions):
        top = 120 + 134 * i
        parts.append(f'<path d="M 30 {top} H 1030" stroke="#c5d3df"/>')
        label(30, top + 72, f"{f:.0%}" if f else "None", 16, bold=700)
        for j, v in enumerate(VARIANTS):
            y = top + 28 + j * 39
            series = groups[v, f]
            color = COLORS[v]
            label(130, y + 5, LABELS[v], 15, bold=600, color=color)
            for k, ms in enumerate(series):
                cy = y + (k - (n - 1) / 2) * 18 / (n - 1)
                parts.append(f'<circle cx="{x(ms):.2f}" cy="{cy:.2f}" r="4.3" fill="{color}" opacity=".72">'
                             f'<title>Block {k+1}, {ms} ms</title></circle>')
            parts.append(f'<path d="M {x(stats.mean(series)):.2f} {y-14} v 28" stroke="#17283c" stroke-width="2"/>')
            label(925, y + 5, duration(stats.mean(series)), 15, "end", 600)
            label(1030, y + 5, duration(stats.median(series)), 15, "end")
    label(30, height - 23, "Kill thresholds use each profile’s mean baseline job time. Warm-ups are excluded.",
          14, color="#465b71")
    return "\n".join(parts + ["</g></svg>", ""])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--repeat", type=int, default=10)
    args = parser.parse_args()
    if args.repeat < 2:
        parser.error("need at least two observations per cell")
    cells = load(args.folder, args.repeat)
    summary = list(summarize(cells))
    with (args.folder / "summary.csv").open("w", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow("profile kill_at metric n mean median sample_sd min max ci95_low ci95_high".split())
        writer.writerows(summary)
    for metric in ("job_ms", "detect_ms"):
        (args.folder / f"{metric}.svg").write_text(chart(cells, metric))


if __name__ == "__main__":
    main()
