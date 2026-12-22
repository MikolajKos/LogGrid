"""Run #62 in serial blocks. Each block contains all three configurations."""

import argparse
import datetime
import json
import os
import random
import statistics
import uuid
from collections import Counter, defaultdict
from pathlib import Path

import kill_taskmanager as flink
import kill_worker as loggrid

VARIANTS = ("loggrid", "default", "short")
THRESHOLDS = (0.25, 0.5, 0.75)
# Same Flink restart policy and in-cluster JVM warm-up as kill_taskmanager.py (#61).
RESTART_DELAY_S = 0


def schedule(repeat):
    """Shuffle within blocks to avoid always measuring the same engine last."""
    rng = random.Random(62)
    for block in range(repeat + 1):
        for variant in rng.sample(VARIANTS, len(VARIANTS)):
            yield variant, None, block
    for block in range(1, repeat + 1):
        for fraction in rng.sample(THRESHOLDS, len(THRESHOLDS)):
            for variant in rng.sample(VARIANTS, len(VARIANTS)):
                yield variant, fraction, block


def measure(args, reference, variant, fraction, baseline):
    if variant != "loggrid":
        args.heartbeat = variant
        return flink.scenario(args, reference, fraction, baseline)

    row = loggrid.run_scenario(args.dataset.name, fraction, baseline, reference,
                               args.timeout, build=False, workers=2, kill_count=1,
                               worker_mem_mib=args.worker_mem_mib)
    if fraction is None and row.get("job_ms"):
        row["throughput_mib_s"] = round(args.dataset.stat().st_size / 1024**2 * 1000 / row["job_ms"], 1)
    return row, {}


def study(args, reference):
    """Keep rejected attempts. Replace only INVALID samples, at most twice."""
    commit = loggrid.run(["git", "rev-parse", "--short", "HEAD"]).strip()
    times = defaultdict(list)
    counts = Counter()
    for variant, fraction, block in schedule(args.repeat):
        baseline = statistics.mean(times[variant]) if fraction is not None else None
        for attempt in range(3):
            row, details = measure(args, reference, variant, fraction, baseline)
            counts[variant] += 1
            row.update(system="loggrid" if variant == "loggrid" else "flink",
                       commit=commit, dataset=args.dataset.name, files=1,
                       size_mb=round(args.dataset.stat().st_size / 1024**2),
                       run=counts[variant], warmup=int(block == 0), workers=2,
                       worker_cpus=2.0, worker_threads=2, chunk_mb=5,
                       worker_mem_mb=args.worker_mem_mib or "",
                       timestamp=datetime.datetime.now().astimezone().isoformat(timespec="seconds"))
            loggrid.append_csv(args.out / f"{variant}.csv", row)
            with (args.out / "observations.jsonl").open("a") as stream:
                print(json.dumps(dict(variant=variant, run=row["run"], block=block,
                                      attempt=attempt, baseline_job_ms=baseline,
                                      tm_process_mib=None if variant == "loggrid" else args.tm_process_mib,
                                      **details)), file=stream)
            print(sum(counts.values()), variant, block, fraction, row["ok"], row.get("job_ms"), flush=True)
            if row["ok"] == "PASS":
                if block and fraction is None:
                    times[variant].append(row["job_ms"])
                break
            if not row["ok"].startswith("INVALID") or attempt == 2:
                raise SystemExit(f"Stopped on {variant} run {row['run']}: {row['ok']}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--reference", type=Path)
    parser.add_argument("--images", default="loggrid", help="Compose project used to build the LogGrid images")
    parser.add_argument("--repeat", type=int, default=10)
    parser.add_argument("--jar", type=Path, default=flink.FLINK / "job/target/flink-job-1.0.0-SNAPSHOT.jar")
    flink.add_memory_options(parser)
    args = parser.parse_args()
    flink.resolve_memory(parser, args)
    args.dataset, args.jar = args.dataset.resolve(), args.jar.resolve()
    if args.repeat < 1 or not args.dataset.is_file() or not args.dataset.stat().st_size or not args.jar.is_file():
        parser.error("need positive repetitions, a nonempty CSV and a built job JAR")
    reference = loggrid.load_reference(str(args.dataset), args.reference)
    args.out.mkdir(parents=True, exist_ok=False)
    args.workers, args.parallelism, args.timeout = 2, 4, 240
    args.restart, args.failover = "fixed-delay", "region"
    args.restart_delay, args.cold, args.cold_jvm = RESTART_DELAY_S, False, False
    os.environ.update(COMPOSE_FILE=str(Path(__file__).resolve().with_name("heartbeat.compose.yml")),
                      COMPOSE_PROJECT_NAME="loggrid62-" + uuid.uuid4().hex[:12],
                      LOGGRID_WORKER_MEM=f"{args.worker_mem_mib}m",
                      STUDY_INPUT=str(args.dataset.parent), STUDY_IMAGES=args.images)
    study(args, reference)


if __name__ == "__main__":
    main()
