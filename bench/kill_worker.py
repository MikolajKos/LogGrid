"""Benchmark and kill -9 check for LogGrid telemetry statistics.

Runs the docker compose cluster (master + N workers), analyzes a telemetry
dataset from /data/logs and, optionally, kills K workers with SIGKILL once a
given fraction of chunks is done. Each run compares the statistics returned by
the master with the reference program (tools/reference/ref.py): count, errors,
sumScaled, minScaled and maxScaled must be equal, failedChunks must be 0 and
the sum must not overflow. Each run's time is recorded, so runs without a kill
also serve as throughput measurements.

Verdicts: PASS, FAIL (statistics differ from the reference, hung session or the
master failed after the search started), INVALID (the kill did not test
recovery) and ERROR (the cluster could not be started, so the run tested nothing).

Usage (from the repository root):
    python3 bench/kill_worker.py --dataset ch60.csv                  # baseline + kills at 25/50/75%
    python3 bench/kill_worker.py --dataset ch60.csv --kill-at --repeat 5   # timing runs only
    python3 bench/kill_worker.py --dataset ch60.csv --workers 2 4 --kill-count 1 --worker-cpus 2
    python3 bench/kill_worker.py --dataset ch60.csv --reference ch60.ref.json
    python3 bench/kill_worker.py --dataset ch60.csv --kill-at --chunk-mb 16   # 16 MiB chunks

The reference is read from --reference, or from <dataset>.ref.json next to the
data. If that file is missing or older than the data, ref.py is run and its
output is saved there.

Results go to bench/results/kill_worker_<date>-<time>.csv, one file per series
(or to the file given with --csv).
"""

import argparse
import csv
import datetime
import json
import math
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

MASTER = "http://localhost:8080"   # default LOGGRID_HTTP_PORT; main() clears the variable
DATA_ROOT = Path("/data/logs")      # mounted into the master and workers as /app/data
REPO_ROOT = Path(__file__).resolve().parent.parent
REF_SCRIPT = REPO_ROOT / "tools" / "reference" / "ref.py"

# Fields of the reference JSON and of the status API's "stats" object that must be equal
COMPARED_FIELDS = [
    ("count", "count"),
    ("errors", "errors"),
    ("scale", "scale"),
    ("sum_scaled", "sumScaled"),
    ("min_scaled", "minScaled"),
    ("max_scaled", "maxScaled"),
]


class SessionHung(Exception):
    """The search did not reach Done before the deadline."""


class ClusterNotReady(Exception):
    """The master or the workers did not start; the run tested nothing."""


def post_json(url, data):
    body = json.dumps(data).encode()
    req = urllib.request.Request(url, data=body,
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read())


def get_json(url):
    with urllib.request.urlopen(url, timeout=5) as resp:
        return json.loads(resp.read())


def run(params):
    try:
        res = subprocess.run(params, capture_output=True, text=True, check=True)
        return res.stdout
    except subprocess.CalledProcessError as e:
        # Docker Desktop's WSL shim prints its errors on stdout, so show both streams
        print("Error occurred:", (e.stderr or "") + (e.stdout or ""))
        raise


def wait_for_master(url, timeout_s):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            get_json(url)
            return  # 200 OK: master is listening
        except urllib.error.HTTPError:
            return  # 404: master is listening, the session just does not exist
        except (urllib.error.URLError, ConnectionResetError):
            time.sleep(0.5)  # no connection yet

    raise ClusterNotReady("Master not ready")


def get_status(url):
    """Reads the session status, or returns None if this one request was too slow.

    A slow reply is not a failure: the next poll tries again. A refused
    connection or an HTTP error means the master is broken and is raised.
    """
    try:
        return get_json(url)
    except TimeoutError:            # urlopen read timeout (socket.timeout)
        return None
    except urllib.error.URLError as e:
        if isinstance(e.reason, TimeoutError):  # connect timeout
            return None
        raise


def wait_for_done(search_id, url_base, timeout_s):
    deadline = time.monotonic() + timeout_s
    url = f"{url_base.rstrip('/')}/{search_id}"

    while time.monotonic() < deadline:
        answer = get_status(url)
        if answer is not None and answer["state"] == "Done":
            return answer
        time.sleep(0.05)

    raise SessionHung(f"session not Done after {timeout_s:.0f} s")


# ---------------------------------------------------------------------------
# Test data and reference
# ---------------------------------------------------------------------------

def dataset_path(dataset):
    return DATA_ROOT / dataset


def dataset_files(dataset):
    """All regular files of the dataset, like the master's recursive scan."""
    path = dataset_path(dataset)
    if path.is_file():
        return [path]
    return [f for f in path.rglob("*") if f.is_file()]


def dataset_size_mb(dataset):
    return sum(f.stat().st_size for f in dataset_files(dataset)) / 1024**2


def check_dataset(dataset):
    """Stops the script unless LogGrid and ref.py would read the same files.

    The master scans a directory recursively and reads every regular file, while
    ref.py reads only the *.csv files directly in it. A directory is therefore
    accepted only if it holds nothing else.
    """
    path = dataset_path(dataset)
    if not path.exists():
        raise SystemExit(f"Dataset {path} does not exist. Put the data in {DATA_ROOT} "
                         "(for example with tools/generator/gen.py).")
    if path.is_dir():
        files = dataset_files(dataset)
        if not files:
            raise SystemExit(f"Dataset directory {path} is empty")
        other = [f for f in files if f.parent != path or f.suffix != ".csv"]
        if other:
            raise SystemExit(f"Dataset directory {path} contains files ref.py does not read "
                             f"(subdirectories or non-.csv files), e.g. {other[0]}")


def load_reference(dataset, reference_arg):
    """Returns the reference statistics as a dict, from a file or from ref.py.

    Without --reference the result is cached in <dataset>.ref.json and reused
    while it is newer than every data file.
    """
    if reference_arg:
        with open(reference_arg) as f:
            reference = json.load(f)
        if not has_reference_fields(reference):
            raise SystemExit(f"{reference_arg} lacks the fields of the current ref.py "
                             f"({', '.join(ref for ref, _ in COMPARED_FIELDS)})")
        return reference

    cache = dataset_path(dataset.rstrip("/") + ".ref.json")
    newest_data = max(f.stat().st_mtime for f in dataset_files(dataset))
    if cache.exists() and cache.stat().st_mtime >= newest_data:
        with open(cache) as f:
            reference = json.load(f)
        if has_reference_fields(reference):
            print(f"Using cached reference {cache}")
            return reference
        print(f"Cached reference {cache} has an old format, computing it again")

    if not REF_SCRIPT.exists():
        raise SystemExit(f"{REF_SCRIPT} not found; pass --reference with a precomputed JSON file")

    print(f"Computing the reference with {REF_SCRIPT.relative_to(REPO_ROOT)} ...")
    res = subprocess.run([sys.executable, str(REF_SCRIPT), str(dataset_path(dataset))],
                         capture_output=True, text=True)
    if res.returncode != 0:
        raise SystemExit(f"ref.py failed: {res.stderr}")
    reference = json.loads(res.stdout)

    try:
        cache.write_text(res.stdout)
        print(f"Saved the reference to {cache}")
    except OSError as e:
        print(f"Could not save the reference to {cache}: {e}")
    return reference


def has_reference_fields(reference):
    """True if the JSON comes from the current ref.py (with the scaled fields)."""
    return all(ref in reference for ref, _ in COMPARED_FIELDS)


def compare_stats(stats, reference):
    """Names of the fields where LogGrid differs from the reference (empty list = equal).

    minScaled and maxScaled are absent in LogGrid and null in ref.py when count is 0.
    """
    return [api for ref, api in COMPARED_FIELDS if stats.get(api) != reference.get(ref)]


# ---------------------------------------------------------------------------
# One scenario
# ---------------------------------------------------------------------------

def wait_for_workers(count, timeout_s):
    """Waits until the master has received Hello from `count` workers."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        logs = run(["docker", "compose", "logs", "master-node"])
        if logs.count("Hello message") >= count:
            return
        time.sleep(0.2)

    raise ClusterNotReady(f"Not all {count} workers connected")


def count_reclaimed(expected, timeout_s=3):
    """Number of 'Reclaimed task' lines in the master log, waiting up to timeout_s for `expected`."""
    deadline = time.monotonic() + timeout_s
    while True:
        found = run(["docker", "compose", "logs", "master-node"]).count("Reclaimed task")
        if found >= expected or time.monotonic() >= deadline:
            return found
        time.sleep(0.2)


def worker_containers():
    """Names of the running worker containers, sorted (loggrid-worker-1, -2, ...)."""
    out = run(["docker", "compose", "ps", "--format", "{{.Name}}", "worker"])
    return sorted(out.split(), key=lambda name: int(name.rsplit("-", 1)[1]))


def run_scenario(dataset, kill_at, reference, timeout_s, build, workers, kill_count):
    """Runs one analysis on a fresh cluster.

    kill_at: fraction of chunks done (0..1) at which `kill_count` workers get
             SIGKILL, or None for a run without a failure.
    """
    result = {"kill_at": kill_at, "ref_count": reference["count"], "killed_at_chunk": None,
              "workers": workers, "kill_count": kill_count if kill_at is not None else 0}

    started = False                 # errors before the search are ERROR, after it FAIL
    try:
        run(["docker", "compose", "up", "-d", "--scale", f"worker={workers}"]
            + (["--build"] if build else []))
        wait_for_master(f"{MASTER}/api/status/0", 30)
        wait_for_workers(workers, 30)

        start = time.monotonic()
        search_id = post_json(f"{MASTER}/api/search", {"path": dataset})["searchId"]
        started = True

        if kill_at is not None:
            deadline = start + timeout_s
            while time.monotonic() < deadline:
                status = get_status(f"{MASTER}/api/status/{search_id}")
                if status is None:
                    continue        # slow reply, poll again
                done, total = status["chunksDone"], status["chunksTotal"]
                if status["state"] == "Done":
                    break  # finished before the kill point: the run is not valid
                if total and done >= kill_at * total:
                    victims = worker_containers()[:kill_count]
                    run(["docker", "kill"] + victims)  # SIGKILL by default
                    result["killed_at_chunk"] = f"{done}/{total}"
                    break
                time.sleep(0.05)

        remaining = timeout_s - (time.monotonic() - start)
        status = wait_for_done(search_id, f"{MASTER}/api/status", remaining)
        result["time_s"] = time.monotonic() - start
        result["chunks"] = f"{status['chunksDone']}/{status['chunksTotal']}"
        # Session time measured by the master, without HTTP and polling; None if the
        # master does not report metrics
        result["engine_ms"] = (status.get("metrics") or {}).get("durationMs")

        stats = status["stats"]
        result["count"] = stats["count"]
        result["errors"] = stats["errors"]
        result["failed_chunks"] = stats["failedChunks"]
        result["overflow"] = stats["overflow"]
        result["mismatch"] = compare_stats(stats, reference)

        # The master logs this once per lost worker that had tasks in flight. Docker may
        # show the line a moment after the session is Done, so read the logs a few times
        result["reclaimed"] = count_reclaimed(expected=result["kill_count"])

    except ClusterNotReady as e:
        result["error"] = f"setup: {e}"
        result["setup_error"] = True
    except Exception as e:
        # Anything after the search started (hung session, master crash or
        # refused connection, bad status JSON) is a FAIL of the system under test.
        # It is recorded as a row instead of stopping the series.
        result["error"] = f"{type(e).__name__}: {e}"
        result["setup_error"] = not started
    finally:
        try:
            run(["docker", "compose", "down", "--remove-orphans"])
        except subprocess.CalledProcessError:
            # A failed teardown must not hide the run's error or stop the series
            result.setdefault("error", "docker compose down failed")

    result["ok"] = verdict(result)
    return result


def verdict(r):
    if r.get("setup_error"):
        return f"ERROR ({r['error']})"
    if "error" in r:
        return f"FAIL ({r['error']})"
    if r["failed_chunks"]:
        return f"FAIL ({r['failed_chunks']} failed chunks)"
    if r["overflow"]:
        return "FAIL (sum overflow)"
    if r["mismatch"]:
        return f"FAIL (differs from reference: {', '.join(r['mismatch'])})"
    if r["kill_at"] is not None and r["killed_at_chunk"] is None:
        return "INVALID (finished before kill)"
    if r["kill_at"] is not None and r["reclaimed"] < r["kill_count"]:
        # The master logs one line per lost worker that had tasks in flight
        return (f"INVALID (only {r['reclaimed']} of {r['kill_count']} "
                "killed workers had tasks)")
    return "PASS"


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

def markdown_table(results):
    lines = [
        "| Workery | Zabite | Moment zabicia | Chunki przy zabiciu | Wykryte awarie | Wartości (ref) | Wartości | Czas sesji [s] | Czas silnika [s] | Wynik |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in results:
        kill = "brak" if r["kill_at"] is None else f"po {r['kill_at']:.0%} chunków"
        time_s = f"{r['time_s']:.2f}" if "time_s" in r else "-"
        engine_s = f"{r['engine_ms'] / 1000:.2f}" if r.get("engine_ms") is not None else "-"
        lines.append(
            f"| {r['workers']} | {r['kill_count']} | {kill} | {r['killed_at_chunk'] or '-'} "
            f"| {r.get('reclaimed', '-')} "
            f"| {r['ref_count']} | {r.get('count', '-')} | {time_s} | {engine_s} | {r['ok']} |"
        )
    return "\n".join(lines)


CSV_FIELDS = [
    "timestamp", "commit", "dataset", "files", "size_mb", "workers", "worker_cpus",
    "worker_threads", "chunk_mb", "kill_count", "kill_at", "killed_at_chunk", "reclaimed",
    "ref_count", "count", "errors", "failed_chunks", "chunks", "time_s", "engine_ms", "ok", "error",
]


def append_csv(path, row):
    """Appends one run to the CSV file, writing the header for a new file.

    Called after every run, so finished runs survive if the series stops midway.
    """
    path = Path(path)
    new_file = not path.exists()
    if not new_file:
        # Appending rows with other columns to an old file would shift the values
        with path.open(newline="") as f:
            header = next(csv.reader(f), [])
        if header != CSV_FIELDS:
            raise SystemExit(f"{path} has different columns; use a new --csv file")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_FIELDS, extrasaction="ignore")
        if new_file:
            writer.writeheader()
        writer.writerow(row)


def environment(context, results):
    cpus = (f"limit {context['worker_cpus']:g} CPU na workera"
            if context["worker_cpus"] else "bez limitu CPU")
    threads = (f"{context['worker_threads']} wątków na workera"
               if context["worker_threads"] else "liczba wątków automatyczna")
    # Chunk count comes from the master, so the line stays true for any chunk size
    chunks = next((r["chunks"].split("/")[1] for r in results if "chunks" in r), "?")
    return (f"Commit `{context['commit']}`, zbiór `{context['dataset']}`: {context['files']} plików, "
            f"{context['size_mb']} MB, {chunks} chunków po {context['chunk_mb']} MiB, "
            f"docker compose na jednej maszynie, "
            f"{cpus}, {threads}, referencja `tools/reference/ref.py`.")


def main():
    parser = argparse.ArgumentParser(description="LogGrid telemetry benchmark and kill -9 check")
    parser.add_argument("--dataset", default="ch60.csv",
                        help="file or directory under /data/logs (default: ch60.csv)")
    parser.add_argument("--reference",
                        help="precomputed ref.py JSON; default: <dataset>.ref.json, computed if missing")
    parser.add_argument("--kill-at", type=float, nargs="*", default=[0.25, 0.5, 0.75],
                        help="fractions of chunks done at which --kill-count workers are killed; "
                             "empty for timing runs without a kill")
    parser.add_argument("--no-baseline", action="store_true",
                        help="skip the run without a failure")
    parser.add_argument("--workers", type=int, nargs="+", default=[2],
                        help="numbers of workers to test, e.g. --workers 1 2 4 (default: 2)")
    parser.add_argument("--kill-count", type=int, default=1,
                        help="how many workers to kill at each kill point (default: 1)")
    parser.add_argument("--worker-cpus", type=float, default=0,
                        help="CPU limit per worker container, 0 = no limit (default: 0)")
    parser.add_argument("--worker-threads", type=int,
                        help="threads per worker (LOGGRID_WORKER_THREADS), 0 = auto; default: "
                             "--worker-cpus rounded up, or 0 without a CPU limit")
    parser.add_argument("--chunk-mb", type=int, default=5,
                        help="chunk size in MiB (LOGGRID_CHUNK_MB), 1 to 4096 (default: 5)")
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=180)
    parser.add_argument("--csv", help="CSV file for the results "
                             "(default: a new timestamped file in bench/results)")
    args = parser.parse_args()

    # Killing every worker leaves nobody to finish the session
    too_small = [w for w in args.workers if w <= args.kill_count]
    if args.kill_at and too_small:
        parser.error(f"--kill-count {args.kill_count} needs more workers than {too_small}")

    # Auto mode in the worker does not see the CPU limit, so match the threads to it
    if args.worker_threads is None:
        args.worker_threads = math.ceil(args.worker_cpus) if args.worker_cpus > 0 else 0
    if not 0 <= args.worker_threads <= 256:  # WorkerClient::kMaxThreads
        parser.error("--worker-threads must be from 0 to 256")
    if not 1 <= args.chunk_mb <= 4096:  # range checked by LoadMasterConfigFromEnv()
        parser.error("--chunk-mb must be from 1 to 4096")

    # Read by docker-compose.yml for every `docker compose up`; set here so a
    # value exported in the shell cannot change the run without being recorded
    os.environ["LOGGRID_WORKER_CPUS"] = f"{args.worker_cpus:g}"
    os.environ["LOGGRID_WORKER_THREADS"] = str(args.worker_threads)
    os.environ["LOGGRID_CHUNK_MB"] = str(args.chunk_mb)
    # The script talks to the API at MASTER and the Workers find the Master by its
    # service name, so the connection settings must keep their defaults: a host or
    # port exported in the shell (e.g. from the local run in README.md) would break
    # every run
    for name in ("LOGGRID_MASTER_HOST", "LOGGRID_MASTER_PORT", "LOGGRID_HTTP_PORT"):
        os.environ.pop(name, None)

    check_dataset(args.dataset)
    reference = load_reference(args.dataset, args.reference)
    print(f"Reference: count {reference['count']}, errors {reference['errors']}, "
          f"sum_scaled {reference['sum_scaled']}")

    # Same for every run in the series; stored in each CSV row so the file describes itself
    context = {
        "commit": run(["git", "rev-parse", "--short", "HEAD"]).strip(),
        "dataset": args.dataset,
        "files": len(dataset_files(args.dataset)),
        "size_mb": round(dataset_size_mb(args.dataset)),
        "worker_cpus": args.worker_cpus,
        "worker_threads": args.worker_threads,
        "chunk_mb": args.chunk_mb,
    }

    csv_path = args.csv or (Path(__file__).parent / "results" /
                            f"kill_worker_{datetime.datetime.now():%Y%m%d-%H%M%S}.csv")
    print(f"Results: {csv_path}")

    scenarios = ([] if args.no_baseline else [None]) + args.kill_at
    if not scenarios:
        parser.error("--no-baseline with an empty --kill-at leaves nothing to run")
    results = []
    build = True
    for _ in range(args.repeat):
        for workers, kill_at in [(w, k) for w in args.workers for k in scenarios]:
            r = run_scenario(args.dataset, kill_at, reference, args.timeout, build,
                             workers, args.kill_count)
            build = False  # images do not change between runs
            print(r)
            results.append(r)
            append_csv(csv_path, {
                **context,
                **r,
                "timestamp": datetime.datetime.now().isoformat(timespec="seconds"),
                "time_s": round(r["time_s"], 3) if "time_s" in r else None,
            })

    print()
    print(markdown_table(results))
    print()
    print(environment(context, results))

    if any(r["ok"].startswith(("FAIL", "ERROR")) for r in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
