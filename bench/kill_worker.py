"""Benchmark and kill -9 check for LogGrid telemetry statistics.

Runs the docker compose cluster (master + N workers), analyzes a telemetry
dataset from /data/logs and, optionally, kills K workers with SIGKILL at a given
fraction of the mean failure-free job time. Each run compares the statistics
returned by the master with the reference program (tools/reference/ref.py):
count, errors, sumScaled, minScaled and maxScaled must be equal, failedChunks
must be 0 and the sum must not overflow.

Order of one series: warm-up runs (they fill the page cache and are left out of
the mean), then per number of workers --repeat runs without a failure, then
--repeat runs for every kill point. The kill runs come last because both the kill
moment and overhead_ms need the mean failure-free job_ms.

With --cold the dataset is removed from the page cache right before every run,
warm-up runs included, so every run reads it from disk. This stands for data larger
than the RAM. The script checks that nothing of the dataset is left in the page cache
and gives the run an ERROR otherwise.

Times, as defined together with the Flink side in issue #63 (integers, ms):
    job_ms       session time measured by the master (metrics.durationMs)
    wall_ms      POST to Done seen by this script; a sanity check of job_ms
    overhead_ms  job_ms of a kill run minus the mean failure-free job_ms
    t_kill_ms    epoch time right before `docker kill`
    kill_cmd_ms  duration of the `docker kill` command itself
    detect_ms    t_kill_ms until the master detected the first lost worker
    resume_ms    t_kill_ms until the first reclaimed task was sent again
    recover_ms   t_kill_ms until the last reclaimed task was completed
detect_ms, resume_ms and recover_ms include the time Docker needs to deliver the
signal, so read them together with kill_cmd_ms.

Verdicts: PASS, FAIL (statistics differ from the reference, hung session or the
master failed after the search started), INVALID (the run did not test its scenario:
no recovery, a late kill, a worker lost for another reason or a system clock jump)
and ERROR (the cluster could not be started, so the
run tested nothing).

Usage (from the repository root):
    python3 bench/kill_worker.py --dataset ch60.csv                  # baseline + kills at 25/50/75%
    python3 bench/kill_worker.py --dataset ch60.csv --kill-at --repeat 5   # timing runs only
    python3 bench/kill_worker.py --dataset ch60.csv --workers 2 4 --kill-count 1 --worker-cpus 2
    python3 bench/kill_worker.py --dataset ch60.csv --worker-cpus 2 --worker-mem 4g  # RAM limit
    python3 bench/kill_worker.py --dataset ch60.csv --worker-cpus 2 --cold   # read from disk
    python3 bench/kill_worker.py --dataset ch60.csv --reference ch60.ref.json
    python3 bench/kill_worker.py --dataset ch60.csv --kill-at --chunk-mb 16   # 16 MiB chunks
    python3 bench/kill_worker.py --dataset ch60.csv --no-baseline --baseline-job-ms 1403

The reference is read from --reference, or from <dataset>.ref.json next to the
data. If that file is missing or older than the data, ref.py is run and its
output is saved there.

Results go to bench/results/kill_worker_<date>-<time>.csv, one file per series
(or to the file given with --csv).
"""

import argparse
import csv
import ctypes
import datetime
import json
import math
import mmap
import os
import statistics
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


# The failure times subtract the master's system clock from ours. If the system clock
# moves against the monotonic clock by more than this during a kill run, they are wrong
MAX_CLOCK_DRIFT_MS = 5

# A kill later than its planned moment by more than this share of the mean failure-free
# job time tests another scenario than the one in kill_at
MAX_KILL_DELAY = 0.05

# With --cold, a run starts only if at most this much of the dataset is still in the page cache
MAX_COLD_CACHED_MB = 1

# The master shows Done a moment before it records the end of the session, so metrics
# missing from a Done answer are read again for at most this long
METRICS_GRACE_S = 1.0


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


def get_json(url, timeout_s=5):
    with urllib.request.urlopen(url, timeout=timeout_s) as resp:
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


def get_status(url, timeout_s=5):
    """Reads the session status, or returns None if this one request was too slow.

    A slow reply is not a failure: the next poll tries again. A refused
    connection or an HTTP error means the master is broken and is raised.
    """
    try:
        return get_json(url, timeout_s)
    except TimeoutError:            # urlopen read timeout (socket.timeout)
        return None
    except urllib.error.URLError as e:
        if isinstance(e.reason, TimeoutError):  # connect timeout
            return None
        raise


def metrics_complete(metrics):
    """True if the session time and the resume time of every failure are recorded."""
    return (metrics["durationMs"] is not None
            and all(f["resumedAtMs"] is not None for f in metrics["failures"]))


def wait_for_done(search_id, url_base, timeout_s):
    """Returns the status of the finished session and the monotonic time Done was first seen.

    If the metrics are still incomplete after METRICS_GRACE_S, they are returned as they are
    and verdict() decides.
    """
    deadline = time.monotonic() + timeout_s
    url = f"{url_base.rstrip('/')}/{search_id}"
    done_at = None

    while time.monotonic() < deadline or done_at is not None:
        answer = get_status(url)
        if answer is not None and answer["state"] == "Done":
            done_at = done_at or time.monotonic()
            if metrics_complete(answer["metrics"]) or time.monotonic() - done_at > METRICS_GRACE_S:
                return answer, done_at
        time.sleep(0.05 if done_at is None else 0.005)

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


def parse_mem_mib(text):
    """MiB from a Docker-style size such as 4g, 512m or 4096 (MiB without a unit); 0 = no limit."""
    units = {"m": 1, "g": 1024}
    text = text.strip().lower()
    number, unit = (text[:-1], text[-1]) if text[-1:] in units else (text, "m")
    value = float(number) * units[unit]
    if value < 0 or value != int(value):
        raise ValueError(f"{text!r} is not a whole number of MiB")
    return int(value)


def check_worker_memory(names, limit_mib):
    """Stops the run unless Docker applied the RAM limit to every worker, with no swap.

    Docker reports 0 for both values when there is no limit. A limit that silently did
    not apply would make the run measure another setup than the one in its CSV row.
    """
    expected = limit_mib * 1024**2
    out = run(["docker", "inspect", "--format",
               "{{.Name}} {{.HostConfig.Memory}} {{.HostConfig.MemorySwap}}", *names])
    for line in out.splitlines():
        name, memory, swap = line.split()
        if int(memory) != expected or int(swap) != expected:
            raise ClusterNotReady(f"{name.lstrip('/')} has memory {memory} B and memory+swap "
                                  f"{swap} B, expected {expected} B for both")


def _libc():
    """libc with the argument types of mmap, munmap and mincore set, for cached_bytes()."""
    libc = ctypes.CDLL(None, use_errno=True)
    libc.mmap.restype = ctypes.c_void_p
    libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int,
                          ctypes.c_int, ctypes.c_long]
    libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
    return libc


def cached_bytes(path):
    """How many bytes of the file are in the page cache (Linux only).

    Maps the file without reading it and asks the kernel with mincore() which pages are
    resident. The page cache is shared by the whole machine, so this also counts pages
    that other containers read.
    """
    size = os.path.getsize(path)
    if size == 0:
        return 0
    libc = _libc()
    fd = os.open(path, os.O_RDONLY)
    try:
        addr = libc.mmap(None, size, mmap.PROT_READ, mmap.MAP_SHARED, fd, 0)
        if addr is None or addr == ctypes.c_void_p(-1).value:
            raise OSError(ctypes.get_errno(), f"mmap of {path} failed")
        try:
            pages = (size + mmap.PAGESIZE - 1) // mmap.PAGESIZE
            vec = (ctypes.c_ubyte * pages)()
            if libc.mincore(ctypes.c_void_p(addr), size, vec) != 0:
                raise OSError(ctypes.get_errno(), f"mincore of {path} failed")
            return sum(b & 1 for b in vec) * mmap.PAGESIZE
        finally:
            libc.munmap(ctypes.c_void_p(addr), size)
    finally:
        os.close(fd)


def evict_from_page_cache(paths):
    """Removes the files from the page cache and returns how many bytes of them are left.

    posix_fadvise(DONTNEED) drops the clean cached pages of one file, without root and
    without touching other files. Dirty pages stay, so fsync() first writes out a file
    that was just generated or copied. It is shared with the Flink script, which calls it
    after its JVM warm-up job.
    """
    for path in paths:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        finally:
            os.close(fd)
    return sum(cached_bytes(path) for path in paths)


def worker_containers():
    """Names of the running worker containers, sorted (loggrid-worker-1, -2, ...)."""
    out = run(["docker", "compose", "ps", "--format", "{{.Name}}", "worker"])
    return sorted(out.split(), key=lambda name: int(name.rsplit("-", 1)[1]))


def failure_times(failures, t_kill_ms):
    """detect_ms, resume_ms, recover_ms and reclaimed from the status API's "failures" list.

    With several killed workers: the first detection, the first resumed task and the
    last recovered task. A moment the master did not report gives None.
    """
    def since_kill(key, pick):
        moments = [f[key] for f in failures]
        return None if not moments or None in moments else pick(moments) - t_kill_ms

    return {
        "detect_ms": since_kill("detectedAtMs", min),
        "resume_ms": since_kill("resumedAtMs", min),
        "recover_ms": since_kill("recoveredAtMs", max),
        "reclaimed": sum(f["reclaimedTasks"] for f in failures),
    }


def run_scenario(dataset, kill_at, baseline_job_ms, reference, timeout_s, build, workers, kill_count,
                 worker_mem_mib=0, cold=False):
    """Runs one analysis on a fresh cluster.

    kill_at: fraction of baseline_job_ms (0..1) after which `kill_count` workers get
             SIGKILL, or None for a run without a failure.
    worker_mem_mib: RAM limit per worker that LOGGRID_WORKER_MEM must have set, 0 = none.
    cold: remove the dataset from the page cache right before the search starts.
    """
    result = {"kill_at": kill_at, "ref_count": reference["count"], "killed_at_chunk": None,
              "workers": workers, "kill_count": kill_count if kill_at is not None else 0}

    started = False                 # errors before the search are ERROR, after it FAIL
    try:
        run(["docker", "compose", "up", "-d", "--scale", f"worker={workers}"]
            + (["--build"] if build else []))
        wait_for_master(f"{MASTER}/api/status/0", 30)
        wait_for_workers(workers, 30)
        names = worker_containers()
        check_worker_memory(names, worker_mem_mib)
        if cold:
            # Last step before the search, after the cluster is up, so nothing reads the
            # dataset between the eviction and the start
            left = evict_from_page_cache(dataset_files(dataset))
            if left > MAX_COLD_CACHED_MB * 1024**2:
                raise ClusterNotReady(f"{left / 1024**2:.0f} MiB of the dataset still in the "
                                      f"page cache after eviction")
        # Chosen before the search, so that `docker compose ps` does not delay the kill
        victims = names[:kill_count] if kill_at is not None else []

        start = time.monotonic()
        search_id = post_json(f"{MASTER}/api/search", {"path": dataset})["searchId"]
        started = True

        kill_mono = None
        if kill_at is not None:
            planned = start + kill_at * baseline_job_ms / 1000
            time.sleep(max(0.0, planned - time.monotonic()))
            # Short timeout: a slow answer must not move the kill
            status = get_status(f"{MASTER}/api/status/{search_id}", timeout_s=0.2)
            # A session already Done is not killed: the run tests nothing and is INVALID
            if status is None or status["state"] != "Done":
                result["killed_at_chunk"] = (f"{status['chunksDone']}/{status['chunksTotal']}"
                                             if status else "?")
                kill_wall, kill_mono = time.time(), time.monotonic()
                result["kill_too_late"] = kill_mono - planned > MAX_KILL_DELAY * baseline_job_ms / 1000
                run(["docker", "kill"] + victims)  # SIGKILL by default
                result["t_kill_ms"] = int(kill_wall * 1000)
                result["kill_cmd_ms"] = round((time.monotonic() - kill_mono) * 1000)

        remaining = timeout_s - (time.monotonic() - start)
        status, done_at = wait_for_done(search_id, f"{MASTER}/api/status", remaining)
        result["wall_ms"] = round((done_at - start) * 1000)
        result["chunks"] = f"{status['chunksDone']}/{status['chunksTotal']}"

        metrics = status["metrics"]
        result["job_ms"] = metrics["durationMs"]
        result["failures"] = len(metrics["failures"])
        if kill_mono is not None:
            result["clock_drift_ms"] = round(
                ((time.time() - kill_wall) - (time.monotonic() - kill_mono)) * 1000, 1)
            result.update(failure_times(metrics["failures"], result["t_kill_ms"]))
            if result["job_ms"] is not None:
                result["overhead_ms"] = round(result["job_ms"] - baseline_job_ms)

        stats = status["stats"]
        result["count"] = stats["count"]
        result["errors"] = stats["errors"]
        result["failed_chunks"] = stats["failedChunks"]
        result["overflow"] = stats["overflow"]
        result["mismatch"] = compare_stats(stats, reference)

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
    if r["job_ms"] is None:
        return "FAIL (the master reported no session time)"
    if r["failures"] > r["kill_count"]:
        # A worker lost for another reason slows the run and mixes into the failure times
        return (f"INVALID ({r['failures']} lost workers with tasks, "
                f"but the script killed {r['kill_count'] if r['killed_at_chunk'] else 0})")
    if r["kill_at"] is None:
        return "PASS"
    if r["killed_at_chunk"] is None:
        return "INVALID (finished before kill)"
    if r["failures"] < r["kill_count"]:
        # The master records a failure only for a lost worker that had tasks in progress
        return f"INVALID (only {r['failures']} of {r['kill_count']} killed workers had tasks)"
    if r["recover_ms"] is None:
        return "FAIL (session Done, but the master did not report the recovery)"
    if abs(r["clock_drift_ms"]) > MAX_CLOCK_DRIFT_MS:
        return f"INVALID (system clock moved by {r['clock_drift_ms']} ms during the run)"
    if r["detect_ms"] < 0:
        return "INVALID (a worker was lost before the kill)"
    if r["kill_too_late"]:
        return f"INVALID (kill later than planned by over {MAX_KILL_DELAY:.0%} of the mean job time)"
    return "PASS"


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

def markdown_table(results):
    lines = [
        "| Workery | Zabite | Moment zabicia | Chunki przy zabiciu | job_ms | wall_ms | overhead_ms "
        "| kill_cmd_ms | detect_ms | resume_ms | recover_ms | Odzyskane zadania | Wynik |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]

    def cell(r, key):
        return "-" if r.get(key) is None else r[key]

    for r in results:
        kill = ("rozgrzewka" if r["warmup"] else "brak" if r["kill_at"] is None
                else f"po {r['kill_at']:.0%} czasu")
        values = " | ".join(str(cell(r, key)) for key in (
            "killed_at_chunk", "job_ms", "wall_ms", "overhead_ms", "kill_cmd_ms", "detect_ms",
            "resume_ms", "recover_ms", "reclaimed"))
        lines.append(f"| {r['workers']} | {r['kill_count']} | {kill} | {values} | {r['ok']} |")
    return "\n".join(lines)


CSV_FIELDS = [
    # Shared with the Flink results (issue #63)
    "system", "run", "warmup", "job_ms", "wall_ms", "t_kill_ms", "kill_cmd_ms", "detect_ms",
    "resume_ms", "recover_ms", "reclaimed", "throughput_mib_s", "overhead_ms",
    # LogGrid configuration and checks
    "timestamp", "commit", "dataset", "files", "size_mb", "workers", "worker_cpus",
    "worker_threads", "worker_mem_mb", "cold", "chunk_mb", "kill_count", "kill_at", "killed_at_chunk", "failures",
    "clock_drift_ms", "ref_count", "count", "errors", "failed_chunks", "chunks", "ok", "error",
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
    memory = (f"limit RAM {context['worker_mem_mb']} MiB na workera, bez swapu"
              if context["worker_mem_mb"] else "bez limitu RAM")
    cache = ("dane czytane z dysku (page cache czyszczony przed każdym przebiegiem)"
             if context["cold"] else "dane w page cache po rozgrzewce")
    # Chunk count comes from the master, so the line stays true for any chunk size
    chunks = next((r["chunks"].split("/")[1] for r in results if "chunks" in r), "?")
    return (f"Commit `{context['commit']}`, zbiór `{context['dataset']}`: {context['files']} plików, "
            f"{context['size_mb']} MB, {chunks} chunków po {context['chunk_mb']} MiB, "
            f"docker compose na jednej maszynie, "
            f"{cpus}, {threads}, {memory}, {cache}, referencja `tools/reference/ref.py`.")


def main():
    parser = argparse.ArgumentParser(description="LogGrid telemetry benchmark and kill -9 check")
    parser.add_argument("--dataset", default="ch60.csv",
                        help="file or directory under /data/logs (default: ch60.csv)")
    parser.add_argument("--reference",
                        help="precomputed ref.py JSON; default: <dataset>.ref.json, computed if missing")
    parser.add_argument("--kill-at", type=float, nargs="*", default=[0.25, 0.5, 0.75],
                        help="fractions of the mean failure-free job_ms at which --kill-count "
                             "workers are killed; empty for timing runs without a kill")
    parser.add_argument("--no-baseline", action="store_true",
                        help="skip the runs without a failure; needs --baseline-job-ms")
    parser.add_argument("--baseline-job-ms", type=float,
                        help="mean failure-free job_ms from an earlier series with the same "
                             "settings, used with --no-baseline")
    parser.add_argument("--warmup", type=int, default=1,
                        help="runs without a failure before the series, left out of the mean "
                             "(default: 1)")
    parser.add_argument("--workers", type=int, nargs="+", default=[2],
                        help="numbers of workers to test, e.g. --workers 1 2 4 (default: 2)")
    parser.add_argument("--kill-count", type=int, default=1,
                        help="how many workers to kill at each kill point (default: 1)")
    parser.add_argument("--worker-cpus", type=float, default=0,
                        help="CPU limit per worker container, 0 = no limit (default: 0)")
    parser.add_argument("--worker-mem", default="0",
                        help="RAM limit per worker container, e.g. 4g or 512m, covering the "
                             "process and its page cache, without swap; 0 = no limit (default: 0)")
    parser.add_argument("--cold", action="store_true",
                        help="remove the dataset from the page cache before every run, so it is "
                             "read from disk (Linux only)")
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

    if args.no_baseline and not args.kill_at:
        parser.error("--no-baseline with an empty --kill-at leaves nothing to run")
    if args.no_baseline != (args.baseline_job_ms is not None):
        parser.error("--no-baseline and --baseline-job-ms must be used together")
    if args.no_baseline and (args.baseline_job_ms <= 0 or len(args.workers) > 1):
        parser.error("--baseline-job-ms must be positive and fits only one number of --workers")
    if any(not 0 <= k < 1 for k in args.kill_at):
        parser.error("--kill-at fractions must be from 0 to below 1")
    if args.repeat < 1 or args.warmup < 0:
        parser.error("--repeat must be at least 1 and --warmup at least 0")

    # Auto mode in the worker does not see the CPU limit, so match the threads to it
    if args.worker_threads is None:
        args.worker_threads = math.ceil(args.worker_cpus) if args.worker_cpus > 0 else 0
    if not 0 <= args.worker_threads <= 256:  # WorkerClient::kMaxThreads
        parser.error("--worker-threads must be from 0 to 256")
    if not 1 <= args.chunk_mb <= 4096:  # range checked by LoadMasterConfigFromEnv()
        parser.error("--chunk-mb must be from 1 to 4096")
    try:
        args.worker_mem_mib = parse_mem_mib(args.worker_mem)
    except ValueError as e:
        parser.error(f"--worker-mem: {e}")
    if 0 < args.worker_mem_mib < 64:
        parser.error("--worker-mem below 64 MiB leaves no room for the worker process")

    # Read by docker-compose.yml for every `docker compose up`; set here so a
    # value exported in the shell cannot change the run without being recorded
    os.environ["LOGGRID_WORKER_CPUS"] = f"{args.worker_cpus:g}"
    os.environ["LOGGRID_WORKER_THREADS"] = str(args.worker_threads)
    os.environ["LOGGRID_WORKER_MEM"] = f"{args.worker_mem_mib}m"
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
        "system": "loggrid",
        "commit": run(["git", "rev-parse", "--short", "HEAD"]).strip(),
        "dataset": args.dataset,
        "files": len(dataset_files(args.dataset)),
        "size_mb": round(dataset_size_mb(args.dataset)),
        "worker_cpus": args.worker_cpus,
        "worker_threads": args.worker_threads,
        # Empty without a limit, like the files written before the column existed
        "worker_mem_mb": args.worker_mem_mib or "",
        # 1 with --cold; empty otherwise, like the files written before the column existed
        "cold": 1 if args.cold else "",
        "chunk_mb": args.chunk_mb,
    }

    csv_path = args.csv or (Path(__file__).parent / "results" /
                            f"kill_worker_{datetime.datetime.now():%Y%m%d-%H%M%S}.csv")
    print(f"Results: {csv_path}")

    size_mib = dataset_size_mb(args.dataset)
    results = []

    def measure(workers, kill_at=None, baseline_job_ms=None, warmup=False):
        r = run_scenario(args.dataset, kill_at, baseline_job_ms, reference, args.timeout,
                         build=not results,  # images do not change between runs
                         workers=workers, kill_count=args.kill_count,
                         worker_mem_mib=args.worker_mem_mib, cold=args.cold)
        r["run"] = len(results) + 1
        r["warmup"] = int(warmup)
        if kill_at is None and r.get("job_ms"):
            r["throughput_mib_s"] = round(size_mib / (r["job_ms"] / 1000), 1)
        print(r)
        results.append(r)
        append_csv(csv_path, {
            **context,
            **r,
            "timestamp": datetime.datetime.now().isoformat(timespec="seconds"),
        })
        return r

    for _ in range(args.warmup):
        measure(args.workers[0], warmup=True)

    no_baseline_for = []
    for workers in args.workers:
        baseline_job_ms = args.baseline_job_ms
        if not args.no_baseline:
            runs = [measure(workers) for _ in range(args.repeat)]
            valid = [r["job_ms"] for r in runs if r["ok"] == "PASS"]
            if not valid:
                no_baseline_for.append(workers)
                continue            # without a mean there is no kill moment
            baseline_job_ms = statistics.mean(valid)
            print(f"Mean failure-free job_ms with {workers} workers: {baseline_job_ms:.0f}")

        for _ in range(args.repeat):
            for kill_at in args.kill_at:
                measure(workers, kill_at, baseline_job_ms)

    print()
    print(markdown_table(results))
    print()
    print(environment(context, results))

    if no_baseline_for:
        print(f"No valid run without a failure for workers {no_baseline_for}, kill runs skipped")

    if any(r["ok"].startswith(("FAIL", "ERROR")) for r in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
