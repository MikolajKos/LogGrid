"""Compare Flink job durations with and without the loss of an active TaskManager."""

import argparse
import datetime
import json
import math
import os
import re
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from itertools import count
from pathlib import Path

from kill_worker import (CSV_FIELDS, MAX_CLOCK_DRIFT_MS, MAX_COLD_CACHED_MB, MAX_KILL_DELAY,
                         REPO_ROOT, ClusterNotReady, append_csv, check_worker_memory,
                         evict_from_page_cache, load_reference, parse_mem_mib)

CHUNK_MB = 5
MIN_TM_PROCESS_MIB = 984
FLINK = REPO_ROOT / "flink"
TERMINAL = {"FINISHED", "FAILED", "CANCELED", "SUSPENDED"}
STATS = ("count", "errors", "scale", "sum_scaled", "min_scaled", "max_scaled")


class WrongResult(RuntimeError):
    """The job finished, but its statistics overflowed or differ from ref.py."""


def run(argv, *, env=None, timeout=30):
    """Run a command and return its standard output with surrounding whitespace removed.

    A nonzero exit code raises RuntimeError with the end of the command output. The caller can
    supply a cluster-specific environment and override the timeout in seconds.
    """
    proc = subprocess.run(argv, env=env, timeout=timeout, capture_output=True, text=True)
    if proc.returncode:
        raise RuntimeError(f"{' '.join(map(str, argv))}: {(proc.stderr or proc.stdout).strip()[-1500:]}")
    return proc.stdout.strip()


def get_json(url):
    """Fetch and decode one JSON response from the Flink REST API.

    The three-second request timeout limits a single poll. The monitor tracks the overall job
    deadline separately.
    """
    with urllib.request.urlopen(url, timeout=3) as response:
        return json.load(response)


def read_stats(output):
    """Extract the TelemetryJob result from the Flink client's mixed log output.

    Ignore ordinary log messages and look for JSON objects containing a count. Require exactly
    one such object with all six statistics so a run cannot accidentally report another result.
    """
    # The CLI mixes logs with the JSON result. Accept only one complete summary.
    summaries = []
    for line in output.splitlines():
        if line.startswith("{"):
            try:
                payload = json.loads(line)
            except ValueError:
                continue
            if isinstance(payload, dict) and "count" in payload:
                summaries.append(payload)
    if len(summaries) != 1 or any(field not in summaries[0] for field in STATS):
        raise RuntimeError("expected exactly one complete TelemetryJob JSON summary")
    return summaries[0]


def validate_stats(actual, reference):
    """Check the Flink result against the statistics computed by ref.py.

    Compare both types and values to preserve fixed-point precision. Raise WrongResult on
    overflow or a mismatch, even if Python would consider an integer and a float equal.
    """
    if actual.get("overflow", False):
        raise WrongResult("sum overflow")
    wrong = [field for field in STATS if
             type(actual[field]) is not type(reference[field]) or actual[field] != reference[field]]
    if wrong:
        raise WrongResult(f"differs from ref.py: {', '.join(wrong)}")


def container_for(task, containers):
    """Find the Docker container running the selected Flink subtask.

    Match the TaskManager ID against container IDs, hostnames or the host part of an address
    such as 172.20.0.4:41441-abcdef. Return the full container ID only if exactly one candidate
    matches.
    """
    identity = task["taskmanager-id"]
    host = identity.rsplit(":", 1)[0].strip("[]") if ":" in identity else ""
    matches = []
    for container in containers:
        cid = container["Id"]
        hostname = container["Config"]["Hostname"]
        ips = {net["IPAddress"] for net in container["NetworkSettings"]["Networks"].values()}
        if identity in {cid, cid[:12], hostname} or (host and host in ips | {hostname}):
            matches.append(cid)
    if len(matches) != 1:
        raise RuntimeError(f"cannot map Flink TaskManager {identity!r} to one benchmark container")
    return matches[0]


class Cluster:
    """Manage the Docker Compose cluster for one benchmark run.

    Each run gets its own project name and local REST port. The JobManager coordinates the job
    and exposes its state. TaskManagers execute the work and are the only containers eligible
    for failure injection.
    """
    def __init__(self, dataset, workers, restart, *, failover="region", heartbeat="default", parallelism=None, restart_delay=0,
                 worker_mem_mib=0, tm_process_mib=None):
        """Prepare the Compose command and environment without starting containers.

        Mount the dataset directory and choose the restart policy. The fixed-delay option allows
        three retries with a configurable delay. Spare slots let the surviving workers run
        the same source parallelism without increasing their CPU quotas.
        """
        self.workers = workers
        self.worker_mem_mib = worker_mem_mib
        self.failover = failover
        self.parallelism = parallelism or workers * 2
        self.slots = max(2, math.ceil(self.parallelism / max(workers - 1, 1)))
        self.timing = {}
        self.placement = {}
        self.observations = {}
        self.containers = None
        self.total = math.ceil(dataset.stat().st_size / (CHUNK_MB * 1024**2))
        self.completed = set()
        self.offset = 0
        self.log_process = None
        self.log_file = None
        self.killed_at = None
        self.env = {**os.environ, "FLINK_DATA_DIR": str(dataset.parent),
                    "FLINK_REST_BIND": "127.0.0.1::8081"}
        self.env.pop("COMPOSE_PROFILES", None)
        common = "taskmanager.load-balance.mode: SLOTS"
        if heartbeat == "short":
            common += "\nheartbeat.interval: 1000 ms\nheartbeat.timeout: 8000 ms"
        self.env["FLINK_TM_SLOTS"] = str(self.slots)
        self.env["FLINK_TM_MEM"] = f"{worker_mem_mib}m"
        self.env["FLINK_TASKMANAGER_EXTRA"] = common
        if tm_process_mib is not None:
            self.env["FLINK_TASKMANAGER_EXTRA"] += (
                f"\ntaskmanager.memory.process.size: {tm_process_mib}m")
        self.env["FLINK_JOBMANAGER_EXTRA"] = (
            common + "\nweb.refresh-interval: 50 ms"
            + f"\njobmanager.execution.failover-strategy: {failover}"
        )
        if restart == "fixed-delay":
            self.env["FLINK_JOBMANAGER_EXTRA"] += (
                "\nrestart-strategy.type: fixed-delay"
                "\nrestart-strategy.fixed-delay.attempts: 3"
                f"\nrestart-strategy.fixed-delay.delay: {restart_delay} s"
            )
        self.compose = ["docker", "compose", "--env-file", os.devnull, "-f",
                        str(FLINK / "docker-compose.yml"), "-p", "loggrid61-" + uuid.uuid4().hex[:12]]

    def start(self):
        """Start the requested workers and wait until Flink can schedule the job.

        Discover the local REST port assigned by Docker. Poll the JobManager until all workers
        register and all configured slots become available.
        """
        run(self.compose + ["up", "-d", "--pull", "never", "--scale",
                            f"taskmanager={self.workers}", "jobmanager", "taskmanager"],
            env=self.env, timeout=90)
        endpoint = run(self.compose + ["port", "jobmanager", "8081"], env=self.env)
        if not re.fullmatch(r"127\.0\.0\.1:\d+", endpoint):
            raise RuntimeError(f"expected a loopback REST endpoint, got {endpoint!r}")
        self.url = "http://" + endpoint
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            try:
                overview = self.get("/overview")
                if (overview["taskmanagers"] == self.workers
                        and overview["slots-available"] == self.slots * self.workers):
                    self.containers = self.inspect_workers()
                    check_worker_memory([c["Id"] for c in self.containers], self.worker_mem_mib)
                    return
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                pass
            time.sleep(0.2)
        raise RuntimeError("Flink did not register the expected TaskManagers and slots")

    def get(self, path):
        """Read a REST path such as /overview from this run's JobManager."""
        return get_json(self.url + path)

    def start_job(self, args, output, reference):
        """Only the timed submission emits split markers, even when logs replay history."""
        run(self.compose + ["cp", str(args.jar), "jobmanager:/tmp/benchmark.jar"], env=self.env)
        command = self.compose + [
            "exec", "-T", "jobmanager", "flink", "run", "-p", str(args.parallelism),
            "/tmp/benchmark.jar", f"/data/{args.dataset.name}",
        ]
        if not getattr(args, "cold_jvm", True):
            result = run(command, env=self.env, timeout=args.timeout)
            validate_stats(read_stats(result), reference)
            jobs = self.get("/jobs/overview")["jobs"]
            if len(jobs) != 1 or jobs[0]["state"] != "FINISHED":
                raise RuntimeError("expected one finished warm-up job")
            self.observations["warmup_jid"] = jobs[0]["jid"]
        if args.cold:
            left = evict_from_page_cache([args.dataset])
            if left > MAX_COLD_CACHED_MB * 1024**2:
                raise ClusterNotReady(f"{left / 1024**2:.0f} MiB of the dataset still in the "
                                      f"page cache after eviction")

        self.log_file = tempfile.TemporaryFile()
        self.log_process = subprocess.Popen(
            self.compose + ["logs", "--follow", "--no-color", "taskmanager"],
            env=self.env, stdout=self.log_file)
        self.submitted = time.monotonic()
        return subprocess.Popen(command + ["--report-splits"], env=self.env,
                                stdout=output, stderr=subprocess.STDOUT)

    def progress(self):
        """Count unique exhausted 5 MiB splits across all TaskManagers.

        Read only complete lines from the live Compose log. A restarted reader may emit
        the same split ID again. Keep the log writer's file offset independent of ours.
        """
        fd = self.log_file.fileno()
        end = os.fstat(fd).st_size
        while self.offset < end:
            data = os.pread(fd, min(end - self.offset, 1024 * 1024), self.offset)
            lines = data[:data.rfind(b"\n") + 1]
            if not lines:
                if self.offset + len(data) < end:
                    raise RuntimeError("oversized TaskManager log line")
                break
            self.offset += len(lines)
            for marker in re.finditer(rb"LOGGRID_SPLIT_DONE (\d+)\r?$", lines, re.MULTILINE):
                index = int(marker[1])
                if index >= self.total:
                    raise RuntimeError("split ID outside the input file")
                self.completed.add(index)
        return len(self.completed)

    def inspect_workers(self):
        """Cache only this project's running workers before the timed job starts."""
        ids = run(self.compose + ["ps", "-q", "--status", "running", "taskmanager"],
                  env=self.env).splitlines()
        if not ids:
            raise RuntimeError("no running benchmark TaskManager containers")
        containers = json.loads(run(["docker", "inspect", *ids], env=self.env))
        if any(c["Config"]["Labels"].get("com.docker.compose.project") != self.compose[-1]
               or c["Config"]["Labels"].get("com.docker.compose.service") != "taskmanager"
               for c in containers):
            raise RuntimeError("refusing to kill a container outside the benchmark project")
        return containers

    def kill(self, task):
        """Stop the selected reader's worker and time the command separately.

        Docker IDs are immutable and were checked against this Compose project. The split
        count is a diagnostic snapshot only. Do not stop a worker after input exhaustion.
        """
        victim = container_for(task, self.containers or self.inspect_workers())
        done = self.progress()
        if done == self.total:
            return None
        self.kill_wall = time.time()
        self.kill_mono = time.monotonic()
        run(["docker", "kill", victim], env=self.env, timeout=10)
        self.timing.update(t_kill_ms=int(self.kill_wall * 1000),
                           kill_cmd_ms=round((time.monotonic() - self.kill_mono) * 1000))
        self.killed_at = f"{done}/{self.total}" if self.log_process.poll() is None else "?"
        return victim[:12]

    def down(self):
        """Remove this run's Compose containers and network, including stopped workers."""
        try:
            run(self.compose + ["down", "--remove-orphans"], env=self.env, timeout=45)
        finally:
            if self.log_process is not None:
                if self.log_process.poll() is None:
                    self.log_process.terminate()
                try:
                    self.log_process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    self.log_process.kill()
                    self.log_process.wait()
            if self.log_file is not None:
                self.log_file.close()


def source_tasks(cluster, path, job):
    """Read the bounded telemetry source only. The downstream sink is never a kill target."""
    for vertex in job["vertices"]:
        if "Telemetry CSV" in vertex["name"]:
            return cluster.get(f"{path}/vertices/{vertex['id']}")["subtasks"]
    return []


def recovery_metrics(history, before, after, kill_ms, *, failover="region"):
    """Measure the first detection and recovery of every reader expected to restart.

    A single failure can create several exception entries. Match the TaskManager identity
    and use the earliest event after the signal. Flink's start-time includes deployment,
    so subtract the final RUNNING duration from the finish timestamp for the actual start.
    """
    victim = before[0]["taskmanager-id"]
    entries = history["exceptionHistory"]["entries"]
    events = [event for root in entries for event in [root, *root.get("concurrentExceptions", [])]]
    detected = [event["timestamp"] for event in events
                if event["timestamp"] >= kill_ms and
                (event.get("taskManagerId") == victim or victim in event.get("stacktrace", ""))]
    lost = {t["subtask"] for t in before}
    if not detected or len(lost) != len(before) or any(t["attempt"] != 0 for t in before):
        return None

    # A full failover also restarts readers on surviving workers. In region mode
    # those readers must stay on their original attempt for this independent source.
    final_ids = {t["subtask"] for t in after}
    if len(final_ids) != len(after) or not lost <= final_ids:
        return None
    expected = final_ids if failover == "full" else lost
    if any(t["status"] != "FINISHED" or t["attempt"] != int(t["subtask"] in expected)
           for t in after):
        return None
    retries = [t for t in after if t["subtask"] in expected]
    running = [t["status-duration"]["RUNNING"] for t in retries]
    if min(running) < 0:
        return None
    resume = min(t["end-time"] - span for t, span in zip(retries, running))
    recover = max(t["end-time"] for t in retries)
    if not min(detected) <= resume <= recover:
        return None
    return dict(failures=1, reclaimed=len(retries), detect_ms=min(detected) - kill_ms,
                resume_ms=resume - kill_ms, recover_ms=recover - kill_ms)


def complete_readers(tasks, parallelism):
    """Require one assigned reader per index, regardless of REST response order."""
    return (len(tasks) == parallelism
            and all(t.get("taskmanager-id") and type(t.get("subtask")) is int
                    and type(t.get("attempt")) is int and t["attempt"] >= 0 for t in tasks)
            and {t["subtask"] for t in tasks} == set(range(parallelism)))


def finish_job(cluster, path, job, lost, threshold_ms):
    """Validate final REST timings, reader placement and any expected retries."""
    if job["state"] != "FINISHED":
        raise RuntimeError(f"Flink job ended in {job['state']}")
    duration = job["end-time"] - job["start-time"]
    if duration <= 0 or job["start-time"] < 0:
        raise RuntimeError("invalid REST job timestamps")
    row = cluster.timing
    row.update(job_ms=duration, failures=0)
    cluster.observations.update(job_start_ms=job["start-time"], job_end_ms=job["end-time"])
    if lost:
        row["clock_drift_ms"] = round(((time.time() - cluster.kill_wall)
                                       - (time.monotonic() - cluster.kill_mono)) * 1000, 1)
    final = source_tasks(cluster, path, job)
    if not complete_readers(final, cluster.parallelism) or any(t.get("status") != "FINISHED" for t in final):
        return "INVALID (incomplete final source readers)"
    if not lost:
        cluster.placement = dict(Counter(t["taskmanager-id"] for t in final))
    if not cluster.placement or sorted(cluster.placement.values()) != [
            cluster.parallelism // cluster.workers] * cluster.workers:
        return "INVALID (unexpected source placement)"
    if lost:
        history = cluster.get(path + "/exceptions")
        cluster.observations.update(
            victim=lost[0]["taskmanager-id"],
            lost=[t["subtask"] for t in lost],
            attempts=[(t["subtask"], t["attempt"]) for t in final],
            exceptions=[(e["timestamp"], e.get("taskManagerId"), e.get("exceptionName"))
                        for e in history["exceptionHistory"]["entries"]])
        metrics = recovery_metrics(history, lost, final, row["t_kill_ms"], failover=cluster.failover)
        if not metrics:
            return "INVALID (missing or ambiguous failure and retry evidence)"
        row.update(metrics)
        if abs(row["clock_drift_ms"]) > MAX_CLOCK_DRIFT_MS:
            return "INVALID (system clock drift)"
    elif threshold_ms is not None:
        return "INVALID (finished before kill of a running reader)"
    elif any(t["attempt"] for t in final):
        return "INVALID (unexpected retry during baseline)"
    return "PASS"


def poll_readers(cluster, path, job, threshold_ms):
    """Track placement and return the active readers lost in a confirmed kill."""
    due = threshold_ms is not None and job["duration"] >= threshold_ms
    if threshold_ms is not None and not due:
        cluster.progress()
    if not due and cluster.placement:
        return []

    tasks = source_tasks(cluster, path, job)
    if not complete_readers(tasks, cluster.parallelism):
        return []
    cluster.placement = dict(Counter(t["taskmanager-id"] for t in tasks))
    active = [t for t in tasks if t.get("status") == "RUNNING"]
    if not due or not active or any(t["attempt"] != 0 for t in tasks):
        return []
    if cluster.get(path)["state"] != "RUNNING":
        return []

    target = active[0]
    victim = cluster.kill(target)
    if not victim:
        return []
    cluster.observations.update(target_ms=threshold_ms, observed_ms=job["duration"])
    print(f"  killed {victim} at REST {job['duration']} ms "
          f"(target {threshold_ms:.1f} ms), splits {cluster.killed_at}", flush=True)
    return [t for t in active if t["taskmanager-id"] == target["taskmanager-id"]]


def monitor(cluster, client, threshold_ms, timeout):
    """Poll job time and placement, then verify the affected attempts at completion.

    The threshold is a fraction of mean failure-free job_ms, expressed in milliseconds.
    A baseline has no threshold. The returned deadline also bounds the attached CLI.
    """
    deadline = cluster.submitted + timeout
    path = None
    lost = []
    while time.monotonic() < deadline:
        if path is None:
            jobs = [job for job in cluster.get("/jobs/overview")["jobs"]
                    if job["jid"] != cluster.observations.get("warmup_jid")]
            if len(jobs) > 1:
                raise RuntimeError("multiple jobs in the isolated benchmark cluster")
            if not jobs:
                if client.poll() is not None:
                    raise RuntimeError("Flink client exited before submitting a visible job")
                time.sleep(0.05)
                continue
            path = "/jobs/" + jobs[0]["jid"]
        job = cluster.get(path)
        if job["state"] in TERMINAL:
            return finish_job(cluster, path, job, lost, threshold_ms), deadline

        if not lost and job["state"] == "RUNNING":
            lost = poll_readers(cluster, path, job, threshold_ms)
        time.sleep(0.05)
    raise RuntimeError(f"job did not finish in {timeout:g} s")


def kill_too_late(cluster, threshold_ms, baseline_ms):
    """Compare the actual kill with its planned moment, using the same limit as kill_worker.py."""
    planned = cluster.observations["job_start_ms"] + threshold_ms
    return cluster.timing["t_kill_ms"] - planned > MAX_KILL_DELAY * baseline_ms


def scenario(args, reference, fraction, baseline_ms):
    """Run one measurement, retaining cold JVM/2 s for callers predating the CLI options."""
    cluster = Cluster(args.dataset, args.workers, args.restart, failover=args.failover,
                      heartbeat=args.heartbeat, parallelism=args.parallelism,
                      restart_delay=getattr(args, "restart_delay", 2),
                      worker_mem_mib=args.worker_mem_mib, tm_process_mib=args.tm_process_mib)
    row = cluster.timing
    row.update(kill_at=fraction, kill_count=int(fraction is not None), ref_count=reference["count"])
    started = False
    try:
        threshold = None if fraction is None else fraction * baseline_ms
        cluster.start()
        with tempfile.TemporaryFile() as output:
            client = cluster.start_job(args, output, reference)
            started = True
            try:
                verdict, deadline = monitor(cluster, client, threshold, args.timeout)
                client.wait(timeout=max(0.1, deadline - time.monotonic()))
                row["wall_ms"] = round((time.monotonic() - cluster.submitted) * 1000)
                if client.returncode:
                    raise RuntimeError(f"Flink client exited with status {client.returncode}")
            except BaseException:
                if client.poll() is None:
                    client.kill()
                    client.wait()
                output.seek(0, os.SEEK_END)
                output.seek(max(0, output.tell() - 3500))
                print(output.read().decode(errors="replace").strip(), file=sys.stderr)
                raise
            output.seek(0)
            actual = read_stats(output.read().decode(errors="replace"))
        row.update(count=actual["count"], errors=actual["errors"])
        validate_stats(actual, reference)
        if verdict == "PASS" and threshold is not None and kill_too_late(cluster, threshold, baseline_ms):
            verdict = f"INVALID (kill later than planned by over {MAX_KILL_DELAY:.0%} of the mean job time)"
        row.update(chunks=f"{cluster.total}/{cluster.total}", ok=verdict)
        if fraction is None:
            row["throughput_mib_s"] = round(args.dataset.stat().st_size / 1024**2 * 1000 / row["job_ms"], 1)
        elif cluster.killed_at:
            row["overhead_ms"] = round(row["job_ms"] - baseline_ms)
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError,
            ClusterNotReady) as error:
        failed = started or isinstance(error, WrongResult)
        row.update(error=str(error), ok=f"{'FAIL' if failed else 'ERROR'} ({error})")
    finally:
        row["killed_at_chunk"] = cluster.killed_at
        try:
            cluster.down()
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            row.setdefault("error", str(error))
            row["ok"] = f"ERROR (teardown: {error})"
    return row, dict(readers=cluster.placement, slots_per_worker=cluster.slots, **cluster.observations)


def add_memory_options(parser):
    """Add the options shared by the kill runner and the heartbeat study."""
    parser.add_argument("--worker-mem", default="0",
                        help="RAM limit per TaskManager container, e.g. 4g, without swap; "
                             "0 = no limit (default: 0)")
    parser.add_argument("--tm-process-mem",
                        help="taskmanager.memory.process.size, e.g. 1728m; default: 7/8 of "
                             "--worker-mem, or the image default (1728m) without a limit")


def resolve_memory(parser, args):
    """Set worker_mem_mib and tm_process_mib, or stop on a budget Flink cannot start with."""
    sizes = {}
    for option, text in (("--worker-mem", args.worker_mem), ("--tm-process-mem", args.tm_process_mem)):
        try:
            sizes[option] = None if text is None else parse_mem_mib(text)
        except ValueError as error:
            parser.error(f"{option}: {error}")
    limit, process = sizes["--worker-mem"], sizes["--tm-process-mem"]
    if process is None and limit:
        process = limit * 7 // 8
    if process is not None and process < MIN_TM_PROCESS_MIB:
        parser.error(f"a TaskManager needs a process size of at least {MIN_TM_PROCESS_MIB} MiB, "
                     f"got {process} MiB; raise --worker-mem or --tm-process-mem")
    if limit and process > limit:
        parser.error("--tm-process-mem exceeds --worker-mem")
    args.worker_mem_mib, args.tm_process_mib = limit, process


def main():
    """Run explicit warm-ups, measured baselines and time-triggered failure scenarios."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, default=FLINK / "data/ch60x8.csv")
    parser.add_argument("--jar", type=Path, default=FLINK / "job/target/flink-job-1.0.0-SNAPSHOT.jar")
    parser.add_argument("--reference", type=Path, help="existing ref.py JSON for this dataset")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--parallelism", type=int, help="default: two readers per worker")
    parser.add_argument("--repeat", type=int, default=2)
    parser.add_argument("--warmup", type=int, default=0, help="extra discarded runs on separate clusters")
    parser.add_argument("--cold", action="store_true",
                        help="remove the dataset from the page cache right before the timed job, "
                             "so it is read from disk (Linux only)")
    parser.add_argument("--cold-jvm", action="store_true", help="skip the in-cluster JVM warm-up")
    add_memory_options(parser)
    parser.add_argument("--restart-delay", type=int, help="fixed restart delay in seconds (default: 0)")
    parser.add_argument("--kill-at", type=float, nargs="*", default=[0.25, 0.5, 0.75],
                        help="fractions of mean failure-free job_ms; empty for baseline only")
    parser.add_argument("--restart", choices=["fixed-delay", "cluster-default"], default="fixed-delay")
    parser.add_argument("--failover", choices=["region", "full"], default="region")
    parser.add_argument("--heartbeat", choices=["default", "short"], default="default")
    parser.add_argument("--timeout", type=float, default=240)
    parser.add_argument("--csv", type=Path)
    args = parser.parse_args()
    resolve_memory(parser, args)
    if args.cold and not sys.platform.startswith("linux"):
        parser.error("--cold works only on Linux")
    if args.restart_delay is not None and (args.restart_delay < 0 or args.restart != "fixed-delay"):
        parser.error("--restart-delay requires fixed-delay and nonnegative seconds")
    if args.restart == "fixed-delay" and args.restart_delay is None:
        args.restart_delay = 0
    args.dataset, args.jar = args.dataset.resolve(), args.jar.resolve()
    if args.parallelism is None:
        args.parallelism = args.workers * 2
    if not args.dataset.is_file() or not args.jar.is_file() or not args.dataset.stat().st_size:
        parser.error("--dataset must be a nonempty file and --jar must be a built TelemetryJob jar")
    if min(args.repeat, args.workers, args.parallelism) < 1 or args.warmup < 0:
        parser.error("repeat, workers and parallelism must be positive and warmup nonnegative")
    if args.parallelism % args.workers:
        parser.error("parallelism must divide evenly across workers")
    if args.kill_at and args.workers < 2:
        parser.error("a failure run needs at least two workers")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("--timeout must be positive and finite")
    if any(not 0 <= f < 1 for f in args.kill_at):
        parser.error("--kill-at values must lie in [0, 1)")
    csv_path = args.csv or (REPO_ROOT / "bench/results" /
                            f"kill_taskmanager_{datetime.datetime.now():%Y%m%d-%H%M%S-%f}.csv")
    metadata = csv_path.with_suffix(csv_path.suffix + ".jsonl")
    if csv_path.exists() or metadata.exists():
        parser.error("choose a new CSV path for each series")
    reference = load_reference(str(args.dataset), args.reference)
    size = args.dataset.stat().st_size / 1024**2
    context = dict(commit=run(["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"]),
                   system="flink", dataset=args.dataset.name, files=1, size_mb=round(size),
                   workers=args.workers, worker_cpus=2.0, worker_threads=args.parallelism // args.workers,
                   chunk_mb=CHUNK_MB, worker_mem_mb=args.worker_mem_mib or "",
                   cold=1 if args.cold else "")
    print(f"Results: {csv_path} (workers={args.workers}, p={args.parallelism}, "
          f"mem_mib={args.worker_mem_mib or 'unlimited'}, process_mib={args.tm_process_mib or 'default'}, "
          f"cold={args.cold}, cold_jvm={args.cold_jvm}, restart={args.restart}, delay_s={args.restart_delay}, "
          f"failover={args.failover}, heartbeat={args.heartbeat})", flush=True)

    def record(fraction=None, baseline_ms=None, warmup=False):
        """Write one LogGrid row plus the run's actual placement outside the shared schema."""
        row, observed = scenario(args, reference, fraction, baseline_ms)
        row.update(context, run=next(numbers), warmup=int(warmup),
                   timestamp=datetime.datetime.now().isoformat(timespec="seconds"))
        if row.keys() - set(CSV_FIELDS):
            raise RuntimeError(f"unrecognized CSV columns: {row.keys() - set(CSV_FIELDS)}")
        append_csv(csv_path, row)
        with metadata.open("a") as stream:
            print(json.dumps(dict(run=row["run"], parallelism=args.parallelism, **observed,
                                  restart=args.restart, restart_delay_s=args.restart_delay,
                                  cold=args.cold, cold_jvm=args.cold_jvm,
                                  tm_process_mib=args.tm_process_mib, failover=args.failover,
                                  heartbeat=args.heartbeat, rest_refresh_ms=50, baseline_job_ms=baseline_ms)), file=stream)
        print(f"run {row['run']} {row['ok']} job_ms={row.get('job_ms')} "
              f"wall_ms={row.get('wall_ms')} readers={list(observed['readers'].values())}", flush=True)
        return row

    numbers = count(1)
    warmups = [record(warmup=True) for _ in range(args.warmup)]
    baseline = [record() for _ in range(args.repeat)]
    if not all(row["ok"] == "PASS" for row in warmups + baseline):
        raise SystemExit(1)
    mean_ms = statistics.mean(row["job_ms"] for row in baseline)
    faults = [record(fraction, mean_ms) for _ in range(args.repeat) for fraction in args.kill_at]
    if not all(row["ok"] == "PASS" for row in faults):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
