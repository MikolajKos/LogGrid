"""Compare Flink job durations with and without the loss of an active TaskManager."""

import argparse
import datetime
import json
import math
import os
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from kill_worker import REF_SCRIPT, REPO_ROOT, append_csv

CHUNK_MB = 5
FLINK = REPO_ROOT / "flink"
TERMINAL = {"FINISHED", "FAILED", "CANCELED", "SUSPENDED"}
STATS = ("count", "errors", "scale", "sum_scaled", "min_scaled", "max_scaled")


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

    Compare both types and values to preserve fixed-point precision. Raise RuntimeError on
    overflow or a mismatch, even if Python would consider an integer and a float equal.
    """
    if actual.get("overflow", False):
        raise RuntimeError("sum overflow")
    wrong = [field for field in STATS if
             type(actual[field]) is not type(reference[field]) or actual[field] != reference[field]]
    if wrong:
        raise RuntimeError(f"differs from ref.py: {', '.join(wrong)}")


def live_subtasks(job, fetch_vertex):
    """Yield active pieces of work and the operators they belong to.

    Each pair contains a vertex ID and a subtask record identifying its TaskManager. Inspect
    split readers first, then other operators. Skip subtasks that finished between the job
    overview and the detailed REST request.
    """
    vertices = sorted(job["vertices"], key=lambda v: "Split Reader" not in v["name"])
    for vertex in vertices:
        if not vertex.get("tasks", {}).get("RUNNING", 0):
            continue
        for task in fetch_vertex(vertex["id"])["subtasks"]:
            if task["status"] == "RUNNING" and task.get("taskmanager-id"):
                yield vertex["id"], task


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
    def __init__(self, dataset, workers, restart):
        """Prepare the Compose command and environment without starting containers.

        Mount the dataset directory and choose the restart policy. The fixed-delay option allows
        three retries with a two-second delay and restarts the entire job after a failure.
        """
        self.workers = workers
        self.total = math.ceil(dataset.stat().st_size / (CHUNK_MB * 1024**2))
        self.completed = set()
        self.offset = 0
        self.log_process = None
        self.log_file = None
        self.killed_at = None
        self.env = {**os.environ, "FLINK_DATA_DIR": str(dataset.parent),
                    "FLINK_REST_BIND": "127.0.0.1::8081"}
        self.env.pop("COMPOSE_PROFILES", None)
        self.env["FLINK_JOBMANAGER_EXTRA"] = (
            "restart-strategy.type: fixed-delay\n"
            "restart-strategy.fixed-delay.attempts: 3\n"
            "restart-strategy.fixed-delay.delay: 2 s\n"
            "jobmanager.execution.failover-strategy: full"
            if restart == "fixed-delay" else ""
        )
        self.compose = ["docker", "compose", "--env-file", os.devnull, "-f",
                        str(FLINK / "docker-compose.yml"), "-p", "loggrid61-" + uuid.uuid4().hex[:12]]

    def start(self):
        """Start the requested workers and wait until Flink can schedule the job.

        Discover the local REST port assigned by Docker. Poll the JobManager until all workers
        register and each contributes two available execution slots.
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
                        and overview["slots-available"] == 2 * self.workers):
                    return
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                pass
            time.sleep(0.2)
        raise RuntimeError("Flink did not register the expected TaskManagers and slots")

    def get(self, path):
        """Read a REST path such as /overview from this run's JobManager."""
        return get_json(self.url + path)

    def start_job(self, jar, dataset, parallelism, output):
        """Copy the job JAR into the cluster and submit it through the Flink CLI.

        Return the running client process so monitor can poll Flink concurrently. The client
        writes logs and the final JSON result to the supplied output file.
        """
        run(self.compose + ["cp", str(jar), "jobmanager:/tmp/benchmark.jar"], env=self.env)
        self.log_file = tempfile.TemporaryFile()
        self.log_process = subprocess.Popen(
            self.compose + ["logs", "--follow", "--no-color", "taskmanager"],
            env=self.env, stdout=self.log_file)
        return subprocess.Popen(self.compose + [
            "exec", "-T", "jobmanager", "flink", "run", "-p", str(parallelism),
            "/tmp/benchmark.jar", f"/data/{dataset.name}", "--report-splits",
        ], env=self.env, stdout=output, stderr=subprocess.STDOUT)

    def progress(self):
        """Count unique exhausted 5 MiB splits across all TaskManagers.

        Read only complete lines from the live Compose log. A restarted reader may emit
        the same split ID again. Keep the log writer's file offset independent of ours.
        """
        data = os.pread(self.log_file.fileno(), 1024 * 1024, self.offset)
        lines = data[:data.rfind(b"\n") + 1]
        self.offset += len(lines)
        for marker in re.finditer(rb"LOGGRID_SPLIT_DONE (\d+)\r?$", lines, re.MULTILINE):
            index = int(marker[1])
            if index >= self.total:
                raise RuntimeError("split ID outside the input file")
            self.completed.add(index)
        return len(self.completed)

    def kill(self, task):
        """Stop the TaskManager hosting the selected subtask and return its short Docker ID.

        Restrict candidates to running workers in this Compose project. Verify their labels
        before matching the REST identity because unrelated Docker networks can reuse IP
        addresses. Return None if the last split finished while identifying the container.
        """
        ids = run(self.compose + ["ps", "-q", "--status", "running", "taskmanager"],
                  env=self.env).splitlines()
        if not ids:
            raise RuntimeError("no running benchmark TaskManager containers")
        containers = json.loads(run(["docker", "inspect", *ids], env=self.env))
        if any(c["Config"]["Labels"].get("com.docker.compose.project") != self.compose[-1]
               or c["Config"]["Labels"].get("com.docker.compose.service") != "taskmanager"
               for c in containers):
            raise RuntimeError("refusing to kill a container outside the benchmark project")
        victim = container_for(task, containers)
        done = self.progress()
        if done == self.total:
            return None
        run(["docker", "kill", victim], env=self.env, timeout=10)
        self.killed_at = f"{done}/{self.total}"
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


def monitor(cluster, client, threshold, timeout):
    """Track one job and optionally interrupt a worker after threshold completed splits.

    A threshold of None selects a baseline run. For a fault run, remember the operator, subtask
    index and attempt number before checking whether a later attempt of that same subtask
    finished successfully.

    Return the REST duration in milliseconds, whether recovery was confirmed, whether a worker
    was killed and the local deadline for the CLI client. Raise on timeout or an unsuccessful
    terminal state.
    """
    # The local clock limits the wait. Flink supplies the measured job duration.
    deadline = time.monotonic() + timeout
    job_path = None
    killed = None
    while time.monotonic() < deadline:
        if job_path is None:
            jobs = cluster.get("/jobs/overview")["jobs"]
            if len(jobs) > 1:
                raise RuntimeError("multiple jobs in the isolated benchmark cluster")
            if not jobs:
                if client.poll() is not None:
                    raise RuntimeError("Flink client exited before submitting a visible job")
                time.sleep(0.05)
                continue
            job_path = "/jobs/" + jobs[0]["jid"]
        job = cluster.get(job_path)
        if job["state"] in TERMINAL:
            if job["state"] != "FINISHED":
                details = cluster.get(job_path + "/exceptions") if job["state"] == "FAILED" else {}
                root = details.get("root-exception")
                message = f": {root.splitlines()[0]}" if root else ""
                raise RuntimeError(f"Flink job ended in {job['state']}{message}")
            duration = job["duration"]
            if type(duration) is not int or duration < 0:
                raise RuntimeError("REST did not report a valid job duration")
            if killed is not None:
                vertex, index, attempt = killed
                tasks = cluster.get(f"{job_path}/vertices/{vertex}")["subtasks"]
                recovered = any(t["subtask"] == index and t["attempt"] > attempt
                                and t["status"] == "FINISHED" for t in tasks)
                return duration, recovered, True, deadline
            return duration, False, False, deadline
        if threshold is not None and killed is None and job["state"] == "RUNNING" \
                and threshold <= cluster.progress() < cluster.total:
            fetch = lambda vertex: cluster.get(f"{job_path}/vertices/{vertex}")
            candidate = next(live_subtasks(job, fetch), None)
            if candidate:
                vertex, task = candidate
                if cluster.get(job_path)["state"] == "RUNNING":
                    victim = cluster.kill(task)
                    if victim:
                        killed = vertex, task["subtask"], task["attempt"]
                        print(f"  killed {victim} at {cluster.killed_at} splits "
                              f"(target {threshold}), subtask={task['subtask']}, "
                              f"attempt={task['attempt']}", flush=True)
        time.sleep(0.05)
    raise RuntimeError(f"job did not finish in {timeout:g} s")


def scenario(args, reference, fraction):
    """Run one isolated experiment and return its measurements as a CSV row.

    Round the requested fraction up to a whole number of completed splits. Use REST for elapsed
    time and the CLI summary for comparison with ref.py.

    A correct fault run is INVALID if the job finished too early or no retry was confirmed.
    Record execution and setup errors in the row and always attempt to tear down the cluster.
    """
    row = {"kill_at": fraction, "kill_count": int(fraction is not None),
           "ref_count": reference["count"]}
    cluster = Cluster(args.dataset, args.workers, args.restart)
    started = False
    try:
        target = None if fraction is None else math.ceil(fraction * cluster.total)
        cluster.start()
        with tempfile.TemporaryFile() as output:
            client = cluster.start_job(args.jar, args.dataset, args.parallelism, output)
            started = True
            try:
                duration, recovered, killed, deadline = monitor(cluster, client, target, args.timeout)
                row["time_s"] = duration / 1000
                client.wait(timeout=max(0.1, deadline - time.monotonic()))
            except BaseException:
                if client.poll() is None:
                    client.kill()
                    client.wait()
                output.seek(0, os.SEEK_END)
                output.seek(max(0, output.tell() - 3500))
                print(output.read().decode(errors="replace").strip(), file=sys.stderr)
                raise
            if client.returncode:
                raise RuntimeError(f"Flink client exited with status {client.returncode}")
            output.seek(0)
            actual = read_stats(output.read().decode(errors="replace"))
        row.update(count=actual["count"], errors=actual["errors"])
        validate_stats(actual, reference)
        row["reclaimed"] = int(recovered)
        row["chunks"] = f"{cluster.total}/{cluster.total}"
        if fraction is None or recovered:
            row["ok"] = "PASS"
        else:
            row["ok"] = ("INVALID (killed but no successful retry of selected subtask)" if killed
                         else "INVALID (finished before kill of a running subtask)")
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        row.update(error=str(error), ok=f"{'FAIL' if started else 'ERROR'} ({error})")
    finally:
        row["killed_at_chunk"] = cluster.killed_at
        try:
            cluster.down()
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            row.setdefault("error", str(error))
            if row.get("ok", "").startswith(("PASS", "INVALID")):
                row["ok"] = f"ERROR (teardown: {error})"
            print(f"Teardown of {cluster.compose[-1]} failed: {error}", file=sys.stderr)
    return row


def main():
    """Plan a benchmark series and write each run to the shared LogGrid CSV format.

    Compute the reference once, then run all baselines before injecting failures. A kill
    fraction of 0.5 means at least half the input splits have been read. Exit unsuccessfully
    if any run fails to pass.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, default=FLINK / "data/ch60x8.csv")
    parser.add_argument("--jar", type=Path, default=FLINK / "job/target/flink-job-1.0.0-SNAPSHOT.jar")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--parallelism", type=int, default=2)
    parser.add_argument("--repeat", type=int, default=2)
    parser.add_argument("--kill-at", type=float, nargs="*", default=[0.25, 0.5, 0.75],
                        help="fractions of completed input splits; empty for baseline only")
    parser.add_argument("--restart", choices=["fixed-delay", "cluster-default"], default="fixed-delay",
                        help="restart policy for both baseline and kill runs (default: fixed-delay)")
    parser.add_argument("--timeout", type=float, default=240, help="job/client timeout in seconds")
    parser.add_argument("--csv", type=Path)
    args = parser.parse_args()
    args.dataset, args.jar = args.dataset.resolve(), args.jar.resolve()
    if not args.dataset.is_file() or not args.jar.is_file() or not args.dataset.stat().st_size:
        parser.error("--dataset must be a nonempty file and --jar must be a built TelemetryJob jar")
    if min(args.repeat, args.workers, args.parallelism) < 1:
        parser.error("--repeat, --workers and --parallelism must be positive")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("--timeout must be positive and finite")
    if any(not 0 < fraction < 1 for fraction in args.kill_at):
        parser.error("--kill-at values must lie strictly between 0 and 1")
    if args.parallelism > 2 * (args.workers - bool(args.kill_at)):
        parser.error("not enough slots at this parallelism (after one TaskManager is lost in kill mode)")
    csv_path = args.csv or (REPO_ROOT / "bench/results" /
                            f"kill_taskmanager_{datetime.datetime.now():%Y%m%d-%H%M%S-%f}.csv")
    print(f"Reference: computing ref.py for {args.dataset}", flush=True)
    reference = json.loads(run([sys.executable, str(REF_SCRIPT), str(args.dataset)], timeout=None))
    context = dict(commit=run(["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"]),
                   dataset=args.dataset.name, files=1,
                   size_mb=round(args.dataset.stat().st_size / 1024**2), workers=args.workers,
                   worker_cpus=2.0, worker_threads=2, chunk_mb=CHUNK_MB)

    def record(fraction):
        """Run one scenario, append its result and experiment metadata to CSV, and return the row."""
        row = scenario(args, reference, fraction)
        append_csv(csv_path, {**context, **row,
                            "timestamp": datetime.datetime.now().isoformat(timespec="seconds")})
        print(f"{'baseline' if fraction is None else f'kill at {fraction:.0%}'}: "
              f"{row['ok']}; {row.get('time_s', '-')} s", flush=True)
        return row

    print(f"Results: {csv_path} (workers={args.workers}, p={args.parallelism}, restart={args.restart})",
          flush=True)
    baseline = [record(None) for _ in range(args.repeat)]
    if not all(row["ok"] == "PASS" for row in baseline):
        raise SystemExit(1)
    faults = [record(fraction)
              for _ in range(args.repeat) for fraction in args.kill_at]
    if not all(row["ok"] == "PASS" for row in faults):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
