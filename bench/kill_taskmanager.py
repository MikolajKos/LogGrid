"""Measure Flink telemetry with and without a TaskManager failure (issue #61)."""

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
from pathlib import Path

from kill_worker import REF_SCRIPT, REPO_ROOT, append_csv

FLINK = REPO_ROOT / "flink"
TERMINAL = {"FINISHED", "FAILED", "CANCELED", "SUSPENDED"}
STATS = ("count", "errors", "scale", "sum_scaled", "min_scaled", "max_scaled")


def run(argv, *, env=None, timeout=30):
    proc = subprocess.run(argv, env=env, timeout=timeout, capture_output=True, text=True)
    if proc.returncode:
        raise RuntimeError(f"{' '.join(map(str, argv))}: {(proc.stderr or proc.stdout).strip()[-1500:]}")
    return proc.stdout.strip()


def get_json(url):
    with urllib.request.urlopen(url, timeout=3) as response:
        return json.load(response)


def read_stats(output):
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
    if actual.get("overflow", False):
        raise RuntimeError("sum overflow")
    wrong = [field for field in STATS if
             type(actual[field]) is not type(reference[field]) or actual[field] != reference[field]]
    if wrong:
        raise RuntimeError(f"differs from ref.py: {', '.join(wrong)}")


def live_subtasks(job, fetch_vertex):
    """Prefer a RUNNING Split Reader, then another RUNNING subtask."""
    vertices = sorted(job["vertices"], key=lambda v: "Split Reader" not in v["name"])
    for vertex in vertices:
        if not vertex.get("tasks", {}).get("RUNNING", 0):
            continue
        for task in fetch_vertex(vertex["id"])["subtasks"]:
            if task["status"] == "RUNNING" and task.get("taskmanager-id"):
                yield vertex["id"], task


def container_for(task, containers):
    """Map REST's identity to exactly one container from this Compose project."""
    identity = task["taskmanager-id"]
    # Flink 2.3 resource IDs default to IP:rpcPort-randomSuffix.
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
    def __init__(self, dataset, workers, restart):
        self.workers = workers
        # A fresh project and random loopback port per run; no preexisting cluster
        # is stopped, reused, or put on the list of possible kill targets.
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
        return get_json(self.url + path)

    def start_job(self, jar, dataset, parallelism, output):
        run(self.compose + ["cp", str(jar), "jobmanager:/tmp/benchmark.jar"], env=self.env)
        return subprocess.Popen(self.compose + [
            "exec", "-T", "jobmanager", "flink", "run", "-p", str(parallelism),
            "/tmp/benchmark.jar", f"/data/{dataset.name}",
        ], env=self.env, stdout=output, stderr=subprocess.STDOUT)

    def kill(self, task):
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
        run(["docker", "kill", victim], env=self.env, timeout=10)
        return victim[:12]

    def down(self):
        run(self.compose + ["down", "--remove-orphans"], env=self.env, timeout=45)


def monitor(cluster, client, threshold_ms, timeout):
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
        if threshold_ms is not None and killed is None and job["state"] == "RUNNING" \
                and job["duration"] >= threshold_ms:
            fetch = lambda vertex: cluster.get(f"{job_path}/vertices/{vertex}")
            candidate = next(live_subtasks(job, fetch), None)
            if candidate:
                vertex, task = candidate
                if cluster.get(job_path)["state"] == "RUNNING":
                    victim = cluster.kill(task)
                    killed = vertex, task["subtask"], task["attempt"]
                    print(f"  killed {victim}: REST {job['duration']} ms ≥ target "
                          f"{threshold_ms:.0f} ms, subtask={task['subtask']}, attempt={task['attempt']}",
                          flush=True)
        time.sleep(0.05)
    raise RuntimeError(f"job did not finish in {timeout:g} s")


def scenario(args, reference, fraction, target):
    row = {"kill_at": fraction, "kill_count": int(fraction is not None),
           "ref_count": reference["count"]}
    cluster = Cluster(args.dataset, args.workers, args.restart)
    started = False
    try:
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
        if fraction is None or recovered:
            row["ok"] = "PASS"
        else:
            row["ok"] = ("INVALID (killed but no successful retry of selected subtask)" if killed
                         else "INVALID (finished before kill of a running subtask)")
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        row.update(error=str(error), ok=f"{'FAIL' if started else 'ERROR'} ({error})")
    finally:
        try:
            cluster.down()
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            row.setdefault("error", str(error))
            if row.get("ok", "").startswith(("PASS", "INVALID")):
                row["ok"] = f"ERROR (teardown: {error})"
            print(f"Teardown of {cluster.compose[-1]} failed: {error}", file=sys.stderr)
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, default=FLINK / "data/ch60x8.csv")
    parser.add_argument("--jar", type=Path, default=FLINK / "job/target/flink-job-1.0.0-SNAPSHOT.jar")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--parallelism", type=int, default=2)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--kill-at", type=float, nargs="*", default=[0.25, 0.5, 0.75],
                        help="fractions of the mean baseline REST duration; empty for baseline only")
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
                   worker_cpus=2, worker_threads=2, chunk_mb=5)

    def record(fraction, target=None):
        row = scenario(args, reference, fraction, target)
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
    mean_ms = statistics.mean(row["time_s"] * 1000 for row in baseline)
    if args.kill_at and mean_ms <= 0:
        raise SystemExit("REST baseline duration is zero; use a larger input")
    print(f"Mean REST baseline: {mean_ms:.1f} ms", flush=True)
    faults = [record(fraction, fraction * mean_ms)
              for _ in range(args.repeat) for fraction in args.kill_at]
    if not all(row["ok"] == "PASS" for row in faults):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
