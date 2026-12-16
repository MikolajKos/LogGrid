"""Verify both Flink 2.3.1 heartbeat profiles without submitting a job."""

import json
import tempfile
from pathlib import Path

from kill_taskmanager import Cluster, run
from heartbeat_study import RESTART_DELAY_S


def inspect_cluster(profile, probe):
    # No job runs. Use the temporary probe directory as the read-only mount.
    cluster = Cluster(probe, 2, "fixed-delay", heartbeat=profile, restart_delay=RESTART_DELAY_S)
    try:
        cluster.start()
        version = cluster.get("/overview")["flink-version"]
        rest = {pair["key"]: pair["value"] for pair in cluster.get("/jobmanager/config")}
        expected = {"jobmanager.execution.failover-strategy": "region", "restart-strategy.type": "fixed-delay",
                    "restart-strategy.fixed-delay.attempts": "3", "restart-strategy.fixed-delay.delay": f"{RESTART_DELAY_S}s",
                    "taskmanager.load-balance.mode": "SLOTS"}
        if profile == "short":
            expected.update({"heartbeat.interval": "1000ms", "heartbeat.timeout": "8000ms"})
        if version != "2.3.1" or not expected.items() <= rest.items():
            raise RuntimeError(f"Unexpected {profile} JobManager configuration or version")

        effective = ["heartbeat.interval=PT10S explicit=false", "heartbeat.timeout=PT50S explicit=false",
                     "heartbeat.rpc-failure-threshold=2 explicit=false", "pekko.ask.timeout=PT10S explicit=false"]
        if profile == "short":
            effective[:2] = ["heartbeat.interval=PT1S explicit=true", "heartbeat.timeout=PT8S explicit=true"]
        verified = {}
        for role, count in (("jobmanager", 1), ("taskmanager", 2)):
            ids = run(cluster.compose + ["ps", "-q", role], env=cluster.env).splitlines()
            if len(ids) != count:
                raise RuntimeError(f"Expected {count} {role} containers")
            for cid in ids:
                cpus = int(run(["docker", "inspect", "--format", "{{.HostConfig.NanoCpus}}", cid]))
                run(["docker", "cp", str(probe), f"{cid}:/tmp/{probe.name}"])
                output = run(["docker", "exec", cid, "java", "-cp", "/tmp:/opt/flink/lib/*", probe.stem])
                checks = [line[6:] for line in output.splitlines() if line.startswith("CHECK ")]
                if checks != effective or (role == "taskmanager" and cpus != 2_000_000_000):
                    raise RuntimeError(f"{role} ({profile}) with {cpus} NanoCPUs returned {checks}")
            verified[role] = len(ids)
        return dict(version=version, rest={k: rest[k] for k in expected},
                    verified=verified, effective=checks, taskmanager_cpus=cpus // 1_000_000_000)
    finally:
        cluster.down()


def main():
    core = Path.home() / ".m2/repository/org/apache/flink/flink-core/2.3.1/flink-core-2.3.1.jar"
    with tempfile.TemporaryDirectory() as tmp:
        probe = Path(tmp) / "HeartbeatProbe.class"
        run(["javac", "--release", "17", "-cp", str(core), "-d", tmp,
             str(Path(__file__).with_name("HeartbeatProbe.java"))])
        result = {key: inspect_cluster(key, probe) for key in ("default", "short")}
        print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
