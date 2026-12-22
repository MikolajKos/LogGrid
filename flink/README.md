# Flink for LogGrid benchmarks

Run all commands from the **repository root** with Docker Compose, JDK 17,
Maven and Python 3.9+. Place `ch60x8.csv` in `flink/data/` and build once.

```bash
mvn -f flink/job/pom.xml package
```

Both experiments use two TaskManagers capped at two CPUs each. Four readers
process the same 5 MiB ranges as LogGrid (994 splits for `ch60x8.csv`).
Flink finishes records crossing split boundaries and merges the readers'
partial statistics into one JSON summary.

## Telemetry statistics (#60)

The [standalone cluster](docker-compose.yml) mounts `flink/data/` read-only
at `/data` in every container. Set `FLINK_DATA_DIR` to change the host path.
Check for two TaskManagers and four slots in the [Web UI](http://localhost:8081).

```bash
docker compose -f flink/docker-compose.yml up -d
docker compose -f flink/docker-compose.yml cp flink/job/target/flink-job-1.0.0-SNAPSHOT.jar jobmanager:/tmp/job.jar
docker compose -f flink/docker-compose.yml exec -T jobmanager flink run -p 4 /tmp/job.jar /data/ch60x8.csv
python3 tools/reference/ref.py flink/data/ch60x8.csv
docker compose -f flink/docker-compose.yml down
```

Compare the six integer or nullable fields, including `sum_scaled`. Reject
`"overflow":true`. For a whole-file control run, replace the job argument
with `/data/parts --file-source` after dividing the same rows into eight
files at line boundaries in an otherwise empty `flink/data/parts/`.

## TaskManager recovery benchmark (#61)

The [runner](../bench/kill_taskmanager.py) creates and removes an isolated
cluster per run. It requires a local `flink:2.3.1-java17` image and a fresh
CSV filename per series. You can skip the standalone cluster.

```bash
docker pull flink:2.3.1-java17  # only if missing
python3 -m unittest discover -s bench/tests -v
python3 bench/kill_taskmanager.py --dataset flink/data/ch60x8.csv --csv /tmp/flink.csv
python3 bench/plot_kill_worker.py /tmp/flink.svg /tmp/flink.csv --metric job_ms
```

1. **Warm up each cluster.** Before every baseline and fault measurement,
   submit the same job once without split logging. Check its result against
   the reference, then time the second job on the same JVMs. Only the second
   job contributes timings and split counts. Average two measured baselines
   (`--repeat 2`). Pass `--kill-at` without values to stop here.
2. **Kill one TaskManager** at 25%, 50% or 75% of mean `job_ms`, twice per
   threshold. REST polling and waiting for an active reader can delay the kill.
   A kill more than 5% of mean `job_ms` late makes the run INVALID, as in
   `kill_worker.py`. Completed splits are diagnostic only.
3. **Verify recovery.** Readers must start 2+2. Each worker has four benchmark
   slots so the survivor can run all four readers on its two CPUs. Docker
   leaves the victim down. Flink retries affected regions without checkpoints
   up to three times, with no added delay after detection (`--restart-delay 0`).

For a cold JVM reference, repeat the command with `--cold-jvm` and a new CSV.
For the delayed variant, use `--restart-delay 2` in a separate series.
The delay takes nonnegative integer seconds and only applies to fixed-delay
restarts. The existing `--warmup N` option adds N discarded runs on separate
clusters (default 0). It is independent of the per-cluster warm-up.
The JSONL sidecar records both cold flags, the delay, the JVM budget and any
warm-up job ID.

#### RAM limit

`--worker-mem 4g` caps each TaskManager container, without swap, like the same
option of `kill_worker.py`. The runner checks with `docker inspect` that Docker
applied the limit before each run and gives the run an ERROR otherwise. The CSV
column `worker_mem_mb` holds the limit in MiB and is empty without one. In the
standalone cluster, set `FLINK_TM_MEM=4g`.

The JVM must stay below the limit, or Docker kills it. The runner therefore sets
`taskmanager.memory.process.size` to 7/8 of the limit (3584m for `4g`).
`--tm-process-mem 1728m` sets it separately, with or without a limit. Without
both options Flink keeps the image default of 1728m. The CSV does not hold this
value, only the sidecar (`tm_process_mib`), so keep each budget in its own file.
Flink 2.3.1 does not start below 984 MiB, so the smallest limit is about
1.1 GiB, or `--worker-mem 1g --tm-process-mem 984m`.

#### Reading from disk

`--cold` removes the dataset from the page cache right before the timed job,
after the JVM warm-up, so the job reads it from disk. If more than 1 MiB is
left in memory, the run is an ERROR. The `cold` column is 1 for such runs.
Linux only. Until 22 December 2026 `--cold` meant what `--cold-jvm` means now.

The default heartbeat interval/timeout is 10 s/50 s. Use `--heartbeat short`
for 1 s/8 s. RPC failures can trigger earlier detection. Run each heartbeat
or failover variant (`--failover region` or `full`) in a separate series.

The runner waits for a complete reader list before killing a TaskManager.
A retry before the kill or a missing, duplicate or unfinished reader in the
final snapshot invalidates the run. With `region`, only the active readers
on the killed worker must retry, exactly once. With `full`, every reader
must retry exactly once and all retries contribute to the recovery metrics.

A fault run needs a confirmed kill and a match against
`<dataset>.ref.json` (generated if needed, or supplied via `--reference`).
Non-PASS rows remain in the CSV and cause a nonzero exit. Check
`<file>.csv.jsonl` for reader placement, target and observed times, and retries.

### Comparing the systems

Use the same idle host, synchronized clocks and identical input. For the
commands below, run Flink above with `--dataset /data/logs/ch60x8.csv`.
Compare baselines and each time threshold separately. Older chunk-triggered
runs are incompatible.

```bash
python3 bench/kill_worker.py --dataset ch60x8.csv --workers 2 --worker-cpus 2 --worker-threads 2 --chunk-mb 5 --warmup 1 --repeat 2 --csv /tmp/loggrid.csv
python3 bench/plot_kill_worker.py /tmp/baseline.svg --metric job_ms --compare LogGrid=/tmp/loggrid.csv Flink=/tmp/flink.csv
python3 bench/plot_kill_worker.py /tmp/half.svg --metric job_ms --kill-at 0.5 --compare LogGrid=/tmp/loggrid.csv Flink=/tmp/flink.csv
```

Use `job_ms` for engine comparisons. The [shared CSV fields](../README.md#benchmarks)
have these Flink-specific meanings. Recovery times start just before Docker kill.

| Field | Flink measurement |
|---|---|
| `job_ms` | REST job end minus start |
| `wall_ms` | Client time including CLI and REST verification |
| `detect_ms` | Time to first matching TaskManager exception |
| `resume_ms` | Time to first retried reader entering RUNNING |
| `recover_ms` | Time to last affected reader finishing its retry |
| `worker_threads` | Initial readers per worker |
| `reclaimed` | Retried source subtasks in Flink. LogGrid counts reclaimed tasks |

## Heartbeat comparison (#62)

The [study](../bench/heartbeat_study.py) alternates LogGrid, Flink with
default heartbeats and Flink with shorter heartbeats. Every run creates
a fresh cluster. Run only on an idle host with local Docker, port 8080
available, and synchronized host and Docker clocks. The study deliberately
kills a worker in its own Compose project for each fault run. Both Flink
profiles use the restart policy of the kill runner above: fixed delay 0 s
and a discarded warm-up job in each fresh cluster.

The [probe](../bench/check_heartbeat.py) starts both Flink configurations
without submitting a job. It checks REST settings, reads the generated
configuration with the Flink classes in each container and checks the
CPU quotas. It needs `javac` and the standard Maven cache populated by the
JAR build above.

```bash
docker pull flink:2.3.1-java17  # only if missing
docker compose -p loggrid build master-node worker
python3 bench/check_heartbeat.py
python3 -m unittest discover -s bench/tests
python3 tools/reference/ref.py flink/data/ch60x8.csv > /tmp/heartbeat-ref.json
python3 bench/heartbeat_study.py --dataset flink/data/ch60x8.csv --reference /tmp/heartbeat-ref.json --out /tmp/heartbeat-runs
python3 bench/analyze_heartbeat.py /tmp/heartbeat-runs
```

Choose a **new output directory** for each experiment. Use the same
`--repeat` on both scripts (default 10, minimum 2 for analysis). If using
a different Compose project for the build, pass its name as `--images`.
The [study Compose file](../bench/heartbeat.compose.yml) uses the prebuilt
images, mounts the dataset directory read-only and binds the LogGrid API
to loopback. `--worker-mem 4g` gives the LogGrid Workers and the TaskManagers
the same RAM limit, and `--tm-process-mem` sets the JVM budget as above. Keep the two Flink CSVs separate, as the shared CSV schema
does not encode heartbeat settings.
