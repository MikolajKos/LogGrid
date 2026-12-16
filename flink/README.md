# Flink: local cluster for the comparison

Apache Flink in Docker, used as the baseline in the LogGrid vs Flink comparison (step 5 in `PLAN_STYCZEN_2027.md`). The standalone cluster has two TaskManagers with two CPU cores and two slots each. The [recovery benchmark](#taskmanager-recovery-benchmark-61) uses the same CPU limits and reserves extra scheduling slots for recovery.

## Setup

| | |
|---|---|
| Image | `flink:2.3.1-java17` (Flink 2.3.1, Java 17), the same for every service |
| JobManager | 1, Web UI and REST API on port 8081 |
| TaskManagers | 2, each with 2 slots and a 2-CPU limit and no Docker memory limit |
| Default parallelism | 4 (`parallelism.default`), one task per slot |
| Data | `FLINK_DATA_DIR` mounted read-only at `/data` in the JobManager and the TaskManagers |

The whole configuration is in `docker-compose.yml`, in `FLINK_PROPERTIES`. In batch jobs the TaskManagers read the input files, so the data must be under the same path (`/data`) in every container.

TaskManagers have no restart policy on purpose: a TaskManager killed in a failure test must stay down, so Docker does not restart it behind Flink's back.

## Usage

Run from this directory (`flink/`):

```bash
mkdir -p data                             # default data directory, ignored by git
docker compose up -d                      # 1 JobManager + 2 TaskManagers
docker compose ps
```

With the data somewhere else:

```bash
FLINK_DATA_DIR=/data/logs docker compose up -d
```

Check the cluster at http://localhost:8081: the overview should show 2 Task Managers and 4 task slots. The same from the command line:

```bash
curl -s localhost:8081/overview
docker inspect flink-taskmanager-1 flink-taskmanager-2 --format '{{.Name}} {{.HostConfig.NanoCpus}}'   # 2000000000 = 2 CPUs
```

Test job (Flink 2.x has no DataSet API, so batch jobs run on the DataStream API in `BATCH` mode):

```bash
docker compose exec jobmanager flink run /opt/flink/examples/streaming/WordCount.jar --execution-mode BATCH
```

The job should end as FINISHED in the Web UI; its output is in `docker compose logs taskmanager`.

Flink SQL client:

```bash
docker compose run --rm sql-client
```

Stop and remove the containers:

```bash
docker compose down
```

## Telemetry statistics (#60)

From `flink/`, with JDK 17, Maven and the cluster above running, place
`ch60x8.csv` in the mounted data directory (default: `flink/data/`). Run:

```bash
mvn -f job/pom.xml package
docker compose cp job/target/flink-job-1.0.0-SNAPSHOT.jar jobmanager:/tmp/job.jar
docker compose exec -T jobmanager flink run -p 4 /tmp/job.jar /data/ch60x8.csv
```

The input path is required and must be visible inside all containers.
The client prints one JSON summary. If a partial or merged sum overflows,
the job keeps counting and reports `"overflow":true` with both sums set to
`null`. Exclude such runs from the benchmark. Compare the integer fields, including
`sum_scaled`, with `python3 ../tools/reference/ref.py data/ch60x8.csv`.

The bounded Flink `FileSource` assigns one split per 5 MiB range in the input.
The split enumerator uses the same offsets as the LogGrid Master. The bulk
reader wraps `TextInputFormat` to finish records crossing a boundary and emits
batches of at most 4096 lines. The benchmark file has 993 full splits and one
192,456-byte tail. Each reader accumulates exact statistics locally. The CLI
merges the partial aggregates and prints the final result.

For a control run, put the same rows in eight separate files under
`data/parts/`, splitting only between lines. Keep unrelated files out of that
directory. The control flag `--file-source` selects the whole-file `TextLineInputFormat`:

```bash
docker compose exec -T jobmanager flink run -p 4 /tmp/job.jar /data/parts --file-source
```

## TaskManager recovery benchmark (#61)

Run from the repository root with Docker Compose, Python 3.9+, Maven and a
JDK that can target Java 17. The benchmark expects the image
`flink:2.3.1-java17` locally. Each run starts and tears down its own Compose
project on a random loopback REST port. The script never pulls an image.
Use a fresh output filename for each series.

```bash
mvn -f flink/job/pom.xml package
python3 -m unittest discover -s bench/tests -v
python3 bench/kill_taskmanager.py --dataset flink/data/ch60x8.csv --warmup 1 --repeat 2 --csv /tmp/flink.csv
python3 bench/kill_taskmanager.py --dataset flink/data/ch60x8.csv --heartbeat short --warmup 1 --repeat 2 --csv /tmp/flink-short.csv
python3 bench/plot_kill_worker.py /tmp/flink.svg /tmp/flink.csv --metric job_ms
```

For baseline-only runs, pass `--kill-at` with no values. By default one
warm-up is excluded, then two baseline runs determine the arithmetic mean
of `job_ms`. The script repeats each failure scenario twice. At 25%, 50% and
75% of that mean, the monitor checks REST for a running telemetry reader.
The benchmark JobManager uses `web.refresh-interval: 50 ms` to avoid stale
REST snapshots. The runner polls every 50 ms plus request latency. If no reader is
ready it waits until one is running. The observed time can exceed the target.
A finished job without a qualifying kill is INVALID. The split count before
the kill is an approximate diagnostic from logs and does not trigger a kill.

### Placement and recovery

Two TaskManagers each have a Docker limit of two CPUs. The source defaults
to four readers and uses `taskmanager.load-balance.mode: SLOTS`. REST must
show two source subtasks per worker before a successful fault run. A worker
has four slots in this benchmark so the survivor can accommodate all four
readers without increasing CPU capacity. A slot is a scheduling resource.
The CSV column `worker_threads` denotes the initial readers per worker for
Flink and the configured thread count for LogGrid. The adjacent
`<file>.csv.jsonl` records actual placement, slot count, parallelism, settings,
timing targets and retry evidence by run number.

The default restart policy allows three retries with a fixed delay of 2 s.
The default `--failover region` restarts affected regions in bounded batch
mode without checkpoints. `--failover full` is a separate control experiment.
`--restart cluster-default` leaves the image restart policy untouched.
Unconfirmed, missing or ambiguous retries cannot produce a PASS.

| Heartbeat variant | Interval | Timeout | Consecutive failed RPC threshold |
|---|---:|---:|---:|
| `--heartbeat default` (Flink 2.3.1 defaults) | 10 s | 50 s | 2 |
| `--heartbeat short` | 1 s | 8 s | 2 |

RPC or transport failures can be detected before a heartbeat times out.
The restart delay starts after failure detection. Keep heartbeat settings
and failover policy fixed within a series.

### Shared measurements (#63)

The benchmark uses the current `bench/kill_worker.py` CSV writer and
reference loader. Unless given `--reference`, the loader computes or reuses
`<dataset>.ref.json`. Every completed job must match all six integer or
nullable reference fields. Overflow and mismatched statistics are failures.
Non-PASS runs remain in the file and cause a nonzero exit status.

| Field | Flink measurement |
|---|---|
| `job_ms` | REST job end timestamp minus start timestamp |
| `wall_ms` | Monotonic time from launching the attached CLI through completion, including REST verification and client overhead |
| `throughput_mib_s` | Input MiB divided by job seconds for failure-free runs |
| `overhead_ms` | Fault job time minus the mean measured baseline job time |
| `t_kill_ms`, `kill_cmd_ms` | Epoch milliseconds just before Docker kill and monotonic command duration |
| `detect_ms` | Kill to first matching exception history event for the lost TaskManager |
| `resume_ms` | Kill to the first restarted reader entering RUNNING, using its end timestamp minus time in RUNNING |
| `recover_ms` | Kill to the last affected reader finishing its retry |
| `reclaimed` | Number of affected source subtasks confirmed retried. LogGrid counts individual tasks, so compare timings separately |
| `failures`, `clock_drift_ms` | Confirmed worker losses and wall versus monotonic clock drift |
| `killed_at_chunk`, `chunks` | Observed unique completed splits at the kill and expected total after validated completion. Flink has no direct `failed_chunks` equivalent |

Detection, resume and recovery include command delivery time. Compare only
on the same machine with synchronized host and Docker clocks. Discard runs
with clock drift above the shared limit. Use `job_ms` for system comparisons
and `wall_ms` as a client-side check.

### Comparing the systems

Run the following on the same host, with identical data and no competing
workload. LogGrid mounts `/data/logs`. For the earlier Flink commands use
`--dataset /data/logs/ch60x8.csv` on that host. Do not compare Mac timings
to historical Linux results as a performance claim.

```bash
python3 bench/kill_worker.py --dataset ch60x8.csv --workers 2 --worker-cpus 2 --worker-threads 2 --chunk-mb 5 --warmup 1 --repeat 2 --csv /tmp/loggrid.csv
python3 bench/plot_kill_worker.py /tmp/baseline.svg --metric job_ms --compare LogGrid=/tmp/loggrid.csv Flink=/tmp/flink.csv
python3 bench/plot_kill_worker.py /tmp/half.svg --metric job_ms --kill-at 0.5 --compare LogGrid=/tmp/loggrid.csv Flink=/tmp/flink.csv
```

Use separate comparison charts for each threshold. Legacy chunk-triggered
failure rows cannot be compared to time-triggered rows. CSV setup checks
cannot verify file content, host identity or background load.
