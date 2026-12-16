# Flink: local cluster for the comparison

Apache Flink in Docker, used as the baseline in the LogGrid vs Flink comparison (step 5 in `PLAN_STYCZEN_2027.md`). The cluster has the same resources as the LogGrid setup in `bench/results/`: 2 Workers × 2 CPUs × 2 threads.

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

The main run uses Flink 2.3.1's legacy `TextInputFormat` because it can split
one CSV across readers. The job sets byte ranges at exact 5 MiB intervals,
matching LogGrid. Only the last range can be shorter. The reader finishes
a line crossing a boundary so each record contributes once.
For the benchmark CSV, check that the four **Split Reader** subtasks in the
Web UI receive 993 full splits and one 192,456-byte tail (994 total). The single source task enumerates splits.

For a control run, put the same rows in eight separate files under
`data/parts/`, splitting only between lines. Keep unrelated files out of that
directory. The modern `FileSource` with `TextLineInputFormat` assigns whole files:

```bash
docker compose exec -T jobmanager flink run -p 4 /tmp/job.jar /data/parts --file-source
```

## Notes

- In `BATCH` mode Flink chooses the parallelism of each operator from the input size (adaptive batch scheduler), and `parallelism.default` is only the upper limit. A small input such as the test job runs on 1 slot. The statistics commands above explicitly request parallelism 4.
- Times measured on macOS (Docker Desktop) are not comparable with `bench/results/`. Comparison runs are done on the same Linux machine as the LogGrid measurements.

## TaskManager recovery benchmark (#61)

Run from the repository root after building the TelemetryJob JAR and making
`flink:2.3.1-java17` available locally. No Python dependencies beyond the
standard library are needed.

```bash
mvn -f flink/job/pom.xml package
python3 bench/kill_taskmanager.py --dataset flink/data/ch60x8.csv --kill-at --repeat 2
python3 bench/kill_taskmanager.py --dataset flink/data/ch60x8.csv --repeat 3 \
    --csv /tmp/flink-kill.csv
python3 bench/plot_kill_worker.py /tmp/flink-kill.svg /tmp/flink-kill.csv
python3 -m unittest discover -s bench/tests -v
```

The runner reads the input with `tools/reference/ref.py` once per series and
checks the six exact fields of each completed run (including the scaled integer
sum). Overflow is a failed run. An attached CLI client supplies the JSON
summary; the job duration comes from the JobManager REST API in milliseconds,
not from the CLI, Docker startup, or the reference calculation. The CSV stores
that duration in seconds, just like the LogGrid plotter expects.

By default both baseline and fault runs use an explicit fixed-delay
restart strategy (three allowed attempts, two-second delay) and full
failover. Full failover rebuilds intermediate partitions instead of assuming
the lost TaskManager can still serve them. The policy is supplied
only to the isolated benchmark JobManager. `--restart cluster-default`
leaves the image's strategy untouched; a failed recovery under that mode is
still an actual failed result, not a bucket of successful timings. Heartbeat
settings remain unchanged in #61. Keep the restart strategy fixed within each
series and use separate files for different configurations.

The runner executes two repetitions by default, with both baselines first.
The plotter drops the first run as warm-up. With an explicit `--repeat 1`,
the CSV still contains a baseline but the chart will omit it.

The default failure thresholds are 25%, 50%, and 75% of the 5 MiB input splits.
The benchmark passes `--report-splits` to the JAR in every run. When a reader
exhausts a split, it prints its ID to the TaskManager log. The runner follows
these logs and counts each ID once, even after retries. For 994 splits the
thresholds are 249, 497 and 746. A completed read is a measure of input
progress. LogGrid counts chunks confirmed by its master, so the two systems
observe progress at slightly different stages. Neither measure implies that
the completed work will survive a restart.

Once the threshold is reached, the runner picks a TaskManager with a
`RUNNING` subtask, preferring a Split Reader. The target must belong to the
current benchmark Compose project. The run is `PASS` only if the selected
subtask finishes on a later attempt and the statistics match the reference.
A finished job without a qualifying kill or retry is `INVALID`, not a fast
recovery. An unsuccessful job or wrong statistics is `FAIL`. Bad or invalid
scenarios give a nonzero exit status; completed rows stay in the CSV.

Every scenario uses a fresh Compose project and a random loopback REST port.
It starts only its JobManager and TaskManagers and tears down only that project.
The default is two workers with two slots each and job parallelism 2, leaving
two surviving slots after a kill. Baselines in a mixed series use the same
parallelism. For a four-way fault run, choose at least three TaskManagers with
`--workers 3 --parallelism 4` (different resources); a two-worker, four-way
run is allowed with the empty `--kill-at` baseline option. Keep the parallelism,
worker count, input and host fixed across the runs you want to compare.

The header matches `bench/kill_worker.py`. The `killed_at_chunk` field gives
the last observed read count before requesting the kill, e.g. `502/994`.
Log delivery, polling and Docker commands can introduce some overshoot.
If the input has already been exhausted, the runner skips the kill and
marks the fault run invalid. Use a larger dataset for very short jobs.

For validated results, `chunks` gives the completed input size in splits.
`failed_chunks` stays empty because Flink retries tasks rather than reporting
failed chunks. A value of 1 in `reclaimed` indicates a successful retry of
the selected subtask. The `worker_threads` column records configured slots
per TaskManager. Use separate files for each setup. The plotter accepts
equivalent CPU limits such as 2 and 2.0. Use its normal mode for scenarios
from one system and `--compare` for baselines from matching setups.
