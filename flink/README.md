# Flink: local cluster for the comparison

Apache Flink in Docker, used as the baseline in the LogGrid vs Flink comparison (step 5 in `PLAN_STYCZEN_2027.md`). The cluster has the same resources as the LogGrid setup in `bench/results/`: 2 Workers × 2 CPUs × 2 threads.

## Setup

| | |
|---|---|
| Image | `flink:2.3.1-java17` (Flink 2.3.1, Java 17), the same for every service |
| JobManager | 1, Web UI and REST API on port 8081 |
| TaskManagers | 2, each with 2 slots and a limit of 2 CPUs and 2 GB of memory |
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

## Notes

- In `BATCH` mode Flink chooses the parallelism of each operator from the input size (adaptive batch scheduler), and `parallelism.default` is only the upper limit. A small input such as the test job runs on 1 slot. For the comparison with LogGrid the parallelism should be fixed; this is decided together with the statistics job.
- Times measured on macOS (Docker Desktop) are not comparable with `bench/results/`. Comparison runs are done on the same Linux machine as the LogGrid measurements.
