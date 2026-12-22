<div align="center">
  <img src="assets/loggrid-banner.png" alt="LogGrid - Distributed Asynchronous Log System">
</div>

# LogGrid
[![C++20](https://img.shields.io/badge/C%2B%2B-20-00599C?logo=c%2B%2B&logoColor=fff)](https://en.cppreference.com/w/cpp/20)
[![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=fff)](https://www.docker.com/)
[![CMake](https://img.shields.io/badge/CMake-064F8C?logo=cmake&logoColor=fff)](https://cmake.org/)
[![Asio](https://img.shields.io/badge/Asio-Network_Library-00599C?logo=c%2B%2B&logoColor=fff)](https://think-async.com/Asio/)
[![Google Test](https://img.shields.io/badge/gtest-Testing-23a71b?logo=c%2B%2B&logoColor=fff)](https://github.com/google/googletest)
[![Doxygen](https://img.shields.io/badge/Doxygen-Documentation-4A86CF?logo=readthedocs&logoColor=fff)](https://www.doxygen.nl/)
[![Status: WIP](https://img.shields.io/badge/Status-WIP%20(it's%20alive)-orange)]()

**LogGrid** is a distributed batch processing engine inspired by **MapReduce** and **Splunk** architectures. It splits gigabytes of telemetry files into byte-aligned chunks, processes them in parallel on stateless compute nodes and merges the partial results, triggered and queried through an asynchronous REST HTTP API. The current workload computes `count`, `sum`, `min`, `max` and `mean` of one telemetry channel in CSV format.

---

## How It Works

A single search request triggers a full distributed pipeline:

```
Client (curl / browser)
        │
        │ HTTP REST API (Async Polling)
        ▼
┌─────────────────────┐
│    Master Node      │  ← splits files into byte-aligned chunks
│  (HttpApi layer)    │    dispatches tasks, merges partial results
└──────┬──────────────┘
       │ TCP (binary protocol)
   ┌───┴───┐
   ▼       ▼
Worker   Worker        ← each Worker runs a local ThreadPool
   │       │             processes chunks in parallel
   └───┬───┘
       │
  [EFS / S3]           ← shared log file storage (cloud deployment)
```

1. Client sends `POST /api/search` with a file or directory path
2. Master splits the files into byte-aligned chunks and dispatches them across all connected Workers
3. Each Worker runs a local `ThreadPool`, parses the lines of its assigned chunk and computes `count`, `sum`, `min` and `max` of the `value` column
4. The chunk statistics go back to Master over TCP as one fixed-size `ChunkResult`
5. Master merges them into the session statistics (`TelemetryStats::Merge`)
6. Client polls `GET /api/status/{id}` for progress (`chunksDone` vs `chunksTotal`) and the merged statistics, and after the end for the session duration and throughput (`metrics.durationMs`, `metrics.throughputMiBps`)

---

## Architecture & Highlights

* **Master-Worker Pipeline** — Master splits log files into byte-aligned chunks and saturates every Worker thread with parallel tasks on connect. As each chunk completes, it is immediately replenished — eliminating idle gaps and maximising throughput.
* **Mergeable Statistics** — Workers return per-chunk `count`, `sum`, `min` and `max` as fixed-point integers (value × 10¹⁰), and the Master merges them with the accumulator model (`Add`/`Merge`, as in Flink's `AggregateFunction`). Integer addition does not depend on order, so the result does not depend on which chunk finishes first or which Worker processed it. A sum that does not fit in `int64_t` is reported with `overflow: true`.
* **Fault Tolerance** — On Worker disconnect, all in-flight tasks are atomically reclaimed and redistributed across every available idle Worker in a single pass — zero manual intervention, zero lost work. Verified on a Docker Compose cluster: in 73 runs a Worker was killed with `kill -9` at 5–95% of the work, and every session finished with all chunks done and a match count equal to `grep -c` (see [Benchmarks](#benchmarks)). These runs used the earlier regex search; the benchmark now checks the telemetry statistics against the reference program instead.
* **Async, Non-Blocking API** — Built on standalone ASIO (`io_context`). The legacy blocking `promise/future` patterns were removed. The REST API is fully asynchronous, allowing clients to poll live search states.
* **Stateless Workers, Persistent Connections** — Workers advertise their thread capacity on connect and remain alive between search sessions — ready to serve the next request without reconnection overhead.
* **Fully Containerized** — One `docker compose up --build` spins up the entire distributed cluster. Multi-stage Docker builds in Release mode, a shared log volume, and one scalable Worker service (`--scale worker=N`).

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Language | C++20 / C++23 |
| Networking (internal) | Standalone ASIO — async TCP, `io_context` |
| HTTP API | [cpp-httplib](https://github.com/yhirose/cpp-httplib) (header-only) |
| JSON | [nlohmann/json](https://github.com/nlohmann/json) (header-only) |
| Concurrency | `std::mutex`, `std::jthread`, custom `ThreadPool` |
| Testing | GoogleTest — unit, parametrized, integration (real TCP) |
| Coverage | gcov / lcov — HTML report via CI artifact |
| Build | CMake + Ninja |
| Infrastructure | Docker, Docker Compose, Linux (Ubuntu base images) |

---

## Quick Start

### 1. Prepare Telemetry Data
LogGrid reads CSV files mounted into the cluster from `/data/logs`. Each line is `id,timestamp,channel,value` with no header, for example `1,946684823847,channel_60,0.7188446`. Values may have at most 10 digits after the dot (`LogSystem::kValueScaleDigits`); other lines are counted in `errors`.

* **Option A (Real data):** Convert a channel of the ESA-ADB dataset with `tools/generator/gen.py` (see [tools/generator/README.md](tools/generator/README.md)) and put the output in `/data/logs`.
* **Option B (Quick test):** Create a small sample file on your host:
  ```bash
  sudo mkdir -p /data/logs && printf '1,946684823847,channel_60,0.7188446\n2,946684853847,channel_60,0.7197575\n3,946684883847,channel_60,0.7307469\n' | sudo tee /data/logs/sample.csv
  ```

### 2. Spin up the LogGrid Cluster
```bash
# 1. Clone the repository
git clone https://github.com/MikolajKos/LogGrid.git && cd LogGrid

# 2. Spin up Master + Workers (2 by default; e.g. --scale worker=4 for more)
docker compose up -d --build --scale worker=2

# Optional: 2 CPUs and 2 threads per Worker. Without LOGGRID_WORKER_THREADS a Worker
# uses its machine's logical CPUs - 1 and does not see the CPU limit
# LOGGRID_WORKER_CPUS=2 LOGGRID_WORKER_THREADS=2 docker compose up -d --build --scale worker=2

# Optional: 16 MiB chunks instead of 5 MiB; settings need no image rebuild (see Configuration)
# LOGGRID_CHUNK_MB=16 docker compose up -d --scale worker=2

# 3. Start an analysis (single file or entire directory)
curl -X POST http://localhost:8080/api/search \
  -H "Content-Type: application/json" \
  -d '{"path": "sample.csv"}'
# → {"searchId": 0}

# To analyze an entire directory recursively:
# -d '{"path": ""}'

# 4. Poll for results
curl -s http://localhost:8080/api/status/0 | python3 -m json.tool
# → "state": "Done", "stats": {"count": 3, "errors": 0, "failedChunks": 0, "sumScaled": 21693490000, "scale": 10000000000,
#   "minScaled": 7188446000, "maxScaled": 7307469000, "mean": 0.72311..., "overflow": false}

# 5. View live cluster logs
docker compose logs -f
```

### 3. Configuration

The Master and the Worker read their settings from environment variables when they start, so a setting can be changed without rebuilding the image. The defaults are written once, in `MasterConfig` (`NetServer/src/MasterConfig.hpp`) and `WorkerConfig` (`NetClient/src/WorkerConfig.hpp`); the variable names are in `EnvConfig::Names` (`NetCommon/include/config/EnvConfig.hpp`).

| Variable | Read by | Default | Allowed values |
|---|---|---|---|
| `LOGGRID_MASTER_PORT` | Master and Worker | `60000` | 1–65535; the port the Master listens on and the Worker connects to |
| `LOGGRID_HTTP_PORT` | Master | `8080` | 1–65535; port of the HTTP API |
| `LOGGRID_CHUNK_MB` | Master | `5` | 1–4096; chunk size in MiB |
| `LOGGRID_INPUT_DIR` | Master | `/app/data` | root directory of input files; `path` in `POST /api/search` is resolved inside it |
| `LOGGRID_OUTPUT_DIR` | Master | `/data/loggrid` | root directory for session output; `outputDir` is resolved inside it |
| `LOGGRID_MASTER_HOST` | Worker | `master-node` | host name or address of the Master; the default is the Docker Compose service name |
| `LOGGRID_WORKER_THREADS` | Worker | auto | 0–256; 0 or not set means the machine's logical CPUs − 1 |
| `LOGGRID_WORKER_CPUS` | Docker Compose only | no limit | CPU limit per Worker container (`cpus`); 0 means no limit |
| `LOGGRID_WORKER_MEM` | Docker Compose only | no limit | RAM limit per Worker container, e.g. `4g` (`mem_limit` and `memswap_limit`, so no swap); 0 means no limit. The limit covers the Worker process and the page cache of the files it reads |

- A variable that is not set or is empty gives the default.
- A numeric value that is not a whole number or is outside its range stops the process at start with exit code 1 and a message such as `[MASTER] Invalid configuration: LOGGRID_CHUNK_MB="0" is not a number in [1, 4096]`. This applies to every numeric variable except `LOGGRID_WORKER_THREADS`, which still falls back to auto with a warning.
- `LOGGRID_MASTER_PORT` and `LOGGRID_HTTP_PORT` must differ, also when only one is set and equals the other's default: `LOGGRID_MASTER_PORT=8080` alone stops the Master with exit code 1.
- The Master also exits with code 1 when it cannot bind the Worker port or the HTTP port, e.g. because another process uses it.
- The Worker exits with code 1 when the Master's host name cannot be resolved, when the connection is refused, or when the connection is lost during work. Exit code 0 is only for the end of the job sent by the Master (`Server_JobFinished`), which the current Master never sends, so a running Worker always ends with code 1.
- `docker-compose.yml` passes a variable to a container only when it is set on the host, so the program's own default applies otherwise. Two exceptions repeat the defaults in the file: the port mappings, which need a number and must match `MasterConfig`, and `LOGGRID_INPUT_DIR` and `LOGGRID_OUTPUT_DIR`, which are set to the container paths of the mounted volumes.

To run without Docker, point the Worker at the local Master and the Master at host directories:

```bash
cmake -B build -G Ninja && cmake --build build
LOGGRID_INPUT_DIR=/data/logs LOGGRID_OUTPUT_DIR=/tmp/loggrid ./build/NetServer/NetServerApp
LOGGRID_MASTER_HOST=127.0.0.1 ./build/NetClient/NetClientApp    # in another terminal
```

---

## Testing

```bash
# Unit and integration tests
cmake -B build -G Ninja && cmake --build build
cd build && ctest --output-on-failure

# AddressSanitizer + UndefinedBehaviorSanitizer
cmake -B build-asan -G Ninja -DLOGGRID_SANITIZER=address

# ThreadSanitizer; on Linux 6.x run build and tests with ASLR disabled
cmake -B build-tsan -G Ninja -DLOGGRID_SANITIZER=thread
setarch $(uname -m) -R cmake --build build-tsan
```

CI runs the test suites in the Release Docker image and in separate ASan/UBSan and TSan builds.

## Benchmarks

`bench/kill_worker.py` runs the Docker Compose cluster on a telemetry dataset from `/data/logs` and compares the statistics with the reference program `tools/reference/ref.py`: `count`, `errors`, `sumScaled`, `minScaled` and `maxScaled` must be equal, `failedChunks` must be 0 and the sum must not overflow. Optionally it kills Workers with SIGKILL at a given fraction of the mean failure-free session time. Each run is PASS, FAIL (statistics differ from the reference, hung session or a master failure after the search started), INVALID (the run did not test its scenario: no recovery, a late kill, a Worker lost for another reason or a system clock jump) or ERROR (the cluster did not start), and is saved as one CSV row with its times in `bench/results/`.

A series starts with warm-up runs (`--warmup N`, default 1), which fill the page cache and are marked `warmup=1`. Then, for each number of Workers, come the runs without a failure and after them the kill runs, because the kill moment and `overhead_ms` need the mean failure-free time.

```bash
# Run without a failure, then kills at 25/50/75% of its time
python3 bench/kill_worker.py --dataset ch60.csv

# Timing runs only, 5 times
python3 bench/kill_worker.py --dataset ch60.csv --kill-at --repeat 5

# 4 Workers limited to 2 CPUs each, kill 2 of them halfway
python3 bench/kill_worker.py --dataset ch60.csv --workers 4 --worker-cpus 2 --kill-count 2 --kill-at 0.5
```

The times are integers in milliseconds, with the names shared with the Flink results:

| Column | Meaning |
|---|---|
| `job_ms` | Session time measured by the Master (`metrics.durationMs`) |
| `wall_ms` | Time from the `POST` to `Done` seen by the script; a check of `job_ms` |
| `overhead_ms` | How much longer the session took because of the failure: `job_ms` minus the mean failure-free `job_ms` |
| `t_kill_ms` | Epoch time right before `docker kill` |
| `kill_cmd_ms` | Duration of the `docker kill` command |
| `detect_ms` | From the kill until the Master noticed the lost Worker |
| `resume_ms` | From the kill until the first reclaimed task was sent again |
| `recover_ms` | From the kill until the last reclaimed task was completed |
| `reclaimed` | Number of reclaimed tasks |
| `throughput_mib_s` | Data size divided by `job_ms`, only for runs without a failure |

`detect_ms`, `resume_ms` and `recover_ms` include the time Docker needs to kill the container, so read them together with `kill_cmd_ms`. Files written before 2026-12-15 have `time_s` (client time in seconds) and `engine_ms` instead of `wall_ms` and `job_ms`, their `kill_at` is a fraction of the chunks, and their `reclaimed` counts lost Workers, not tasks.

With `--worker-cpus`, the script sets the Worker thread count to the CPU limit rounded up; `--worker-threads N` sets another value. `--chunk-mb N` sets the chunk size (default 5 MiB). `--worker-mem 4g` limits the RAM of each Worker container, without swap; the limit covers the process and the page cache of the files it reads, and the script checks with `docker inspect` that Docker applied it before each run. The `worker_mem_mb` column holds the limit in MiB and is empty without one. `--cold` removes the dataset from the page cache (`posix_fadvise` with `POSIX_FADV_DONTNEED`, no root needed) right before every run, warm-up runs included, so every run reads the data from disk; this stands for data larger than the RAM. The script then checks with `mincore` that at most 1 MiB of the dataset is left in memory and gives the run an ERROR otherwise. The `cold` column is 1 for such runs and empty otherwise. Linux only. While the data is read from disk, other writes to the same disk can stall: on the test desktop (SATA SSD, Docker on the same disk) `docker kill` took 11–14 s, so kill runs ended before the Worker died and were INVALID. All of these are saved in every CSV row (`chunk_mb` only in files written after the option was added; older files used fixed 5 MiB chunks). The script clears `LOGGRID_MASTER_HOST`, `LOGGRID_MASTER_PORT` and `LOGGRID_HTTP_PORT` before starting the cluster, so a value exported in the shell cannot change a run.

Run it from the repository root. `--dataset` is a file, or a directory of `*.csv` files without subdirectories, under `/data/logs`. The reference is read from `--reference`, or from `<dataset>.ref.json` next to the data; if that file is missing, older than the data or in an old format, `ref.py` is run and its output saved there. On a fast machine without a CPU limit, a 600 MB dataset is analyzed in under a second, so a Worker often finishes its tasks before `docker kill` takes effect and the run is INVALID; use `--worker-cpus` or a larger dataset for kill runs. These runs measure one local machine; timings are for relative comparisons.

`bench/plot_kill_worker.py` draws the mean ± standard deviation for each scenario.
It defaults to client time (`wall_ms`, or legacy `time_s`). Use `--metric job_ms`
for engine time on current CSV files. The plotter excludes warm-ups and
non-PASS runs. For different systems, use `--compare "label=file.csv" ...`
to keep the series separate. This selects the baseline unless you add
`--kill-at 0.5` (or another time fraction) to compare single-worker failures.
Legacy chunk-based failures cannot share that comparison.

See the [Flink benchmark](flink/README.md#taskmanager-recovery-benchmark-61)
for the matching FileSource job, worker settings, heartbeat variants and
side-by-side chart commands.

### Results

Linux desktop (Intel Core i5, 10th gen, 16 GB RAM, data on a SATA SSD), `ch60x8.csv` (4965 MB, 117,115,280 records), 2 Workers × 2 CPUs × 2 threads, all runs matching the reference. The numbers hold for this machine only; all files and the other experiments are listed in [`bench/results/README.md`](bench/results/README.md).

Reading the chunk without a `tellg()` call per line made the whole session 3.4× faster. Before the change, `tellg()` and its `lseek` system call took 56% of the single-thread profile.

![Session time before and after the tellg() change](bench/results/2026-12-01_nodelay/tellg_before_after.svg)

Reading each chunk in 64 KiB blocks and passing lines to the parser as views into the buffer, instead of copying every line with `std::getline`, shortened the session from 2.37 s to 1.46 s (about 1.6×). In one thread of a Release build, as in the Docker images, the gain is about 1.45× (`profile_chunk`: 6.68 s → about 4.6 s per pass over `ch60x8.csv`); in the RelWithDebInfo build used for profiling it is about 1.23×. The buffer size (16 KiB–1 MiB) makes no measurable difference. The chart is [`block_reader_before_after.svg`](bench/results/2026-12-02_block-reader/block_reader_before_after.svg).

With `TCP_NODELAY`, killing a Worker lengthens the session by the work the remaining Worker takes over; detecting the failure and reassigning its tasks adds little on this setup. Without `TCP_NODELAY`, session times were bimodal (4.1–4.3 s or 25.6–26.8 s without a failure), because Nagle's algorithm held back messages that `olc::net` sends as a separate header and body.

![Session time when a Worker is killed](bench/results/2026-12-01_nodelay/kill_worker_nodelay.svg)

### Profiling the read and parse loop

`profile_chunk` runs `BufferedChunkProcessor::ProcessChunk`, the chunk processor the Worker uses, over a whole file in one thread, split into chunks the way the Master does, without the cluster, Docker or the network. It prints the time, the single-thread throughput and the merged statistics, which can be compared with `tools/reference/ref.py`. To measure another `IChunkProcessor` implementation, change the `std::make_unique` line in `bench/profile_chunk.cpp`.

```bash
# Optimized build with debug symbols, so a profiler sees function names
cmake -B build-prof -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo && cmake --build build-prof --target profile_chunk
./build-prof/bench/profile_chunk /data/logs/ch60x8.csv 5 3      # [chunk_mb] [repeat] are optional (default 5 MiB, 1 pass)

# Profile with perf (on WSL2: sudo apt install linux-tools-generic)
perf record -g ./build-prof/bench/profile_chunk /data/logs/ch60x8.csv
perf report
```

On Ubuntu, `perf` needs `sudo sysctl kernel.perf_event_paranoid=1` to record as a normal user, and `sudo sysctl kernel.kptr_restrict=0` to name kernel functions; both reset on reboot. `python3 bench/plot_profile.py perf.data out.svg "title"` groups the profile into components and draws a bar chart. Call graphs from `-g` are cut short in an optimized build, so use the self-time column, or record with `--call-graph dwarf`.

---

## HTTP API Reference

### `POST /api/search` — Start a search

**Request body:**
```json
{
  "path": "sample.csv",
  "outputDir": "sessions/channel_60"
}
```

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `path` | string | ✅ | Target CSV file or directory (resolved relative to `LOGGRID_INPUT_DIR`, default: `/app/data`) |
| `outputDir` | string | ❌ | Subdirectory for the session result file (relative to `LOGGRID_OUTPUT_DIR`, default: `/data/loggrid`). The Master creates the directory, but no result file is written yet; the result is available only through `GET /api/status/{id}` |

> [!NOTE]
> **Path Resolution & Sandbox Security:**
> - `path` accepts both individual files (e.g. `"sample.csv"`) and whole directories (e.g. `"app_logs"` or `""` for the input root).
> - All paths are resolved relative to `LOGGRID_INPUT_DIR` (configured in `docker-compose.yml` or environment).
> - Paths are resolved with `std::filesystem::canonical`, including every symlink, and must stay inside the sandbox. Workers receive the resolved path, so the input directory must be mounted at the same location on the Master and all Workers.
> - A symlink named directly in `path` is accepted if its target is inside the sandbox.
> - When a directory is provided, the Master recursively scans all nested regular files, skips empty files and symlinks, and counts entries it cannot examine in `scanErrors` without aborting the search.

**Response `202 Accepted`:**
```json
{ "searchId": 0 }
```

**Response `404 Not Found`:** returned when `path` does not exist or resolves outside the sandbox, when a requested file cannot be processed (for example, its path is too long), or when a directory scan produced no tasks and hit at least one error.

---

### `GET /api/status/{id}` — Poll search status

**Response `200 OK`** (`ch60.csv` from ESA-ADB, 637 MB; while `"state"` is `"Running"`, `stats` holds the chunks merged so far):
```json
{
  "searchId": 0,
  "state": "Done",
  "chunksDone": 122,
  "chunksTotal": 122,
  "scanErrors": 0,
  "stats": {
    "count": 14639410,
    "errors": 0,
    "failedChunks": 0,
    "sumScaled": 105473404436896030,
    "scale": 10000000000,
    "minScaled": 108278130,
    "maxScaled": 9382211000,
    "mean": 0.7204757871860685,
    "overflow": false
  }
}
```

| `stats` field | Description |
|-------|-------------|
| `count` | Number of values parsed |
| `errors` | Number of lines the parser rejected, including a CSV header and empty lines |
| `failedChunks` | Number of chunks whose file a Worker could not open; their lines are not in `count` or `errors` |
| `sumScaled`, `minScaled`, `maxScaled` | Sum, smallest and largest value multiplied by `scale`, as exact integers: `minScaled = 108278130` means `0.010827813`. They are the source of truth: compare them with `==` and use them to merge results further |
| `scale` | `10^kValueScaleDigits`, currently 10¹⁰ |
| `mean` | `sum / count / scale` as a floating-point number |
| `overflow` | `true` when the sum did not fit in `int64_t`; `sumScaled` and `mean` are then left out |

`minScaled`, `maxScaled` and `mean` are present only when `count > 0`; `sumScaled` and `mean` are left out when `overflow` is `true`. `mean` is a floating-point number for reading only, computed from `sumScaled`, `count` and `scale`.

The response also has a `metrics` object with the session timing recorded by the Master (`SessionMetricsObserver`). Example from one `ch60x8.csv` session (5 206 372 296 bytes = 4965 MiB, 2 Workers with 2 CPUs and 2 threads each, warm page cache):

```json
"metrics": {
  "durationMs": 3090,
  "throughputMiBps": 1606.8485511441068,
  "failures": []
}
```

The session time of a whole benchmark series is in `bench/results/2026-12-08_engine-time` (1.403 ± 0.019 s on the same file).

| `metrics` field | Description |
|-------|-------------|
| `durationMs` | Time in milliseconds from the moment `POST /api/search` reached the Master to the moment the Master counted the last chunk; `null` while the session runs. It includes waiting in the task queue: sessions share one first-in, first-out queue, so a session started while others still run waits for their chunks. It does not include HTTP or client polling |
| `throughputMiBps` | Size of all chunks of the session divided by the session time, in MiB/s (1 MiB = 1024 × 1024 bytes); `null` while the session runs. It uses the full clock precision, not the rounded `durationMs`. Like `durationMs`, it includes waiting in the task queue, so it is the throughput of the whole session, not of the Workers alone. With a cold page cache it measures mostly the disk: the first session on the same file above took 19 302 ms (257 MiB/s) |
| `failures` | One object per lost Worker that had tasks of this session in progress, in the order they were reported; empty without a failure |

Example of one entry of `failures`, from a run with a Worker killed by `docker kill`:

```json
{ "detectedAtMs": 1797343037295, "reclaimedTasks": 2, "resumedAtMs": 1797343037305, "recoveredAtMs": 1797343037321 }
```

| `failures` field | Description |
|-------|-------------|
| `detectedAtMs` | Moment the Master started handling the disconnect |
| `reclaimedTasks` | Number of tasks of this session taken back from the lost Worker |
| `resumedAtMs` | Moment the first of them was sent to a Worker again; `null` until then |
| `recoveredAtMs` | Moment the last of them was completed; `null` until then |

The moments are epoch milliseconds from the system clock, so a client on the same machine can compare them with its own time, as `bench/kill_worker.py` does with the time of the kill. A task that loses several Workers counts in each of these failures, and completing it once completes it for all of them.

A session without chunks (an empty directory or only empty files) is `Done` at once, but its `durationMs` and `throughputMiBps` stay `null` (see `KNOWN_ISSUES.md`). `metrics` is `null` when the Master has no record of the session start, which does not happen with the default `main.cpp`, where the metrics observer is always attached.

`sumScaled`, `minScaled` and `maxScaled` are 64-bit integers, and `sumScaled` is usually above 2^53, so read it with a JSON parser that keeps 64-bit integer precision: Python's `json` does, JavaScript's `JSON.parse` and parsers that store every number as a double do not, and round the last digits.

> [!IMPORTANT]
> `scanErrors` counts files and directories the Master could not examine while scanning. `"state": "Done"` with `scanErrors` above 0 means the search covered only part of the requested path. Likewise, `stats.failedChunks` above 0 means that a Worker could not open the file of some chunks (for example a missing volume mount, a file removed after the scan, or missing read permission), so the statistics cover only part of the data.

**Response `404 Not Found`:** returned when the `id` does not correspond to any known search session.

---

## Status

> **Work in Progress** — core networking, pipeline dispatch, fault tolerance, telemetry statistics, HTTP API, and testing infrastructure are functional.

### Done
- [x] **Async TCP networking** — non-blocking ASIO `io_context`; Master and Workers communicate via a typed binary protocol with fixed-size task and result structs
- [x] **Pipeline dispatch & result merging** — Master saturates Worker threads and merges the per-chunk statistics of each session in memory
- [x] **Telemetry statistics** — `count`, `sum`, `min`, `max` and `mean` of the `value` column, with fixed-point `int64_t` sums (value × 10¹⁰), overflow detection and an `errors` counter for rejected lines
- [x] **Fault tolerance** — all in-flight tasks atomically reclaimed on Worker disconnect and redistributed across every idle Worker in a single pass; verified with `kill -9` on a Docker Compose cluster
- [x] **Byte-aligned chunk splitting** — file partitioned at exact line boundaries; Worker ThreadPool processes chunks in parallel with CPU-oversubscription protection
- [x] **HTTP REST API** — `POST /api/search` triggers distributed search; `GET /api/status/{id}` asynchronously polls session progress (`chunksDone`) and the merged `stats`
- [x] **Recursive Directory Search** — `path` accepts both individual files and directories; Master enumerates all files recursively, skips empty files, and distributes chunks across a single unified search session
- [x] **Configurable Path Sandboxing** — `LOGGRID_INPUT_DIR` and `LOGGRID_OUTPUT_DIR` environment variables configure host/container paths with built-in Path Traversal protection
- [x] **Comprehensive CI/CD & testing** — GoogleTest unit and integration suites (parametrized, edge-case, and real TCP end-to-end); gcov/lcov coverage pipeline; ASan/UBSan and TSan builds in CI
- [x] **Containerization** — unified multi-stage `Dockerfile` with Release builds, Docker Compose with a scalable Worker service and optional CPU limit, port `8080` exposed for HTTP API
- [x] **Recovery benchmark** — `bench/kill_worker.py` kills Workers during an analysis and checks the statistics against the reference program `tools/reference/ref.py`

### Planned
- [ ] **Cloud deployment** — Master and Workers on AWS EC2; shared log storage on EFS/S3; Worker nodes auto-registered on boot
- [ ] **Plugin Architecture** — refactoring payload parsing to support dynamic analysis modules (WASM/Lua) beyond the built-in telemetry statistics

---

## Project Structure

```
.
├── CMakeLists.txt
├── bench
│   ├── kill_worker.py               # Benchmark and kill -9 check against the reference program
│   ├── kill_taskmanager.py          # Flink recovery benchmark with the shared CSV schema
│   ├── plot_kill_worker.py          # Chart of session times from result CSV files
│   ├── plot_profile.py              # Chart of a profile_chunk perf profile by component
│   ├── profile_chunk.cpp            # Single-threaded chunk processor run for profiling (links LogGridWorker)
│   └── results/                     # CSV results, charts and reports
├── docker-compose.yml
├── Dockerfile
├── NetClient                        # Worker node
│   ├── CMakeLists.txt               # LogGridWorker library (all but main.cpp) and NetClientApp
│   └── src
│       ├── main.cpp
│       ├── WorkerConfig.hpp         # Worker settings from environment variables
│       ├── worker
│       │   └── WorkerClient.hpp/cpp # ASIO client, task dispatch to the thread pool
│       ├── processing               # Reading and computing one chunk
│       │   ├── IChunkProcessor.hpp  # Interface for chunk processing implementations
│       │   ├── BufferedChunkProcessor.hpp # Used by the Worker: 64 KiB blocks, lines as views
│       │   ├── FileProcessor.hpp    # Earlier version with std::getline, kept for comparison
│       │   └── TelemetryParser.hpp  # CSV line → fixed-point value (value × 10^10)
│       └── concurrency
│           └── ThreadPool.hpp       # Custom fixed-size thread pool
├── NetCommon                        # Shared by the Master and the Worker (header-only)
│   └── include
│       ├── net                      # ASIO networking layer (olc::net)
│       │   ├── olc_net.hpp          # Includes the whole layer
│       │   ├── net_client.hpp
│       │   ├── net_common.hpp
│       │   ├── net_connection.hpp
│       │   ├── net_message.hpp
│       │   ├── net_server.hpp
│       │   └── net_tsqueue.hpp
│       ├── protocol
│       │   └── LogSearchCommon.hpp  # Message types, TaskPayload, ChunkResult, kValueScaleDigits
│       ├── telemetry
│       │   └── TelemetryStats.hpp   # Mergeable statistics: Add, AddError, Merge
│       └── config
│           └── EnvConfig.hpp        # Variable names and parsing of numeric settings
├── NetServer                        # Master node
│   ├── CMakeLists.txt               # LogGridMaster library (all but main.cpp) and NetServerApp
│   └── src
│       ├── main.cpp
│       ├── MasterConfig.hpp         # Master settings from environment variables
│       ├── engine                   # Chunks, task assignment, failure recovery, sessions
│       │   ├── ISearchService.hpp   # Service interface (SearchConfig, SearchStatus)
│       │   └── MasterServer.hpp/cpp # Dispatch, fault tolerance, aggregation
│       └── api                      # HTTP and JSON
│           ├── HttpApi.hpp/cpp      # HTTP transport: route registration, jthread lifecycle
│           └── SearchController.hpp/cpp # Adapter: HTTP ↔ ISearchService
├── tests
│   ├── test_file_processor.cpp      # Unit tests — chunk boundaries, stats per chunk
│   ├── test_telemetry_parser.cpp    # Unit tests — value parsing, field count, overflow
│   ├── test_telemetry_stats.cpp     # Unit tests — Add, Merge, overflow
│   ├── test_thread_pool.cpp         # Unit tests — parametrized, FIFO ordering
│   ├── test_worker_client.cpp       # Unit tests — thread count edge cases
│   ├── test_env_config.cpp          # Unit tests — parsing numeric environment settings
│   ├── test_process_config.cpp      # Unit tests — Master and Worker settings from the environment
│   ├── test_worker_integration.cpp  # Integration tests — real TCP end-to-end
│   ├── test_master_integration.cpp  # Integration tests — Master dispatch and recovery
│   ├── FakeWorker.hpp               # Scripted Worker for Master tests
│   └── TestServer.hpp               # Minimal Master for Worker tests
├── tools
│   ├── generator                    # ESA-ADB channel → telemetry CSV (gen.py)
│   └── reference                    # Reference statistics for comparison (ref.py)
└── external
    ├── asio/                        # Standalone ASIO
    ├── httplib.h                    # cpp-httplib (header-only)
    └── json.hpp                     # nlohmann/json (header-only)
```

---

## Acknowledgments

The foundational networking layer (socket management, asynchronous thread-safe queues) is based on the `olc::net` architecture by [javidx9 (OneLoneCoder)](https://github.com/OneLoneCoder). LogGrid extends this core with a custom application protocol, REST HTTP API, robust fault tolerance, and multi-threaded data processing.

_Copyright (c) 2026 Mikołaj Kosiorek. All rights reserved_
