# Benchmark results

Each experiment has its own directory. A row in a CSV file is one run of `bench/kill_worker.py`, with the commit, the data set and the configuration. Measurements up to the morning of 2026-12-01 come from a laptop (AMD Ryzen AI 9 HX 370, WSL2, Docker Desktop), later ones from a Linux desktop (Intel Core i5, 10th gen, 16 GB RAM, data on a SATA SSD). The numbers are for relative comparisons on one machine; do not compare results from different machines. Earlier laptop measurements before and after the `tellg()` change (directory `2026-12-01_tellg`, together with `after_x8_linux.csv` from Linux without `TCP_NODELAY`) are in the repository history, last in commit `23f2bdd`. They were removed because the laptop measurements cannot be compared with the Linux ones, and `2026-12-01_nodelay` has the same comparison on one machine, in series without failure runs.

| Directory | What was tested | Computation and data | Main result |
|---|---|---|---|
| [`2026-11-10_kill-regex`](2026-11-10_kill-regex/) | Task recovery after `kill -9` of a Worker | regex search, 1.5–1.9 GB of logs, result compared with `grep -c` | 73 valid runs with a failure; in all of them every chunk was done and the match count equalled `grep -c`. Details in `raport_2026-11-10.md` (in Polish) |
| [`2026-11-17_worker-threads`](2026-11-17_worker-threads/) | Effect of the CPU limit and the Worker thread count (`LOGGRID_WORKER_THREADS`) | regex search, 1.5 GB of logs | with a 2-CPU limit the failure shows in the time (about 12.4 s → 17.7 s); 1 thread on 2 CPUs about 1.8× slower than 2 threads |
| [`2026-12-01_nodelay`](2026-12-01_nodelay/) | Effect of `TCP_NODELAY` and of the `tellg()` change on Linux | telemetry statistics, `ch60x8.csv` (4965 MB), compared with the reference | with `TCP_NODELAY` and without `tellg()`: 2.35 s; without `TCP_NODELAY` the time is bimodal (4.1–4.3 s or 25.6–26.8 s); old `tellg()` read with `TCP_NODELAY`: 7.99 s |
| [`2026-12-02_block-reader`](2026-12-02_block-reader/) | Reading a chunk in 64 KiB blocks instead of `std::getline` per line | telemetry statistics, `ch60x8.csv` (4965 MB), compared with the reference | session without a failure 2.37 s → 1.46 s (about 1.6×); single thread in a Release build 6.68 s → 4.6 s per pass (about 1.45×); buffer size 16 KiB–1 MiB makes no measurable difference |
| [`2026-12-08_engine-time`](2026-12-08_engine-time/) | Session time measured by the Master (`engine_ms`) next to the client time (`time_s`) | telemetry statistics, `ch60x8.csv` (4965 MB), compared with the reference | client 1.429 s ± 0.021 s, Master 1.403 s ± 0.019 s; the client adds 27 ms on average (7–48 ms), the 50 ms polling step |
| [`2026-12-15_failure-metrics`](2026-12-15_failure-metrics/) | Cost of losing one of two Workers, and the detection, resume and recovery times reported by the Master | telemetry statistics, `ch60x8.csv` (4965 MiB), compared with the reference | session 1.411 s without a failure; a kill at 25/50/75% of that time adds 0.92/0.61/0.27 s; from detection to the last reclaimed task 6–12 ms |
| [`2026-12-22_worker-memory`](2026-12-22_worker-memory/) | Effect of a RAM limit per Worker (`--worker-mem`, 4 GB and 512 MiB) | telemetry statistics, `ch60x8.csv` (4965 MiB), compared with the reference | no measurable effect with a warm page cache: 1.413 s without a limit, 1.402 s with 4 GB, 1.410 s with 512 MiB; a kill at 50% adds 0.58 s and 0.61 s. From an empty page cache, 512 MiB needs 5 runs to bring the file back into memory |

## 2026-11-10_kill-regex

| File | Configuration |
|---|---|
| `kill_unoptimized.csv` | images without optimization, 1.5 GB, 2 Workers, kill after 5–95% of chunks |
| `kill_O3_trial.csv` | first run with Release images |
| `kill_O3_series1.csv`, `kill_O3_series2.csv` | Release images, 1.9 GB, 2 Workers, kill after 5–95% of chunks |
| `kill_O3_workers_cpus.csv` | different Worker counts and CPU limits |
| `raport_2026-11-10.md` | report for the supervisor (in Polish) |

## 2026-11-17_worker-threads

Two Workers, data set `killtest` (1.5 GB).

| File | CPU limit | Threads per Worker |
|---|---|---|
| `trial_2cpu_2threads.csv` | 2 | 2 (trial from 2026-11-15) |
| `no_limit_auto_threads.csv` | none | auto (23) |
| `2cpu_2threads.csv` | 2 | 2; one ERROR row: no network while building the image |
| `2cpu_1thread.csv` | 2 | 1 |
| `2cpu_4threads.csv` | 2 | 4 |

## 2026-12-01_nodelay

Linux desktop, `ch60x8.csv` (4965 MB, 117,115,280 records), 2 Workers × 2 CPUs × 2 threads. In each series the first run (data not yet in the page cache) is left out, which leaves 10.

| File | Read | `TCP_NODELAY` | Commit | Time without a failure |
|---|---|---|---|---|
| `no_nodelay_no_kill_x8_linux.csv` | position tracked | no | `aac5a2f` | 4.1–4.3 s (6×) or 25.6–26.8 s (4×) |
| `before_tellg_no_kill_x8_linux.csv` | `tellg()` per line | yes | `ce61487`* | 7.99 s ± 0.07 s |
| `after_tellg_no_kill_x8_linux.csv` | position tracked | yes | `dda080d` | 2.35 s ± 0.04 s |

\* Temporary branch: the commit before the `tellg()` change with `TCP_NODELAY` added; it is not in the `main` history.

Without `TCP_NODELAY` the session time is bimodal, so a mean is meaningless; both ranges are given with their run counts. `TCP_NODELAY` removes the slow mode (standard deviation from 11.5 s to 0.04 s) and also shortens the fast mode from about 4.2 s to 2.35 s.

| File | Contents |
|---|---|
| `kill_x8_linux.csv` | 2 series, `dda080d`: no failure and a Worker killed after 25/50/75% of chunks; with a failure 3.79 / 3.24 / 2.78 s (n = 10 each) |
| `kill_worker_nodelay.svg` | chart of `kill_x8_linux.csv`: mean time ± one standard deviation, first run of each series left out (`bench/plot_kill_worker.py`) |
| `tellg_before_after.svg` | bars from `before_tellg_no_kill_x8_linux.csv` and `after_tellg_no_kill_x8_linux.csv`: 7.99 s → 2.35 s, about 3.4× (`bench/plot_kill_worker.py --compare`) |
| `profile_chunk_before.txt`, `profile_chunk_after.txt` | single-thread time (`profile_chunk`, RelWithDebInfo build) before and after the `tellg()` change: 24.59 s → 9.16 s (about 2.7×) |
| `perf_before_linux.svg`, `perf_after_linux.svg` | single-thread `perf` profile: `tellg()` with `lseek` 56% of samples before the change, 0% after (`bench/plot_profile.py`); the `perf.data` files are not in the repository |

## 2026-12-02_block-reader

Linux desktop, `ch60x8.csv` (4965 MB, 117,115,280 records), 2 Workers × 2 CPUs × 2 threads, 11 runs per series with the first one left out. Both versions use `TCP_NODELAY` and the tracked read position.

| File | Reading | Commit | Time without a failure |
|---|---|---|---|
| `before_no_kill_x8_linux.csv` | `std::getline` per line (`FileProcessor`) | `2c4b63e` | 2.37 s ± 0.08 s (9 runs at 2.33–2.38 s, one at 2.59 s) |
| `after_no_kill_x8_linux.csv` | 64 KiB blocks (`BufferedChunkProcessor`) | `cbc2086`* | 1.46 s ± 0.02 s |

\* The commit was later amended to `9d448a2` with only its message changed; both have the same file tree (`d469461`).

The two series were measured on the same day about six hours apart (after: 16:30, before: 22:24). `kill_worker.py` checks the session state every 50 ms, so the times fall on steps about 0.05 s apart.

| File | Contents |
|---|---|
| `block_reader_before_after.svg` | bars from both CSV files: 2.37 s → 1.46 s (`bench/plot_kill_worker.py --compare`) |
| `profile_chunk_before.txt`, `profile_chunk_after.txt` | single-thread time (`profile_chunk`, RelWithDebInfo build, 5 MiB chunks, 3 passes): 27.04 s → 21.95 s, about 1.23× |
| `buffer_size_release.txt` | single-thread time in a Release build (`-O3`, as in the Docker images), 3 passes, two rounds: `std::getline` 20.34 / 19.74 s, block reader 13.5–14.2 s for buffers of 16, 64, 128, 256 and 1024 KiB |
| `perf_block_reader_linux.svg` | single-thread `perf` profile after the change (one pass, 7.06 s of samples): value parser 44.8%, ProcessChunk 25.9%, libc 23.4%, kernel `read` 5.3%, `std::getline` 0%; the profile before it is `2026-12-01_nodelay/perf_after_linux.svg` (`bench/plot_profile.py`) |
| `strace_getline.txt`, `strace_block.txt` | system calls of one `profile_chunk` pass (`strace -c`, `-O2` build): `read` 636,541 → 81,434 calls, `lseek` 2,981 → 82,401, all four counted calls 641,520 → 165,833 |

The single-thread gain depends on the build. In RelWithDebInfo (`-O2`, used for profiling) it is about 1.23×, in Release (`-O3`, used in the Docker images) about 1.45× (6.68 s → about 4.6 s per pass, `buffer_size_release.txt`). The cluster result (about 1.6×) should be compared with the Release number. With four threads the cluster is about 3.15× faster than one Release thread (4.6 s / 1.46 s); per thread that is about 850 MiB/s against about 1080 MiB/s in `profile_chunk`. The session time also includes task dispatch, messages and the 50 ms polling step, and four active cores may run at a lower clock than one; how much each adds is not measured.

Buffer sizes from 16 KiB to 1 MiB differ by less than the difference between two rounds of the same size, so the 64 KiB default stays. Reading is a small part of the time: on the same machine `cat` of the cached file takes 0.40 s and `wc -l` 0.52 s, against about 4.6 s for a whole pass.

`strace -c` shows that the old version reads through the `std::ifstream` buffer about 8 KiB per `read` call (5,206,372,296 B / 636,541 calls), and the block reader 64 KiB per call: about 7.8× fewer `read` calls. The block reader adds one `lseek` per block, because it calls `seekg` before every read, so the total count of these system calls falls about 3.9× (see `KNOWN_ISSUES.md`).

## 2026-12-08_engine-time

Linux desktop, `ch60x8.csv` (4965 MB, 117,115,280 records), 2 Workers × 2 CPUs × 2 threads, 5 MiB chunks (994), 11 runs with the first one left out, commit `8edc368`. Same configuration as `2026-12-02_block-reader`. All 11 runs PASS: the statistics equal the reference.

`bench/kill_worker.py` now also writes `engine_ms`: `metrics.durationMs` from the status response, the time from the moment `POST /api/search` reached the Master to the moment the Master counted the last chunk.

| File | Measure | Mean ± standard deviation | Range |
|---|---|---|---|
| `no_kill_x8_linux.csv` | `time_s` (client, POST to `Done` seen in polling) | 1.429 s ± 0.021 s | 1.419–1.470 s |
| | `engine_ms` (Master) | 1.403 s ± 0.019 s | 1.372–1.429 s |
| | `time_s − engine_ms` | 27 ms ± 17 ms | 7–48 ms |

- The client time is within noise of `2026-12-02_block-reader` (1.46 s ± 0.02 s), so recording the session events does not slow the session down measurably.
- `time_s` falls on two values about 50 ms apart (1.419–1.420 s and 1.469–1.472 s), the polling step; `engine_ms` has no such steps. The difference stays below one polling step, so earlier results in `time_s` are about 2% too high and still valid for relative comparisons.
- The first run (1.472 s, 1423 ms) was as fast as the others, so the file was already in the page cache from earlier runs that day. 4965 MB in 1.4 s is about 3.5 GB/s, above the SATA interface limit of about 0.6 GB/s, so all these numbers are for a file in the page cache, not for reading from disk. Disk reading was not measured.

## 2026-12-15_failure-metrics

One of two Workers is killed with `docker kill` at 25, 50 and 75% of the mean failure-free `job_ms`. Commit `49ed6d4`, `ch60x8.csv` (4965 MiB, 994 chunks of 5 MiB), 2 Workers × 2 CPUs × 2 threads, Linux desktop, warm page cache. 43 runs, all PASS: 3 warm-up runs (left out below) and 10 runs per scenario. The columns are described in the main [`README.md`](../../README.md#benchmarks).

| `kill_x8_linux.csv`, mean ± standard deviation | No failure | Kill at 25% | Kill at 50% | Kill at 75% |
|---|---|---|---|---|
| `job_ms` | 1411 ± 17 | 2329 ± 32 | 2016 ± 37 | 1683 ± 22 |
| `overhead_ms` | – | 918 ± 32 | 605 ± 37 | 272 ± 22 |
| `overhead_ms` as a share of the failure-free time | – | 65% | 43% | 19% |
| `kill_cmd_ms` | – | 132 ± 34 | 134 ± 32 | 140 ± 36 |
| `detect_ms` | – | 35 ± 17 | 40 ± 20 | 40 ± 18 |
| `resume_ms − detect_ms` | – | 1.5 ± 1.2 | 1.5 ± 1.5 | 1.3 ± 1.3 |
| `recover_ms − detect_ms` | – | 8.9 ± 2.0 | 9.1 ± 1.7 | 9.2 ± 1.1 |

Failure-free throughput: 3520 ± 42 MiB/s.

![Session time when a Worker is killed](2026-12-15_failure-metrics/kill_x8_linux.svg)

- The overhead comes mostly from the lost computing power, not from the recovery. If the remaining Worker did the rest of the work at exactly half the speed, the overhead would be about 1058, 705 and 353 ms; the measured values are 80–140 ms lower. Part of the difference is that the Worker still computes until the container dies.
- Every kill took back 2 tasks, one per thread of the lost Worker. The Master sent the first one again 0–4 ms after the detection, and the last one was completed 6–12 ms after it. Both are close to the 1 ms resolution of the timestamps.
- `detect_ms` starts right before `docker kill`, so it contains the time Docker needs to kill the container and is an upper bound for the detection by LogGrid. It falls into two groups, 18–24 ms and 51–66 ms; the cause was not examined.
- These results cover a killed process on one machine, where the kernel closes the TCP connection at once. A lost machine or network would be detected differently and was not tested.

## 2026-12-22_worker-memory

Same setup as `2026-12-15_failure-metrics` (`ch60x8.csv`, 2 Workers × 2 CPUs × 2 threads, Linux desktop, warm page cache except in `mem_512m_cold.csv`), without a RAM limit and with `--worker-mem 4g` or `512m` per Worker, no swap. Commit `04df032` for the first three files and `d0867ae` (same benchmark code) for the two 512 MiB files. All 91 runs are PASS. Warm-up runs are left out below.

| File | RAM limit | Runs | `job_ms` without a failure | `overhead_ms`, kill at 50% |
|---|---|---|---|---|
| `no_limit.csv` | none | 5 warm-up, 10 without a failure, 10 kills | 1413 ± 15 | 583 ± 28 |
| `mem_4g.csv` | 4096 MiB | 5 warm-up, 10 without a failure, 10 kills | 1402 ± 18 | 853 ± 829 (median 602) |
| `mem_4g_kills2.csv` | 4096 MiB | 2 warm-up, 10 kills, baseline 1402 ms from `mem_4g.csv` | – | 605 ± 35 |
| `mem_512m.csv` | 512 MiB | 8 warm-up, 10 without a failure | 1410 ± 11 | – |
| `mem_512m_cold.csv` | 512 MiB | page cache dropped before the series, 8 warm-up, 3 without a failure | 1408 ± 4 | – |

- With a warm page cache the limit has no measurable effect. In this series the file is in the page cache from earlier runs, and those pages are not counted in the limit of the new containers, so the limit only bounds the Worker process. In a separate short run, not saved here, the peak memory of a Worker was about 5 MiB in warm runs and about 2.5 GB in a run that read its half of the file from disk, almost all of it page cache.
- In run 20 of `mem_4g.csv` the whole run started slowly: at the planned kill moment only 74 of 994 chunks were done (about 490 in the other runs), `docker kill` took 1130 ms (about 160 ms otherwise) and `job_ms` was 4612. The kill was on time, so the run is PASS. The cause was not found. `mem_4g_kills2.csv` repeats the 10 kills with the limit and has no such run, so the median is the better summary of `mem_4g.csv`.
- The first attempt at `no_limit.csv`, with one warm-up run, was discarded: the warm-up runs went 9.2 → 3.1 → 2.5 s and only reached 1.4 s after about eight runs, probably because the page cache was full of other data from earlier Flink runs and image builds (not checked). The kept series has 5 warm-up runs (6.4 → 1.8 → 1.4 s). One warm-up run is not always enough.
- `mem_512m_cold.csv` shows how the limit works when the file is not in memory. Before the series the page cache was dropped (`sync && echo 3 | sudo tee /proc/sys/vm/drop_caches`). Each Worker can keep at most 512 MiB of the pages it reads itself, so a run leaves about 1 GB of the file in the page cache, and pages left by removed containers no longer count in any limit. The warm-up runs took 18.6, 15.0, 11.7, 7.9 and 4.7 s and then 1.4 s: each run read about 1 GB less from disk and was about 3.5 s shorter, which puts the disk at about 290 MB/s. With 4 GB a Worker keeps its whole half of the file (about 2.5 GB) in one run.
- In `mem_512m.csv` the file was still in the page cache from the earlier series, so one warm-up run (3.2 s) was enough.
- `plot_kill_worker.py --compare` refuses these files, because they differ in `worker_mem_mb`. That is intended: `--compare` attributes the difference to the code, not to the setup.
