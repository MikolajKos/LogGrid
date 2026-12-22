"""Test benchmark decisions with simulated Flink responses and real CSV files."""

import argparse
import contextlib
import csv
import io
import json
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import kill_taskmanager as bench
import plot_kill_worker as plot
from kill_worker import CSV_FIELDS, ClusterNotReady, append_csv
from plot_kill_worker import load_compare, load_runs

REF = {"count": 2, "errors": 1, "scale": 10**10, "sum_scaled": 3,
       "min_scaled": 1, "max_scaled": 2}


def vertex(status="RUNNING"):
    """Build a mock operator summary with one split reader in the requested state."""
    return {"id": "reader", "name": "Source: Telemetry CSV -> PartitionAggregate", "tasks": {status: 1}}


def task(status="RUNNING", attempt=0):
    """Build a REST subtask record for one worker and execution attempt.

    Keep the subtask index fixed so tests can model a retry by increasing the attempt number.
    """
    return {"status": status, "attempt": attempt, "subtask": 0,
            "taskmanager-id": "172.20.0.4:41441-abcdef"}


class StatisticsTest(unittest.TestCase):
    """Check how the benchmark extracts and verifies a telemetry result.

    The fixtures mimic the JSON produced by the job and ref.py, including scaled integers and
    missing extrema when no rows are accepted.
    """
    def test_extract_from_cli_and_check_exact_integer_fields(self):
        """Accept a summary mixed with logs and reject changes in value or numeric type."""
        actual = bench.read_stats('Job submitted\n' + json.dumps(REF) + '\n')
        bench.validate_stats(actual, REF)
        for key in REF:
            with self.subTest(key=key), self.assertRaisesRegex(RuntimeError, key):
                bench.validate_stats({**REF, key: REF[key] + 1}, REF)
        with self.assertRaisesRegex(RuntimeError, "sum_scaled"):
            bench.validate_stats({**REF, "sum_scaled": 3.0}, REF)

    def test_reject_overflow_even_with_matching_fields(self):
        """Reject an overflow flag even when all six reported fields match the reference."""
        with self.assertRaisesRegex(RuntimeError, "overflow"):
            bench.validate_stats({**REF, "overflow": True}, REF)

    def test_require_one_complete_summary(self):
        """Reject missing, incomplete or ambiguous CLI results."""
        for output in ('noise', '{"count": 2}', '{"count": 2}\n{"count": 3}'):
            with self.subTest(output=output), self.assertRaisesRegex(RuntimeError, "exactly one"):
                bench.read_stats(output)

    def test_empty_valid_input_result_still_has_null_extrema(self):
        """Allow null minimum and maximum when the parser accepts no rows."""
        no_values = dict(REF, count=0, sum_scaled=0, min_scaled=None, max_scaled=None)
        bench.validate_stats(no_values, no_values)


class PlacementTest(unittest.TestCase):
    """Check which worker the benchmark may stop and how it isolates each run.

    Simulated REST and Docker records let these tests cover stale task states, ambiguous
    addresses and unrelated Compose projects without stopping real containers.
    """
    def test_only_the_telemetry_source_can_be_selected(self):
        """The collect sink can stay active after all input processing has finished."""
        cluster = Mock()
        cluster.get.return_value = {"subtasks": [task()]}
        job = {"vertices": [{"id": "sink", "name": "Sink"}, vertex()]}
        self.assertEqual(bench.source_tasks(cluster, "/jobs/test", job), [task()])
        cluster.get.assert_called_once_with("/jobs/test/vertices/reader")

    def test_map_flink_resource_id_via_own_docker_ip(self):
        """Resolve the IP in a Flink ID and reject zero or multiple matching containers."""
        tm = {"Id": "a" * 64, "Config": {"Hostname": "a" * 12},
              "NetworkSettings": {"Networks": {"isolated": {"IPAddress": "172.20.0.4"}}}}
        self.assertEqual(bench.container_for(task(), [tm]), tm["Id"])
        for containers in ([], [tm, {**tm, "Id": "b" * 64}]):
            with self.assertRaisesRegex(RuntimeError, "one benchmark container"):
                bench.container_for(task(), containers)


    def test_refuses_foreign_container_even_if_ip_matches(self):
        """Verify that a matching IP cannot override a foreign Compose project label.

        Only the container listing and inspection commands may run. A third command would
        attempt to stop the container.
        """
        cluster = bench.Cluster(Path(__file__), 2, "fixed-delay")
        tm = {"Id": "a" * 64, "Config": {"Hostname": "a" * 12,
              "Labels": {"com.docker.compose.project": "unrelated",
                         "com.docker.compose.service": "taskmanager"}},
              "NetworkSettings": {"Networks": {"isolated": {"IPAddress": "172.20.0.4"}}}}
        with patch.object(bench, "run", side_effect=[tm["Id"], json.dumps([tm])]) as command:
            with self.assertRaisesRegex(RuntimeError, "outside"):
                cluster.kill(task())
            self.assertEqual(command.call_count, 2)

    def test_input_finishes_during_container_lookup(self):
        """Check progress again after Docker inspection before sending a kill."""
        cluster = bench.Cluster(Path(__file__), 2, "fixed-delay")
        tm = {"Id": "a" * 64, "Config": {"Hostname": "a" * 12,
              "Labels": {"com.docker.compose.project": cluster.compose[-1],
                         "com.docker.compose.service": "taskmanager"}},
              "NetworkSettings": {"Networks": {"isolated": {"IPAddress": "172.20.0.4"}}}}
        with patch.object(bench, "run", side_effect=[tm["Id"], json.dumps([tm])]) as command, \
                patch.object(cluster, "progress", return_value=cluster.total):
            self.assertIsNone(cluster.kill(task()))
            self.assertIsNone(cluster.killed_at)
            self.assertEqual(command.call_count, 2)

    def test_restart_strategy_is_injected_only_into_this_cluster(self):
        """Check that separate runs use distinct project names and independent restart settings."""
        dataset = Path(__file__)
        fixed = bench.Cluster(dataset, 2, "fixed-delay")
        default = bench.Cluster(dataset, 2, "cluster-default")
        self.assertIn("restart-strategy.type: fixed-delay", fixed.env["FLINK_JOBMANAGER_EXTRA"])
        self.assertIn("fixed-delay.delay: 0 s", fixed.env["FLINK_JOBMANAGER_EXTRA"])
        delayed = bench.Cluster(dataset, 2, "fixed-delay", restart_delay=2)
        self.assertIn("fixed-delay.delay: 2 s", delayed.env["FLINK_JOBMANAGER_EXTRA"])
        self.assertNotIn("restart-strategy.type", default.env["FLINK_JOBMANAGER_EXTRA"])
        self.assertIn("failover-strategy: region", fixed.env["FLINK_JOBMANAGER_EXTRA"])
        self.assertIn("mode: SLOTS", fixed.env["FLINK_JOBMANAGER_EXTRA"])
        self.assertEqual(fixed.slots, 4)
        self.assertEqual(fixed.parallelism, 4)
        self.assertNotEqual(fixed.compose[-1], default.compose[-1])


class MemoryTest(unittest.TestCase):
    """Check the RAM limit of the TaskManager containers and the JVM budget inside it."""

    def options(self, *argv):
        parser = argparse.ArgumentParser()
        bench.add_memory_options(parser)
        args = parser.parse_args(argv)
        with contextlib.redirect_stderr(io.StringIO()) as self.stderr:
            bench.resolve_memory(parser, args)
        return args.worker_mem_mib, args.tm_process_mib

    def test_budget_follows_the_limit_unless_set_separately(self):
        self.assertEqual(self.options(), (0, None))
        self.assertEqual(self.options("--worker-mem", "4g"), (4096, 3584))
        self.assertEqual(self.options("--worker-mem", "4g", "--tm-process-mem", "1728m"), (4096, 1728))
        self.assertEqual(self.options("--tm-process-mem", "3g"), (0, 3072))

    def test_rejects_budgets_that_cannot_run(self):
        for argv, message in [(["--worker-mem", "2g", "--tm-process-mem", "3g"], "exceeds"),
                              (["--worker-mem", "512m"], "984"),
                              (["--tm-process-mem", "983m"], "984"),
                              (["--tm-process-mem", "0"], "984"),
                              (["--worker-mem", "lots"], "--worker-mem")]:
            with self.subTest(argv=argv):
                with self.assertRaises(SystemExit):
                    self.options(*argv)
                self.assertIn(message, self.stderr.getvalue())

    def test_cluster_environment_ignores_values_exported_in_the_shell(self):
        with patch.dict(bench.os.environ, FLINK_TM_MEM="1g"):
            unlimited = bench.Cluster(Path(__file__), 2, "fixed-delay")
            limited = bench.Cluster(Path(__file__), 2, "fixed-delay",
                                    worker_mem_mib=4096, tm_process_mib=3584)
        self.assertEqual(unlimited.env["FLINK_TM_MEM"], "0m")
        self.assertNotIn("process.size", unlimited.env["FLINK_TASKMANAGER_EXTRA"])
        self.assertEqual(limited.env["FLINK_TM_MEM"], "4096m")
        self.assertIn("\ntaskmanager.memory.process.size: 3584m",
                      limited.env["FLINK_TASKMANAGER_EXTRA"])
        self.assertNotIn("process.size", limited.env["FLINK_JOBMANAGER_EXTRA"])

    def test_start_checks_the_limit_of_every_taskmanager(self):
        cluster = bench.Cluster(Path(__file__), 2, "fixed-delay",
                                worker_mem_mib=4096, tm_process_mib=3584)
        cluster.get = Mock(return_value={"taskmanagers": 2, "slots-available": 8})
        cluster.inspect_workers = Mock(return_value=[{"Id": "a"}, {"Id": "b"}])
        for memory, swap, valid in [(4 * 1024**3, 4 * 1024**3, True), (0, 0, False),
                                    (4 * 1024**3, 8 * 1024**3, False)]:
            with self.subTest(memory=memory, swap=swap), \
                    patch.object(bench, "run", side_effect=["", "127.0.0.1:1234"]), \
                    patch("kill_worker.run", return_value=f"/a {4 * 1024**3} {4 * 1024**3}\n"
                                                          f"/b {memory} {swap}\n") as inspect:
                if valid:
                    cluster.start()
                else:
                    with self.assertRaisesRegex(ClusterNotReady, "b has memory"):
                        cluster.start()
                self.assertEqual(inspect.call_args.args[0][-2:], ["a", "b"])


class ProgressTest(unittest.TestCase):
    """Exercise progress tracking independently of Docker's log delivery timing."""

    def test_progress_consumes_all_available_log_blocks(self):
        """Flink may write several MiB before the first progress sample."""
        cluster = bench.Cluster(Path(__file__), 2, "fixed-delay")
        cluster.total = 3
        with tempfile.TemporaryFile() as log:
            cluster.log_file = log
            log.write(b"LOGGRID_SPLIT_DONE 0\n" + b"noise\n" * 400000 + b"LOGGRID_SPLIT_DONE 1\n")
            log.flush()
            self.assertEqual(cluster.progress(), 2)

    def test_split_ids_are_unique_and_partial_lines_wait(self):
        """A retry can repeat an ID and a poll can end in the middle of a number."""
        cluster = bench.Cluster(Path(__file__), 2, "fixed-delay")
        cluster.total = 20
        with tempfile.TemporaryFile() as log:
            cluster.log_file = log
            log.write(b"tm1 | LOGGRID_SPLIT_DONE 2\ntm2 | LOGGRID_SPLIT_DONE 2\n"
                      b"unrelated log\ntm2 | LOGGRID_SPLIT_DONE 1")
            log.flush()
            self.assertEqual(cluster.progress(), 1)
            log.write(b"5\n")
            log.flush()
            self.assertEqual(cluster.progress(), 2)
            self.assertEqual(cluster.completed, {2, 15})
            log.write(b"LOGGRID_SPLIT_DONE 20\n")
            log.flush()
            with self.assertRaisesRegex(RuntimeError, "outside"):
                cluster.progress()


class MonitorTest(unittest.TestCase):
    """Simulate REST snapshots without requiring running containers."""

    def simulate(self, timeline, threshold, ending_attempt=1):
        """Advance the timeline only for job requests, preserving the current vertex state."""
        cluster = Mock(observations={}, submitted=time.monotonic(), parallelism=1, workers=1, failover="region", placement={}, timing={}, killed_at="3/10")
        cluster.kill_wall = time.time()
        cluster.kill_mono = time.monotonic()
        phases = iter(timeline)
        current = None

        def get(path):
            """Serve source attempts and failure timestamps for the simulated job."""
            nonlocal current
            if path == "/jobs/overview":
                return {"jobs": [{"jid": "test"}]}
            if path.endswith("/exceptions"):
                return {"exceptionHistory": {"entries": [
                    {"taskManagerId": task()["taskmanager-id"], "timestamp": 110}]}}
            if path.endswith("/vertices/reader"):
                final = current["state"] == "FINISHED"
                t = task("FINISHED", ending_attempt) if final else task()
                if final:
                    t.update({"end-time": 128, "status-duration": {"RUNNING": 6}})
                return {"subtasks": [t]}
            current = next(phases)
            return current

        cluster.get.side_effect = get
        cluster.kill.side_effect = lambda t: cluster.timing.update(t_kill_ms=108) or "worker"
        result, _ = bench.monitor(cluster, Mock(), threshold, 3)
        return result, cluster

    running = {"state": "RUNNING", "vertices": [vertex()], "duration": 8}
    finished = {"state": "FINISHED", "vertices": [vertex()], "start-time": 100, "end-time": 130}

    def test_time_threshold_and_rest_metrics(self):
        """Cross the time threshold regardless of the chunk count."""
        verdict, cluster = self.simulate([dict(self.running, duration=4), self.running,
                                          self.running, self.finished], 5)
        self.assertEqual(verdict, "PASS")
        self.assertEqual(cluster.timing["job_ms"], 30)
        self.assertEqual(cluster.timing["detect_ms"], 2)
        self.assertEqual(cluster.timing["resume_ms"], 14)
        self.assertEqual(cluster.timing["recover_ms"], 20)
        cluster.kill.assert_called_once_with(task())
        cluster.progress.assert_called_once()

    def test_no_retry_is_invalid(self):
        """A successful Docker command alone cannot prove recovery."""
        result, _ = self.simulate([self.running, self.running, self.finished], 5, 0)
        self.assertTrue(result.startswith("INVALID"))

    def test_finish_before_threshold_or_during_selection_never_kills(self):
        """Do not interrupt a finished job even if a stale subtask still appears active."""
        for timeline in ([self.running, self.finished], [self.running, self.finished, self.finished]):
            result, cluster = self.simulate(timeline, 9 if len(timeline) == 2 else 5, 0)
            self.assertTrue(result.startswith("INVALID"))
            cluster.kill.assert_not_called()

    def test_warmup_is_not_a_measurement(self):
        cluster = bench.Cluster(Path(__file__), 2, "fixed-delay", parallelism=2)
        warm = {"jid": "warm", "state": "FINISHED"}
        cluster.get = Mock(side_effect=[
            {"jobs": [warm]}, {"jobs": [warm]}, {"jobs": [warm, {"jid": "timed"}]},
            self.finished, {"subtasks": [task("FINISHED"), dict(task("FINISHED"), subtask=1,
                                                              **{"taskmanager-id": "other"})]}])
        args = Mock(jar=Path(__file__), dataset=Path(__file__), parallelism=2, timeout=3, cold_jvm=False, cold=False)
        with patch.object(bench, "run", side_effect=["", json.dumps(REF)]) as run, \
                patch.object(bench.subprocess, "Popen") as process:
            client = cluster.start_job(args, None, REF)
            self.addCleanup(cluster.log_file.close)
            client.poll.return_value = None
            self.assertEqual(run.call_args.args[0] + ["--report-splits"], process.call_args.args[0])
            self.assertEqual(bench.monitor(cluster, client, None, 3)[0], "PASS")
            self.assertEqual(cluster.get.call_args_list[3].args[0], "/jobs/timed")

    def test_bad_warmup_result_prevents_measurement(self):
        cluster = bench.Cluster(Path(__file__), 2, "fixed-delay")
        args = Mock(jar=Path(__file__), dataset=Path(__file__), parallelism=4, timeout=3, cold_jvm=False, cold=False)
        with patch.object(bench, "run", side_effect=["", json.dumps(dict(REF, count=0))]), \
                patch.object(bench.subprocess, "Popen") as process:
            with self.assertRaisesRegex(RuntimeError, "differs from ref"):
                cluster.start_job(args, None, REF)
            process.assert_not_called()

    def run_scenario(self, start_job, fraction=None, t_kill_ms=None):
        """Run scenario() with a job that starts at 1000 ms and a 1000 ms baseline."""
        cluster = Mock(timing={}, observations={"job_start_ms": 1000}, placement={}, slots=4,
                       total=10, killed_at=None, submitted=time.monotonic())
        cluster.start_job.side_effect = start_job

        def monitor(*_):
            cluster.timing.update(job_ms=1200, t_kill_ms=t_kill_ms)
            return "PASS", time.monotonic() + 3

        args = Mock(dataset=Path(__file__), timeout=3)
        with patch.object(bench, "Cluster", return_value=cluster), \
                patch.object(bench, "monitor", side_effect=monitor), \
                patch.object(bench, "read_stats", return_value=REF):
            return bench.scenario(args, REF, fraction, 1000)[0]["ok"]

    def test_late_kill_is_invalid(self):
        """A kill planned at 1500 ms may come at most 5% of the 1000 ms baseline later."""
        client = Mock(returncode=0)
        for t_kill_ms, expected in [(1500, "PASS"), (1550, "PASS"), (1551, "INVALID (kill later")]:
            with self.subTest(t_kill_ms=t_kill_ms):
                verdict = self.run_scenario(lambda *_: client, .5, t_kill_ms)
                self.assertTrue(verdict.startswith(expected), verdict)

    def test_wrong_warmup_result_fails_but_broken_start_is_an_error(self):
        def wrong_result(*_):
            bench.validate_stats(dict(REF, count=0), REF)

        self.assertTrue(self.run_scenario(wrong_result).startswith("FAIL (differs from ref.py: count"))
        self.assertTrue(self.run_scenario(RuntimeError("no slots")).startswith("ERROR (no slots"))

    def test_dataset_is_evicted_between_the_warmup_and_the_timed_job(self):
        cluster = bench.Cluster(Path(__file__), 2, "fixed-delay")
        cluster.get = Mock(return_value={"jobs": [{"jid": "warm", "state": "FINISHED"}]})
        args = Mock(jar=Path(__file__), dataset=Path(__file__), parallelism=4, timeout=3,
                    cold_jvm=False, cold=True)
        events = []

        def command(argv, **_):
            events.append("warmup" if "exec" in argv else "copy")
            return json.dumps(REF)

        with patch.object(bench, "run", side_effect=command), \
                patch.object(bench, "evict_from_page_cache",
                             side_effect=lambda paths: events.append(paths) or 0), \
                patch.object(bench.subprocess, "Popen", side_effect=lambda argv, **_: events.append(
                    "timed" if "--report-splits" in argv else "logs")):
            cluster.start_job(args, None, REF)
        self.addCleanup(cluster.log_file.close)
        self.assertEqual([e for e in events if e != "logs"],
                         ["copy", "warmup", [args.dataset], "timed"])

    def test_dataset_left_in_the_page_cache_is_an_error(self):
        for left, allowed in [(1024**2, True), (1024**2 + 1, False)]:
            with self.subTest(left=left):
                cluster = bench.Cluster(Path(__file__), 2, "fixed-delay")
                args = Mock(jar=Path(__file__), dataset=Path(__file__), parallelism=4, timeout=3,
                            cold_jvm=True, cold=True)
                with patch.object(bench, "run", return_value=""), \
                        patch.object(bench, "evict_from_page_cache", return_value=left), \
                        patch.object(bench.subprocess, "Popen") as process:
                    if allowed:
                        cluster.start_job(args, None, REF)
                        cluster.log_file.close()
                    else:
                        with self.assertRaisesRegex(ClusterNotReady, "page cache"):
                            cluster.start_job(args, None, REF)
                        process.assert_not_called()

    def test_failed_setup_check_is_an_error_row(self):
        verdict = self.run_scenario(ClusterNotReady("no RAM limit"))
        self.assertEqual(verdict, "ERROR (no RAM limit)")

    def test_unrelated_jobs_still_rejected(self):
        cluster = Mock(submitted=time.monotonic(), observations={"warmup_jid": "warm"})
        cluster.get.return_value = {"jobs": [{"jid": jid} for jid in ("timed", "warm", "extra")]}
        with self.assertRaisesRegex(RuntimeError, "multiple jobs"):
            bench.monitor(cluster, Mock(), None, 3)

    def test_failed_job_is_not_a_time_result(self):
        """Fail if the job is in a terminal state other than FINISHED."""
        with self.assertRaisesRegex(RuntimeError, "FAILED"):
            self.simulate([{"state": "FAILED"}], None)

    def test_baseline_with_concentrated_readers_is_invalid(self):
        """Four available slots alone do not prove both workers processed the input."""
        cluster = Mock(observations={}, submitted=time.monotonic(), parallelism=2, workers=2, placement={}, timing={})
        cluster.get.side_effect = [{"jobs": [{"jid": "test"}]}, self.finished,
                                   {"subtasks": [task("FINISHED"), dict(task("FINISHED"), subtask=1)]}]
        result, _ = bench.monitor(cluster, Mock(), None, 2)
        self.assertIn("placement", result)

    def fault_cluster(self, failover="region"):
        cluster = bench.Cluster(Path(__file__), 2, "fixed-delay", failover=failover)
        cluster.placement = {"A": 2, "B": 2}
        cluster.kill_wall = time.time()
        cluster.kill_mono = time.monotonic()
        cluster.timing["t_kill_ms"] = 108
        return cluster

    def finish_fault(self, final, failover="region"):
        cluster = self.fault_cluster(failover)
        cluster.get = Mock(side_effect=[
            {"subtasks": final},
            {"exceptionHistory": {"entries": [{"taskManagerId": "A", "timestamp": 110}]}},
        ])
        lost = [dict(task(), subtask=i, **{"taskmanager-id": "A"}) for i in range(2)]
        return bench.finish_job(cluster, "/jobs/test", self.finished, lost, 5)

    @staticmethod
    def final_readers(attempts=(1, 1, 0, 0)):
        return [dict(task("FINISHED", attempt), subtask=i, **{
            "taskmanager-id": "B", "end-time": 128, "status-duration": {"RUNNING": 6}
        }) for i, attempt in enumerate(attempts)]

    def test_fault_needs_all_finished_readers_even_on_surviving_worker(self):
        final = self.final_readers()
        self.assertEqual(self.finish_fault(final[::-1]), "PASS")
        for invalid in [final[:2], final[:3] + [final[2]], final + [final[3]],
                        final[:3] + [dict(final[3], subtask=4)],
                        final[:3] + [dict(final[3], status="RUNNING")]]:
            with self.subTest(readers=invalid):
                self.assertTrue(self.finish_fault(invalid).startswith("INVALID"))

    def test_partial_snapshot_cannot_reuse_old_placement_to_kill(self):
        cluster = self.fault_cluster()
        cluster.get = Mock(side_effect=[{"subtasks": [task()]}, self.running])
        cluster.kill = Mock(return_value="worker")
        self.assertEqual(bench.poll_readers(cluster, "/jobs/test", self.running, 5), [])
        cluster.kill.assert_not_called()

    def test_no_kill_after_a_spontaneous_retry(self):
        for index in (0, 3):
            with self.subTest(index=index):
                cluster = self.fault_cluster()
                tasks = [dict(task(attempt=int(i == index)), subtask=i,
                              **{"taskmanager-id": "A" if i < 2 else "B"}) for i in range(4)]
                cluster.get = Mock(side_effect=[{"subtasks": tasks}, self.running])
                cluster.kill = Mock(return_value="worker")
                self.assertEqual(bench.poll_readers(cluster, "/jobs/test", self.running, 5), [])
                cluster.kill.assert_not_called()

    def test_region_rejects_retries_outside_the_lost_readers(self):
        for attempts in [(1, 1, 1, 0), (1, 1, 2, 0), (2, 1, 0, 0)]:
            with self.subTest(attempts=attempts):
                self.assertTrue(self.finish_fault(self.final_readers(attempts)).startswith("INVALID"))

    def test_full_failover_requires_one_retry_per_reader(self):
        self.assertEqual(self.finish_fault(self.final_readers((1, 1, 1, 1)), "full"), "PASS")
        for attempts in [(1, 1, 0, 0), (1, 1, 2, 1)]:
            with self.subTest(attempts=attempts):
                result = self.finish_fault(self.final_readers(attempts), "full")
                self.assertTrue(result.startswith("INVALID"))

    def test_full_recovery_includes_work_on_the_survivor(self):
        history = {"exceptionHistory": {"entries": [
            {"taskManagerId": task()["taskmanager-id"], "timestamp": 110}]}}
        final = self.final_readers((1, 1, 1, 1))
        final[3]["end-time"] = 140
        metrics = bench.recovery_metrics(history, [task()], final, 100, failover="full")
        self.assertEqual(metrics["reclaimed"], 4)
        self.assertEqual(metrics["recover_ms"], 40)

    def test_one_worker_loses_two_subtasks(self):
        """Use the first matching detection and last recovery, ignoring unrelated errors."""
        before = [task(), dict(task(), subtask=1)]
        after = [dict(task("FINISHED", 1), subtask=i, **{"end-time": end,
                 "status-duration": {"RUNNING": 5}}) for i, end in enumerate([125, 139])]
        errors = [{"timestamp": stamp, "taskManagerId": task()["taskmanager-id"]}
                  for stamp in [115, 98, 112]]
        errors.append({"timestamp": 101, "taskManagerId": "foreign"})
        history = {"exceptionHistory": {"entries": errors}}
        self.assertEqual(bench.recovery_metrics(history, before, after, 100),
                         dict(failures=1, reclaimed=2, detect_ms=12, resume_ms=20, recover_ms=39))
        # A second attempt after a pre-existing retry contaminates the measurement.
        self.assertIsNone(bench.recovery_metrics(history, [task(attempt=1)],
                                                 [dict(after[0], attempt=2)], 100))
        # Duplicate evidence for reader zero cannot account for reader one.
        self.assertIsNone(bench.recovery_metrics(history, before, [after[0]] * 2, 100))
        self.assertIsNone(bench.recovery_metrics(history, [before[0]] * 2, after, 100))
        self.assertIsNone(bench.recovery_metrics(history, before, after[:1], 100))
        self.assertIsNone(bench.recovery_metrics({"exceptionHistory": {"entries": []}},
                                                 before, after, 100))


class CsvCompatibilityTest(unittest.TestCase):
    """Use the real LogGrid CSV writer and plot reader at the integration boundary."""

    def test_default_series_and_cpu_compatibility(self):
        """Warm-up must not affect the mean, the number of baselines or either time column."""
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir, "flink.csv")
            argv = ["bench", "--dataset", __file__, "--jar", __file__, "--csv", str(path)]
            runs = [({"ok": "PASS", "job_ms": ms, "wall_ms": ms + 100, "kill_at": f,
                      "kill_count": int(f is not None)}, {"readers": {}, "slots_per_worker": 4})
                    for ms, f in zip([1000, 2000] + [3000] * 6,
                                     [None] * 2 + [.25, .5, .75] * 2)]
            with patch.object(sys, "argv", argv), patch.object(bench, "load_reference", return_value=REF), \
                    patch.object(bench, "run", return_value="test"), patch.object(
                    bench, "scenario", side_effect=runs) as scenario, patch("builtins.print"):
                bench.main()
            self.assertEqual(scenario.call_count, 8)
            settings = scenario.call_args.args[0]
            self.assertFalse(settings.cold)
            self.assertFalse(settings.cold_jvm)
            self.assertEqual(settings.restart_delay, 0)
            self.assertEqual(scenario.call_args_list[2].args[2:], (.25, 1500))
            with path.open() as stream:
                reader = csv.DictReader(stream)
                self.assertEqual(reader.fieldnames, CSV_FIELDS)
                rows = list(reader)
            self.assertEqual([r["run"] for r in rows], list(map(str, range(1, 9))))
            self.assertEqual(rows[0]["system"], "flink")
            self.assertEqual(rows[0]["worker_cpus"], "2.0")
            self.assertEqual({(r["worker_mem_mb"], r["cold"]) for r in rows}, {("", "")})
            self.assertEqual(load_runs([path])[0][""], [1.1, 2.1])
            self.assertEqual(load_runs([path], "job_ms")[0][""], [1, 2])
            for cpu in ("2", "3"):
                other = Path(temp_dir, cpu + ".csv")
                for row in rows:
                    append_csv(other, dict(row, worker_cpus=cpu, system="loggrid"))
                pairs = [f"Flink={path}", f"LogGrid={other}"]
                if cpu == "2":
                    self.assertEqual(load_compare(pairs, .5, "job_ms")[0][1][1], [3, 3])
                    with self.assertRaises(SystemExit):
                        load_runs([path, other])
                else:
                    with self.assertRaises(SystemExit):
                        load_compare(pairs)

    def test_memory_and_cold_settings_reach_the_csv_and_sidecar(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir, "flink.csv")
            argv = ["bench", "--dataset", __file__, "--jar", __file__, "--csv", str(path),
                    "--repeat", "1", "--kill-at", "--worker-mem", "4g",
                    "--tm-process-mem", "1728m", "--cold"]
            row = {"ok": "PASS", "job_ms": 1000, "wall_ms": 1100, "kill_at": None, "kill_count": 0}
            with patch.object(sys, "argv", argv), patch.object(bench, "load_reference", return_value=REF), \
                    patch.object(bench, "run", return_value="test"), \
                    patch.object(sys, "platform", "linux"), \
                    patch.object(bench, "scenario", return_value=(row, {"readers": {}})), \
                    contextlib.redirect_stdout(io.StringIO()):
                bench.main()
            with path.open() as stream:
                saved = next(csv.DictReader(stream))
            sidecar = json.loads(Path(f"{path}.jsonl").read_text())
            self.assertEqual((saved["worker_mem_mb"], saved["cold"]), ("4096", "1"))
            self.assertEqual((sidecar["tm_process_mib"], sidecar["cold"], sidecar["cold_jvm"]),
                             (1728, True, False))

    def test_cold_needs_linux(self):
        argv = ["bench", "--dataset", __file__, "--jar", __file__, "--cold"]
        with patch.object(sys, "argv", argv), patch.object(sys, "platform", "darwin"), \
                contextlib.redirect_stderr(io.StringIO()) as stderr, self.assertRaises(SystemExit):
            bench.main()
        self.assertIn("Linux", stderr.getvalue())

    def test_chart_cli_selects_correct_seconds_and_threshold(self):
        """Check rendered values with the metric option both before and after the CSV."""
        with tempfile.TemporaryDirectory() as temp_dir:
            path, chart = Path(temp_dir, "result.csv"), Path(temp_dir, "chart.svg")
            for fraction in (None, .5):
                append_csv(path, dict(system="flink", worker_cpus=2.0, job_ms=1234,
                                      wall_ms=5678, kill_at=fraction, kill_count=int(bool(fraction)),
                                      warmup=0, ok="PASS"))
            for argv, label in [
                    (["--metric", "job_ms", str(path)], "1.23 s"),
                    ([str(path), "--metric", "wall_ms"], "5.68 s"),
                    (["--metric", "job_ms", "--kill-at", "0.5",
                      "--compare", f"Flink={path}"], "1.23 s")]:
                with patch.object(sys, "argv", ["plot", str(chart), *argv]), patch("builtins.print"):
                    plot.main()
                self.assertIn(label, chart.read_text())

    def test_legacy_baseline_and_time_based_failure_are_distinct(self):
        """Old files can still supply baseline wall time, never a time-based kill."""
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir, "old.csv")
            path.write_text("timestamp,time_s,kill_at,ok,commit\n"
                            "2026-01-01T10:00:00,1,,PASS,a\n"
                            "2026-01-01T10:00:02,2,,PASS,a\n"
                            "2026-01-01T10:00:05,3,0.5,PASS,a\n")
            self.assertEqual(load_compare([f"old={path}"])[0][0][1], [2])
            with self.assertRaisesRegex(SystemExit, "chunk-based"):
                load_compare([f"old={path}"], .5)

    def test_missing_time_never_becomes_zero(self):
        """A legacy time_s key silently discarded by DictWriter must fail visibly."""
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir, "bad.csv")
            append_csv(path, {"time_s": 1.5, "ok": "PASS"})
            with self.assertRaisesRegex(SystemExit, "wall_ms"):
                load_runs([path])

    def test_invalid_runs_skipped_and_custom_threshold_retained(self):
        """Explicit warmup replaces the old first-row heuristic."""
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir, "result.csv")
            for verdict, fraction in [("PASS", None), ("INVALID", .5), ("PASS", .33)]:
                append_csv(path, {"wall_ms": 4000, "kill_at": fraction, "ok": verdict})
            times, _, skipped, kill_unit = load_runs([path])
            self.assertEqual(times[""], [4])
            self.assertEqual(times["0.33"], [4])
            self.assertEqual(skipped, 1)
            self.assertEqual(kill_unit, "mean failure-free job time")


if __name__ == "__main__":
    unittest.main()
