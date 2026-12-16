"""Test benchmark decisions with simulated Flink responses and real CSV files."""

import csv
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import kill_taskmanager as bench
from kill_worker import CSV_FIELDS, append_csv
from plot_kill_worker import load_compare, load_runs

REF = {"count": 2, "errors": 1, "scale": 10**10, "sum_scaled": 3,
       "min_scaled": 1, "max_scaled": 2}


def vertex(status="RUNNING"):
    """Build a mock operator summary with one split reader in the requested state."""
    return {"id": "reader", "name": "Split Reader", "tasks": {status: 1}}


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
    def test_prefer_reader_and_skip_subtask_that_stopped(self):
        """Select a running reader even if another operator appears first in the overview."""
        job = {"vertices": [{"id": "src", "name": "Source", "tasks": {"RUNNING": 1}}, vertex()]}
        fetch = Mock(return_value={"subtasks": [task("FINISHED"), task()]})
        self.assertEqual(next(bench.live_subtasks(job, fetch)), ("reader", task()))
        fetch.assert_called_once_with("reader")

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
        self.assertEqual(default.env["FLINK_JOBMANAGER_EXTRA"], "")
        self.assertNotEqual(fixed.compose[-1], default.compose[-1])


class ProgressTest(unittest.TestCase):
    """Exercise progress tracking independently of Docker's log delivery timing."""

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
    """Exercise the monitor against scripted job states instead of a live cluster.

    The tests distinguish a confirmed retry from a job that finishes before or during failure
    injection. They also check that a failed job cannot supply a successful timing result.
    """
    def simulate(self, timeline, threshold, ending_attempt):
        """Replay a sequence of REST job snapshots and return the outcome and mock cluster.

        Each job status request advances the timeline. The threshold counts splits and
        ending_attempt controls the final attempt number. The outcome contains the duration,
        recovery flag and kill flag.
        """
        cluster = Mock()
        cluster.total = 10
        cluster.progress.side_effect = lambda: current.get("done", 5)
        phases = iter(timeline)
        current = None

        def get(path):
            """Answer a simulated REST request using the current job snapshot.

            Only a job status poll advances time. A vertex lookup reports the subtask belonging
            to the current phase.
            """
            nonlocal current
            if path == "/jobs/overview":
                return {"jobs": [{"jid": "test"}]}
            if path.endswith("/exceptions"):
                return {"root-exception": "no restart"}
            if path.endswith("/vertices/reader"):
                return {"subtasks": [task("FINISHED" if current["state"] == "FINISHED" else "RUNNING",
                                          ending_attempt if current["state"] == "FINISHED" else 0)]}
            current = next(phases)
            return current

        cluster.get.side_effect = get
        proc = Mock()
        proc.poll.return_value = None
        result = bench.monitor(cluster, proc, threshold, 3)
        return result[:3], cluster

    def test_uses_rest_duration_and_detects_retry(self):
        """Verify that a later attempt confirms recovery and Flink supplies the elapsed time.

        Progress crosses the threshold while the REST duration stays unchanged.
        """
        running = {"state": "RUNNING", "vertices": [vertex()]}
        result, cluster = self.simulate([dict(running, duration=8, done=4), dict(running, duration=8, done=5),
                                         dict(running, duration=8),
                                         {"state": "FINISHED", "duration": 30}], 5, 1)
        self.assertEqual(result, (30, True, True))
        cluster.kill.assert_called_once_with(task())

    def test_kill_with_no_new_attempt_is_not_recovery(self):
        """Distinguish a successful Docker kill from a confirmed Flink retry."""
        running = {"state": "RUNNING", "vertices": [vertex()], "duration": 8}
        result, cluster = self.simulate([running, running, {"state": "FINISHED", "duration": 20}], 5, 0)
        self.assertEqual(result, (20, False, True))
        cluster.kill.assert_called_once()

    def test_finish_before_threshold_or_during_selection_never_kills(self):
        """Leave workers alone if the job finishes before the monitor can stop one."""
        finished = {"state": "FINISHED", "duration": 8}
        running = {"state": "RUNNING", "vertices": [vertex()], "duration": 5}
        for timeline in ([finished], [running, finished, finished]):
            result, cluster = self.simulate(timeline, 5, 0)
            self.assertEqual(result, (8, False, False))
            cluster.kill.assert_not_called()

    def test_elapsed_time_and_exhausted_input_cannot_trigger_a_kill(self):
        """A slow job below threshold and a fully read input are both ineligible."""
        running = {"state": "RUNNING", "vertices": [vertex()], "duration": 9000}
        result, cluster = self.simulate([dict(running, done=4), dict(running, done=10),
                                         {"state": "FINISHED", "duration": 9100}], 5, 0)
        cluster.kill.assert_not_called()
        self.assertEqual(result, (9100, False, False))

    def test_failed_job_is_not_a_time_result(self):
        """Require the monitor to raise when Flink reports a failed job."""
        with self.assertRaisesRegex(RuntimeError, "FAILED"):
            self.simulate([{"state": "FAILED"}], None, 0)


class CsvCompatibilityTest(unittest.TestCase):
    """Check that the existing LogGrid plotter can consume Flink benchmark rows."""
    def test_default_series_and_cpu_compatibility(self):
        """The plotter must retain a baseline and accept equivalent CPU limits only."""
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir, "flink.csv")
            argv = ["bench", "--dataset", __file__, "--jar", __file__, "--csv", str(path)]
            with patch.object(sys, "argv", argv), patch.object(bench, "run", side_effect=[
                    json.dumps(REF), "test"]), patch.object(bench, "scenario", return_value={
                    "ok": "PASS", "time_s": 1}) as scenario, patch("builtins.print"):
                bench.main()
            self.assertEqual(scenario.call_count, 8)
            with path.open() as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual(rows[0]["worker_cpus"], "2.0")
            for cpu in ("2", "3"):
                other = Path(temp_dir, cpu + ".csv")
                for row in rows[:2]:
                    append_csv(other, dict(row, worker_cpus=cpu))
                pairs = [f"Flink={path}", f"LogGrid={other}"]
                if cpu == "2":
                    columns, _, _ = load_compare(pairs)
                    self.assertTrue(all(values for _, values, _ in columns))
                else:
                    with self.assertRaises(SystemExit):
                        load_compare(pairs)

    def test_same_header_and_plotter_reads_baseline_and_fault(self):
        """Write an example series and read it back through the plotter.

        The first baseline is a warm-up. The invalid run counts as skipped, leaving one baseline
        and one fault duration for the chart.
        """
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir, "result.csv")
            for second, values in enumerate((("PASS", None, 1), ("PASS", None, 2),
                                              ("INVALID", .5, 3), ("PASS", .5, 4))):
                verdict, fraction, duration = values
                append_csv(path, {"timestamp": f"2026-01-01T10:00:0{second}",
                                  "time_s": duration, "kill_at": fraction, "ok": verdict})
            self.assertEqual(path.read_text().splitlines()[0].split(","), CSV_FIELDS)
            times, _, skipped = load_runs([path])
            self.assertEqual(times[""], [2])
            self.assertEqual(times["0.5"], [4])
            self.assertEqual(skipped, 1)


if __name__ == "__main__":
    unittest.main()
