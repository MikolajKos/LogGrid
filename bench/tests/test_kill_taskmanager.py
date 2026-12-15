"""Fast checks of the #61 decision logic, without Docker."""

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import kill_taskmanager as bench
from kill_worker import CSV_FIELDS, append_csv
from plot_kill_worker import load_runs

REF = {"count": 2, "errors": 1, "scale": 10**10, "sum_scaled": 3,
       "min_scaled": 1, "max_scaled": 2}


def vertex(status="RUNNING"):
    return {"id": "reader", "name": "Split Reader", "tasks": {status: 1}}


def task(status="RUNNING", attempt=0):
    return {"status": status, "attempt": attempt, "subtask": 0,
            "taskmanager-id": "172.20.0.4:41441-abcdef"}


class StatisticsTest(unittest.TestCase):
    def test_extract_from_cli_and_check_exact_integer_fields(self):
        actual = bench.read_stats('Job submitted\n' + json.dumps(REF) + '\n')
        bench.validate_stats(actual, REF)
        for key in REF:
            with self.subTest(key=key), self.assertRaisesRegex(RuntimeError, key):
                bench.validate_stats({**REF, key: REF[key] + 1}, REF)
        with self.assertRaisesRegex(RuntimeError, "sum_scaled"):
            bench.validate_stats({**REF, "sum_scaled": 3.0}, REF)

    def test_reject_overflow_even_with_matching_fields(self):
        with self.assertRaisesRegex(RuntimeError, "overflow"):
            bench.validate_stats({**REF, "overflow": True}, REF)

    def test_require_one_complete_summary(self):
        for output in ('noise', '{"count": 2}', '{"count": 2}\n{"count": 3}'):
            with self.subTest(output=output), self.assertRaisesRegex(RuntimeError, "exactly one"):
                bench.read_stats(output)

    def test_empty_valid_input_result_still_has_null_extrema(self):
        no_values = dict(REF, count=0, sum_scaled=0, min_scaled=None, max_scaled=None)
        bench.validate_stats(no_values, no_values)


class PlacementTest(unittest.TestCase):
    def test_prefer_reader_and_skip_subtask_that_stopped(self):
        job = {"vertices": [{"id": "src", "name": "Source", "tasks": {"RUNNING": 1}}, vertex()]}
        fetch = Mock(return_value={"subtasks": [task("FINISHED"), task()]})
        self.assertEqual(next(bench.live_subtasks(job, fetch)), ("reader", task()))
        fetch.assert_called_once_with("reader")

    def test_map_flink_resource_id_via_own_docker_ip(self):
        tm = {"Id": "a" * 64, "Config": {"Hostname": "a" * 12},
              "NetworkSettings": {"Networks": {"isolated": {"IPAddress": "172.20.0.4"}}}}
        self.assertEqual(bench.container_for(task(), [tm]), tm["Id"])
        for containers in ([], [tm, {**tm, "Id": "b" * 64}]):
            with self.assertRaisesRegex(RuntimeError, "one benchmark container"):
                bench.container_for(task(), containers)


    def test_refuses_foreign_container_even_if_ip_matches(self):
        cluster = bench.Cluster(Path("/tmp/example.csv"), 2, "fixed-delay")
        tm = {"Id": "a" * 64, "Config": {"Hostname": "a" * 12,
              "Labels": {"com.docker.compose.project": "unrelated",
                         "com.docker.compose.service": "taskmanager"}},
              "NetworkSettings": {"Networks": {"isolated": {"IPAddress": "172.20.0.4"}}}}
        with patch.object(bench, "run", side_effect=[tm["Id"], json.dumps([tm])]) as command:
            with self.assertRaisesRegex(RuntimeError, "outside"):
                cluster.kill(task())
            self.assertEqual(command.call_count, 2)

    def test_restart_strategy_is_injected_only_into_this_cluster(self):
        dataset = Path("/tmp/example.csv")
        fixed = bench.Cluster(dataset, 2, "fixed-delay")
        default = bench.Cluster(dataset, 2, "cluster-default")
        self.assertIn("restart-strategy.type: fixed-delay", fixed.env["FLINK_JOBMANAGER_EXTRA"])
        self.assertEqual(default.env["FLINK_JOBMANAGER_EXTRA"], "")
        self.assertNotEqual(fixed.compose[-1], default.compose[-1])


class MonitorTest(unittest.TestCase):
    def simulate(self, timeline, threshold, ending_attempt):
        cluster = Mock()
        phases = iter(timeline)
        current = None

        def get(path):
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
        running = {"state": "RUNNING", "vertices": [vertex()]}
        result, cluster = self.simulate([dict(running, duration=4), dict(running, duration=8),
                                         dict(running, duration=8),
                                         {"state": "FINISHED", "duration": 30}], 5, 1)
        self.assertEqual(result, (30, True, True))
        cluster.kill.assert_called_once_with(task())

    def test_kill_with_no_new_attempt_is_not_recovery(self):
        running = {"state": "RUNNING", "vertices": [vertex()], "duration": 8}
        result, cluster = self.simulate([running, running, {"state": "FINISHED", "duration": 20}], 5, 0)
        self.assertEqual(result, (20, False, True))
        cluster.kill.assert_called_once()

    def test_finish_before_threshold_or_during_selection_never_kills(self):
        finished = {"state": "FINISHED", "duration": 8}
        running = {"state": "RUNNING", "vertices": [vertex()], "duration": 5}
        for timeline in ([finished], [running, finished, finished]):
            result, cluster = self.simulate(timeline, 5, 0)
            self.assertEqual(result, (8, False, False))
            cluster.kill.assert_not_called()

    def test_failed_job_is_not_a_time_result(self):
        with self.assertRaisesRegex(RuntimeError, "FAILED"):
            self.simulate([{"state": "FAILED"}], None, 0)


class CsvCompatibilityTest(unittest.TestCase):
    def test_same_header_and_plotter_reads_baseline_and_fault(self):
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
