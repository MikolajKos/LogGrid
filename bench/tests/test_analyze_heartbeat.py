"""Regression checks for the #62 analysis, independent of the recorded numbers."""

import sys
import unittest
from pathlib import Path
from unittest.mock import patch
from xml.etree import ElementTree

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import analyze_heartbeat as analysis


class AnalysisTest(unittest.TestCase):
    def setUp(self):
        self.row = dict(run="2", count="7", ref_count="7", error="", chunks="3/3", system="flink",
                        job_ms="500", wall_ms="650", kill_count="1", failures="1", detect_ms="20",
                        resume_ms="50", recover_ms="150", reclaimed="2", clock_drift_ms="0.1",
                        overhead_ms="200", t_kill_ms="1152")
        self.obs = dict(variant="short", readers={"A": 2, "B": 2}, slots_per_worker=4,
                        job_start_ms=1000, job_end_ms=1500, target_ms=150, observed_ms=151,
                        baseline_job_ms=300, victim="A", lost=[0, 1], exceptions=[[1172, "A", "TimeoutException"]],
                        attempts=[[0, 1], [1, 1], [2, 0], [3, 0]])

    def test_check_timing_and_retries_independently_of_verdict(self):
        analysis.verify(self.row, self.obs, 0.5, 300)
        for key, value in [("job_end_ms", 1501), ("observed_ms", 145), ("baseline_job_ms", 301),
                           ("attempts", self.obs["attempts"][:2]), ("lost", [0, 2]), ("lost", [0, 0, 1]),
                           ("exceptions", [[1162, "A", "TimeoutException"]])]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                analysis.verify(self.row, {**self.obs, key: value}, 0.5, 300)
        for key, value in [("chunks", "2/3"), ("count", "6"), ("clock_drift_ms", "12"),
                           ("detect_ms", "51"), ("recover_ms", "400"), ("overhead_ms", "0")]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                analysis.verify({**self.row, key: value}, self.obs, 0.5, 300)

    def test_bootstrap_resamples_the_baseline(self):
        self.assertEqual(analysis.interval([10, 10], [4, 4]), (6, 6))
        self.assertEqual(analysis.interval([10, 10], [2, 6]), (4, 8))

    @staticmethod
    def groups():
        return {(v, f): [dict(job_ms=i + delta, detect_ms=10 + delta) for i in [1100, 1800]]
                for v, delta in zip(analysis.VARIANTS, [0, 200, 30])
                for f in (None, *analysis.THRESHOLDS)}

    @patch.object(analysis, "interval", return_value=(0, 0))
    def test_profile_contrast_pairs_the_same_block(self, _):
        rows = list(analysis.summarize(self.groups()))
        diff = next(r for r in rows if r[:3] == ["default-minus-short", .5, "job_ms"])
        self.assertEqual(diff[3:7], [2, 170, 170, 0])

    def test_charts_retain_every_sample(self):
        for metric, dots in [("job_ms", 24), ("detect_ms", 18)]:
            root = ElementTree.fromstring(analysis.chart(self.groups(), metric))
            self.assertEqual(len(root.findall(".//{*}circle")), dots)
