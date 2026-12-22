"""Check the #62 experimental design without starting Docker."""

import csv
import io
import json
import sys
import tempfile
import unittest
from collections import Counter
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import heartbeat_study as study


class StudyTest(unittest.TestCase):
    def test_schedule_contains_paired_blocks_and_independent_warmups(self):
        plan = list(study.schedule(10))
        self.assertEqual(plan, list(study.schedule(10)))
        self.assertEqual(len(plan), 123)
        for start in range(0, len(plan), 3):
            block = plan[start:start + 3]
            self.assertCountEqual([v for v, _, _ in block], study.VARIANTS)
            self.assertEqual(len({(f, i) for _, f, i in block}), 1)
        self.assertTrue(all(f is None for _, f, _ in plan[:33]))
        for variant in study.VARIANTS:
            cells = [(f, i) for v, f, i in plan if v == variant]
            expected = [(None, 0)] + [(f, i) for f in (None, *study.THRESHOLDS)
                                     for i in range(1, 11)]
            self.assertCountEqual(cells, expected)

    @patch.object(study.loggrid, "run", return_value="abc")
    def test_retry_keeps_invalid_observations_and_excludes_warmup(self, *_):
        calls = Counter()
        base = dict(loggrid=100, default=700, short=500)

        def sample(args, ref, variant, fraction, baseline):
            calls[variant] += 1
            if fraction is None:
                self.assertIsNone(baseline)
                if calls[variant] == 2:
                    return {"ok": "INVALID (clock)", "job_ms": 9999}, {}
                ms = 5000 if calls[variant] == 1 else base[variant] + calls[variant]
            else:
                self.assertEqual(baseline, base[variant] + 3.5)
                ms = 1000
            return {"ok": "PASS", "job_ms": ms, "kill_at": fraction}, {}

        with redirect_stdout(io.StringIO()), tempfile.TemporaryDirectory() as tmp, patch.object(study, "measure", sample):
            folder = Path(tmp)
            study.study(SimpleNamespace(out=folder, dataset=Path(__file__), repeat=2), {})
            log = [json.loads(line) for line in (folder / "observations.jsonl").read_text().splitlines()]
            for variant in study.VARIANTS:
                with (folder / f"{variant}.csv").open() as stream:
                    rows = list(csv.DictReader(stream))
                self.assertEqual(len(rows), 10)
                self.assertEqual([r["warmup"] for r in rows], ["1"] + ["0"] * 9)
                self.assertEqual(rows[1]["ok"], "INVALID (clock)")
                meta = [o for o in log if o["variant"] == variant]
                self.assertEqual([o["attempt"] for o in meta[:4]], [0, 0, 1, 0])
                self.assertEqual([o["block"] for o in meta[:4]], [0, 1, 1, 2])

    @patch.object(study.loggrid, "run", return_value="abc")
    def test_errors_are_durable_and_not_silently_replaced(self, *_):
        for verdict, attempts in [("FAIL", 1), ("ERROR", 1), ("INVALID", 3)]:
            with self.subTest(verdict=verdict), tempfile.TemporaryDirectory() as tmp:
                folder = Path(tmp)
                with patch.object(study, "measure", return_value=({"ok": verdict}, {})) as measure:
                    with redirect_stdout(io.StringIO()), self.assertRaisesRegex(SystemExit, verdict):
                        study.study(SimpleNamespace(out=folder, dataset=Path(__file__), repeat=1), {})
                self.assertEqual(measure.call_count, attempts)
                self.assertEqual(len((folder / "observations.jsonl").read_text().splitlines()), attempts)


if __name__ == "__main__":
    unittest.main()
