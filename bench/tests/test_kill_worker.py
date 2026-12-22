"""Tests for the helpers of kill_worker.py that do not need a cluster."""

import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from kill_worker import cached_bytes, evict_from_page_cache, parse_mem_mib


class ParseMemTest(unittest.TestCase):
    def test_units(self):
        self.assertEqual(parse_mem_mib("4g"), 4096)
        self.assertEqual(parse_mem_mib("1.5G"), 1536)
        self.assertEqual(parse_mem_mib("512m"), 512)
        self.assertEqual(parse_mem_mib("4096"), 4096)
        self.assertEqual(parse_mem_mib("0"), 0)

    def test_rejects_parts_of_a_mib_and_bad_text(self):
        for text in ("1.3m", "-1g", "abc", ""):
            with self.assertRaises(ValueError, msg=text):
                parse_mem_mib(text)


@unittest.skipUnless(sys.platform.startswith("linux"), "mincore and posix_fadvise are used on Linux")
class PageCacheTest(unittest.TestCase):
    def setUp(self):
        # Next to the tests, not in /tmp: on tmpfs the file is memory itself and cannot be evicted
        self.dir = tempfile.TemporaryDirectory(dir=Path(__file__).parent)
        self.path = Path(self.dir.name) / "data.csv"
        self.size = 8 * 1024**2
        with open(self.path, "wb") as f:
            f.write(os.urandom(self.size))
            f.flush()
            os.fsync(f.fileno())  # only clean pages can be dropped

    def tearDown(self):
        self.dir.cleanup()

    def test_read_file_is_cached_and_eviction_removes_it(self):
        with open(self.path, "rb") as f:
            f.read()
        self.assertGreater(cached_bytes(self.path), self.size // 2)

        left = evict_from_page_cache([self.path])

        self.assertEqual(left, 0)
        self.assertEqual(cached_bytes(self.path), 0)

    def test_eviction_writes_out_a_file_written_just_before(self):
        fresh = Path(self.dir.name) / "fresh.csv"
        with open(fresh, "wb") as f:
            f.write(os.urandom(self.size))  # no fsync: the pages are still dirty

        self.assertEqual(evict_from_page_cache([fresh]), 0)

    def test_empty_file(self):
        empty = Path(self.dir.name) / "empty.csv"
        empty.touch()
        self.assertEqual(cached_bytes(empty), 0)
        self.assertEqual(evict_from_page_cache([empty]), 0)


if __name__ == "__main__":
    unittest.main()
