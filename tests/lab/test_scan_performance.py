"""Synthetic evidence only. Does not start ClickHouse or scan any files."""
import unittest

from scan_performance import FILES, compare, verify


class ScanGate(unittest.TestCase):
    def test_each_budget_and_missing_telemetry_fail_independently(self):
        base = dict(files_per_second=100, peak_rss_mib=200)
        candidate = dict(files_per_second=95, peak_rss_mib=210, topology_queries=2)
        self.assertTrue(compare(base, candidate, 5, 10, 2)["passed"])
        for change in (dict(files_per_second=94), dict(peak_rss_mib=211),
                       dict(topology_queries=0), dict(topology_queries=3)):
            with self.subTest(change=change):
                self.assertFalse(compare(base, candidate | change, 5, 10, 2)["passed"])

    def test_success_requires_exact_committed_distribution(self):
        top = [dict(extension=f"x{i:08d}", count=1, total_size=1, is_other=False, approximate=False)
               for i in range(20)]
        top.append(dict(count=FILES - 20, total_size=FILES - 20, is_other=True, approximate=False))
        report = dict(is_final=True, generation_commit_result="committed", detail=dict(error_count=0),
                      task_error_count=0, scan=dict(distributions_reconciled=True),
                      final_stats=dict(regular_files=FILES, regular_file_size=FILES, dirs=10, extension_stats=top))
        self.assertEqual(verify(report), 10)
        with self.assertRaises(AssertionError):
            verify(report | dict(generation_commit_result="not_committed"))
        top[-1]["count"] -= 1
        with self.assertRaises(AssertionError):
            verify(report)
