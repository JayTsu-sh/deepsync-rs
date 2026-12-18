"""Synthetic evidence only. Does not start ClickHouse or scan any files."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import scan_performance as gate
import scan_telemetry as telemetry
from scan_performance import FILES, compare, verify


def committed_report(top):
    return dict(is_final=True, generation_commit_result="committed", detail=dict(error_count=0),
                task_error_count=0, scan=dict(complete=True, distributions_reconciled=True),
                final_stats=dict(regular_files=FILES, regular_file_size=FILES, dirs=10, extension_stats=top))


class ScanGate(unittest.TestCase):
    def test_each_budget_and_missing_telemetry_fail_independently(self):
        base = dict(files_per_second=100, peak_rss_mib=200, topology_queries=1)
        candidate = dict(files_per_second=95, peak_rss_mib=210, topology_queries=2)
        self.assertTrue(compare(base, candidate, 5, 10, 2)["passed"])
        missing = dict(base, topology_queries=0)
        self.assertFalse(compare(missing, candidate, 5, 10, 2)["passed"])
        legacy = dict(missing, expects_topology=False)
        self.assertTrue(compare(legacy, candidate, 5, 10, 2)["passed"])
        for change in (dict(files_per_second=94), dict(peak_rss_mib=211),
                       dict(topology_queries=0), dict(topology_queries=3)):
            with self.subTest(change=change):
                self.assertFalse(compare(base, candidate | change, 5, 10, 2)["passed"])

    def test_fixed_suffix_scan_obeys_same_lookup_cap(self):
        base = dict(files_per_second=100, peak_rss_mib=200, topology_queries=100, suffixes="fixed")
        candidate = dict(base, topology_queries=1, suffixes="unique")
        self.assertFalse(compare(base, candidate, 5, 10, 2)["passed"])
        self.assertTrue(compare(dict(base, topology_queries=2), candidate, 5, 10, 2)["passed"])
        self.assertTrue(compare(dict(base, suffixes="unique"), candidate, 5, 10, 2)["passed"])

    def test_success_requires_exact_committed_distribution(self):
        top = [dict(extension=f"x{i:08d}", count=1, total_size=1, is_other=False, approximate=False)
               for i in range(20)]
        top.append(dict(count=FILES - 20, total_size=FILES - 20, is_other=True, approximate=False))
        report = committed_report(top)
        self.assertEqual(verify(report), 10)
        with self.assertRaises(AssertionError):
            verify(report | dict(scan=dict(report["scan"], complete=False)))
        with self.assertRaises(AssertionError):
            verify(report | dict(generation_commit_result="not_committed"))
        top[-1]["count"] -= 1
        with self.assertRaises(AssertionError):
            verify(report)

    def test_fixed_suffix_control_requires_one_exact_category(self):
        entry = dict(extension="x00000000", count=FILES, total_size=FILES, is_other=False, approximate=False)
        report = committed_report([entry])
        self.assertEqual(verify(report, fixed=True), 10)
        with self.assertRaises(AssertionError):
            verify(report | dict(scan=dict(report["scan"], complete=False)), fixed=True)
        with self.assertRaises(AssertionError):
            verify(report)
        for change in (dict(approximate=True), dict(count=FILES - 1), dict(is_other=True), dict(total_size=0)):
            report["final_stats"]["extension_stats"] = [entry | change]
            with self.subTest(change=change), self.assertRaises(AssertionError):
                verify(report, fixed=True)

    def test_cardinality_comparison_uses_same_binary_and_distinct_inputs(self):
        with TemporaryDirectory() as directory, patch.object(gate, "discover", return_value=([], {})), \
                patch.object(gate, "temporary_disks", return_value={}), patch.object(gate, "run") as run:
            root = Path(directory)
            fixed, unique = root / "fixed", root / "unique"
            fixed.mkdir()
            unique.mkdir()
            binary = Path(__file__).resolve()
            run.return_value = dict(sha256="same", directories=7, files_per_second=10,
                                    peak_rss_mib=100, topology_queries=1)
            args = ["--fixed-source", str(fixed), "--candidate", str(binary), "--candidate-commit", "a" * 40,
                    "--cluster", "lab", "--source", str(unique), "--output", str(root / "out"),
                    "--max-loss-percent", "5", "--max-rss-growth-mib", "20", "--max-topology-queries", "2"]
            with patch("builtins.print"):
                self.assertEqual(gate.main(args), 0)
            control, treatment = run.call_args_list
            self.assertEqual([call.args[:2] for call in (control, treatment)], [(binary, fixed), (binary, unique)])
            self.assertTrue(control.kwargs["fixed"])
            self.assertFalse(treatment.kwargs.get("fixed", False))
            self.assertEqual(control.args[4], treatment.args[4])
            args[1] = str(unique)
            with self.assertRaises(SystemExit), patch("sys.stderr"):
                gate.main(args)
            self.assertEqual(run.call_count, 2)
            # 版本对照仍使用同一棵树，且各自保留构建身份。
            run.reset_mock()
            args[0:2] = ["--base", str(binary), "--base-commit", "b" * 40]
            args[args.index("--output") + 1] = str(root / "versions")
            with patch("builtins.print"), patch.object(gate.subprocess, "check_output", return_value=b"quorum"):
                self.assertEqual(gate.main(args), 0)
            self.assertEqual([(call.args[1], call.args[4]) for call in run.call_args_list],
                             [(unique, "b" * 40), (unique, "a" * 40)])

    def test_coordinator_or_other_query_cannot_hide_missing_shard(self):
        parent = dict(parent="q", initial=1, node=1, connections=1, memory=999, type="QueryFinish", result_rows=1,
                      spill_parts=0, compressed=0, uncompressed=0)
        child = dict(parent, initial=0, node=3, memory=400, result_rows=321)
        nodes = {1: 1, 2: 1, 3: 2, 4: 2}
        self.assertEqual(telemetry.summarize([parent, child], nodes, 2)["peak_query_bytes"], 999)
        both = [dict(parent, connections=2), child, dict(child, node=1)]
        self.assertEqual(telemetry.summarize(both, nodes, 2)["peak_query_bytes"], 999)
        for records in ([], both[:2], [parent], [parent, dict(child, node=2)], [parent, child, dict(parent, parent="q2")],
                        [dict(parent, result_rows=2), child], [dict(parent, result_rows=0), child],
                        [{k: v for k, v in parent.items() if k != "result_rows"}, child],
                        [parent, dict(child, type="ExceptionWhileProcessing")], [parent, dict(child, memory=0)], [parent, dict(parent, connections=2), child]):
            with self.subTest(records=records), self.assertRaises(ValueError):
                telemetry.summarize(records, nodes, 2)

    def test_missing_replica_probe_fails(self):
        with patch.object(telemetry, "sql"), patch.object(telemetry, "rows", return_value=[{"node": 1}]):
            with self.assertRaisesRegex(ValueError, "probe"):
                telemetry.check_logs("lab", "ts_test", {1: 1, 2: 2})

    def test_lost_create_ack_still_attempts_cleanup_and_preserves_both_errors(self):
        with TemporaryDirectory() as directory, patch.object(gate, "sql",
                side_effect=[TimeoutError("lost ACK"), RuntimeError("drop failed")]) as sql:
            record = {}
            with self.assertRaisesRegex(TimeoutError, "lost ACK"):
                with gate.fixture("ts_test", "lab", Path(directory), record, {1: 1}):
                    self.fail("unexpected scan")
            self.assertIn("DROP DATABASE IF EXISTS ts_test ON CLUSTER lab SYNC", sql.call_args_list[-1].args)
            evidence = json.loads((Path(directory) / "result.json").read_text())
            self.assertIn("lost ACK", evidence["error"])
            self.assertIn("drop failed", evidence["cleanup_error"])
            self.assertEqual(evidence["status"], "failed")

    def test_failed_run_archives_report_before_drop(self):
        with TemporaryDirectory() as directory, patch.object(gate, "sql") as sql, \
                patch.object(gate, "rows", return_value=[dict(node=1, remaining=0)]), \
                patch.object(gate, "archive_queries", return_value=[]), \
                patch.object(gate, "archived_reports", return_value=[{"generation_commit_result": "not_committed"}]):
            work = Path(directory)

            def check_drop(query):
                if query.startswith("DROP"):
                    self.assertIn("not_committed", (work / "reports.json").read_text())

            sql.side_effect = check_drop
            with self.assertRaisesRegex(RuntimeError, "scan failed"):
                with gate.fixture("ts_test", "lab", work, {}, {1: 1}):
                    raise RuntimeError("scan failed")
            self.assertEqual(sql.call_count, 3)
            result = json.loads((work / "result.json").read_text())
            self.assertEqual(result["cleanup"], "ok")
            self.assertEqual(result["commit_result"], "not_committed")

    def test_resource_errors_are_archived_before_cleanup_even_without_a_report(self):
        for code, kind in [(241, "ExceptionWhileProcessing"), (396, "ExceptionBeforeStart")]:
            failed = dict(type=kind, exception_code=code, parent="q", initial=1, query_id="q", result_rows=0)
            with self.subTest(code=code), TemporaryDirectory() as directory, patch.object(gate, "sql") as sql, \
                    patch.object(gate, "rows", return_value=[dict(node=1, remaining=0)]), \
                    patch.object(gate, "check_logs"), patch.object(gate, "DiskMonitor"), \
                    patch.object(gate, "scan", side_effect=lambda *a: a[-1].update(seconds=1, exit_code=1)), \
                    patch.object(gate, "archived_reports", return_value=[]), \
                    patch.object(telemetry, "rows", return_value=[failed]) as query:
                work = Path(directory) / "failed"

                def check_drop(statement):
                    if statement.startswith("DROP"):
                        self.assertEqual(json.loads((work / "query-log.json").read_text()), [failed])

                sql.side_effect = check_drop
                with self.assertRaises(gate.subprocess.CalledProcessError):
                    gate.run(Path(__file__), Path(directory), work, "lab", "a" * 40, {1: 1}, {1: "tmp"})
                statement = query.call_args.args[0]
                self.assertGreaterEqual(statement.count(kind), 2)
                self.assertIn("exception_code", statement)
                self.assertIn("result_rows", statement)
                result = json.loads((work / "result.json").read_text())
                self.assertEqual(result["cleanup"], "ok")
                self.assertEqual(result["status"], "failed")

    def test_query_log_failure_preserves_report_validation_error(self):
        with TemporaryDirectory() as directory, patch.object(gate, "sql"), \
                patch.object(gate, "rows", return_value=[dict(node=1, remaining=0)]), \
                patch.object(gate, "archived_reports", return_value=[]), \
                patch.object(telemetry, "rows", side_effect=TimeoutError("query log unavailable")):
            record = {}
            with self.assertRaisesRegex(ValueError, "invalid report"):
                with gate.fixture("ts_test", "lab", Path(directory), record, {1: 1}):
                    raise ValueError("invalid report")
            self.assertIn("query log unavailable", record["telemetry_error"])
            self.assertEqual(record["cleanup"], "ok")

    def test_sampled_peak_is_concurrent_not_cumulative(self):
        samples = [{1: 100, 2: 100}, {1: 70, 2: 90}, {1: 100, 2: 60}]
        with patch.object(telemetry, "disk_free", side_effect=samples):
            monitor = telemetry.DiskMonitor("lab", {1: "tmp", 2: "tmp"})
            monitor.sample()
            monitor.sample()
            self.assertEqual(monitor.peak, 40)
            self.assertEqual(monitor.by_node, {1: 30, 2: 40})

    def test_incomplete_drop_fails_successful_run(self):
        with TemporaryDirectory() as directory, patch.object(gate, "sql"), \
                patch.object(gate, "rows", return_value=[dict(node=1, remaining=0)]):
            with self.assertRaisesRegex(RuntimeError, "removal not confirmed"):
                with gate.fixture("ts_test", "lab", Path(directory), {}, {1: 1, 2: 2}):
                    pass

    def test_missing_disk_fails_instead_of_reporting_zero(self):
        with patch.object(telemetry, "rows", return_value=[dict(node=1, name="tmp", free_space=10)]):
            with self.assertRaisesRegex(ValueError, "disk sample"):
                telemetry.disk_free("lab", {1: "tmp", 2: "tmp"})

    def test_run_keeps_both_commit_identity_and_actual_counts(self):
        with TemporaryDirectory() as directory, patch.object(gate, "sql"), \
                patch.object(gate, "rows", return_value=[dict(node=1, remaining=0)]), \
                patch.object(gate, "check_logs"), patch.object(gate, "DiskMonitor"), \
                patch.object(gate, "metrics", return_value=dict(spill_parts=0, topology_queries=2)), \
                patch.object(gate, "scan", side_effect=lambda *a: a[-1].update(seconds=2, exit_code=0)), \
                patch.object(gate, "verify", return_value=7), \
                patch.object(gate, "archived_reports", return_value=[dict(
                    generation_commit_result="committed", final_stats=dict(regular_files=8, dirs=7, regular_file_size=8))]):
            work = Path(directory) / "base"
            gate.run(Path(__file__), Path(directory), work, "lab", "a" * 40, {1: 1}, {1: "tmp"})
            result = json.loads((work / "result.json").read_text())
            self.assertEqual(result["commit"], "a" * 40)
            self.assertEqual(result["commit_result"], "committed")
            self.assertEqual(result["status"], "passed")
            self.assertEqual((result["files"], result["directories"], result["entries_per_second"]), (8, 7, 7.5))
            self.assertIn("ru_maxrss", result["rss_method"])

    def test_archive_failure_does_not_replace_scan_failure(self):
        with TemporaryDirectory() as directory, patch.object(gate, "sql"), \
                patch.object(gate, "rows", return_value=[dict(node=1, remaining=0)]), \
                patch.object(gate, "archive_queries", side_effect=TimeoutError("query log unavailable")), \
                patch.object(gate, "archived_reports", side_effect=TimeoutError("archive unavailable")):
            record = {}
            with self.assertRaisesRegex(ValueError, "scan error"):
                with gate.fixture("ts_test", "lab", Path(directory), record, {1: 1}):
                    raise ValueError("scan error")
            self.assertIn("archive unavailable", record["archive_error"])
            self.assertEqual(record["cleanup"], "ok")

    def test_temp_policy_must_cover_every_replica(self):
        settings = [dict(node=1, value="scratch"), dict(node=2, value="scratch")]
        policies = [dict(node=1, policy_name="scratch", disks=["temp"])]
        with patch.object(telemetry, "rows", side_effect=[settings, policies]):
            with self.assertRaisesRegex(ValueError, "tmp_policy"):
                telemetry.temporary_disks("lab", {1: 1, 2: 2})
