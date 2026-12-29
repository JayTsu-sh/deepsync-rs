import hashlib
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import nfs_scan_driver as driver


class ScanAdapter(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.scenario = dict(fault="normal", phase="scan.full", path="nfs3->local")
        self.request = {"manifest": {"scenario": self.scenario}}

    def test_inventory_checks_bytes_and_unexpected_entries(self):
        expected = dict(dirs=[], files={"a": {"sha256": hashlib.sha256(b"x").hexdigest()}})
        (self.root/"a").write_bytes(b"x")
        self.assertEqual(driver.inventory(self.root, expected), ["a"])
        (self.root/"a").write_bytes(b"y")
        with self.assertRaisesRegex(ValueError, "hash"):
            driver.inventory(self.root, expected)
        (self.root/"a").write_bytes(b"x")
        (self.root/"link").symlink_to("a")
        with self.assertRaisesRegex(ValueError, "symlink"):
            driver.inventory(self.root, expected)

    def test_no_fallback_to_normal(self):
        for phase, fault in [("migrate.resume", "normal"), ("scan.full", "node-power"), ("migrate.full", "normal")]:
            self.scenario.update(phase=phase, fault=fault)
            with self.assertRaisesRegex(ValueError, "unsupported"):
                driver.run("prepare", self.root, self.request)

    def test_refuse_wrong_protocol_and_unowned_restore(self):
        session = self.root/"session"
        db = "fi8_123456789abc"
        session.write_text(db + "\n" + "0"*48)
        session.chmod(0o600)
        (self.root/db).mkdir()
        with patch.dict(os.environ, FI_NFS_ROOT=str(self.root), FI_CH_SESSION=str(session)), \
             patch.object(driver.sp, "check_output", return_value="127.0.0.1:/lab rw,vers=4.0") as info:
            with self.assertRaisesRegex(ValueError, "version"):
                driver.run("prepare", self.root, self.request)
            info.return_value = "127.0.0.1:/lab rw,vers=3"
            (self.root/"owned-nfs-path").write_text("other")
            with self.assertRaisesRegex(ValueError, "unowned"):
                driver.run("restore", self.root, self.request)
            self.assertTrue((self.root/db).exists())

    def test_copy_requires_confirmed_facts_and_target_bytes(self):
        target = self.root/"target"
        target.mkdir()
        (target/"file").write_bytes(b"a")
        tree = dict(dirs=[], files={"file": {"sha256": hashlib.sha256(b"a").hexdigest()}})
        state = dict(scan_state=0, baseline_committed=True, copy_execution_id="exec", copy_baseline_sequence=1)
        fact = dict(current_state=0, relative_path="file", copy_execution_id="exec", copy_sequence=1,
                    copy_path_confirmed=True, copy_data_confirmed=True)
        final = dict(migration=dict(generation=1, phase="completed", execution_id="exec"),
                     detail=dict(error_count=0), task_error_count=0)

        def check():
            def sql(query):
                return [state] if ".state_" in query else [fact]
            return driver.check_copy(sql, "db", "baseline", final, tree, target, {"baseline": tree}, [], {})

        self.assertEqual(check(), ["file"])
        fact["copy_data_confirmed"] = False
        with self.assertRaisesRegex(ValueError, "copy facts"):
            check()
        fact["copy_data_confirmed"] = True
        (target/"file").write_bytes(b"b")
        with self.assertRaisesRegex(ValueError, "hash"):
            check()

    def test_terminal_sequences_and_redelivery(self):
        import json
        def terminal(seq):
            return dict(job_id="job", is_final=True, diagnostics_complete=True, callback_identity=dict(attempt_id="one", round_id="r", sequence=seq), task_error_count=0,
                        detail=dict(error_count=0), generation_commit_result="committed")
        first, last = dict(terminal(9), diagnostics_complete=False), terminal(10)
        def sql(query):
            if "kind=1" in query:
                return []
            return [dict(payload_json=json.dumps(dict(payload_json=json.dumps(r)))) for r in (last, first)]
        self.assertEqual(driver.match_reports(sql, "db", "job", [first, last, first]), (last, last, {}, {}))
        with self.assertRaisesRegex(ValueError, "conflicting delivery"):
            driver.match_reports(sql, "db", "job", [first, dict(first, extra=True)])
        with patch.object(driver.time, "sleep"):
            with self.assertRaisesRegex(ValueError, r"missing_in_ch=\[9\]"):
                driver.match_reports(lambda _: [], "db", "job", [first])
            with self.assertRaisesRegex(ValueError, r"changed=\[10\]"):
                driver.match_reports(sql, "db", "job", [first, dict(last, extra=True)])
            with self.assertRaisesRegex(ValueError, r"extra_in_ch=\[10\]"):
                driver.match_reports(sql, "db", "job", [first])

    @patch("nfs_scan_driver.time.sleep")
    def test_partial_schema_visibility_retries_only_code_60(self, sleep):
        from urllib.error import HTTPError
        from io import BytesIO
        from unittest.mock import Mock
        def missing(code):
            return HTTPError("http://test/", 404, "missing", {"X-ClickHouse-Exception-Code": code}, BytesIO())
        query = Mock(side_effect=[missing("60"), [{"saved": 1}]])
        self.assertEqual(driver.read_checkpoint(query, "SELECT"), [{"saved": 1}])
        self.assertEqual(query.call_count, 2)
        for code, maximum in (("60", 5), ("81", 1)):
            query = Mock(side_effect=missing(code))
            with self.assertRaises(HTTPError):
                driver.read_checkpoint(query, "SELECT")
            self.assertEqual(query.call_count, maximum)

    def test_resume_requires_nonempty_partial_cursor(self):
        row = dict(saved=1, phase=0, observed_entries="100")
        self.assertTrue(driver.partial(row, 1000))
        for change in [dict(saved=0), dict(phase=2), dict(observed_entries="0"), dict(observed_entries=1000)]:
            self.assertFalse(driver.partial(dict(row, **change), 1000))

    def test_durable_pointer_requires_checkpoint_and_checksum(self):
        pointer = self.root/"sample.pointer"
        self.assertEqual(driver.prefix_at(pointer), 0)
        size = 64 * 1024**2
        header = b"DMDPTR02" + bytes([1]) + bytes(67) + size.to_bytes(8, "little")
        encoded = header + bytes([1, 0, 0, 0, 42]) + bytes(32)
        pointer.write_bytes(encoded)
        with patch.object(driver, "b3", return_value=bytes(32).hex()):
            self.assertEqual(driver.prefix_at(pointer), size)
            pointer.write_bytes(encoded[:-1] + b"x")
            with self.assertRaisesRegex(ValueError, "checksum"):
                driver.prefix_at(pointer)


class TaskDiagnosticTests(unittest.TestCase):
    def test_allowlisted_failure_markers_only(self):
        output = b"private-url secret PublishedDataMetadata OwnerAndGroupDropped private-path"
        self.assertEqual(str(driver.task_failure(output, 101)),
                         "task exit=101, markers=PublishedDataMetadata,OwnerAndGroupDropped")
        self.assertEqual(str(driver.task_failure(b"private-path", 1)), "task exit=1, markers=unknown")

    def test_failed_terminal_redacts_payload_and_deduplicates_events(self):
        import json
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as d:
            out = Path(d)
            self.assertEqual(driver.failed_terminal(out, None, "db", "job"), "HTTP final absent")
            row = dict(job_id="job", is_final=True, callback_identity=dict(round_id="r", attempt_id="a", sequence=2),
                       task_error_count=1, detail=dict(error_count=2),
                       diagnostics=dict(batch_id="b", omitted_count=0, events=[dict(event_id="e", attempt_id="a", round_id="r", message="private")]))
            (out/"callback.jsonl").write_text((json.dumps(row)+"\n")*2)
            saved = dict(payload_json=json.dumps(dict(payload_json=json.dumps(row))))
            self.assertEqual(driver.failed_terminal(out, lambda _: [saved], "db", "job"),
                             "task_errors=1 entry_errors=2 diagnostic_events=1 omitted_count=0 CH_final_equal=True")
            progress = dict(row, is_final=False, callback_identity=dict(row["callback_identity"],sequence=1), diagnostics=dict(batch_id="progress", omitted_count=1,
                events=[dict(event_id="p", attempt_id="a", round_id="r", message="private RequireExact")]))
            with (out/"callback.jsonl").open("a") as handle:
                handle.write((json.dumps(progress)+"\n")*2)
            summary = driver.failed_terminal(out, lambda _: [saved], "db", "job")
            self.assertIn("diagnostic_events=2 omitted_count=1 markers=RequireExact", summary)
            self.assertNotIn("private", summary)
            with patch.object(driver.time, "sleep"):
                self.assertIn("CH_final_missing", driver.failed_terminal(out, lambda _: [], "db", "job"))
                replies = iter([[], [saved]])
                self.assertIn("CH_final_delayed", driver.failed_terminal(out, lambda _: next(replies), "db", "job"))
            changed = dict(payload_json=json.dumps(dict(payload_json=json.dumps(dict(row, task_error_count=0)))))
            self.assertIn("CH_final_changed", driver.failed_terminal(out, lambda _: [saved, changed], "db", "job"))
            self.assertIn("CH_invalid_payload", driver.failed_terminal(out, lambda _: [{}], "db", "job"))

    @patch("nfs_scan_driver.time.sleep")
    @patch("nfs_scan_driver.prefix_at")
    def test_hdfs_pointer_reread_never_accepts_invalid_payload(self, prefix, sleep):
        from unittest.mock import Mock
        dst = Mock()
        pointer = Mock()
        prefix.side_effect = [ValueError("pointer checksum"), 64 * 1024**2]
        self.assertEqual(driver.hdfs_prefix(dst, pointer), 64 * 1024**2)
        self.assertEqual(dst.pointer.call_count, 2)
        prefix.side_effect = ValueError("checkpoint payload")
        with self.assertRaisesRegex(ValueError, "checkpoint payload"):
            driver.hdfs_prefix(dst, pointer)
        self.assertEqual(pointer.unlink.call_count, 5)

    def test_profile_comes_from_job_endpoint(self):
        for endpoint, expected in (("/tmp/tree", "local"), ("smb://host/share/path", "cifs_fas2750"),
                ("nfs://host/share:/tree?version=4.0", "nfs40"), ("nfs://host/share:/tree?version=3", "nfs3"),
                ("nfs://host/share:/tree?version=4.1", "nfs41"), ("hdfs://cluster/path","hdfs"),
                ("s3://bucket.host/prefix", "s3_standard"), ("s3://bucket.host/prefix?compat=dxn", "s3_dxn")):
            self.assertEqual(driver.endpoint_profile(endpoint), expected)
        for bad in ("nfs://host/share", "s3://host/?compat=oops", "nfs://host/?version=3&version=4.1"):
            with self.assertRaises(ValueError):
                driver.endpoint_profile(bad)
