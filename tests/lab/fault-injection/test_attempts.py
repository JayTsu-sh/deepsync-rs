"""同一作业下按执行和代次区分成功、失败及中断轮。"""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import nfs_scan_driver as driver
import guest_smb


class Attempts(unittest.TestCase):
    def test_archive_equality_does_not_prove_attempt(self):
        identity = dict(attempt_id="one", sequence=2, round_id="round")
        final = dict(job_id="mig_result", is_final=True, diagnostics_complete=True,
                     callback_identity=identity, task_error_count=0, detail=dict(error_count=0),
                     migration=dict(execution_id="one", phase="completed", generation=1),
                     generation_commit_result="committed")
        progress = dict(final, callback_identity=dict(identity, sequence=1), is_final=False)
        def verify(rows):
            def sql(statement):
                if "kind=1" in statement:
                    return []
                return [dict(payload_json=json.dumps(dict(payload_json=json.dumps(row))))
                        for row in rows if row["is_final"]]
            return driver.match_reports(sql, "db", "mig_result", rows)
        self.assertEqual(verify([final, progress, final, progress])[0], final)
        for rows in ([dict(final, job_id="foreign")],
                     [dict(final, callback_identity=dict(identity, attempt_id="other"))],
                     [dict(progress, callback_identity=dict(identity, sequence=1, round_id="other")), final],
                     [progress, dict(progress, detail={"error_count":0,"extra":1}), final],
                     [final, dict(progress, callback_identity=identity)],
                     [final, dict(progress, callback_identity=dict(identity, sequence=3))]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                verify(rows)

    def test_failed_generation_must_be_observed_before_retry(self):
        for prior in ([], [dict(stage="baseline", generation=1, execution="base")],
                      [dict(stage="interrupted", generation=1, execution="stop")]):
            seq = len(prior) + 1
            failed = dict(execution="fault", generation=seq, phase="failed")
            db = dict(execution_id="fault", phase="failed", baseline_committed=0, copy_execution_id="fault")
            for wrong in (dict(phase="completed"), dict(execution_id="wrong"), dict(baseline_committed=1),
                          dict(copy_execution_id="wrong")):
                with self.assertRaises(ValueError):
                    driver.record_failed_copy(lambda q: [dict(db, **wrong)], "db", prior, failed)
            rounds = prior.copy()
            driver.record_failed_copy(lambda q: [db], "db", rounds, failed)
            self.assertEqual(rounds[-1], dict(stage="failed", execution="fault", generation=seq))
            with self.assertRaises(ValueError):
                driver.record_failed_copy(lambda q: [db], "db", rounds, failed)

    def test_changed_file_needs_new_facts_even_with_correct_target_bytes(self):
        def tree(content):
            return dict(files={"x":dict(sha256=hashlib.sha256(content).hexdigest(), size=1)}, dirs=[])
        fixture = dict(baseline=tree(b"a"), after=tree(b"b"))
        base = dict(stage="baseline", generation=1, execution="base", source_versions={"x":1})
        failed = dict(stage="failed", generation=2, execution="fault")
        state = dict(scan_state=1, baseline_committed=1, copy_execution_id="retry", copy_baseline_sequence=1)
        final = dict(migration=dict(phase="completed", generation=3, execution_id="retry"),
                     task_error_count=0, detail=dict(error_count=0))
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root/"x").write_bytes(b"b")
            def check(seq, execution, version):
                fact = dict(current_state=1, relative_path="x", copy_sequence=seq, copy_execution_id=execution,
                            modified_ns=version*10**9, copy_path_confirmed=True, copy_data_confirmed=True)
                return driver.check_copy(lambda q: [state if ".state_" in q else fact], "db", "after",
                                         final, fixture["after"], root, fixture, [base, failed], {"x":2})
            for bad in ((1,"base",1), (1,"base",2), (2,"fault",1), (3,"fault",2)):
                with self.assertRaises(ValueError):
                    check(*bad)
            self.assertEqual(check(2,"fault",2), ["x"])
            self.assertEqual(check(3,"retry",2), ["x"])
