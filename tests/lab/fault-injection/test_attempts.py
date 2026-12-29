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
