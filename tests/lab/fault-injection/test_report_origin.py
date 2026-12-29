import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from types import SimpleNamespace

from suite_report import SuiteReport


class ReportOrigin(unittest.TestCase):
    def test_origin_survives_status_changes_and_ignores_driver_input(self):
        case = SimpleNamespace(id="test")
        origin = dict(run_id="123456", tested_commit="ab"*20)
        with tempfile.TemporaryDirectory() as d, patch.dict(
                os.environ, FI_SUITE_RUN_ID=origin["run_id"], FI_SUITE_COMMIT=origin["tested_commit"]):
            path = Path(d)/"summary.json"
            report = SuiteReport(path, [case])
            for status in ("not_run", "running", "passed", "failed"):
                if status != "not_run":
                    report.update(case, status, dict(run_id="other", tested_commit="private"))
                self.assertEqual(json.loads(path.read_text())["test"], dict(origin, status=status))

    def test_partial_or_nonpublic_identity_fails_before_dispatch(self):
        for run, commit in (("1",""), ("", "aa"*20), ("private", "ab"*20), ("1","x"*40)):
            with tempfile.TemporaryDirectory() as d, patch.dict(os.environ, FI_SUITE_RUN_ID=run,
                                                                  FI_SUITE_COMMIT=commit):
                with self.assertRaises(ValueError):
                    SuiteReport(Path(d)/"summary.json", [])
