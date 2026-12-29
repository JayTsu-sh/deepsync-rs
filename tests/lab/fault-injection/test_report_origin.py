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

    def test_rpc_summary_retains_each_variant_without_raw_evidence(self):
        case = SimpleNamespace(id="rpc")
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/"summary.json"
            report = SuiteReport(path, [case])
            report.update(case, "failed", dict(rpc_variants={
                "reset": dict(status="passed", hits=2, path="private"),
                "delay": dict(status="failed", detected_ms=13, injected_ms=True, raw="private"),
                "private": dict(status="failed")}))
            self.assertEqual(json.loads(path.read_text())["rpc"]["rpc_variants"],
                             {"reset": {"status":"passed","hits":2}, "delay":{"status":"failed","detected_ms":13}})
