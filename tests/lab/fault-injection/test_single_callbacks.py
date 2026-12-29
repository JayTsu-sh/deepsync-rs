import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import urllib.request

import nightly as n


class SingleCallbacks(unittest.TestCase):
    def test_single_scan_tables_are_bound_to_job(self):
        case = next(c for c in n.engine.load_cases() if c.id == "FI_PWR-FSCAN_NFS3-0001")
        self.assertFalse(n.engine.validate_structure(case))
        trigger = next(s for s in case.steps if s.get("trigger"))["trigger"]
        self.assertEqual(trigger["table"], "scan_resume_fi_pwr_001")
        trigger["table"] = "scan_resume_other"
        self.assertTrue(n.engine.validate_structure(case))

    def test_actual_http_per_attempt_and_no_driver_override(self):
        case = next(c for c in n.engine.load_cases() if c.id == "FI_RPC-ISCAN_NFS3-0001")
        spec = copy.deepcopy(case.raw)
        summary = dict(id=case.id, exit_code=0, hits=1, injected_ms=1, detected_ms=2,
                       recovered_or_stopped_ms=3, checks=dict.fromkeys(case.keywords["verify"], True),
                       exits={"build-d1":0,"start-incremental":1,"resume-incremental":0})
        def run(cmd, *, input, timeout):
            request = json.loads(input)
            if cmd[1] == "prepare":
                data = dict(isolated=True, watchdog_armed=True)
            elif cmd[1] == "restore":
                data = dict(healthy=True)
            else:
                data = dict(summary, dataset_sha256=request["dataset_sha256"])
                for step in request["manifest"]["steps"]:
                    if step.get("capture_callback"):
                        name = step["name"]
                        if defect == "missing" and name.startswith("resume"):
                            continue
                        report = dict(job_id="wrong" if defect=="job" else "fi_scan_rpc_002",
                                      is_final=True, diagnostics_complete=True,
                                      task_error_count=summary["exits"][name], detail=dict(error_count=0),
                                      callback_identity=dict(attempt_id="same" if defect=="attempt" else name,
                                                             round_id="r", sequence=1))
                        port = step["env"]["LAB_SINGLE_CALLBACK_PORT"]
                        with urllib.request.urlopen(f"http://127.0.0.1:{port}/callback",
                                                    json.dumps(report).encode(), timeout=3):
                            pass
            return n.subprocess.CompletedProcess(cmd, 0, json.dumps(data))
        with patch.object(n, "run_driver", side_effect=run):
            for defect in ("missing","job","attempt",None):
                with self.subTest(defect=defect), tempfile.TemporaryDirectory() as work:
                    if defect:
                        with self.assertRaises(ValueError):
                            n.isolated("driver", {"manifest": spec}, Path(work)/"obs")
                    else:
                        n.isolated("driver", {"manifest": spec}, Path(work)/"obs")
                        self.assertEqual(len((Path(work)/"obs"/"callback.jsonl").read_text().splitlines()), 2)
                    self.assertTrue((Path(work)/"obs"/"restore.json").exists())
        self.assertEqual(case.raw, spec)
