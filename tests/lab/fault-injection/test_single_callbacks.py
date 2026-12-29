import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import urllib.request

import nightly as n
from test_rpc_contract import receipt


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
        calls = []
        def run(cmd, *, input, timeout):
            request = json.loads(input)
            variant = request["manifest"]
            mode, = variant["keywords"]["fault_mode"]
            calls.append((mode, cmd[1]))
            if cmd[1] == "prepare":
                data = dict(isolated=True, watchdog_armed=True)
            elif cmd[1] == "restore":
                data = dict(healthy=defect != "restore")
            else:
                data = dict(receipt(variant), dataset_sha256=request["dataset_sha256"])
                for step in variant["steps"]:
                    if not step.get("capture_callback"):
                        continue
                    name = step["name"]
                    if defect == "missing" and name.startswith("resume"):
                        continue
                    if mode == "delay" and defect == "short":
                        data["rpc_hits"][0]["delayed_us"] = 199
                    port = step["env"]["LAB_SINGLE_CALLBACK_PORT"]
                    for report in copy.deepcopy(data["http_callbacks"][name]):
                        if defect == "job":
                            report["job_id"] = "wrong"
                        if defect == "attempt":
                            report["callback_identity"]["attempt_id"] = "same"
                        with urllib.request.urlopen(f"http://127.0.0.1:{port}/callback",
                                                    json.dumps(report).encode(), timeout=3):
                            pass
            return n.subprocess.CompletedProcess(cmd, 0, json.dumps(data))
        with patch.object(n, "run_driver", side_effect=run):
            for defect in ("missing","job","attempt","restore","short",None):
                with self.subTest(defect=defect), tempfile.TemporaryDirectory() as work:
                    calls.clear()
                    path = Path(work)/"obs"
                    if defect:
                        with self.assertRaises(n.RestoreFailed if defect=="restore" else ValueError):
                            n.isolated("driver", {"manifest":spec}, path)
                    else:
                        n.isolated("driver", {"manifest":spec}, path)
                        self.assertEqual(len((path/"reset/callback.jsonl").read_text().splitlines()), 4)
                        self.assertEqual(len((path/"delay/callback.jsonl").read_text().splitlines()), 1)
                        self.assertEqual(json.loads((path/"run.json").read_text())["hits"],2)
                    modes = ["reset","delay"] if defect in (None,"short") else ["reset"]
                    self.assertEqual(calls, [(m,a) for m in modes for a in ("prepare","run","restore")])
                    for m in modes:
                        self.assertTrue((path/m/"restore.json").exists())
        self.assertEqual(case.raw, spec)
