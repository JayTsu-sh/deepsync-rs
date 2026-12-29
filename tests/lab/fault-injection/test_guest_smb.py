from contextlib import redirect_stderr
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest

import guest_smb


class SMBEvidence(unittest.TestCase):
    def test_injection_path_and_errno(self):
        case = {"fault": "disk-full"}
        hit = {"path": "name", "errno": 28}
        self.assertEqual(guest_smb.expected_error(case, hit, {"name"})["category"], "entry")
        for wrong in (dict(hit, path="other"), dict(hit, errno=13)):
            with self.assertRaises(ValueError):
                guest_smb.expected_error(case, wrong, {"name"})

    def test_error_evidence_is_not_inferred_from_the_plan(self):
        def observe(path="name", code="STATUS_DISK_FULL", count=1, invalid_archive=False, task=False):
            event = dict(round_id="r", attempt_id="one", event_id="event", path=path, code=code, message="redacted")
            row = dict(job_id="job", is_final=True, callback_identity=dict(round_id="r", sequence=1, attempt_id="one"),
                       diagnostics=dict(batch_id="a", events=[event], omitted_count=0),
                       diagnostics_complete=False, generation_commit_result="not_committed", task_error_count=int(task), detail={"error_count":count})
            with tempfile.TemporaryDirectory() as folder, redirect_stderr(StringIO()):
                out = Path(folder)
                last = dict(row, diagnostics=None, diagnostics_complete=True,
                            callback_identity=dict(row["callback_identity"], sequence=2))
                (out/"callback.jsonl").write_text((json.dumps(row)+"\n")*2 + json.dumps(last))
                if invalid_archive:
                    row["detail"]["error_count"] = 0
                saved = [dict(payload_json=json.dumps(dict(payload_json=json.dumps(r)))) for r in (row,last)]
                fault = "share-unavailable" if task else "disk-full"
                return guest_smb.failure({"fault":fault}, {"path":"name","errno":28},
                                         {"name"},out,lambda query: saved if "kind=2" in query else [dict(payload_json=json.dumps(event))],"db","job",1)
        result = observe()
        self.assertEqual(result["fault_round"]["callback"]["errors"], result["expected_errors"])
        for options in (dict(path="other"),dict(code="Timeout"),dict(count=2),dict(invalid_archive=True)):
            with self.assertRaises(ValueError):
                observe(**options)

        for path in ("", "."):
            result = observe(path, "STATUS_BAD_NETWORK_NAME", count=0, task=True)
            self.assertEqual(result["fault_round"]["callback"]["errors"],
                             [dict(reason="share-unavailable", category="task", path=".")])
        for path in (None, "file", " "):
            with self.assertRaises(ValueError):
                observe(path, "STATUS_BAD_NETWORK_NAME", count=0, task=True)
        with self.assertRaises(ValueError):
            observe("", "STATUS_DISK_FULL")
