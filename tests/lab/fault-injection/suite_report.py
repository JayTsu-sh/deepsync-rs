"""Write a public, allowlisted snapshot after every case, including interrupted suites."""
import json
import os
import re
from pathlib import Path


class SuiteReport:
    def __init__(self, path, cases):
        self.path = Path(path)
        run_id = os.environ.get("FI_SUITE_RUN_ID", "")
        commit = os.environ.get("FI_SUITE_COMMIT", "")
        self.origin = {}
        if run_id or commit:
            if not re.fullmatch(r"[1-9][0-9]{0,19}", run_id) or not re.fullmatch("[0-9a-f]{40}", commit):
                raise ValueError("invalid report origin")
            self.origin = dict(run_id=run_id, tested_commit=commit)
        self.rows = {case.id: dict(self.origin, status="not_run") for case in cases}
        self.save()

    def update(self, case, status, result=None, *, restore_failed=False):
        row = dict(self.origin, status=status)
        if restore_failed:
            row.update(status="failed", reason="restore_unconfirmed")
        if result:
            # Never export driver text, target paths, credentials or raw evidence.
            for name in ("hits", "checkpoint_before", "detected_ms", "injected_ms",
                         "recovered_or_stopped_ms", "degraded_exit_code"):
                if type(result.get(name)) is int:
                    row[name] = result[name]
            if isinstance(result.get("rpc_variants"), dict):
                row["rpc_variants"] = {}
                for mode in ("delay", "reset"):
                    part = result["rpc_variants"].get(mode)
                    if isinstance(part, dict) and part.get("status") in ("passed", "failed", "not_run"):
                        row["rpc_variants"][mode] = dict(status=part["status"], **{
                            field: part[field] for field in ("hits","injected_ms","detected_ms","recovered_or_stopped_ms")
                            if type(part.get(field)) is int})
            if isinstance(result.get("ch_rows"), list):
                row["ch_rows"] = len(result["ch_rows"])
            reports = {key: result.get(key) for key in ("callback", "ch_report")}
            if isinstance(result.get("fault_round"), dict):
                for key in ("callback", "ch_report"):
                    reports["fault_" + key] = result["fault_round"].get(key)
            for name, report in reports.items():
                if isinstance(report, dict):
                    row[name] = {k: report[k] for k in ("task_error_count", "error_count")
                                 if type(report.get(k)) is int}
            if type(result.get("committed")) is bool:
                row["committed"] = result["committed"]
        self.rows[case.id] = row
        self.save()

    def save(self):
        temp = self.path.with_suffix(".tmp")
        temp.write_text(json.dumps(self.rows, indent=2, sort_keys=True) + "\n")
        temp.replace(self.path)
