"""Write a public, allowlisted snapshot after every case, including interrupted suites."""
import json
from pathlib import Path


class SuiteReport:
    def __init__(self, path, cases):
        self.path = Path(path)
        self.rows = {case.id: {"status": "not_run"} for case in cases}
        self.save()

    def update(self, case, status, result=None, *, restore_failed=False):
        row = {"status": status}
        if restore_failed:
            row.update(status="failed", reason="restore_unconfirmed")
        if result:
            # Never export driver text, target paths, credentials or raw evidence.
            for name in ("hits", "checkpoint_before", "detected_ms", "injected_ms",
                         "recovered_or_stopped_ms", "degraded_exit_code"):
                if type(result.get(name)) is int:
                    row[name] = result[name]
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
