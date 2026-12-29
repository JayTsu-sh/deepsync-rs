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
        progress = dict(final, diagnostics_complete=False, callback_identity=dict(identity, sequence=1), is_final=False)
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

    def test_failed_scan_snapshot_precedes_healthy_rerun(self):
        import nightly
        case = dict(phase="scan.full", path="smb-rs->local", fault="access-denied")
        errors = [dict(category="entry", reason=case["fault"], path="file")]
        fault = dict(execution="failed", errors=errors, task_error_count=0, error_count=1)
        retry = dict(execution="retry", errors=[], task_error_count=0, error_count=0)
        point = dict(generation_before=None, generation_at_snapshot=None, confirmed_absent_before=True,
                     confirmed_absent_at_snapshot=True, delete_detection_started=False, epoch="7",
                     checkpoint=0, durable_rows=1)
        failed = dict(execution="failed", exit_code=101, committed=False, callback=fault, ch_report=fault,
                      snapshot=point, round_id="scan_result:7")
        data = dict(case=case, client="smb-rs", execution="retry", expected_errors=errors,
                    smb_sessions={"source":dict(dialect="3.1.1", signing_required=True, signed=True)},
                    callback=retry, ch_report=retry, expected_rows=["file","b"], ch_rows=["file","b"],
                    committed=True, checkpoint=2, premature_delete=False, premature_commit=False,
                    injected="access-denied", injected_ms=0, detected_ms=1, recovered_or_stopped_ms=2,
                    hits=1, progress=.5, fault_round=failed,
                    rounds=[dict(stage="baseline", attempt="retry", epoch="8", generation=0)])
        nightly.verify(case, data)
        share = dict(case, fault="share-unavailable")
        for path in ("", ".", "other"):
            expected = [dict(category="task", reason=share["fault"], path=path)]
            report = dict(fault, errors=expected, task_error_count=1, error_count=0)
            observed = dict(data, case=share, injected=share["fault"], expected_errors=expected,
                            fault_round=dict(failed, callback=report, ch_report=report))
            if path == "other":
                with self.assertRaises(ValueError):
                    nightly.verify(share, observed)
            else:
                nightly.verify(share, observed)
        for change in (dict(delete_detection_started=True), dict(generation_at_snapshot=0),
                       dict(epoch="8"), dict(checkpoint=1), dict(durable_rows=0)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                nightly.verify(case, dict(data, fault_round=dict(failed, snapshot=dict(point, **change))))

    def test_smb_worker_cannot_retry_before_failed_state_is_checked(self):
        import io
        import os
        import sys
        worker = """
import json,os,time
from pathlib import Path
if Path('active').exists():
    Path('retried').touch()
else:
    Path('ready').touch()
    while not Path('active').exists():
        time.sleep(.01)
    Path('callback.jsonl').write_text(Path('report').read_text())
    Path('error-times.jsonl').write_text(json.dumps(["fault", time.monotonic_ns()//1000000]))
    raise SystemExit(101)
"""
        for job in ("mig_result", "scan_result"):
            copy = job == "mig_result"
            case = dict(phase="migrate.full" if copy else "scan.full", fault="access-denied")
            identity = dict(round_id=job+":7", attempt_id="fault")
            event = dict(identity, event_id="e", path="a", code="STATUS_ACCESS_DENIED", message="denied")
            final = dict(job_id=job, is_final=True, callback_identity=dict(identity, sequence=1),
                         diagnostics_complete=False, diagnostics=dict(events=[event], batch_id="b", omitted_count=0),
                         generation_commit_result="not_committed", task_error_count=0, detail=dict(error_count=1))
            if copy:
                final["migration"] = dict(execution_id="fault", generation=1, phase="failed")
            summary = dict(final, diagnostics=None, diagnostics_complete=True,
                           callback_identity=dict(identity, sequence=2))
            for premature in (True, False):
                with self.subTest(job=job, premature=premature), tempfile.TemporaryDirectory() as folder:
                    out = Path(folder)
                    (out/"report").write_text(json.dumps(final)+"\n"+json.dumps(summary))
                    rounds = []
                    def sql(query):
                        self.assertFalse((out/"retried").exists())
                        if query.startswith("EXISTS"):
                            return [dict(result=int((out/"ready").exists()))]
                        if "kind=2" in query:
                            return [dict(payload_json=json.dumps(dict(payload_json=json.dumps(r)))) for r in (summary, final)]
                        if "kind=1" in query:
                            return [dict(payload_json=json.dumps(event))]
                        if ".generations_mig_result" in query:
                            return [dict(execution_id="fault", phase="failed")]
                        if ".state_mig_result" in query:
                            return [dict(copy_execution_id="fault", baseline_committed=int(premature))]
                        if ".scan_resume" in query:
                            return [dict(phase=0, incremental=0, observed_entries="0", generation=1,
                                         saved=0, event_time="7")]
                        if ".state " in query:
                            return []
                        if ".incremental " in query:
                            return [dict(n=int(premature and (out/"active").exists()))]
                        return [dict(n=1, tombstones=0)]
                    def answer():
                        if not (out/"active").exists():
                            (out/"active").touch()
                            return "active"
                        return json.dumps(dict(restored=True, hit=dict(path="a", errno=13)))
                    def run():
                        return guest_smb.run([sys.executable, "-c", worker], os.environ, out, sql, "db", case,
                                             dict(files={"a":{},"b":{}}, dirs=[]), None, rounds, None, None,
                                             out, job, None)
                    with patch("sys.stdin", Mock(readline=answer)), patch("sys.stdout", io.StringIO()):
                        if premature:
                            with self.assertRaisesRegex(ValueError, "publication|premature delete"):
                                run()
                        else:
                            result, evidence = run()
                            self.assertEqual(result.returncode, 0)
                            self.assertEqual(evidence["fault_round"]["exit_code"], 101)
                            self.assertTrue((out/"fault.jsonl").exists())
                            self.assertLessEqual(evidence["injected_ms"], evidence["detected_ms"])
                            self.assertLessEqual(evidence["detected_ms"], evidence["recovered_or_stopped_ms"])
                            if copy:
                                self.assertEqual(rounds[0]["stage"], "failed")
                            else:
                                self.assertEqual(evidence["fault_round"]["snapshot"]["epoch"], "7")
                    self.assertEqual((out/"retried").exists(), not premature)

    def test_failure_summary_uses_terminal_sequence_and_checks_complete_archive(self):
        identity = dict(round_id="round", attempt_id="a")
        first = dict(job_id="job", is_final=True, task_error_count=0, detail=dict(error_count=0),
                     callback_identity=dict(identity, sequence=1))
        last = dict(first, callback_identity=dict(identity, sequence=2), task_error_count=1)
        with tempfile.TemporaryDirectory() as d, patch.object(driver, "time"):
            out = Path(d)
            def check(rows, archive):
                (out/"callback.jsonl").write_text("".join(json.dumps(r)+"\n" for r in rows))
                def sql(_):
                    return [dict(payload_json=json.dumps(dict(payload_json=json.dumps(r)))) for r in archive]
                return driver.failed_terminal(out, sql, "db", "job")
            self.assertIn("task_errors=1", check([last, first, first], [last, first]))
            self.assertIn("CH_final_equal=False", check([first,last], [last]))
            self.assertIn("CH_final_equal=False", check([first,last], [dict(first, job_id="other"),last]))
            self.assertNotIn("CH_final_equal=True", check([dict(last, job_id="other")], [dict(last, job_id="other")]))

    def test_independent_version_check_rejects_old_generation_despite_new_timestamp(self):
        import nightly
        fixture = {s:dict(files={"x":dict(size=1, sha256=s)}) for s in ("baseline","after")}
        rows = [dict(stage=s, generation=i, source_versions={"x":i}, ch_versions={"x":i})
                for i,s in enumerate(("baseline","after"),1)]
        for sequences in ({"x":1}, {"x":3}, {}, {"other":2}):
            with self.assertRaises(ValueError):
                nightly.verify_versions(fixture, [rows[0], dict(rows[1], changed_sequences=sequences)], scan=False)
        nightly.verify_versions(fixture, [rows[0], dict(rows[1], changed_sequences={"x":2})], scan=False)
