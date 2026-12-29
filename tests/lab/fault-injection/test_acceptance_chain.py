"""Cross-check fault observations at the driver, verifier and suite boundaries."""
import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import nightly
import nfs_scan_driver as driver


class AcceptanceChain(unittest.TestCase):
    def test_cleanup_outcome_controls_dispatch_and_both_reports(self):
        engine = nightly.engine
        cases = nightly.partition(engine.load_cases(), "1/6")
        i = next(i for i, c in enumerate(cases) if c.id == "FI_NET-FSYNC_LOC_LOC-0001")
        first, second = cases[i:i+2]
        for outcome in ("passed", "failed", "blocked", "timeout"):
            for task in ("passed", "failed", "exception"):
                with self.subTest(outcome=outcome, task=task), tempfile.TemporaryDirectory() as d:
                    root = Path(d)
                    env = dict(FI_NET_002_PORT_R1="49323", FI_NET_002_PORT_R2="49324",
                               FI_LOCK_FILE=d+"/lock", FI_SUITE_REPORT=d+"/report")
                    with patch.dict(os.environ, env), patch.object(engine, "EVIDENCE_ROOT", root), \
                            patch.object(nightly.local_scope, "dispatch", side_effect=lambda e,c,v: e.run_case(c,v)), \
                            patch.object(engine, "preflight", return_value=([], [])), \
                            patch.object(engine, "execute_steps", return_value=[dict(name="task", status=task)],
                                         side_effect=ValueError() if task=="exception" else None), \
                            patch.object(engine, "execute_checks", return_value=[]), \
                            patch.object(engine, "run_hook", return_value=dict(status=outcome),
                                         side_effect=TimeoutError() if outcome=="timeout" else None) as hook, \
                            patch.object(nightly, "run_isolated", return_value=0) as following, \
                            patch("remote_callback.capture", return_value=contextlib.nullcontext("1234")), \
                            contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                        if outcome != "passed":
                            with self.assertRaises(nightly.RestoreFailed):
                                nightly.run_selected([first, second], {})
                        else:
                            self.assertEqual(nightly.run_selected([first, second], {}),
                                             {"passed":0, "failed":1, "exception":2}[task])
                    hook.assert_called_once()
                    self.assertEqual(following.call_count, int(outcome=="passed"))
                    if outcome != "passed":
                        rows = json.loads((root/"report").read_text())
                        verdict = json.loads(next(root.rglob("verdict.json")).read_text())
                        self.assertEqual(rows[second.id]["status"], "not_run")
                        for item in (rows[first.id], verdict):
                            self.assertEqual((item["status"], item["reason"]), ("failed", "restore_unconfirmed"))

    def test_manifest_timing_is_mandatory_and_uses_case_limits(self):
        for spec in (c.raw for c in nightly.smb_inventory()
                     if c.id in ("FI_NET-FSCAN_CIFS-0001", "FI_RPC-FSCAN_CIFS-0002")):
            scenario = spec["scenario"]
            report = dict(execution="a", errors=[], task_error_count=0, error_count=0)
            data = dict(id=spec["id"], case=scenario, exit_code=0, client="smb-rs", execution="a",
                        smb_sessions={"source":dict(signed=True, signing_required=True, dialect="3.1.1")},
                        injected=scenario["fault"], hits=1, progress=.5, expected_errors=[], callback=report,
                        ch_report=report, committed=True, premature_commit=False, premature_delete=False,
                        checkpoint=1, expected_rows=["file"], ch_rows=["file"], reconnected=True,
                        dependency="clickhouse", other_network_up=True)
            case = {"manifest":dict(spec, budget=dict(detect="2s", scan_recovery_window="1s"))}
            fixture = {"baseline":dict(dirs=[], files={"file":{}})}
            with self.assertRaises(ValueError):
                nightly.verify(case, data, fixture)
            data.update(injected_ms=0, detected_ms=2000, recovered_or_stopped_ms=3000)
            nightly.verify(case, data, fixture)
            for kind in ("task","entry"):
                errors = [dict(category=kind, reason="timeout", path="file")]
                wrong = dict(report, errors=errors, task_error_count=int(kind=="task"), error_count=int(kind=="entry"))
                with self.assertRaises(ValueError):
                    nightly.verify(case, dict(data, expected_errors=errors, callback=wrong, ch_report=wrong), fixture)
            for change in (dict(injected_ms=-1), dict(detected_ms=2001), dict(detected_ms=True),
                           dict(recovered_or_stopped_ms=1999), dict(recovered_or_stopped_ms=3001)):
                with self.assertRaises(ValueError):
                    nightly.verify(case, dict(data, **change), fixture)
            if scenario["fault"].endswith("-loss"):
                for dep in ("typo", "target", None):
                    with self.assertRaisesRegex(ValueError, "dependency"):
                        nightly.verify(case, dict(data, dependency=dep), fixture)

    def test_zero_error_success_requires_empty_complete_http_and_journal(self):
        event = dict(round_id="r", attempt_id="one", event_id="event", code="STATUS_ACCESS_DENIED", path="file")
        batch = dict(batch_id="b", omitted_count=0, events=[event])
        last = dict(job_id="scan_result", is_final=True, callback_identity=dict(round_id="r", attempt_id="one", sequence=2),
                    generation_commit_result="committed", task_error_count=0, detail={"error_count":0},
                    diagnostics_complete=True)
        progress = dict(last, is_final=False, diagnostics_complete=False, callback_identity=dict(round_id="r", attempt_id="one", sequence=1))
        def evaluate(rows, journal):
            def query(sql):
                if "kind=1" in sql:
                    return [dict(payload_json=json.dumps(e)) for e in journal]
                return [dict(payload_json=json.dumps(dict(payload_json=json.dumps(row))))
                        for row in reversed(rows) if row["is_final"]]
            return driver.match_reports(query, "db", "scan_result", rows)
        self.assertEqual(evaluate([last, progress, last], []), (last, last, {}, {}))
        kept = dict(event, origin="target", code="target_preserved", retention={"scope":"entry"})
        skip = dict(event, event_id="skip", origin="copy", code="copy_skipped")
        info = dict(progress, diagnostics=dict(batch, events=[kept, skip]))
        success = dict(last, target_preserved_count=1, skipped_count=1)
        self.assertEqual(evaluate([success, info, info], [skip, kept])[2:], ({}, {}))
        initial = dict(info, target_preserved_count=1)
        middle = dict(progress, callback_identity=dict(progress["callback_identity"], sequence=2))
        final = dict(success, callback_identity=dict(success["callback_identity"], sequence=3))
        for value in (0, True, 1, 2):
            update = dict(middle, target_preserved_count=value)
            rows = [final, update, initial, update]
            if type(value) is int and value == 1:
                evaluate(rows, [skip, kept])
            else:
                with self.assertRaises(ValueError):
                    evaluate(rows, [skip, kept])
        for rows, journal in (([dict(last, diagnostics=batch)], [event]),
                              ([last, dict(progress, task_error_count=1)], []),
                              ([last, info], [kept, skip]), ([success, info], [skip]),
                              ([last, dict(progress, diagnostics=batch)], []),
                              ([last], [event]), ([dict(last, diagnostics_complete=False)], []),
                              ([dict(last, diagnostics=dict(batch, events=[], omitted_count=1))], []),
                              ([dict(last, task_error_count=False)], [])):
            with self.assertRaises(ValueError):
                evaluate(rows, journal)

    def test_same_size_change_cannot_reuse_prior_version(self):
        fixture = {s:dict(files={"x":dict(size=5, sha256=s)}) for s in ("baseline","after")}
        rows = [dict(stage=s, generation=str(i), epoch=i, source_versions={"x":i}, ch_versions={"x":i})
                for i,s in enumerate(("baseline","after"),1)]
        nightly.verify_versions(fixture, rows)
        for change in (dict(ch_versions={"x":1}), dict(ch_versions={}, source_versions={}),
                       dict(ch_versions={"x":1}, source_versions={"x":1}), dict(generation="1")):
            with self.assertRaises(ValueError):
                nightly.verify_versions(fixture, [rows[0],dict(rows[1], **change)])
        for wrong in (rows[::-1], rows[:1], rows+rows):
            with self.assertRaises(ValueError):
                nightly.verify_versions(fixture, wrong)

    def test_incremental_driver_reads_distinct_source_and_ch_versions(self):
        import subprocess
        from fixtures.smb_tree import tree
        case = next(c for c in nightly.nfs_inventory() if c.raw["scenario"]["phase"] == "scan.incremental"
                    and c.raw["scenario"]["path"] == "nfs3->local")
        db = "fi8_123456789abc"
        for stale in (False, True):
            with self.subTest(stale=stale), tempfile.TemporaryDirectory() as d:
                work = Path(d)
                session = work/"session"
                session.touch(mode=0o600)
                session.write_text(db+"\n"+"0"*48)
                data = work/"dataset"
                data.mkdir()
                fixture = dict(changes=[dict(operation="overwrite-same-size",path="item")])
                for stage, content in (("baseline", b"abc"), ("after", b"xyz")):
                    fixture[stage] = tree(data/stage, [], {"item":content}, True)
                (data/"manifest.json").write_text(json.dumps(fixture))
                env = dict(FI_CH_SESSION=str(session), FI_NFS_ROOT=d, LAB_SCAN_CALLBACK_DRIVER="/bin/true")
                rounds = []
                versions = []
                def callback(cmd, **kwargs):
                    if cmd[0] != "/bin/true":
                        return original(cmd, **kwargs)
                    index = len(rounds)+1
                    final = dict(job_id="scan_result", callback_identity=dict(
                                     round_id=f"scan_result:{index}", attempt_id=str(index), sequence=1),
                                 is_final=True, diagnostics_complete=True, generation_commit_result="committed",
                                 task_error_count=0, detail=dict(error_count=0))
                    rounds.append(final)
                    versions.append((work/db/"data/item").stat().st_mtime_ns)
                    parent = Path(kwargs["env"]["CARGO_MANIFEST_DIR"]).parent
                    (parent/"callback.jsonl").write_text(json.dumps(final)+"\n")
                    return subprocess.CompletedProcess(cmd, 0)
                def query(request, **_):
                    sql = request.data.decode()
                    i = len(rounds)
                    if sql.startswith("SHOW TABLES") or "kind=1" in sql:
                        rows = []
                    elif "kind=2" in sql:
                        rows = [dict(payload_json=json.dumps(dict(payload_json=json.dumps(rounds[-1]))))]
                    elif ".incremental FINAL" in sql:
                        self.assertIn("job_id='scan_result'", sql)
                        self.assertIn("epoch=2", sql)
                        rows = [dict(epoch="2", relative_path="item", operation_type="data_changed", comment=None)]
                    elif "scan_epoch" in sql:
                        rows = [dict(scan_epoch=i, scan_state=i)]
                    elif "modified_unix_nanos" in sql:
                        rows = [dict(relative_path="item", size=3, is_regular_file=True, current_state=i,
                                     modified_ns=str(versions[0 if stale else -1]))]
                    elif "observed_entries" in sql:
                        rows = [dict(phase=2, observed_entries=1, incremental=i==2, event_time=i)]
                    elif "AS alive" in sql:
                        rows = [dict(alive=1)]
                    else:
                        self.fail(sql)
                    return io.BytesIO("".join(json.dumps(r)+"\n" for r in rows).encode())
                original = subprocess.run
                with patch.dict(os.environ,env), patch.object(driver.fixture_cleanup, "arm"), \
                        patch.object(driver, "nfs_endpoint", return_value="nfs://server/export:/{name}?version=3"), \
                        patch.object(driver.urllib.request, "urlopen", side_effect=query), \
                        patch.object(driver, "capture", side_effect=lambda _:contextlib.nullcontext("1234")), \
                        patch.object(subprocess,"run",side_effect=callback):
                    request = {"manifest":case.raw}
                    driver.run("prepare", work, request)
                    try:
                        if stale:
                            with self.assertRaisesRegex(ValueError, "CH version mismatch"):
                                driver.run("run", work, request)
                        else:
                            evidence = driver.run("run", work, request)
                            nightly.verify(request, json.loads(json.dumps(evidence)), fixture)
                            first, last = evidence["rounds"]
                            for bad in (dict(attempt="other"), dict(attempt=first["attempt"]),
                                        dict(events=[]), dict(events=[dict(epoch="1", relative_path="item",
                                                                          operation_type="data_changed")])):
                                with self.subTest(bad=bad), self.assertRaises(ValueError):
                                    nightly.verify(request, dict(evidence,rounds=[first,dict(last,**bad)]), fixture)
                        self.assertEqual(len(versions), 2)
                        self.assertNotEqual(versions[0]//10**9, versions[1]//10**9)
                    finally:
                        self.assertTrue(driver.run("restore", work, request)["healthy"])

    def test_parallel_callback_capture_keeps_error_clock_out_of_payload(self):
        from concurrent.futures import ThreadPoolExecutor
        import remote_callback
        import time
        import urllib.request
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)
            reports = [dict(callback_identity=dict(attempt_id=attempt, sequence=seq),
                            detail=dict(error_count=int(attempt=="fault")), task_error_count=0)
                       for attempt,seq in [("fault",2), ("retry",1), ("fault",1), ("fault",2)]]
            start = time.monotonic_ns() // 1000000
            with remote_callback.capture(path) as port:
                def send(report):
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}/callback",
                                                json.dumps(report).encode(), timeout=4) as response:
                        return response.status
                with ThreadPoolExecutor(4) as workers:
                    self.assertEqual(list(workers.map(send, reports)), [204]*4)
            end = time.monotonic_ns() // 1000000
            observed = list(map(json.loads, (path/"error-times.jsonl").read_text().splitlines()))
            self.assertEqual(len(observed), 3)
            self.assertTrue(all(attempt=="fault" and start <= stamp <= end for attempt,stamp in observed))
            self.assertCountEqual(list(map(json.loads, (path/"callback.jsonl").read_text().splitlines())), reports)

    def test_d2_event_multiset_and_rename_semantics(self):
        from fixtures.smb_tree import delta
        files = {f"root-file{i:03d}":bytes([i]) for i in range(4)}
        fixture = dict(changes=delta(files), after=dict(dirs=["dir001"], files=files))
        def event(op, path, old=None):
            return dict(operation_type=op, relative_path=path, comment=old, epoch="20")
        common = [event("new","dir000/新增.txt"),event("deleted","root-file001"),
                  event("data_changed","root-file000"), event("both_changed","root-file003")]
        rename = event("rename","dir001/renamed.txt","root-file002")
        separate = [event("new","dir001/renamed.txt"),event("deleted","root-file002")]
        meta = event("metadata_changed","dir001")
        def verify(rows):
            nightly.verify_scan_events(fixture,dict(epoch=20,events=rows))
        verify([rename,meta]+common[::-1])
        verify(common+separate)
        verify(common[:2]+common[3:]+[rename,event("deleted","root-file000"),event("new","root-file000")])
        for rows in (common, common+[dict(rename,comment="wrong")], common+[rename]+separate,
                     common+[rename,rename], common+[rename,meta,meta], common[1:]+[rename],
                     common+[dict(rename,epoch=19)], common+[rename,event("deleted","other")]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                verify(rows)
