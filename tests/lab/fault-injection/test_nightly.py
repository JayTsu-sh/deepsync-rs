import unittest
from unittest.mock import patch
import nightly as n


SESSIONS = {"source": dict(dialect="3.1.1", signing_required=True, signed=True)}


class Contracts(unittest.TestCase):
    def test_inventory(self):
        cases = list(n.matrix())
        self.assertEqual(351, len({str(c) for c in cases}))
        cases = [c for c in cases if "protocol_code" not in c]
        self.assertEqual(156, len({str(c) for c in cases}))
        for phase in n.PHASES:
            rows = [c for c in cases if c["phase"] == phase]
            self.assertTrue({"normal", "business-loss", "management-loss", "cluster-power"}
                            <= {c["fault"] for c in rows})
            self.assertEqual(9, sum(c["fault"] == "node-power" for c in rows))
        for c in n.engine.load_cases():
            self.assertEqual("nightly", c.gate)
            self.assertEqual([], n.engine.validate_structure(c))

    def test_invalid_observations(self):
        case = next(c for c in n.matrix() if "protocol_code" not in c and c["phase"] == "scan.full" and c["fault"] == "normal")
        report = dict(execution="x", errors=[], error_count=0, task_error_count=0)
        data = dict(case=case, client="smb-rs", smb_sessions=SESSIONS, execution="x", expected_errors=[],
                    callback=report, ch_report=report, expected_rows=["a"], ch_rows=["a"],
                    committed=True, premature_commit=False, premature_delete=False, checkpoint=1)
        n.verify(case, data)
        for change in [dict(callback=dict(report, error_count=1)), dict(smb_sessions={}),
                       dict(smb_sessions={"source": dict(SESSIONS["source"], signed=False)}),
                       dict(callback=dict(report, task_error_count=1)), dict(ch_rows=["a","a"]),
                       dict(ch_report={}), dict(checkpoint=2), dict(client="mount"),
                       dict(callback=dict(report, errors=[{"path":"a"}]))]:
            with self.assertRaises(ValueError):
                n.verify(case, {**data, **change})

    def test_restore_after_timeout(self):
        with n.tempfile.TemporaryDirectory() as work, patch.object(n.engine, "EVIDENCE_ROOT", n.Path(work)), \
             patch("nightly.run_driver") as run:
            run.side_effect = [n.subprocess.CompletedProcess([], 0, '{"isolated":true,"watchdog_armed":true}'),
                               n.subprocess.TimeoutExpired([], 1),
                               n.subprocess.CompletedProcess([], 0, '{"healthy":false}')]
            with self.assertRaises(RuntimeError):
                n.isolated("driver", next(n.matrix()))
            self.assertEqual("restore", run.call_args.args[0][1])

    def test_power_evidence(self):
        case = dict(phase="scan.full", path="smb-rs->local", fault="cluster-power")
        report = dict(execution="new", errors=[], error_count=0, task_error_count=0)
        before = dict(job_id="job", execution="old", progress=0.4, exit_observed=True,
                      exit_ms=1, snapshot_ms=2, generation_before=None, generation_at_snapshot=None,
                      confirmed_absent_before=True, confirmed_absent_at_snapshot=True, epoch="4",
                      delete_detection_started=False, checkpoint=0, durable_rows=1)
        data = dict(case=case, client="smb-rs", smb_sessions=SESSIONS, execution="new", job_id="job",
                    callback=report, ch_report=report, expected_errors=[], expected_rows=["a","b"],
                    ch_rows=["a","b"], committed=True, premature_commit=False, premature_delete=False,
                    checkpoint=2, rounds=[dict(epoch="5", attempt="new")], restart_snapshot=before, injected_ms=0, detected_ms=0, recovered_or_stopped_ms=1, injected="cluster-power", hits=1, progress=0.4, offline=[0,1,2],
                    rerun=True, power_windows=[dict(node=i, off_ms=0, on_ms=2) for i in range(3)], resume_ms=3, interruption=before)
        n.verify(case, data)
        for change in [dict(epoch="999"), dict(execution="new"), dict(delete_detection_started=True),
                       dict(generation_at_snapshot=6), dict(snapshot_ms=3), dict(checkpoint=2)]:
            with self.assertRaises(ValueError):
                n.verify(case, dict(data, interruption={**before, **change}))
        del data["interruption"]
        with self.assertRaises(KeyError):
            n.verify(case, data)

    def test_healthy_retry_cannot_mask_failed_degraded_start(self):
        case = dict(phase="scan.full", path="smb-rs->local", fault="node-power",
                    role="before-start", node=2)
        report = dict(execution="first", errors=[], error_count=0, task_error_count=0)
        data = dict(case=case, client="smb-rs", smb_sessions=SESSIONS, execution="first", degraded_execution="first",
                    degraded_exit_code=0, callback=report, ch_report=report, expected_errors=[],
                    expected_rows=["file"], ch_rows=["file"], committed=True,
                    premature_commit=False, premature_delete=False, checkpoint=1,
                    injected_ms=0, detected_ms=1, recovered_or_stopped_ms=3, injected="node-power", hits=1, offline=[2], role="before-start",
                    power_windows=[dict(node=2, off_ms=1, on_ms=10)], task_started_ms=2,
                    executor_node=0, probe_ms=3, degraded_write_ok=True)
        n.verify(case, data)
        for bad in [dict(degraded_exit_code=101), dict(degraded_execution=""),
                    dict(degraded_execution="failed-attempt")]:
            with self.assertRaisesRegex(ValueError, "degraded execution"):
                n.verify(case, {**data, **bad})

    def test_degraded_hook_requires_same_successful_attempt_and_power_clock(self):
        case, = n.engine.select(n.engine.load_cases(), "FI_PWR-FSYNC_NFS3_LOC-0001")
        report = dict(execution="first", errors=[], task_error_count=0, error_count=0)
        data = dict(id=case.id, hits=1, exit_code=0, exits={"build-d1":0},
                    checks=dict.fromkeys(case.keywords["verify"], True), role="before-start",
                    offline=[1], executor_node=0, power_windows=[dict(node=1, off_ms=1, on_ms=9000)],
                    task_started_ms=2, probe_ms=4000, degraded_write_ok=True, execution="first",
                    degraded_execution="first", degraded_exit_code=0, callback=report, ch_report=report,
                    injected_ms=0, detected_ms=1, recovered_or_stopped_ms=4000)
        n.verify({"manifest":case.raw}, data)
        for change in (dict(degraded_exit_code=1), dict(degraded_exit_code=False), dict(execution="retry"),
                       dict(callback=dict(report, execution="retry")), dict(ch_report=dict(report, execution="retry")),
                       dict(degraded_execution="foreign"), dict(detected_ms=2), dict(recovered_or_stopped_ms=0)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                n.verify({"manifest":case.raw}, dict(data, **change))

    def test_independent_budgets(self):
        data = dict(injected_ms=0, detected_ms=30000, recovered_or_stopped_ms=33000)
        n.verify_timing(data, 30000, 3000)
        for change in [dict(detected_ms=30001), dict(recovered_or_stopped_ms=33001),
                       dict(recovered_or_stopped_ms=1)]:
            with self.assertRaises(ValueError):
                n.verify_timing({**data, **change}, 30000, 3000)

    def test_multipart_inventory(self):
        spec = next(c.raw for c in n.engine.load_cases() if "CIFS_S3" in c.id)
        case = dict(manifest=spec)
        from test_rpc_contract import receipt
        data = dict(receipt(spec), size_mib=64, part_mib=8, CompleteMultipartUpload_503=1,
                    list_operation="ListMultipartUploads", run_prefix="run/")
        page = dict(Prefix="run/", Uploads=[], IsTruncated=False)
        first = dict(page, IsTruncated=True, NextKeyMarker="run/a", NextUploadIdMarker="id")
        last = dict(page, KeyMarker="run/a", UploadIdMarker="id")
        n.verify(case, dict(data, upload_pages=[first, last]))
        for pages in [[], [dict(page, CommonPrefixes=[{"Prefix":"run/nested/"}])],
                      [dict(page, Delimiter="/")], [first], [first, page], [dict(page, Prefix="wrong/")],
                      [first, dict(last, Uploads=["retry-id"])]]:
            with self.assertRaises(ValueError):
                n.verify(case, dict(data, upload_pages=pages))

    def test_deadline_reaps_workload(self):
        import time
        from types import SimpleNamespace
        steps = [dict(name="slow", kind="spawn", command=["sleep","10"]),
                 dict(kind="expect-exit", spawn="slow", expect=dict(within="30s"))]
        with n.tempfile.TemporaryDirectory() as work:
            start = time.monotonic()
            results = n.engine.execute_steps(SimpleNamespace(steps=steps), {"WORK_DIR":work},
                                             n.Path(work), start + 0.2)
            self.assertEqual("failed", results[-1]["status"])
            self.assertEqual(2, len(results))
            self.assertIn("SIGKILL", results[1]["detail"])
            self.assertLess(time.monotonic() - start, 3)

    def test_remote_requires_http(self):
        import remote_callback as rc
        success = dict(job_id="two", is_final=True, diagnostics_complete=True,
                       task_error_count=0, detail=dict(error_count=0), callback_identity={"round_id":"2", "attempt_id":"a", "sequence":1})
        rc.verify([success], "one", "two", False)
        with self.assertRaises(KeyError):
            rc.verify([], "one", "two", False)
        with self.assertRaises(KeyError):
            rc.verify([success], "one", "two", True)
        with self.assertRaises(ValueError):
            rc.verify([dict(success, task_error_count=1)], "one", "two", False)

    def test_receiver_and_hook(self):
        import remote_callback as rc
        import urllib.request
        with n.tempfile.TemporaryDirectory() as work:
            path = n.Path(work)
            with rc.capture(path) as port:
                body = dict(job_id="second", is_final=True, diagnostics_complete=True,
                            task_error_count=0, detail=dict(error_count=0),
                            callback_identity=dict(round_id="r",attempt_id="a",sequence=1))
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/callback",
                                            n.json.dumps(body).encode(), timeout=2) as response:
                    self.assertEqual(204, response.status)
            result = n.engine.run_hook("verify-remote-callback",
                                       dict(first="first",second="second",partition=False),
                                       path, {"WORK_DIR":work}, 5, "hook.log")
            self.assertEqual("passed", result["status"], result)

    def test_cleanup_failure_in_verdict(self):
        case = next(c for c in n.engine.load_cases() if c.id == "MT_DSET-ANY-0001")
        with n.tempfile.TemporaryDirectory() as work, patch("builtins.print"), \
             patch.object(n.engine, "EVIDENCE_ROOT", n.Path(work)), \
             patch.object(n.engine, "execute_steps", return_value=[]), \
             patch.object(n.engine, "execute_checks", return_value=[]), \
             patch.object(n.engine, "run_cleanup", return_value=[dict(status="failed")]):
            with self.assertRaises(n.RestoreFailed):
                n.engine.run_case(case, {})
            verdict = n.json.loads(next(n.Path(work).rglob("verdict.json")).read_text())
            self.assertEqual(verdict["status"], "failed")
            self.assertEqual(verdict["cleanup"], [dict(status="failed")])

    def test_quic_timestamp_required(self):
        with n.tempfile.TemporaryDirectory() as work:
            path = n.Path(work)
            (path / "sender").write_text("Error: QUIC connection closed\n")
            (path / "measurements.json").write_text('{"inject_epoch": 0}')
            args = dict(sender_log=str(path/"sender"), transport_log=str(path/"transport"))
            for seconds, status in [("", "failed"), ("30", "passed"), ("31", "failed")]:
                timestamp = f"1970-01-01T00:00:{seconds}Z" if seconds else ""
                (path / "transport").write_text(f"{timestamp} transport::quic connection lost")
                result = n.engine.run_hook("verify-fault-detection", args, path, {}, 5, "check.log")
                self.assertEqual(status, result["status"], result)

    def test_empty_identity_and_unknown_generation(self):
        before = dict(job_id="job", execution="old", progress=.4, exit_observed=True,
                      exit_ms=1, snapshot_ms=2, generation_before=None, generation_at_snapshot=None,
                      delete_detection_started=False, checkpoint=0, durable_rows=0)
        data = dict(job_id="job", execution="new", resume_ms=3, interruption=before)
        with self.assertRaises(ValueError):
            n.verify_interruption(data, True)
        before.update(confirmed_absent_before=True, confirmed_absent_at_snapshot=True)
        n.verify_interruption(data, True)
        for identity in (None, "", "  "):
            with self.assertRaises(ValueError):
                n.verify_interruption(dict(data, execution=identity), True)

    def test_both_scan_manifests_require_timing(self):
        for name in ("FI_NET-FSCAN_NFS3-0001", "FI_RPC-ISCAN_NFS3-0001"):
            spec = next(c.raw for c in n.engine.load_cases() if c.id == name)
            data = dict(id=name, checks=dict.fromkeys(spec["keywords"]["verify"], True),
                        exit_code=0, hits=1, exits={"build-d1":0, "start-scan":1, "resume-scan":0}
                        if name.startswith("FI_NET") else {"build-d1":0, "start-incremental":1, "resume-incremental":0})
            with self.assertRaisesRegex(ValueError, "timing"):
                n.verify(dict(manifest=spec), data)
            if name.startswith("FI_RPC"):
                from test_rpc_contract import receipt
                spec = n.nfs_rpc.variant(spec, "reset")
                data = receipt(spec)
            data.update(injected_ms=0, detected_ms=30000, recovered_or_stopped_ms=33000)
            n.verify(dict(manifest=spec), data)
            with self.assertRaises(ValueError):
                n.verify(dict(manifest=spec), dict(data, recovered_or_stopped_ms=33001))

    def test_callback_conflicts_and_retries(self):
        import remote_callback as rc
        identity = dict(round_id="r", attempt_id="a")
        event = dict(identity, event_id="e", code="Copy", message="QUIC connection closed")
        fault = dict(job_id="one", is_final=True, diagnostics_complete=False,
                     task_error_count=1, detail=dict(error_count=0),
                     callback_identity=dict(identity, sequence=1), diagnostics=dict(events=[event]))
        final = dict(fault, diagnostics=None, diagnostics_complete=True,
                     callback_identity=dict(identity, sequence=2))
        success = dict(final, job_id="two", task_error_count=0,
                       callback_identity=dict(round_id="s", attempt_id="b", sequence=1))
        def verify(*reports):
            rc.verify(reports, "one", "two", True)
        verify(fault, final, fault, success, success)
        verify(success, final, fault, fault)
        for rows in ([dict(fault, diagnostics_complete=True), success],
                     [dict(fault, diagnostics=dict(events=[event], omitted_count=1)), final, success]):
            with self.assertRaises(ValueError):
                verify(*rows)
        with n.tempfile.TemporaryDirectory() as work:
            path = n.Path(work)
            (path / "measurements.json").write_text('{"inject_epoch": 0}')
            (path / "transport").write_text("1970-01-01T00:00:29Z transport::quic::mux QUIC read error: connection lost")
            args = dict(sender_log=str(path/"sender"), transport_log=str(path/"transport"))
            for cause, ok in (("QUIC connection closed: timed out", True),
                              ("QUIC transport failed: QUIC write error: connection lost", True),
                              ("QUIC transport failed: QUIC read error: connection lost", True),
                              ("QUIC transport failed: TLS error: invalid certificate", False),
                              ("connection lost", False), ("QUIC setup timed out", False)):
                message = "Remote Sender session requests/acks: " + cause
                (path/"sender").write_text("Error: " + message)
                result = n.engine.run_hook("verify-fault-detection", args, path, {}, 5, "check.log")
                self.assertEqual(result["status"] == "passed", ok, cause)
                delivery = dict(fault, diagnostics=dict(events=[dict(event, message=message)]))
                if ok:
                    verify(delivery, final, success)
                else:
                    with self.assertRaises(ValueError):
                        verify(delivery, final, success)
        for bad in [(fault, success), (fault, final, dict(success, task_error_count=1), success),
                    (dict(fault, detail=dict(error_count=99)), final, success),
                    (fault, dict(final, callback_identity=dict(identity, sequence=2, attempt_id="x")), success),
                    (fault, final, dict(final, diagnostics_complete=False), success)]:
            with self.assertRaises(ValueError):
                verify(*bad)

    def test_power_windows_and_health(self):
        cluster = dict(fault="cluster-power")
        data = dict(offline=[0,1,2], rerun=True, resume_ms=8,
                    power_windows=[dict(node=i, off_ms=i*2, on_ms=i*2+1) for i in range(3)])
        with self.assertRaises(ValueError):
            n.verify_power(cluster, data)
        single = dict(fault="node-power", role="peer", node=1)
        data = dict(offline=[1], power_windows=[dict(node=1, off_ms=1, on_ms=4)], role="peer",
                    executor_node=0, probe_ms=2, degraded_write_ok=True, detected_ms=1, recovered_or_stopped_ms=2)
        n.verify_power(single, data)
        for change in [dict(executor_node=1), dict(probe_ms=4), dict(degraded_write_ok=False)]:
            with self.assertRaises(ValueError):
                n.verify_power(single, {**data, **change})
        for case in (single, cluster):
            n.verify_restore(case, dict(healthy=True, healthy_replica_nodes=[0,1,2]))
            with self.assertRaises(ValueError):
                n.verify_restore(case, dict(healthy=True, healthy_replica_nodes=[0,1]))

    def test_reap_continues_after_timeout(self):
        import time
        from types import SimpleNamespace
        from unittest.mock import Mock
        processes = [Mock(pid=i) for i in (123, 124)]
        for proc in processes:
            proc.poll.return_value = None
        processes[0].wait.side_effect = n.subprocess.TimeoutExpired("test", 10)
        case = SimpleNamespace(steps=[dict(kind="spawn", name=str(i), command=["test"]) for i in range(2)])
        with n.tempfile.TemporaryDirectory() as work, patch("os.killpg") as kill, \
             patch("subprocess.Popen", side_effect=processes):
            results = n.engine.execute_steps(case, {"WORK_DIR":work}, n.Path(work), time.monotonic()+5)
        self.assertEqual([args[0][0] for args in kill.call_args_list if args[0][1]], [123, 124])
        self.assertIn("reap failed", results[-2]["detail"])
        processes[1].wait.assert_called_once()

    def test_summary_redacts_observations_and_marks_unfinished(self):
        cases = n.smb_inventory()[:3]
        with n.tempfile.TemporaryDirectory() as work:
            path = n.Path(work) / "results.json"
            report = n.SuiteReport(path, cases)
            report.update(cases[0], "failed", dict(ch_rows=["private path"], hits="private host",
                          callback=dict(task_error_count=2, error_count=0, errors=["private data"])))
            report.update(cases[1], "running")
            raw = path.read_text()
            self.assertNotIn("private", raw)
            result = n.json.loads(raw)
            self.assertEqual(result[cases[0].id], dict(status="failed", ch_rows=1,
                             callback=dict(task_error_count=2, error_count=0)))
            self.assertEqual(result[cases[1].id]["status"], "running")
            self.assertEqual(result[cases[2].id]["status"], "not_run")

    def test_double_smb_requires_both_negotiated_sessions(self):
        case = dict(path="smb-rs->smb-rs")
        both = dict(SESSIONS, target=dict(dialect="3.0", signing_required=False, signed=False))
        n.verify_sessions(case, both)
        for invalid in [SESSIONS, dict(both, target=dict(both["target"], dialect="")),
                        dict(both, source=dict(SESSIONS["source"], signed=1))]:
            with self.assertRaises(ValueError):
                n.verify_sessions(case, invalid)

    def test_missing_driver_summary_includes_only_selected_cases(self):
        cases = n.smb_inventory()[:2]
        with n.tempfile.TemporaryDirectory() as work, patch.object(n.engine, "EVIDENCE_ROOT", n.Path(work)), \
             patch.dict(n.os.environ, {"FI_GUEST_SOCKET":"", "FI_LEASE_SOCKET":"", "LISA_FI_DRIVER": "", "FI_SUITE_REPORT": work+"/report.json"}), \
             patch("builtins.print"):
            self.assertEqual(n.run_selected(cases, {}), 2)
            self.assertEqual(n.json.loads((n.Path(work)/"report.json").read_text()),
                             {c.id: {"status": "blocked"} for c in cases})

    def test_permanent_fault_is_distinct_from_successful_retry(self):
        case = dict(phase="migrate.full", path="smb-rs->local", fault="access-denied")
        errors = [dict(category="entry", reason="access-denied", path="dir015/file03")]
        fault = dict(execution="failed", errors=errors, task_error_count=0, error_count=1)
        recovery = dict(execution="retry", errors=[], task_error_count=0, error_count=0)
        failed = dict(execution="failed", generation=1, phase="failed", exit_code=101, committed=False, callback=fault, ch_report=fault)
        data = dict(case=case, client="smb-rs", smb_sessions=SESSIONS, execution="retry",
                    callback=recovery, ch_report=recovery, expected_errors=errors,
                    expected_rows=["file"], ch_rows=["file"], committed=True,
                    premature_commit=False, source_hashes={"file":"hash"}, target_hashes={"file":"hash"},
                    partial_files=[], injected="access-denied", hits=1, progress=0.1, fault_round=failed,
                    injected_ms=0, detected_ms=5, recovered_or_stopped_ms=8000,
                    rounds=[dict(stage="failed", generation=1, execution="failed"),
                            dict(stage="baseline", generation=2, execution="retry")])
        n.verify(case, data)
        for key in ("injected_ms", "detected_ms", "recovered_or_stopped_ms"):
            with self.assertRaises(ValueError):
                n.verify(case, {k:v for k,v in data.items() if k != key})
        for bad in [dict(generation=2), dict(phase="completed"), dict(execution="retry"), dict(committed=True), dict(exit_code=0),
                    dict(ch_report={}), dict(callback=dict(fault, task_error_count=1)),
                    dict(callback=dict(fault, errors=[]))]:
            with self.assertRaises(ValueError):
                n.verify(case, dict(data, fault_round={**failed, **bad}))
        with self.assertRaises(ValueError):
            n.verify(case, dict(data, callback=fault, ch_report=fault))

    def test_copy_restart_binds_both_interruptions(self):
        case = dict(phase="migrate.resume", path="smb-rs->local", fault="cluster-power")
        report = dict(execution="new", errors=[], error_count=0, task_error_count=0)
        size = 64 * 1024**2
        initial = dict(job_id="job", stage="interrupted", generation=1, execution="initial", checkpoint_before=size)
        stopped = dict(job_id="job", stage="interrupted", generation=2, execution="old")
        last = dict(job_id="job", stage="baseline", generation=3, execution="new")
        point = dict(job_id="job", execution="old", generation=2, progress=.5, exit_observed=True,
                     exit_ms=1, snapshot_ms=2)
        data = dict(case=case, client="smb-rs", smb_sessions=SESSIONS, execution="new", job_id="job",
                    callback=report, ch_report=report, expected_errors=[], expected_rows=["x"], ch_rows=["x"],
                    source_hashes={"x":"a"}, target_hashes={"x":"a"}, partial_files=[], committed=True,
                    checkpoint_before=size, checkpoint_file="SMB 专项/large file.bin", resume_started=True,
                    rounds=[initial,stopped,last], checkpoint_execution="initial", injected="cluster-power",
                    hits=1, progress=.5, offline=[0,1,2], rerun=True, resume_ms=3, interruption=point,
                    injected_ms=0, detected_ms=0, recovered_or_stopped_ms=1,
                    power_windows=[dict(node=i, off_ms=0, on_ms=2) for i in range(3)])
        n.verify(case, data)
        for change in (dict(interruption=dict(point, execution="fiction")), dict(interruption=dict(point, generation=1)),
                       dict(rounds=[initial,last]), dict(rounds=[initial,dict(stopped, job_id="foreign"),last]),
                       dict(checkpoint_execution="old"), dict(rounds=[initial,stopped,dict(last, execution="old")])):
            with self.assertRaises(ValueError):
                n.verify(case, dict(data, **change))

    def test_observed_window_and_exit_clock_are_bound(self):
        case, = n.engine.select(n.engine.load_cases(), "FI_PWR-FSCAN_NFS3-0001")
        point = dict(job_id="job", execution="old", progress=.3, trigger_rows=300, exit_observed=True,
                     exit_ms=3010, snapshot_ms=90001, generation_before=1, generation_at_snapshot=1,
                     delete_detection_started=False, checkpoint=300, durable_rows=900)
        data = dict(job_id="job", execution="new", interruption=point, resume_ms=90002,
                    injected_ms=0, detected_ms=10, recovered_or_stopped_ms=3010)
        n.verify_scan_outage(case.raw, data)
        n.verify_scan_outage(case.raw, dict(data, interruption=dict(point, progress=.9, trigger_rows=900)))
        for bad in (dict(progress=.01, trigger_rows=10), dict(trigger_rows=301), dict(exit_ms=90000),
                    dict(durable_rows=0, checkpoint=0), dict(progress=.901, trigger_rows=901, durable_rows=901)):
            with self.assertRaises(ValueError):
                n.verify_scan_outage(case.raw, dict(data, interruption=dict(point, **bad)))
