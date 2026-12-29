"""Exercise the actual manifest, fault records and HTTP receiver without a live NFS service."""
import copy
import json
import struct
import unittest

import nightly as n


def receipt(spec):
    scan = spec["keywords"]["phase"].startswith("scan")
    rpc = spec["keywords"]["fault_layer"] == "storage-rpc"
    delay = spec["keywords"]["fault_mode"] == ["delay"]
    exits = {s["spawn"]: int(bool(s["expect"].get("nonzero"))) for s in spec["steps"] if s["kind"]=="expect-exit"}
    data = dict(id=spec["id"], exit_code=0, hits=1, checks=dict.fromkeys(spec["keywords"]["verify"],True),
                exits=exits, injected_ms=0, detected_ms=10, recovered_or_stopped_ms=3010,
                http_callbacks={}, ch_attempts={})
    path = ("dir000" if scan else "root-file000") if rpc else ("dir001" if scan else "large.bin")
    reason = "Connection reset by peer" if rpc else ("NFS timed out" if scan else "HTTP 503")
    for index, (step, job) in enumerate(n.single_callbacks.jobs(spec), 1):
        name = step["name"]
        failed = exits[name]
        identity = dict(round_id=f"{job}:7" if scan else "round-"+name, attempt_id=name + ("-delay" if delay else ""))
        if failed or (delay and name in ("start-incremental","incremental-sync")):
            data["fault_observation"] = dict(job_id=job, **identity, paths=[path])
            if rpc:
                header = struct.pack(">6I", 17, 0, 2, 100003, 3, 17 if scan else 6)
                data["rpc_hits"] = [dict(header=header.hex(), path=path, effect="delay" if delay else "reset",
                                         base_us=100, delayed_us=200)]
        outcome = "not_committed" if failed else "committed"
        summary = dict(generation_commit_result=outcome, job_id=job, is_final=True, diagnostics_complete=True, task_error_count=0,
                       detail=dict(error_count=failed), callback_identity=dict(identity, sequence=2))
        if not scan:
            summary["migration"] = dict(execution_id=identity["attempt_id"])
        rows = [summary]
        events = []
        if failed:
            event = dict(identity, event_id="e", origin="operation", code="Scan" if scan else "Copy",
                         message=reason, path=path)
            events.append(event)
            batch = dict(summary, diagnostics_complete=False, callback_identity=dict(identity, sequence=1),
                         diagnostics=dict(batch_id="b", events=events, omitted_count=0))
            rows.extend([batch,batch])
        data["http_callbacks"][name] = rows
        data["ch_attempts"][name] = dict(identity, job_id=job, task_error_count=0, error_count=failed,
                                          generation_commit_result=outcome, events=copy.deepcopy(events))
    return data


class RpcContracts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cases = n.engine.load_cases()

    def test_mode_selection_executes_the_requested_fault(self):
        for mode in ("delay","reset"):
            selected = n.engine.select(self.cases, filters={"fault_mode":mode})
            for case in selected:
                if case.keywords["fault_layer"] != "storage-rpc" or "scenario" in case.raw:
                    continue
                self.assertFalse(n.engine.validate_structure(case))
                self.assertEqual(case.keywords["fault_mode"], [mode])
                inject, = [s for s in case.steps if s.get("hook")=="nfs-fault-rpc" and s["args"]["action"]=="inject"]
                scan = case.keywords["phase"].startswith("scan")
                self.assertEqual(inject["args"]["operations"], ["READDIRPLUS" if scan else "READ"])
                self.assertEqual(inject["args"]["procedure"], 17 if scan else 6)
                self.assertEqual(any(s.get("expect",{}).get("nonzero") for s in case.steps), mode=="reset")
                self.assertEqual(len(list(n.single_callbacks.jobs(case.raw))), 1 + int(not scan) + int(mode=="reset"))

    def test_rpc_hit_and_error_evidence(self):
        for case in n.engine.select(self.cases, filters={"fault_mode":"reset"}):
            if "scenario" in case.raw or case.keywords["fault_layer"] != "storage-rpc":
                continue
            spec = case.raw
            data = receipt(spec)
            check = lambda d: n.verify({"manifest":spec}, d)
            check(data)
            name = next(k for k,v in data["exits"].items() if v)
            for defect in ("missing", "path", "reason", "classification", "summary", "attempt", "round",
                           "procedure", "omission", "foreign", "count", "duplicate", "archive", "stale"):
                bad = copy.deepcopy(data)
                rows = bad["http_callbacks"][name]
                first = rows[1]
                event = first["diagnostics"]["events"][0]
                if defect == "missing":
                    del rows[1:]
                    rows[0].update(task_error_count=999, detail=dict(error_count=0))
                if defect == "path": event["path"] = "other"
                if defect == "reason": event["message"] = "permission denied"
                if defect == "classification":
                    for row in rows: row.update(task_error_count=1, detail=dict(error_count=0))
                # An equally wrong archive must not turn a broken report into a pass.
                if defect in ("missing", "path", "reason", "classification"):
                    bad["ch_attempts"][name].update(task_error_count=rows[0]["task_error_count"],
                        error_count=rows[0]["detail"]["error_count"], events=[] if defect=="missing" else [event])
                if defect == "summary": del rows[0]
                if defect == "attempt": bad["fault_observation"]["attempt_id"] = "other"
                if defect == "round": bad["fault_observation"]["round_id"] = "other"
                if defect == "procedure": bad["rpc_hits"][0]["header"] = "00"*24
                if defect == "omission": first["diagnostics"]["omitted_count"] = 1
                if defect == "foreign": event["attempt_id"] = "other"
                if defect == "count": first["detail"] = {"error_count":2}
                if defect == "duplicate": rows[-1] = dict(first, task_error_count=99)
                if defect == "archive": bad["ch_attempts"][name]["events"] = []
                if defect == "stale": bad["rpc_hits"][0]["path"] = "other"
                with self.subTest(case=case.id, defect=defect), self.assertRaises(ValueError):
                    check(bad)

    def test_commit_outcome_is_required_on_both_sides(self):
        for ident in ("FI_RPC-ISCAN_NFS3-0001", "FI_RPC-ISYNC_NFS3_NFS40-0001"):
            case, = n.engine.select(self.cases, ident, {"fault_mode":"reset"})
            original = receipt(case.raw)
            for name, code in original["exits"].items():
                if name not in original["ch_attempts"]:
                    continue
                for side in ("http", "archive", "both"):
                    bad = copy.deepcopy(original)
                    wrong = "committed" if code else "not_committed"
                    if side != "http":
                        bad["ch_attempts"][name]["generation_commit_result"] = wrong
                    if side != "archive":
                        rows = bad["http_callbacks"][name]
                        for row in rows:
                            row["generation_commit_result"] = wrong
                    with self.subTest(name=name, side=side), self.assertRaises(ValueError):
                        n.verify({"manifest":case.raw}, bad)

    def test_migration_times_required_without_scan_recovery_limit(self):
        for mode in ("reset", "delay"):
            case, = n.engine.select(self.cases, "FI_RPC-ISYNC_NFS3_NFS40-0001", {"fault_mode":mode})
            data = dict(receipt(case.raw), injected_ms=5, detected_ms=30005, recovered_or_stopped_ms=40000)
            n.verify({"manifest":case.raw}, data)
            for invalid in (dict(detected_ms=30006), dict(recovered_or_stopped_ms=30004),
                            dict(recovered_or_stopped_ms=None), dict(injected_ms=True)):
                with self.assertRaises(ValueError):
                    n.verify({"manifest":case.raw}, dict(data, **invalid))

    def test_successful_delay_cannot_hide_a_failed_attempt(self):
        for case in n.engine.select(self.cases, filters={"fault_mode":"delay"}):
            data = receipt(case.raw)
            n.verify({"manifest":case.raw}, data)
            for key, value in (("effect","reset"), ("delayed_us",199), ("base_us",0), ("header","00")):
                bad = copy.deepcopy(data)
                bad["rpc_hits"][0][key] = value
                with self.assertRaises(ValueError):
                    n.verify({"manifest":case.raw}, bad)
            name = list(data["http_callbacks"])[-1]
            data["http_callbacks"][name][0]["task_error_count"] = 1
            data["ch_attempts"][name]["task_error_count"] = 1
            with self.assertRaises(ValueError):
                n.verify({"manifest":case.raw}, data)

    def test_task_level_outage_and_replayed_summary(self):
        case, = n.engine.select(self.cases, "FI_PWR-FSCAN_NFS3-0001")
        data = receipt(case.raw)
        data.update(job_id="fi_pwr_001", execution="resume-scan", resume_ms=3100,
                    interruption=dict(job_id="fi_pwr_001", execution="start-scan", progress=.3,
                                      trigger_rows=300, epoch=7, exit_observed=True, exit_ms=3010, snapshot_ms=3050,
                                      generation_before=1, generation_at_snapshot=1,
                                      delete_detection_started=False, checkpoint=300, durable_rows=300))
        n.verify({"manifest":case.raw}, data)
        for epoch in (None, True, 8, 7.5):
            with self.assertRaises(ValueError):
                n.verify({"manifest":case.raw}, dict(data, interruption=dict(data["interruption"], epoch=epoch)))
        bad = copy.deepcopy(data)
        bad["ch_attempts"]["resume-scan"]["round_id"] = "fi_pwr_001:8"
        bad["http_callbacks"]["resume-scan"][0]["callback_identity"]["round_id"] = "fi_pwr_001:8"
        with self.assertRaises(ValueError):
            n.verify({"manifest":case.raw}, bad)
        reports = data["http_callbacks"]["start-scan"]
        for row in reports:
            row.update(task_error_count=1, detail=dict(error_count=0))
            if row.get("diagnostics"):
                row["diagnostics"]["events"][0]["path"] = ""
        reports.append(copy.deepcopy(reports[0]))
        saved = data["ch_attempts"]["start-scan"]
        saved.update(task_error_count=1, error_count=0)
        saved["events"][0]["path"] = ""
        data["fault_observation"].update(paths=[], task_error=True)
        n.verify({"manifest":case.raw}, data)
        for change in (dict(execution="wrong"), dict(recovered_or_stopped_ms=15)):
            with self.assertRaises(ValueError):
                n.verify({"manifest":case.raw}, dict(data, **change))

    def test_task_level_connection_loss_does_not_prove_entry_fault(self):
        case, = n.engine.select(self.cases, "FI_RPC-ISCAN_NFS3-0001", {"fault_mode":"reset"})
        data = receipt(case.raw)
        name = "start-incremental"
        for row in data["http_callbacks"][name]:
            row.update(task_error_count=1, detail=dict(error_count=0))
            if row.get("diagnostics"):
                event = row["diagnostics"]["events"][0]
                event.update(path="", message="Nfs Traverse ConnectionLost")
        data["ch_attempts"][name].update(task_error_count=1, error_count=0, events=[event])
        with self.assertRaisesRegex(ValueError, "expected entry"):
            n.verify({"manifest":case.raw}, data)
