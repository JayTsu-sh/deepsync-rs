import concurrent.futures
import hashlib
import importlib.util
import itertools
import json
import os
import pathlib
import shutil
import signal
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[1]
VALIDATOR_PATH = ROOT / "tests" / "lab" / "validate-single-process-matrix.py"
LIFECYCLE_PATH = ROOT / "tests" / "lab" / "run-and-reconcile-single-process-matrix.sh"
OPERATION_PATH = ROOT / "tests" / "lab" / "run-single-matrix-operation.py"


def load_validator():
    spec = importlib.util.spec_from_file_location("single_matrix_validator", VALIDATOR_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def namespace_event(phase, role="destination", endpoint=None):
    return {"phase": phase, "role": role, "endpoint": endpoint, "class": None, "cause": None,
            "operation": "Namespace", "provenance": "typed", "write_outcome": "acknowledged"}


class SingleProcessMatrixTest(unittest.TestCase):
    def setUp(self):
        self.validator = load_validator()
        self.profiles = list(self.validator.PROFILES)

    def report(self, share="deepsync_nightly"):
        nfs40 = {"server": "10.128.135.141", "export": "/labenv-nfs", "uid": 1001, "gid": 2002}

        def endpoint(profile):
            if profile == "nfs40":
                return "dxn-nfs40/10.128.135.141/labenv-nfs"
            return f"fas2750/10.128.61.102+10.128.61.103/{share}" if profile == "cifs_fas2750" else f"lab/{profile}"

        cells = []
        transfers = []
        for source in self.profiles:
            for destination in self.profiles:
                cells.append({
                    "gate_id": f"TS-SINGLE/{source}__{destination}",
                    "source_profile": source,
                    "destination_profile": destination,
                    "outcome": "passed",
                    "fixture_set": "single-process-functional-v1",
                    "started_at": "2026-08-31T00:00:00Z",
                    "completed_at": "2026-08-31T00:00:01Z",
                    "environment_fingerprint": f"{endpoint(source)} -> {endpoint(destination)}",
                    **({"source_cifs_share": share} if source == "cifs_fas2750" else {}),
                    **({"destination_cifs_share": share} if destination == "cifs_fas2750" else {}),
                    "artifact_links": [f"cell:{source}__{destination}"],
                    "expected_sha256": "d" * 64,
                    "readback_sha256": "d" * 64,
                })
                for phase, offset, endpoints in (
                    ("preload", "000", ["local:source", f"{source}:source"]),
                    ("copy", "300", [f"{source}:source", f"{destination}:destination"]),
                    ("readback", "600", [f"{destination}:destination", "local:destination"]),
                ):
                    diagnostics = [
                        namespace_event("create_cell", role, server)
                        for role, server in (("source", "10.128.61.102"), ("destination", "10.128.61.103"))
                        if f"cifs_fas2750:{role}" in endpoints
                    ]
                    transfers.append({
                        "diagnostics": diagnostics,
                        "operation": f"{source}__{destination}.{phase}",
                        "endpoints": endpoints,
                        "started_at": f"2026-08-31T00:00:00.{offset}+00:00",
                        "duration_ms": 100,
                        **({"nfs40": dict(nfs40)} if any(e.startswith("nfs40:") for e in endpoints) else {}),
                        "status": "passed",
                        "exit_code": 0,
                        "write_outcome": "acknowledged",
                    })
        run_id = "release-matrix-test"
        return {
            "schema_version": 4,
            "nfs40": nfs40,
            "phases": {"execution": 0, "cleanup": 0},
            "source_state": "clean",
            "repository": "JayTsu-sh/deepsync-rs",
            "exact_commit": "a" * 40,
            "dependency_commits": {"data-mover-rs": "b" * 40},
            "run_id": run_id,
            "status": "completed",
            "producer_outcome": "success",
            "cifs": {
                "scope": "opaque-cifs-scope",
                "share": share,
                "run_id": run_id,
                "setup": "passed",
                "cleanup": {"source": "passed", "destination": "passed"},
            },
            "mode": "deepsync_single_process",
            "cleanup": {"nfs40": "passed", "hdfs": "passed", "s3_dxn": "passed", "cifs": "passed"},
            "operations": transfers + [
                {"operation": name, "endpoints": ["nfs40"], "status": "passed", "exit_code": 0,
                 "write_outcome": "acknowledged", "nfs40": dict(nfs40), "duration_ms": 100,
                 "diagnostics": [namespace_event(phase) for phase in phases],
                 "started_at": started} for name, started, phases in (
                     ("nfs40.claim", "2026-08-30T23:59:59+00:00", ["create_scope", "create_data"]),
                     ("nfs40.delete", "2026-08-31T00:00:02+00:00", ["delete_data", "delete_scope"]),
                 )
            ] + [
                {"operation": name, "status": "passed", "exit_code": 0, "write_outcome": outcome}
                for name, outcome in (
                    ("hdfs.delete", "acknowledged"),
                    ("dxn.recheck", "not_indicated"),
                    ("dxn.abort", "acknowledged"),
                    ("dxn.delete", "acknowledged"),
                    ("dxn.verify", "not_indicated"),
                )
            ] + [
                {"operation": f"cifs.{action}.{role}", "endpoints": [f"cifs_fas2750:{role}"],
                 "status": "passed", "exit_code": 0, "write_outcome": outcome,
                 "started_at": started, "duration_ms": 100}
                for action, role, outcome, started in (
                    ("prepare", "source", "not_indicated", "2026-08-30T23:59:56Z"),
                    ("claim", "source", "acknowledged", "2026-08-30T23:59:57Z"),
                    ("verify", "destination", "not_indicated", "2026-08-30T23:59:58Z"),
                    ("delete", "source", "acknowledged", "2026-08-31T00:00:03Z"),
                    ("delete", "destination", "acknowledged", "2026-08-31T00:00:04Z"),
                )
            ],
            "cells": cells,
        }

    def validate(self, report):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "report.json"
            path.write_text(json.dumps(report), encoding="utf-8")
            return self.validator.validate(path)

    def test_cleanup_diagnostics_only_use_typed_marker(self):
        with tempfile.TemporaryDirectory() as directory:
            log = pathlib.Path(directory) / "cleanup.log"
            log.write_text("Authentication in path\nHDFS_CLEANUP_FAILURE=Capacity\nsecret-value\n")
            command = 'source tests/lab/common.sh; report_hdfs_cleanup_failure 1 "$1"'
            result = subprocess.run(["bash", "-c", command, "_", str(log)], check=False, cwd=ROOT, capture_output=True, text=True)
            self.assertIn("Capacity", result.stderr)
            self.assertNotIn("Authentication", result.stderr)
            self.assertNotIn("secret-value", result.stderr)

    def test_nfs_delete_keeps_entry_and_session_diagnostics(self):
        script = ROOT / "tests/lab/single-matrix-evidence.py"
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            attempt, log = root / "nfs40.delete.0001.json", root / "private.log"
            event = dict(phase="delete_data", role="destination", endpoint=None, operation="Namespace",
                         provenance="typed", cause=None, write_outcome="unknown")
            for classes, code, expected in (
                (["PermissionDenied", "Connectivity"], 1, "PermissionDenied"),
                (["Protocol", "Authentication"], 1, "Authentication"),
                (["PermissionDenied", "Connectivity"], 124, "Timeout"),
            ):
                with self.subTest(classes=classes, code=code):
                    attempt.write_text(json.dumps(dict(operation="nfs40.delete", started_ns=time.monotonic_ns(),
                                                       write_outcome="unknown", status="running")))
                    log.write_text("".join("MATRIX_DIAGNOSTIC=" + json.dumps({**event, "class": item}) + "\n"
                                           for item in classes))
                    subprocess.run([sys.executable, script, "finish", root, attempt, str(code), log],
                                   check=True, capture_output=True)
                    actual = json.loads(attempt.read_text())
                    self.assertEqual(actual["cause"], expected)
                    self.assertEqual(actual["write_outcome"], "unknown")
                    self.assertEqual([item["class"] for item in actual["diagnostics"]], classes)

    def test_complete_64_cell_report_passes(self):
        self.validator.validate_report(self.report())

    def test_cifs_share_must_match_receipt_and_each_endpoint(self):
        self.validator.validate_report(self.report("ds_fork_ci"))
        with self.assertRaisesRegex(ValueError, "CIFS share"):
            self.validator.validate_report(self.report("unrelated"))
        report = self.report()
        del report["cifs"]["share"]
        with self.assertRaisesRegex(ValueError, "CIFS share"):
            self.validator.validate_report(report)
        for role in ("source", "destination"):
            for change in ("missing", "mixed", "fingerprint"):
                with self.subTest(role=role, change=change):
                    report = self.report()
                    cell = next(c for c in report["cells"] if c[f"{role}_profile"] == "cifs_fas2750"
                                and "local" in c["gate_id"])
                    if change == "missing":
                        del cell[f"{role}_cifs_share"]
                    elif change == "mixed":
                        cell[f"{role}_cifs_share"] = "ds_fork_ci"
                    else:
                        cell["environment_fingerprint"] = cell["environment_fingerprint"].replace(
                            "deepsync_nightly", "ds_fork_ci")
                    with self.assertRaisesRegex(ValueError, "CIFS share"):
                        self.validator.validate_report(report)

    def test_hdfs_recovery_uses_private_intent_and_refuses_unknown_writes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory) / "evidence"
            root.mkdir()
            script = ROOT / "tests/lab/single-matrix-evidence.py"

            def evidence(*args, check=True):
                return subprocess.run(
                    [sys.executable, str(script), args[0], str(root), *args[1:]],
                    check=check, capture_output=True, text=True,
                )

            run_id = "nightly-hdfs-recovery"
            scope = f"nightly-{hashlib.sha256(run_id.encode()).hexdigest()}-matrix"
            evidence("init", run_id, "a" * 40, "b" * 40, "clean", "hdfs", "")
            self.assertEqual(evidence("hdfs-recovery", run_id).stdout.strip(), "legacy")
            target = (scope, "hdfs://ci@hdfscluster/tmp/lab", "/anchor", "BP-test")
            evidence("register-hdfs", *target, "10.128.135.164", "d" * 64)
            self.assertEqual(evidence("hdfs-recovery", run_id).stdout.strip(), "10.128.135.164")
            self.assertEqual(evidence("hdfs-recovery", "nightly-other").stdout.strip(), "blocked")
            self.assertNotIn("BP-test", (root / "matrix.json").read_text())
            evidence("match-hdfs", *target, "d" * 64)
            self.assertNotEqual(evidence("match-hdfs", *target, "e" * 64, check=False).returncode, 0)
            # 其他后端的记录损坏不能抹掉已核验的 HDFS 恢复意图。
            local = root / "local__local.copy.0001.json"
            local.write_text(json.dumps({"operation": None, "status": "passed",
                                         "endpoints": ["local:source", "local:destination"]}))
            self.assertEqual(evidence("hdfs-recovery", run_id).stdout.strip(), "10.128.135.164")
            damaged = root / "hdfs__local.copy.0001.json"
            damaged.write_text(local.read_text())
            self.assertEqual(evidence("hdfs-recovery", run_id).stdout.strip(), "blocked")
            damaged.unlink()
            evidence("begin", "hdfs__local.copy", "true", "hdfs:source", "local:destination")
            evidence("interrupt")
            self.assertEqual(evidence("hdfs-recovery", run_id).stdout.strip(), "blocked")

    def test_hdfs_recovery_blocks_authorization_errors_and_bounds_transport_retries(self):
        script = ROOT / "tests/lab/single-matrix-evidence.py"
        run_id = "nightly-hdfs-delete"
        scope = f"nightly-{hashlib.sha256(run_id.encode()).hexdigest()}-matrix"
        for failure, allowed in (("Connectivity", 3), ("PermissionDenied", 1), ("InvalidInput", 1)):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                root = pathlib.Path(directory) / "evidence"
                root.mkdir()

                def evidence(command, *args):
                    return subprocess.run(
                        [sys.executable, str(script), command, str(root), *args],
                        check=True, capture_output=True, text=True,
                    ).stdout.strip()

                log = pathlib.Path(directory) / "private.log"
                log.write_text(f"HDFS_CLEANUP_FAILURE={failure}\n")
                evidence("init", run_id, "a" * 40, "b" * 40, "clean", "hdfs", "")
                evidence("register-hdfs", scope, "hdfs://ci@hdfscluster/tmp/lab", "/anchor",
                         "BP-test", "10.128.135.164", "d" * 64)
                for _ in range(allowed):
                    self.assertEqual(evidence("hdfs-recovery", run_id), "10.128.135.164")
                    attempt = evidence("begin", "hdfs.delete", "true", "hdfs:destination")
                    # An authority error in the log survives a watchdog exit.
                    evidence("finish", attempt, "124", str(log))
                self.assertEqual(evidence("hdfs-recovery", run_id), "blocked")

    def test_aggregate_requires_both_original_phases(self):
        for phase in ("execution", "cleanup"):
            for code in (None, False, 1, 143):
                with self.subTest(phase=phase, code=code):
                    report = self.report()
                    report["phases"][phase] = code
                    with self.assertRaisesRegex(ValueError, "both finish successfully"):
                        self.validator.validate_report(report)

    def test_completed_report_must_omit_validation_error(self):
        report = self.report()
        report["validation_error"] = "nfs40.claim must occur exactly once"
        with self.assertRaisesRegex(ValueError, "validation_error"):
            self.validator.validate_report(report)

    def test_completed_report_cannot_contradict_observed_outcomes(self):
        for field in ("producer_outcome", "initial_finalizer_outcome", "lifecycle_outcome"):
            for outcome in ("failure", "cancelled"):
                with self.subTest(field=field, outcome=outcome):
                    report = self.report()
                    report[field] = outcome
                    with self.assertRaisesRegex(ValueError, "outcome"):
                        self.validator.validate_report(report)

    def test_passing_cells_require_matching_attempts_for_each_phase(self):
        for phase in ("preload", "copy", "readback"):
            name = f"cifs_fas2750__hdfs.{phase}"
            for replacement in (None, {"status": "failed"}, {"status": "interrupted"},
                                {"exit_code": 1}, {"endpoints": []}, {"write_outcome": "unknown"}):
                with self.subTest(phase=phase, replacement=replacement):
                    report = self.report()
                    success = next(attempt for attempt in report["operations"] if attempt["operation"] == name)
                    if replacement is None:
                        report["operations"].remove(success)
                    else:
                        report["operations"].append({**success, **replacement})
                    with self.assertRaisesRegex(ValueError, name):
                        self.validator.validate_report(report)
                    if replacement is not None:
                        report["operations"].append(success)
                        # 后续成功不能抹掉已经确认成功后又重做同一阶段的事实。
                        with self.assertRaisesRegex(ValueError, name):
                            self.validator.validate_report(report)

    def test_cifs_transfers_require_verified_ownership_until_cleanup(self):
        for operation, change in (
            ("cifs.prepare.source", {"duration_ms": 1001}),
            ("cifs.claim.source", {"duration_ms": 1001}),
            ("cifs.verify.destination", {"duration_ms": 2001}),
            ("cifs.delete.destination", {"started_at": "2026-08-31T00:00:00.650Z"}),
        ):
            with self.subTest(operation=operation, change=change):
                report = self.report()
                op = next(op for op in report["operations"] if op["operation"] == operation)
                op.update(change)
                with self.assertRaisesRegex(ValueError, "CIFS"):
                    self.validator.validate_report(report)
        report = self.report()
        delete = next(op for op in report["operations"] if op["operation"] == "cifs.delete.source")
        earlier = dict(delete, status="failed", exit_code=124, cause="Timeout", write_outcome="unknown",
                       started_at="2026-08-31T00:00:00.650Z")
        with self.assertRaisesRegex(ValueError, "CIFS"):
            self.validator.validate_report(dict(report, operations=[earlier, *report["operations"]]))

    def test_cifs_setup_is_unique_and_each_successful_delete_is_final(self):
        report = self.report()
        operations = report["operations"]
        for op in operations:
            if not op["operation"].startswith("cifs."):
                continue
            duplicate = dict(op, started_at="2026-08-31T00:00:05Z")
            with self.subTest(name=op["operation"]), self.assertRaisesRegex(ValueError, op["operation"]):
                self.validator.validate_report(dict(report, operations=[*operations, duplicate]))
        claim = next(op for op in operations if op["operation"] == "cifs.claim.source")
        prior = dict(claim, status="interrupted", exit_code=None, write_outcome="unknown")
        with self.assertRaisesRegex(ValueError, "cifs.claim.source"):
            self.validator.validate_report(dict(report, operations=[prior, *operations]))

    def test_cifs_operations_require_the_recorded_role_even_on_recheck(self):
        for name in ("cifs.prepare.source", "cifs.claim.source", "cifs.verify.destination",
                     "cifs.delete.source", "cifs.delete.destination"):
            for endpoints in (None, [], ["cifs_fas2750:source"], ["cifs_fas2750:destination"]):
                report = self.report()
                attempt = next(op for op in report["operations"] if op["operation"] == name)
                if endpoints == attempt.pop("endpoints"):
                    continue
                if endpoints is not None:
                    attempt["endpoints"] = endpoints
                if name == "cifs.delete.destination":
                    attempt["write_outcome"] = "not_indicated"
                with self.subTest(name=name, endpoints=endpoints), self.assertRaisesRegex(ValueError, name):
                    self.validator.validate_report(report)
        report = self.report()
        deletes = [op for op in report["operations"] if op["operation"].startswith("cifs.delete.")]
        deletes[0]["endpoints"], deletes[1]["endpoints"] = deletes[1]["endpoints"], deletes[0]["endpoints"]
        with self.assertRaisesRegex(ValueError, "cifs.delete"):
            self.validator.validate_report(report)

    def test_cifs_confirmation_cannot_erase_a_permanent_refusal(self):
        for role in ("source", "destination"):
            report = self.report()
            name = f"cifs.delete.{role}"
            confirmed = next(item for item in report["operations"] if item["operation"] == name)
            confirmed["write_outcome"] = "not_indicated"
            for error, phase, cause, blocked in (
                ("Authentication", "connect", None, True),
                ("PermissionDenied", "observe_scope", None, True),
                ("Conflict", "observe_marker", None, True),
                ("Conflict", "check_ownership", None, True),
                ("Conflict", "check_ownership", "OutcomeUnknown", False),
                ("Timeout", "connect", "TimedOut", False),
                ("InvalidInput", "load_receipt", None, False),
            ):
                with self.subTest(role=role, error=error, phase=phase, cause=cause):
                    event = {"role": role, "endpoint": "10.128.61.102" if role == "source" else "10.128.61.103",
                             "phase": phase, "class": error, "cause": cause}
                    failed = dict(confirmed, status="failed", exit_code=1, cause=error, diagnostics=[event],
                                  started_at="2026-08-31T00:00:02.500Z")
                    candidate = dict(report, operations=[failed, *report["operations"]])
                    if blocked:
                        with self.assertRaisesRegex(ValueError, "CIFS cleanup"):
                            self.validator.validate_report(candidate)
                    else:
                        self.validator.validate_report(candidate)

    def test_cifs_cleanup_checks_summary_and_diagnostic_identity(self):
        report = self.report()
        delete = next(op for op in report["operations"] if op["operation"] == "cifs.delete.destination")
        event = namespace_event("delete_scope", "destination", "10.128.61.103")
        delete["diagnostics"] = [event]
        self.validator.validate_report(report)
        for change in ({"role": "source"}, {"endpoint": "10.128.61.102"}, {"class": "Timeout"}):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "CIFS"):
                self.validator.validate_report(dict(report, operations=[
                    dict(op, diagnostics=[dict(event, **change)]) if op is delete else op
                    for op in report["operations"]
                ]))
        for cause in ("PermissionDenied", "Authentication"):
            prior = dict(delete, status="failed", exit_code=1, cause=cause, diagnostics=[])
            with self.subTest(cause=cause), self.assertRaisesRegex(ValueError, "CIFS cleanup"):
                self.validator.validate_report(dict(report, operations=[prior, *report["operations"]]))

    def test_cifs_observation_conflicts_distinguish_ownership_from_remaining_directory(self):
        report = self.report()
        delete = next(op for op in report["operations"] if op["operation"] == "cifs.delete.source")
        for phase in ("observe_data", "confirm_absence"):
            for provenance, cause, blocked in (
                ("typed", None, True), ("adapter_diagnostic", "OutcomeUnknown", True),
                ("classified", "OwnershipConflict", True), ("classified", None, False),
            ):
                event = {"role": "source", "endpoint": "10.128.61.102", "phase": phase,
                         "class": "Conflict", "cause": cause, "provenance": provenance,
                         "operation": None if provenance == "classified" else "Observe",
                         "write_outcome": "unknown" if provenance == "adapter_diagnostic" else "not_indicated"}
                prior = dict(delete, status="failed", exit_code=1, cause="Conflict", started_at="2026-08-31T00:00:02.500Z",
                             write_outcome=event["write_outcome"], diagnostics=[event])
                candidate = dict(report, operations=[prior, *report["operations"]])
                with self.subTest(event=event):
                    if blocked:
                        with self.assertRaisesRegex(ValueError, "CIFS cleanup"):
                            self.validator.validate_report(candidate)
                    else:
                        self.validator.validate_report(candidate)

    def test_cifs_ownership_marker_survives_redaction(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            path, log = root / "cifs.delete.source.0001.json", root / "private.log"
            path.write_text(json.dumps(dict(operation="cifs.delete.source", status="running",
                                            started_ns=time.monotonic_ns(), write_outcome="unknown")))
            event = {"role": "source", "endpoint": "10.128.61.102", "phase": "confirm_absence",
                     "class": "Conflict", "cause": "OwnershipConflict", "operation": None,
                     "provenance": "classified", "write_outcome": "not_indicated"}
            log.write_text("MATRIX_DIAGNOSTIC=" + json.dumps(event) + "\n")
            subprocess.run([sys.executable, ROOT / "tests/lab/single-matrix-evidence.py", "finish",
                            root, path, "1", log], check=True, capture_output=True)
            self.assertEqual(json.loads(path.read_text())["diagnostics"], [event])

    def test_nfs40_requires_one_confirmed_claim(self):
        report = self.report()
        operations = report["operations"]
        claim = next(item for item in operations if item["operation"] == "nfs40.claim")
        operations.remove(claim)
        interrupted = {**claim, "status": "interrupted", "exit_code": None, "write_outcome": "unknown"}
        for attempts in ([], [interrupted], [interrupted, claim], [claim, claim],
                         [{**claim, "endpoints": []}], [{**claim, "write_outcome": "unknown"}]):
            with self.subTest(attempts=attempts), self.assertRaisesRegex(ValueError, "nfs40.claim"):
                self.validator.validate_report({**report, "operations": operations + attempts})

    def test_nfs40_claim_and_all_deletes_bound_actual_transfers(self):
        for operation, changes in (
            ("nfs40.claim", {"duration_ms": 1001}),
            ("nfs40.claim", {"started_at": None}),
            ("local__nfs40.copy", {"started_at": "2026-08-30T23:00:00Z"}),
            ("nfs40__local.preload", {"duration_ms": -1}),
            ("local__nfs40.readback", {"duration_ms": 2001}),
            ("nfs40.delete", {"started_at": "2026-08-30T22:00:00Z"}),
        ):
            with self.subTest(operation=operation, changes=changes):
                report = self.report()
                attempt = next(op for op in report["operations"] if op["operation"] == operation)
                attempt.update(changes)
                with self.assertRaisesRegex(ValueError, "nfs40"):
                    self.validator.validate_report(report)
        report = self.report()
        delete = next(op for op in report["operations"] if op["operation"] == "nfs40.delete")
        report["operations"].insert(0, {**delete, "status": "interrupted", "write_outcome": "unknown",
                                        "started_at": "2026-08-30T22:00:00Z"})
        with self.assertRaisesRegex(ValueError, "nfs40"):
            self.validator.validate_report(report)

    def test_nfs40_delete_retries_must_be_ordered_and_settled(self):
        report = self.report()
        attempts = report["operations"]
        delete = next(op for op in attempts if op["operation"] == "nfs40.delete")
        previous = {**delete, "status": "failed", "exit_code": 124, "write_outcome": "unknown", "cause": "Timeout",
                    "started_at": "2026-08-31T08:00:01+08:00", "diagnostics": []}
        attempts.insert(0, previous)
        self.validator.validate_report(report)
        for change in ({"started_at": "2026-08-31T00:00:05Z"}, {"duration_ms": 1001},
                       {"duration_ms": -1}, {"status": "running"}, {"exit_code": 0}):
            with self.subTest(change=change):
                attempts[0] = {**previous, **change}
                with self.assertRaisesRegex(ValueError, "nfs40"):
                    self.validator.validate_report(report)
        attempts[0] = {**previous, "status": "interrupted", "exit_code": None}
        for field in ("duration_ms", "diagnostics", "cause"):
            del attempts[0][field]
        self.validator.validate_report(report)
        delete["duration_ms"] = -1
        with self.assertRaisesRegex(ValueError, "nfs40"):
            self.validator.validate_report(report)

    def test_nfs40_interrupted_delete_must_keep_unknown_write_after_retry(self):
        report = self.report()
        attempts = report["operations"]
        delete = next(op for op in attempts if op["operation"] == "nfs40.delete")
        previous = {**delete, "status": "interrupted", "write_outcome": "unknown"}
        del previous["exit_code"], previous["duration_ms"], previous["diagnostics"]
        attempts.insert(0, previous)
        delete["started_at"] = "2026-08-31T00:03:00Z"
        for code, cause in ((None, None), (124, "Timeout"), (130, "Cancelled"), (137, "Killed"), (143, "Cancelled")):
            attempt = previous.copy()
            if code is not None:
                attempt.update(status="failed", exit_code=code, duration_ms=120001, cause=cause, diagnostics=[])
            attempts[0] = attempt
            self.validator.validate_report(report)
            for outcome in ("acknowledged", "not_indicated", None):
                with self.subTest(code=code, outcome=outcome):
                    attempt["write_outcome"] = outcome
                    with self.assertRaisesRegex(ValueError, "nfs40.delete"):
                        self.validator.validate_report(report)
        # 已结束的失败必须有明细字段，中断时可以没有。
        for outcome in ("unknown", "acknowledged", "not_indicated"):
            attempts[0] = dict(previous, status="failed", exit_code=1, duration_ms=100,
                               write_outcome=outcome, cause="unclassified")
            with self.assertRaisesRegex(ValueError, "nfs40.delete"):
                self.validator.validate_report(report)

    def test_nfs40_failed_delete_summary_matches_driver_evidence_across_retries(self):
        def event(phase, failure, outcome, cause=None):
            native = failure and phase in ("delete_scope", "disconnect")
            return {"phase": phase, "role": "destination", "endpoint": None,
                    "operation": None if native else "Namespace", "provenance": "classified" if native else "typed",
                    "class": failure, "cause": cause, "write_outcome": outcome}

        ack = event("delete_data", None, "acknowledged")
        conflict = event("delete_scope", "Conflict", "not_indicated")
        lost = event("delete_scope", "Connectivity", "unknown", "OutcomeUnknown")
        denied = event("delete_data", "PermissionDenied", "unknown")
        disconnected = event("disconnect", "Connectivity", "not_indicated")
        terminal = event("delete_data", "Connectivity", "unknown")
        removed = event("delete_scope", None, "acknowledged")
        report = self.report()
        attempts = report["operations"]
        delete = next(op for op in attempts if op["operation"] == "nfs40.delete")
        initial = dict(delete, status="running", write_outcome="unknown")
        attempts.insert(0, None)
        delete["started_at"] = "2026-08-31T00:03:00Z"
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            path, log = root / "nfs40.delete.0001.json", root / "private.log"
            exits = ((1, None), (2, None), (124, "Timeout"), (130, "Cancelled"), (137, "Killed"), (143, "Cancelled"))
            traces = (
                ([], "unknown", "unclassified"),
                ([conflict], "not_indicated", "Conflict"),
                ([ack], "acknowledged", "unclassified"),
                ([ack, conflict], "acknowledged", "Conflict"),
                ([ack, removed, disconnected], "acknowledged", "Connectivity"),
                ([removed, event("confirm_absence", "Connectivity", "not_indicated")], "acknowledged", "Connectivity"),
                ([ack, lost], "unknown", "Connectivity"),
                ([lost, disconnected], "unknown", "Connectivity"),
                ([denied, terminal], "unknown", "PermissionDenied"),
                ([terminal, denied], "unknown", "PermissionDenied"),
                ([terminal, denied, terminal], "unknown", "PermissionDenied"),
                ([denied, denied], "unknown", "PermissionDenied"),
                ([dict(terminal, operation="Traverse")], "unknown", "Connectivity"),
                ([dict(lost, phase="connect")], "unknown", "Connectivity"),
                ([dict(terminal, phase="connect", operation="Connect", provenance="unclassified",
                       write_outcome="not_indicated", **{"class": None})], "not_indicated", "unclassified"),
                ([event("observe_data", "Authentication", "not_indicated")], "not_indicated", "Authentication"),
            )
            for (code, forced), (events, normal, reason) in itertools.product(exits, traces):
                outcome, cause = ("unknown", forced) if forced else (normal, reason)
                with self.subTest(code=code, events=events):
                    path.write_text(json.dumps(dict(initial, started_ns=time.monotonic_ns())))
                    log.write_text("".join("MATRIX_DIAGNOSTIC=" + json.dumps(item) + "\n" for item in events))
                    subprocess.run([sys.executable, ROOT / "tests/lab/single-matrix-evidence.py", "finish",
                                    root, path, str(code), log], check=True, capture_output=True)
                    failed = json.loads(path.read_text())
                    self.assertEqual((failed["write_outcome"], failed["cause"]), (outcome, cause))
                    self.assertEqual(failed["diagnostics"], events)
                    attempts[0] = failed
                    # 卸载或复查失败时目录已删，下一次只确认缺失。
                    delete["diagnostics"] = [] if removed in events else [removed] if ack in events else [ack, removed]
                    self.validator.validate_report(report)
                    for wrong in ("unknown", "acknowledged", "not_indicated", "invalid", None):
                        if wrong != outcome:
                            attempts[0] = dict(failed, write_outcome=wrong)
                            with self.assertRaisesRegex(ValueError, "nfs40.delete"):
                                self.validator.validate_report(report)
                    for missing in ("cause", "write_outcome", "diagnostics"):
                        attempts[0] = failed.copy()
                        del attempts[0][missing]
                        with self.assertRaisesRegex(ValueError, "nfs40.delete"):
                            self.validator.validate_report(report)
                    attempts[0] = dict(failed, cause="Internal")
                    with self.assertRaisesRegex(ValueError, "nfs40.delete"):
                        self.validator.validate_report(report)

        for diagnostics, outcome, cause in (
            (None, "unknown", "unclassified"), ([None], "unknown", "unclassified"), ([{}], "unknown", "unclassified"),
            ([{**lost, "class": []}], "unknown", "unclassified"),
            ([dict(lost, write_outcome="acknowledged")], "acknowledged", "Connectivity"),
            ([dict(denied, write_outcome="not_indicated")], "not_indicated", "PermissionDenied"),
            ([dict(ack, endpoint="10.128.61.103"), conflict], "acknowledged", "Conflict"),
            ([dict(lost, role="source")], "unknown", "Connectivity"),
            ([dict(lost, phase="create_scope")], "unknown", "Connectivity"),
            ([dict(lost, endpoint="10.128.61.103")], "unknown", "Connectivity"),
            ([dict(lost, operation="Read", provenance="adapter_diagnostic", cause="smb_session_lost",
                   write_outcome="not_indicated")], "not_indicated", "Connectivity"),
            ([dict(lost, operation="Namespace")], "unknown", "Connectivity"),
            ([dict(denied, provenance="adapter_diagnostic")], "unknown", "PermissionDenied"),
            ([dict(denied, operation="Read")], "unknown", "PermissionDenied"),
            ([dict(denied, cause="ConnectionLost")], "unknown", "PermissionDenied"),
            ([dict(denied, extra="unexpected")], "unknown", "PermissionDenied"),
            ([dict(lost, phase="load_receipt")], "unknown", "Connectivity"),
            ([denied, denied, denied], "unknown", "PermissionDenied"),
            ([terminal, terminal, denied], "unknown", "PermissionDenied"),
            ([terminal, denied, terminal, denied], "unknown", "PermissionDenied"),
            ([ack, ack, conflict], "acknowledged", "Conflict"),
            ([removed, ack], "acknowledged", "unclassified"),
            ([ack, denied], "unknown", "PermissionDenied"),
            ([conflict, removed], "acknowledged", "Conflict"),
            ([removed, disconnected, disconnected], "acknowledged", "Connectivity"),
            ([disconnected, conflict], "not_indicated", "Connectivity"),
            *[([{k: value for k, value in denied.items() if k != field}], "unknown", "PermissionDenied")
              for field in denied],
        ):
            with self.subTest(diagnostics=diagnostics):
                attempts[0] = dict(initial, status="failed", exit_code=1, cause=cause,
                                   diagnostics=diagnostics, write_outcome=outcome)
                with self.assertRaisesRegex(ValueError, "nfs40.delete"):
                    self.validator.validate_report(report)

    def test_nfs40_retry_cannot_hide_impossible_terminal_events(self):
        report = self.report()
        delete = next(op for op in report["operations"] if op["operation"] == "nfs40.delete")
        cancelled = {"phase": "delete_data", "operation": None, "provenance": "classified", "class": "Cancelled",
                     "role": "destination", "endpoint": None, "cause": None, "write_outcome": "unknown"}
        entry = dict(cancelled, operation="Namespace", provenance="typed", **{"class": "Connectivity"})
        connect = dict(entry, phase="connect", operation="Connect", write_outcome="not_indicated")
        ack = namespace_event("delete_data")
        for events, cause, outcome, valid in (
            ([entry, cancelled], "Connectivity", "unknown", True),
            ([cancelled, cancelled], "Cancelled", "unknown", False),
            ([cancelled, entry], "Cancelled", "unknown", False),
            ([ack, dict(connect, operation=None, provenance="classified")], "Connectivity", "acknowledged", True),
            ([ack, connect], "Connectivity", "acknowledged", False),
        ):
            failed = dict(delete, started_at="2026-08-31T00:00:01Z", status="failed", exit_code=1,
                          diagnostics=events, cause=cause, write_outcome=outcome)
            delete["diagnostics"] = [namespace_event("delete_scope")]
            candidate = dict(report, operations=[failed, *report["operations"]])
            with self.subTest(events=events):
                if valid:
                    self.validator.validate_report(candidate)
                else:
                    with self.assertRaisesRegex(ValueError, "nfs40.delete"):
                        self.validator.validate_report(candidate)

    def test_nfs40_success_cannot_contradict_diagnostics(self):
        for name, phases, role, endpoint in (
            ("nfs40.claim", ["create_scope", "create_data"], "destination", None),
            ("nfs40.claim", ["create_parent", "create_scope", "create_data"], "destination", None),
            ("nfs40.delete", ["delete_data", "delete_scope"], "destination", None),
            ("nfs40.delete", ["delete_scope"], "destination", None),
            ("nfs40__cifs_fas2750.copy", ["create_cell"], "destination", "10.128.61.103"),
            ("cifs_fas2750__nfs40.copy", ["create_cell"], "source", "10.128.61.102"),
        ):
            report = self.report()
            op = next(item for item in report["operations"] if item["operation"] == name)
            del op["diagnostics"]
            with self.assertRaisesRegex(ValueError, name):
                self.validator.validate_report(report)
            op["diagnostics"] = []
            if name == "nfs40.delete":
                self.validator.validate_report(report)  # 重试时运行目录已不存在
            else:
                with self.assertRaisesRegex(ValueError, name):
                    self.validator.validate_report(report)
            op["diagnostics"] = [namespace_event(phase, role, endpoint) for phase in phases]
            self.validator.validate_report(report)
            original = op.copy()
            other_role = "source" if role == "destination" else "destination"
            other_endpoint = "10.128.61.102" if other_role == "source" else "10.128.61.103"
            for fault in ({"class": "PermissionDenied"}, {"cause": "OutcomeUnknown"},
                          {"write_outcome": "unknown"}, {"write_outcome": "changed_or_unknown"},
                          {"role": other_role}, {"endpoint": other_endpoint}, {"operation": "Read"},
                          {"role": other_role, "endpoint": other_endpoint}, {"provenance": "unclassified"}):
                with self.subTest(operation=name, fault=fault):
                    op["diagnostics"] = [*original["diagnostics"][:-1], {**original["diagnostics"][-1], **fault}]
                    with self.assertRaisesRegex(ValueError, name):
                        self.validator.validate_report(report)
            op["diagnostics"] = [dict(original["diagnostics"][0], phase="connect")]
            with self.assertRaisesRegex(ValueError, name):
                self.validator.validate_report(report)
            op.update(original, cause="Timeout")
            with self.assertRaisesRegex(ValueError, name):
                self.validator.validate_report(report)

    def test_nfs40_rejects_replayed_transfers_and_hidden_endpoints(self):
        for operation in ("local__nfs40.copy", "nfs40__local.preload", "local__nfs40.readback",
                          "local__local.copy", "local__nfs40.preload", "nfs40.delete"):
            with self.subTest(operation=operation):
                report = self.report()
                attempts = report["operations"]
                success = next(op for op in attempts if op["operation"] == operation)
                prior = {**success, "status": "failed", "exit_code": 124, "write_outcome": "unknown"}
                if "nfs40" not in prior:
                    prior.update(endpoints=["local:source", "nfs40:destination"],
                                 started_at="2026-08-31T00:00:05Z")
                elif operation == "nfs40.delete":
                    prior.update(endpoints=["local"], cause="Timeout", started_at="2026-08-31T00:00:01Z")
                attempts.insert(0, prior)
                with self.assertRaisesRegex(ValueError, "nfs40"):
                    self.validator.validate_report(report)

    def test_all_cell_attempts_follow_the_successful_predecessor(self):
        for cell in ("local__local", "local__cifs_fas2750", "cifs_fas2750__cifs_fas2750", "hdfs__s3_dxn"):
            # 预加载 0–100、复制 300–400、回读 600–700 ms。相邻边界允许相等。
            for phase, start in (("preload", "2026-08-30T23:59:59.900Z"),
                                 ("copy", "2026-08-31T00:00:00.100Z"),
                                 ("readback", "2026-08-31T00:00:00.400Z")):
                report = self.report()
                name = f"{cell}.{phase}"
                ops = report["operations"]
                success = next(op for op in ops if op["operation"] == name)
                failed = dict(success, started_at=start, status="failed", exit_code=124, cause="Timeout",
                              write_outcome="unknown", diagnostics=[])
                interrupted = dict(failed, status="interrupted", exit_code=None, cause=None)
                del interrupted["duration_ms"], interrupted["diagnostics"]
                for retry in (failed, interrupted):
                    with self.subTest(name=name, status=retry["status"]):
                        self.validator.validate_report(dict(report, operations=[retry, *ops]))
                invalid = [
                    dict(failed, duration_ms=301),
                    dict(failed, started_at="2026-08-31T00:00:00.750Z"),
                    dict(failed, exit_code=0),
                    dict(failed, cause="Cancelled"),
                    dict(failed, diagnostics=None),
                    dict(failed, endpoints=[]),
                    dict(failed, status="passed", exit_code=0, cause=None, write_outcome="acknowledged",
                         diagnostics=success["diagnostics"]),
                    dict(interrupted, write_outcome="acknowledged"),
                ]
                if phase != "preload":
                    invalid.extend((dict(failed, started_at="2026-08-31T00:00:00.050Z"),
                                    dict(interrupted, started_at="2026-08-30T23:59:59Z")))
                for first in invalid:
                    with self.subTest(name=name, first=first), self.assertRaisesRegex(ValueError, name):
                        self.validator.validate_report(dict(report, operations=[first, *ops]))

    def test_ordered_cell_phases_must_not_overlap(self):
        for cell in ("nfs40__nfs40", "local__nfs40", "nfs40__local", "local__local"):
            for phase, change in (
                ("copy", {"started_at": "2026-08-31T00:00:00.050Z"}),
                ("copy", {"duration_ms": 301}),
                ("readback", {"started_at": "2026-08-31T08:00:00.100+08:00"}),
            ):
                with self.subTest(cell=cell, phase=phase, change=change):
                    report = self.report()
                    op = next(op for op in report["operations"] if op["operation"] == f"{cell}.{phase}")
                    op.update(change)
                    with self.assertRaisesRegex(ValueError, cell):
                        self.validator.validate_report(report)

    def test_nfs40_only_bounds_phases_that_use_the_export(self):
        report = self.report()
        preload = next(op for op in report["operations"] if op["operation"] == "local__nfs40.preload")
        preload["started_at"] = "2026-08-30T23:00:00Z"
        self.validator.validate_report(report)

    def test_nfs40_identity_and_both_fingerprints_match_the_claim(self):
        for operation, field in (("nfs40.claim", "server"), ("nfs40.delete", "export"),
                                 ("local__nfs40.copy", "uid"), ("nfs40__local.preload", "gid")):
            with self.subTest(operation=operation):
                report = self.report()
                attempt = next(op for op in report["operations"] if op["operation"] == operation)
                attempt["nfs40"][field] = 0 if field in ("uid", "gid") else "other"
                with self.assertRaisesRegex(ValueError, "nfs40"):
                    self.validator.validate_report(report)
        for side in (0, 1):
            report = self.report()
            cell = next(c for c in report["cells"] if c["gate_id"] == "TS-SINGLE/nfs40__nfs40")
            parts = cell["environment_fingerprint"].split(" -> ")
            parts[side] = "dxn-nfs40/10.131.7.201/deepsync_nightly"
            cell["environment_fingerprint"] = " -> ".join(parts)
            with self.assertRaisesRegex(ValueError, "nfs40"):
                self.validator.validate_report(report)
        report = self.report()
        del report["nfs40"]
        with self.assertRaisesRegex(ValueError, "nfs40"):
            self.validator.validate_report(report)

    def test_nfs40_retries_preserve_confirmed_removals_across_failures(self):
        report = self.report()
        operations = report["operations"]
        success = next(op for op in operations if op["operation"] == "nfs40.delete")
        operations.remove(success)
        data, scope = success["diagnostics"]
        disconnect = dict(scope, phase="disconnect", operation=None, provenance="classified",
                          write_outcome="not_indicated", **{"class": "Connectivity"})
        failed = dict(success, status="failed", exit_code=1, cause="Connectivity",
                      diagnostics=[data, scope, disconnect])
        timeout = dict(success, status="failed", exit_code=124, write_outcome="unknown", cause="Timeout",
                       diagnostics=[], started_at="2026-08-31T00:00:03Z")
        retry = dict(success, started_at="2026-08-31T00:00:04Z")
        for prefix, allowed in (
            ([failed], [[]]),
            ([failed, timeout], [[]]),
            ([dict(failed, diagnostics=[scope, disconnect])], [[]]),
            ([dict(failed, diagnostics=[data], cause="unclassified"), timeout], [[], [scope]]),
            ([dict(timeout, diagnostics=[data, scope])], [[]]),
        ):
            for trace in ([], [scope], [data, scope]):
                candidate = dict(report, operations=operations + prefix + [dict(retry, diagnostics=trace)])
                with self.subTest(prefix=prefix, trace=trace):
                    if trace in allowed:
                        self.validator.validate_report(candidate)
                    else:
                        with self.assertRaisesRegex(ValueError, "nfs40.delete"):
                            self.validator.validate_report(candidate)

        # 中间失败也不能再次发起删除。连接和只读复查失败仍允许重试。
        for phase in ("connect", "observe_scope", "observe_data", "delete_data", "delete_scope"):
            event = dict(disconnect, phase=phase, provenance="typed", operation="Namespace")
            if phase == "connect":
                event["operation"] = "Connect"
            if phase == "delete_scope":
                event.update(operation=None, provenance="classified")
            if phase == "delete_data":
                event["write_outcome"] = "unknown"
            middle = dict(timeout, diagnostics=[event])
            candidate = dict(report, operations=operations + [failed, middle, dict(retry, diagnostics=[])])
            with self.subTest(phase=phase):
                if phase in ("connect", "observe_scope"):
                    self.validator.validate_report(candidate)
                else:
                    with self.assertRaisesRegex(ValueError, "nfs40.delete"):
                        self.validator.validate_report(candidate)

        # 只读复查可能在连接后端时失败。原生挂载发生在目录仍存在时。
        for phase, error, allowed in (
            ("connect", "Connectivity", False),
            ("observe_scope", "Connectivity", False),
            ("observe_scope", "Conflict", True),
            ("load_receipt", "Internal", True),
        ):
            event = dict(disconnect, phase=phase, **{"class": error})
            middle = dict(timeout, diagnostics=[event])
            candidate = dict(report, operations=operations + [failed, middle, dict(retry, diagnostics=[])])
            with self.subTest(native=phase, error=error):
                if allowed:
                    self.validator.validate_report(candidate)
                else:
                    with self.assertRaisesRegex(ValueError, "nfs40.delete"):
                        self.validator.validate_report(candidate)

    def test_nfs40_confirmed_delete_is_terminal(self):
        report = self.report()
        attempts = report["operations"]
        success = next(op for op in attempts if op["operation"] == "nfs40.delete")
        failed = dict(success, started_at="2026-08-31T00:00:03Z", status="failed", exit_code=124,
                      cause="Timeout", write_outcome="unknown", diagnostics=[])
        again = dict(success, started_at="2026-08-31T00:00:04Z")
        for extra in ([again], [dict(again, diagnostics=[])], [failed, again]):
            with self.subTest(extra=extra), self.assertRaisesRegex(ValueError, "nfs40.delete"):
                self.validator.validate_report(dict(report, operations=attempts + extra))
        attempts.remove(success)
        self.validator.validate_report(dict(report, operations=attempts + [failed, dict(again, diagnostics=[])]))

    def test_latest_operation_attempt_must_support_the_cleanup_summary(self):
        for operation in ("cifs.delete.source", "hdfs.delete", "dxn.recheck", "dxn.verify"):
            with self.subTest(operation=operation):
                report = self.report()
                success = next(item for item in report["operations"] if item["operation"] == operation)
                report["operations"].remove(success)
                failed = {**success, "status": "failed", "exit_code": 124, "write_outcome": "unknown",
                          "cause": "Timeout", "diagnostics": []}
                report["operations"].append(failed)
                with self.assertRaisesRegex(ValueError, operation):
                    self.validator.validate_report(report)
                if operation == "cifs.delete.source":
                    success = {**success, "write_outcome": "not_indicated", "started_at": "2026-08-31T00:00:05Z"}
                report["operations"].append(dict(success))
                self.validator.validate_report(report)

    def test_cleanup_summary_requires_operation_evidence_with_a_known_outcome(self):
        for replacement in (None, {"write_outcome": "unknown"}, {"exit_code": 1}, {"status": "interrupted"}):
            with self.subTest(replacement=replacement):
                report = self.report()
                success = report["operations"].pop()
                if replacement is not None:
                    report["operations"].append({**success, **replacement})
                with self.assertRaisesRegex(ValueError, "cifs.delete.destination"):
                    self.validator.validate_report(report)

    def test_failed_cleanup_rejects_an_otherwise_passing_matrix(self):
        report = self.report()
        report["cleanup"]["hdfs"] = "failed"
        with self.assertRaisesRegex(ValueError, "cleanup must pass"):
            self.validator.validate_report(report)

    def test_failed_cifs_cleanup_rejects_full_matrix(self):
        report = self.report()
        report["cleanup"]["cifs"] = "failed"
        with self.assertRaisesRegex(ValueError, "cleanup must pass"):
            self.validator.validate_report(report)

    def test_full_gate_requires_verified_scope_and_both_cleanup_roles(self):
        for key, value, message in (
            ("scope", "../peer", "scope must identify this matrix run"),
            ("setup", "verify_failed", "ownership verification and cleanup"),
            ("cleanup", {"source": "passed", "destination": "failed"}, "cleanup on both endpoints"),
        ):
            with self.subTest(key=key):
                report = self.report()
                report["cifs"][key] = value
                with self.assertRaisesRegex(ValueError, message):
                    self.validator.validate_report(report)

    def test_dirty_source_cannot_claim_an_exact_commit(self):
        report = self.report()
        report["source_state"] = "dirty"
        with self.assertRaisesRegex(ValueError, "clean source"):
            self.validator.validate_report(report)

    def test_cancelled_64_cell_report_is_rejected_even_if_cleanup_passes(self):
        report = self.report()
        report["status"] = "cancelled"
        with self.assertRaisesRegex(ValueError, "must be completed"):
            self.validator.validate_report(report)

    def test_passing_cell_without_matching_readback_is_rejected(self):
        report = self.report()
        report["cells"][0]["readback_sha256"] = "e" * 64
        with self.assertRaisesRegex(ValueError, "matching fixture and readback"):
            self.validator.validate_report(report)

    def test_duplicate_pair_is_rejected(self):
        report = self.report()
        report["cells"][-1] = dict(report["cells"][0])
        with self.assertRaisesRegex(ValueError, "complete ordered profile product"):
            self.validator.validate_report(report)

    def test_missing_exact_dependency_commit_is_rejected(self):
        report = self.report()
        report["dependency_commits"]["data-mover-rs"] = "moving-main"
        with self.assertRaisesRegex(ValueError, "exact commit"):
            self.validator.validate_report(report)

    def test_explicit_cifs_deferral_allows_only_the_non_cifs_product(self):
        report = self.report()
        active_profiles = [profile for profile in self.profiles if profile != "cifs_fas2750"]
        report["profiles"] = active_profiles
        report["deferred_profiles"] = ["cifs_fas2750"]
        report["cleanup"]["cifs"] = "not_attempted"
        cifs_operations = [
            item for item in report["operations"]
            if item["operation"].startswith("cifs.") or "cifs_fas2750" in item["operation"]
        ]
        report["operations"] = [item for item in report["operations"] if item not in cifs_operations]
        report["cifs"] = {
            "scope": None,
            "run_id": None,
            "setup": "not_attempted",
            "cleanup": {"source": "not_attempted", "destination": "not_attempted"},
        }
        report["cells"] = [
            cell
            for cell in report["cells"]
            if cell["source_profile"] in active_profiles and cell["destination_profile"] in active_profiles
        ]
        self.validator.validate_report(report)
        cell = report["cells"][0]
        for field, value in (("source_cifs_share", "ds_fork_ci"), ("destination_cifs_share", None),
                             ("environment_fingerprint", "lab/local -> fas2750/10.128.61.102+10.128.61.103/ds_fork_ci")):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "CIFS"):
                self.validator.validate_report({**report, "cells": [{**cell, field: value}, *report["cells"][1:]]})
        report["operations"].append(cifs_operations[0])
        with self.assertRaisesRegex(ValueError, "deferred CIFS"):
            self.validator.validate_report(report)

    def test_subset_without_explicit_cifs_deferral_is_rejected(self):
        report = self.report()
        active_profiles = [profile for profile in self.profiles if profile != "cifs_fas2750"]
        report["profiles"] = active_profiles
        report["cells"] = [
            cell
            for cell in report["cells"]
            if cell["source_profile"] in active_profiles and cell["destination_profile"] in active_profiles
        ]
        with self.assertRaisesRegex(ValueError, "explicit deferred profile"):
            self.validator.validate_report(report)

    def test_validator_cli_reports_explicit_cifs_deferral(self):
        report = self.report()
        report["operations"] = [
            item for item in report["operations"]
            if not item["operation"].startswith("cifs.") and "cifs_fas2750" not in item["operation"]
        ]
        report["cleanup"]["cifs"] = "not_attempted"
        report["cifs"] = {
            "scope": None,
            "run_id": None,
            "setup": "not_attempted",
            "cleanup": {"source": "not_attempted", "destination": "not_attempted"},
        }
        active_profiles = [profile for profile in self.profiles if profile != "cifs_fas2750"]
        report["profiles"] = active_profiles
        report["deferred_profiles"] = ["cifs_fas2750"]
        report["cells"] = [
            cell
            for cell in report["cells"]
            if cell["source_profile"] in active_profiles and cell["destination_profile"] in active_profiles
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "report.json"
            path.write_text(json.dumps(report), encoding="utf-8")
            result = subprocess.run(
                [sys.executable, str(VALIDATOR_PATH), str(path)],
                check=True,
                capture_output=True,
                text=True,
            )
        self.assertIn("7 profiles, 49 independent cells, deferred=cifs_fas2750", result.stdout)

    def test_each_cell_requires_independent_artifact_identity(self):
        report = self.report()
        report["cells"][1]["artifact_links"] = report["cells"][0]["artifact_links"]
        with self.assertRaisesRegex(ValueError, "artifact identity"):
            self.validator.validate_report(report)

    def test_runner_and_nightly_own_the_eight_profile_gate(self):
        runner = (ROOT / "tests" / "lab" / "run-single-process-matrix.sh").read_text(encoding="utf-8")
        workflow = (ROOT / ".github" / "workflows" / "nightly.yml").read_text(encoding="utf-8")
        release = (ROOT / ".github" / "workflows" / "release-validation.yml").read_text(encoding="utf-8")
        self.assertIn("profiles=(local nfs3 nfs40 nfs41 cifs_fas2750 s3_standard s3_dxn hdfs)", runner)
        self.assertIn("run-single-process-matrix.sh", LIFECYCLE_PATH.read_text())
        self.assertNotIn("continue-on-error", workflow)
        self.assertNotIn("run_deepsync sync", runner)
        self.assertNotIn("run_deepsync integrity-check", runner)
        self.assertIn("single_process_matrix", runner)
        self.assertNotIn("deepsync rm", runner)
        self.assertIn('if [[ "$source" == "local" ]]; then', runner)
        self.assertIn('mkdir -p "$source_root"', runner)
        self.assertIn('if [[ "$destination" == "local" ]]; then', runner)
        self.assertIn('mkdir -p "$destination_root"', runner)
        self.assertIn('nfs3|nfs40|nfs41)', runner)
        self.assertIn("path=\"${root%%\\?*}\"", runner)
        self.assertIn("printf '%s/%s/%s?%s'", runner)
        self.assertIn("TS_SINGLE_DEFER_CIFS", runner)
        self.assertIn("deferred_profiles", runner)
        self.assertIn("TS-SINGLE 64-cell matrix", release)
        self.assertIn('TS_SINGLE_DEFER_CIFS: "false"', release)
        self.assertIn("TS-SINGLE 64-cell matrix", workflow)
        self.assertEqual(workflow.count("MATRIX_CIFS_SHARE: ${{ github.repository == 'charkywj/deepsync-rs' && 'ds_fork_ci' || 'deepsync_nightly' }}"), 1)
        share_binding = "LAB_CIFS_NIGHTLY_SHARE: ${{ env.MATRIX_CIFS_SHARE }}"
        self.assertNotIn("LAB_CIFS_NIGHTLY_SHARE:", workflow[:workflow.index("id: single_matrix")])
        self.assertIn(share_binding, workflow[workflow.index("id: single_matrix"):workflow.index("id: reconcile_matrix")])
        self.assertIn(share_binding, workflow[workflow.index("id: reconcile_matrix"):])
        self.assertIn('TS_SINGLE_DEFER_CIFS: "false"', workflow)
        self.assertNotIn("/var/lib/data-mover-lab/", release)
        for workflow_text in (workflow, release):
            matrix = workflow_text.index("id: single_matrix")
            reconcile = workflow_text.index("id: reconcile_matrix", matrix)
            finalize = workflow_text.index("--report-only", reconcile)
            upload = workflow_text.index("Upload TS-SINGLE matrix evidence", finalize)
            self.assertIn("if: ${{ always()", workflow_text[:matrix])
            self.assertIn(f'/tmp/terrasync-lab-tests.lock tests/lab/{LIFECYCLE_PATH.name}', workflow_text[matrix:reconcile])
            self.assertIn('"$RUN_ID" --hdfs-tunnel', workflow_text[matrix:reconcile])
            self.assertIn("always()", workflow_text[reconcile:finalize])
            for step in (reconcile, workflow_text.index("Finalize interrupted TS-SINGLE evidence", reconcile), upload):
                condition = workflow_text[step:].split("        if:", 1)[1].split("}}", 1)[0]
                self.assertIn("steps.single_matrix.outputs.state_created == 'true'", condition)
            self.assertIn("steps.single_matrix.outputs.reconciled != 'true'", workflow_text[reconcile:finalize])
            self.assertIn('"$RUN_ID" --hdfs-tunnel', workflow_text[reconcile:finalize])
            self.assertNotIn("--hdfs-tunnel", workflow_text[finalize:upload])
            self.assertEqual(workflow_text[reconcile:upload].count("steps.single_matrix.outputs.producer_outcome"), 2)
            self.assertEqual(workflow_text[reconcile:upload].count("steps.single_matrix.outputs.finalizer_outcome"), 2)
            self.assertEqual(workflow_text[reconcile:upload].count("LIFECYCLE_OUTCOME: ${{ steps.single_matrix.outcome }}"), 2)
            self.assertEqual(workflow_text[reconcile:upload].count("TS_SINGLE_WORKFLOW_CANCELLED: ${{ job.status == 'cancelled' }}"), 2)
            self.assertIn("always()", workflow_text[upload:])
            self.assertIn("~/.local/state/deepsync-single-matrix/", workflow_text[upload:])
        for secret in ("LAB_CIFS_NIGHTLY_USERNAME", "LAB_CIFS_NIGHTLY_PASSWORD",
                       "LAB_DXN_NIGHTLY_ACCESS_KEY", "LAB_DXN_NIGHTLY_SECRET_KEY"):
            self.assertIn(f"${{{{ secrets.{secret} }}}}", workflow)
            self.assertIn(f"${{{{ secrets.{secret} }}}}", release)
        self.assertTrue(VALIDATOR_PATH.stat().st_mode & 0o111)
        self.assertTrue((ROOT / "tests" / "lab" / "run-single-process-matrix.sh").stat().st_mode & 0o111)

    def test_release_ref_preflight_rejects_legacy_producer_before_lab_setup(self):
        release = (ROOT / ".github" / "workflows" / "release-validation.yml").read_text()
        start = release.index("      - name: Verify release ref supports the matrix lifecycle")
        end = release.index("\n      - ", start + 1)
        self.assertLess(end, release.index("tests/lab/health-check.sh"))
        self.assertIn("ref: ${{ inputs.ref || github.sha }}", release[:start])
        self.assertIn("github.ref == 'refs/heads/main'", release[:start])
        command = textwrap.dedent(release[start:end].partition("        run: |\n")[2])
        with tempfile.TemporaryDirectory() as directory:
            lab = pathlib.Path(directory) / "tests" / "lab"
            lab.mkdir(parents=True)
            for filename in (
                "run-single-process-matrix.sh", "with-hdfs-tunnel.sh", "reconcile-single-process-matrix.sh",
                "single-matrix-evidence.py", "single-process-matrix-common.sh", "common.sh",
                "run-s3-complete.sh", "s3_complete.py",
                LIFECYCLE_PATH.name, VALIDATOR_PATH.name, OPERATION_PATH.name,
            ):
                shutil.copy2(ROOT / "tests/lab" / filename, lab)
            subprocess.run(["bash", "-ec", command], cwd=directory, check=True)
            # 旧版 v4 既可能缺少时序校验，也可能接受缺失或跨协议的诊断。
            scripts = ("run-single-process-matrix.sh", "reconcile-single-process-matrix.sh",
                       "single-matrix-evidence.py", "single-process-matrix-common.sh", VALIDATOR_PATH.name)
            marker = "# TS-SINGLE matrix report v4"
            legacy_markers = [marker, *(f"{marker}, checks v{n}" for n in range(2, 9))]
            for name, legacy in itertools.product(scripts, legacy_markers):
                with self.subTest(script=name, legacy=legacy):
                    script = lab / name
                    current = (ROOT / "tests/lab" / name).read_text()
                    contract = next(line for line in current.splitlines() if line.startswith(marker))
                    script.write_text(current.replace(contract, legacy))
                    result = subprocess.run(["bash", "-ec", command], cwd=directory, capture_output=True)
                    script.write_text(current)
                    self.assertEqual(result.returncode, 2)
            # 旧版脚本即使齐全，v6 仍可能产出 terrasync 二进制和证据目录。
            lifecycle = lab / LIFECYCLE_PATH.name
            lifecycle.write_text(lifecycle.read_text().replace("lifecycle contract v7", "lifecycle contract v6"))
            result = subprocess.run(["bash", "-ec", command], cwd=directory, capture_output=True)
            self.assertEqual(result.returncode, 2)
            shutil.copy2(LIFECYCLE_PATH, lifecycle)
            for script in lab.iterdir():
                with self.subTest(missing=script.name):
                    script.unlink()
                    result = subprocess.run(["bash", "-ec", command], check=False, cwd=directory, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 2)
                    shutil.copy2(ROOT / "tests/lab" / script.name, lab)
            for name in (LIFECYCLE_PATH.name, "with-hdfs-tunnel.sh", "run-single-process-matrix.sh",
                         "single-matrix-evidence.py", VALIDATOR_PATH.name):
                with self.subTest(obsolete=name):
                    (lab / name).write_text("# obsolete")
                    result = subprocess.run(["bash", "-ec", command], check=False, cwd=directory, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 2)
                    shutil.copy2(ROOT / "tests/lab" / name, lab)

    @unittest.skipUnless(sys.platform.startswith("linux"), "lab locking uses Linux flock")
    def test_producer_and_reconciler_share_the_lock_and_preserve_producer_status(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            lifecycle = pathlib.Path(shutil.copy2(LIFECYCLE_PATH, root))
            producer = root / "run-single-process-matrix.sh"
            reconcile = root / "reconcile-single-process-matrix.sh"
            producer.write_text('#!/bin/bash\necho "$1" > "$TS_SINGLE_CLAIM_FILE"\nexit "$PRODUCER_STATUS"\n')
            reconcile.write_text(textwrap.dedent('''\
                #!/bin/bash
                if flock --nonblock "$LOCK_FILE" true; then exit 10; fi
                printf '%s\\n' "$*" >> "$EVENTS"
                if [[ "$2" == --report-only ]]; then exit "$PUBLISH_STATUS"; fi
                exit "$FINALIZER_STATUS"
            '''))
            for script in (producer, reconcile):
                script.chmod(0o700)
            lock, events, output = (root / name for name in ("lock", "events", "output"))
            for code, finalizer_status, publish_status in ((0, 0, 0), (7, 0, 0), (0, 9, 0), (7, 9, 0), (0, 143, 0), (0, 0, 8)):
                outcome = "failure" if code else "success"
                finalizer_outcome = {0: "success", 143: "cancelled"}.get(finalizer_status, "failure")
                env = {
                    **os.environ,
                    "LOCK_FILE": str(lock),
                    "EVENTS": str(events),
                    "GITHUB_OUTPUT": str(output),
                    "PRODUCER_STATUS": str(code),
                    "FINALIZER_STATUS": str(finalizer_status),
                    "PUBLISH_STATUS": str(publish_status),
                }
                result = subprocess.run(
                    ["flock", "--no-fork", str(lock), str(lifecycle), "release-fixture", "--direct"],
                    check=False, env=env,
                    timeout=10,
                )
                self.assertEqual(result.returncode, code or finalizer_status or publish_status)
                self.assertEqual(events.read_text().splitlines()[-2:], [
                    f"release-fixture --direct {outcome}", f"release-fixture --report-only {outcome}  {finalizer_outcome}",
                ])
                expected = [f"producer_outcome={outcome}", f"finalizer_outcome={finalizer_outcome}"]
                if finalizer_status == publish_status == 0:
                    expected.append("reconciled=true")
                self.assertEqual(output.read_text().splitlines()[-len(expected):], expected)

    def write_run_fixture(self, directory, producer, *, local_identity=False):
        state = pathlib.Path(directory) / "nightly-fixture"
        evidence = state / "evidence"
        evidence.mkdir(parents=True)
        report = self.report()
        if local_identity:
            # 恢复时 begin 记录当前进程身份。合法对照不能因 UID/GID 不符而失败。
            for record in (report, *report["operations"]):
                if "nfs40" in record:
                    record["nfs40"].update(uid=os.geteuid(), gid=os.getegid())
        run = {key: report[key] for key in ("schema_version", "nfs40", "phases", "repository", "exact_commit", "dependency_commits", "source_state", "run_id", "mode")}
        run.update(run_id="nightly-fixture", profiles=self.profiles, deferred_profiles=[], producer=producer, touched=["hdfs", "dxn"])
        (state / "run.json").write_text(json.dumps(run))
        receipt = {"run_id": run["run_id"], "scope": "fixture", "share": report["cifs"]["share"]}
        (state / "cifs-receipt.json").write_text(json.dumps(receipt))
        for cell in report["cells"]:
            (evidence / f'{cell["source_profile"]}__{cell["destination_profile"]}.json').write_text(json.dumps(cell))
        for operation in report["operations"]:
            (evidence / f'{operation["operation"]}.0001.json').write_text(json.dumps(operation))
        return state

    @unittest.skipUnless(sys.platform.startswith("linux"), "lab locking uses Linux flock")
    def test_duplicate_lifecycle_preserves_completed_run(self):
        with tempfile.TemporaryDirectory() as directory:
            state = self.write_run_fixture(directory, "finished")
            output = pathlib.Path(directory) / "workflow-output"
            output.touch()
            env = {**os.environ, "TS_SINGLE_STATE_ROOT": directory, "GITHUB_OUTPUT": str(output)}
            subprocess.run(
                [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), state.name, "--report-only",
                 "success", "success", "success"],
                env=env, check=True, capture_output=True, timeout=15,
            )
            report = state / "evidence" / "matrix.json"
            self.validator.validate(report)
            (state / "driver").write_bytes(b"retained driver")
            (state / "run.lock").write_bytes(b"previous lock")

            def snapshot():
                return {p.relative_to(state): p.read_bytes() if p.is_file() else None for p in state.rglob("*")}

            before = snapshot()
            result = subprocess.run(
                [str(LIFECYCLE_PATH), state.name], check=False, env=env, capture_output=True, text=True, timeout=15,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(json.loads(report.read_bytes())["status"], "completed")
            self.assertEqual(snapshot(), before)
            self.assertNotIn("state_created=true", output.read_text())
            self.assertNotIn("reconciled=true", output.read_text())

    def test_report_only_publishes_only_the_allowed_receipt_share(self):
        with tempfile.TemporaryDirectory() as directory:
            state = self.write_run_fixture(directory, "finished")
            receipt = state / "cifs-receipt.json"
            env = {**os.environ, "TS_SINGLE_STATE_ROOT": directory, "LAB_CIFS_NIGHTLY_SHARE": "ds_fork_ci"}
            for share in ("deepsync_nightly", "private-value", None):
                with self.subTest(share=share):
                    receipt.write_text(json.dumps({"run_id": state.name, "scope": "fixture", "share": share}))
                    subprocess.run(
                        [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), state.name,
                         "--report-only", "success"], check=True, env=env, capture_output=True, timeout=15,
                    )
                    data = (state / "evidence/matrix.json").read_text()
                    self.assertNotIn("private-value", data)
                    report = json.loads(data)
                    if share == "deepsync_nightly":
                        self.validator.validate_report(report)
                    else:
                        self.assertNotIn("share", report["cifs"])
                        self.assertEqual(report["status"], "failed")

    def test_recovery_reports_producer_and_lifecycle_outcomes_separately(self):
        for mode in ("--direct", "--report-only"):
            for producer, producer_outcome, lifecycle_outcome, finalizer, expected in (
                ("finished", "success", "failure", "", "failed"),
                ("finished", "success", "", "failure", "failed"),
                ("finished", "success", "success", "cancelled", "cancelled"),
                ("finished", "success", "success", "", "completed"),
                ("finished", "failure", "failure", "", "incomplete"),
                ("failed", "failure", "failure", "", "incomplete"),
                ("running", "failure", "failure", "", "incomplete"),
                ("finished", "success", "cancelled", "", "cancelled"),
                ("cancelled", "success", "success", "", "cancelled"),
                ("cancelled", "failure", "failure", "", "failed"),
            ):
                with self.subTest(mode=mode, producer=producer, lifecycle=lifecycle_outcome), tempfile.TemporaryDirectory() as directory:
                    state = self.write_run_fixture(directory, producer)
                    evidence = state / "evidence"
                    if producer_outcome == "success" and lifecycle_outcome == "failure":
                        unreadable_attempt = evidence / "cifs.delete.source.0002.json"
                        unreadable_attempt.write_text("{")
                        initial = subprocess.run(
                            [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), "nightly-fixture", "--direct", "success", "failure"],
                            check=False, env={**os.environ, "TS_SINGLE_STATE_ROOT": directory},
                            capture_output=True, text=True, timeout=15,
                        )
                        self.assertNotEqual(initial.returncode, 0, initial.stderr)
                        self.assertNotIn("Traceback", initial.stderr)
                        self.assertIn("CIFS cleanup blocked", initial.stderr)
                        self.assertEqual(json.loads((evidence / "matrix.json").read_text())["cleanup"]["cifs"], "failed")
                        self.assertEqual(json.loads((state / "run.json").read_text())["lifecycle_outcome"], "failure")
                        unreadable_attempt.unlink()
                    result = subprocess.run(
                        [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), "nightly-fixture", mode,
                         producer_outcome, lifecycle_outcome, finalizer],
                        check=False, env={**os.environ, "TS_SINGLE_STATE_ROOT": directory}, capture_output=True, text=True, timeout=15,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    published = json.loads((evidence / "matrix.json").read_text())
                    self.assertEqual(published["status"], expected)
                    self.assertEqual(published["producer_outcome"], producer_outcome)
                    self.assertEqual(published.get("lifecycle_outcome", ""), lifecycle_outcome)
                    if finalizer:
                        self.assertEqual(published["initial_finalizer_outcome"], finalizer)
                    else:
                        self.assertNotIn("initial_finalizer_outcome", published)
                    if expected == "failed":
                        self.assertEqual(published["cleanup"], {"nfs40": "passed", "hdfs": "passed", "s3_dxn": "passed", "cifs": "passed"})
                    omitted = subprocess.run(
                        [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), "nightly-fixture", "--report-only", "success"],
                        check=False, env={**os.environ, "TS_SINGLE_STATE_ROOT": directory}, capture_output=True, text=True, timeout=15,
                    )
                    self.assertEqual(omitted.returncode, 0, omitted.stderr)
                    self.assertEqual(json.loads((evidence / "matrix.json").read_text())["status"], expected)
                    retry = subprocess.run(
                        [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), "nightly-fixture", "--report-only",
                         "success", "success", "success"],
                        check=False, env={**os.environ, "TS_SINGLE_STATE_ROOT": directory}, capture_output=True, text=True, timeout=15,
                    )
                    self.assertEqual(retry.returncode, 0, retry.stderr)
                    retried = json.loads((evidence / "matrix.json").read_text())
                    self.assertEqual(retried["status"], expected)
                    for field in ("producer_outcome", "lifecycle_outcome", "initial_finalizer_outcome"):
                        if field in published:
                            self.assertEqual(retried[field], published[field])
                    if producer_outcome == "success" and lifecycle_outcome == "failure":
                        # Actions cancellation is independent of the original lifecycle step result.
                        cancelled = subprocess.run(
                            [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), "nightly-fixture", mode, "", "failure", ""],
                            check=False, env={**os.environ, "TS_SINGLE_STATE_ROOT": directory, "TS_SINGLE_WORKFLOW_CANCELLED": "true"},
                            capture_output=True, text=True, timeout=15,
                        )
                        self.assertEqual(cancelled.returncode, 0, cancelled.stderr)
                        report = json.loads((evidence / "matrix.json").read_text())
                        self.assertEqual(report["status"], "cancelled")
                        self.assertEqual(report["producer_outcome"], "success")
                        self.assertEqual(report["lifecycle_outcome"], "failure")

    def test_cell_evidence_tracks_current_shares_and_bucket(self):
        lab = ROOT / "tests/lab"
        spec = importlib.util.spec_from_file_location("matrix_evidence", lab / "single-matrix-evidence.py")
        evidence = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(evidence)
        env = {
            "LAB_SOURCE_DATA": "src", "LAB_DEST_DATA": "dst",
            "LAB_NFS40_DATA": "dxn", "LAB_NFS40_EXPORT": "/isolated",
            "LAB_DXN_S3_ENDPOINT": "http://dxn:8184", "LAB_DXN_S3_BUCKET": "private-bucket",
            "LAB_HDFS_FINGERPRINT": "test-route", "LAB_DXN_S3_SECRET_KEY": "do-not-report",
        }
        driver = (ROOT / "crates/app/examples/single_process_matrix/cifs.rs").read_text()
        for key, value in zip(("Source", "Destination"), evidence.CIFS_SERVERS, strict=True):
            self.assertIn(f'Self::{key} => "{value}"', driver)
        self.assertIn(f'const SHARE: &str = "{evidence.CIFS_SHARE}"', driver)
        self.assertIn("share: String", driver)
        self.assertIn("owned.share != share", driver)
        self.assertEqual(evidence.fingerprint("cifs_fas2750", env), "fas2750/10.128.61.102+10.128.61.103/deepsync_nightly")
        env["LAB_CIFS_NIGHTLY_SHARE"] = "ds_fork_ci"
        self.assertEqual(evidence.fingerprint("cifs_fas2750", env), "fas2750/10.128.61.102+10.128.61.103/ds_fork_ci")
        env["LAB_CIFS_NIGHTLY_SHARE"] = "unrelated"
        with self.assertRaises(ValueError):
            evidence.fingerprint("cifs_fas2750", env)
        if sys.platform.startswith("linux"):
            self.assertEqual(evidence.nfs40_identity(env), {
                "server": "dxn", "export": "/isolated", "uid": os.geteuid(), "gid": os.getegid(),
            })
            with self.assertRaisesRegex(ValueError, "invalid nfs40"):
                evidence.nfs40_identity({**env, "LAB_NFS40_EXPORT": "/isolated?token=private"})
        self.assertEqual(evidence.fingerprint("nfs40", env), "dxn-nfs40/dxn/isolated")
        self.assertEqual(evidence.fingerprint("s3_dxn", env), "shared-real-dxn/http://dxn:8184/private-bucket")
        self.assertEqual(evidence.fingerprint("hdfs", env), "test-route")
        for name in ("nfs3", "nfs41", "s3_standard"):
            self.assertIn("src-to-dst", evidence.fingerprint(name, env))

    def test_run_id_is_cleanable_before_matrix_setup(self):
        for run, expected in (("nightly-a..b", 2), ("release-../peer", 2),
                              ("nightly-123-1", 0), ("release-a.b", 0)):
            with self.subTest(run=run):
                result = subprocess.run(
                    ["bash", "-ec", 'source tests/lab/single-process-matrix-common.sh; matrix_paths "$1"', "_", run],
                    cwd=ROOT, capture_output=True, text=True, check=False,
                )
                self.assertEqual(result.returncode, expected, result.stderr)
                report = self.report()
                report["run_id"] = report["cifs"]["run_id"] = run
                if expected:
                    with self.assertRaisesRegex(ValueError, "run_id"):
                        self.validator.validate_report(report)
                else:
                    self.validator.validate_report(report)

    def test_other_lab_commands_keep_the_original_run_id_rules(self):
        for name in ("prepare-run", "run-e2e", "run-s3-complete", "run-hdfs-e2e"):
            script = ROOT / f"tests/lab/{name}.sh"
            lines = script.read_text().splitlines()
            # 只执行公共函数加载和参数校验，禁止连接实验室。
            admission = [line for line in lines if line.startswith(("source ", "validate_run_id "))]
            self.assertEqual(len(admission), 2)
            for run_id, expected in (("nightly-a..b", 0), ("release-../peer", 2)):
                with self.subTest(script=name, run=run_id):
                    result = subprocess.run(["bash", "-ec", "\n".join(admission), str(script), run_id],
                                            env={**os.environ, "run_id": run_id}, capture_output=True)
                    self.assertEqual(result.returncode, expected, result.stderr)

    def test_outer_cleanup_accepts_existing_dotted_id_but_not_paths(self):
        # 只运行参数校验，不执行真实数据库或远端清理。
        script = ROOT / "tests/lab/cleanup-run.sh"
        admission, marker, _ = script.read_text().partition("database_name=")
        self.assertTrue(marker)
        for run_id, expected in (("nightly-a..b", 0), ("release-../peer", 2)):
            result = subprocess.run(["bash", "-c", admission, str(script), run_id], capture_output=True)
            self.assertEqual(result.returncode, expected, result.stderr)

    def test_completed_v3_recovery_preserves_original_verdict(self):
        with tempfile.TemporaryDirectory() as directory:
            state = self.write_run_fixture(directory, "finished")
            evidence = state / "evidence"
            run = json.loads((state / "run.json").read_text())
            run.update(schema_version=3, producer_outcome="success")
            run.pop("nfs40", None)
            (state / "run.json").write_text(json.dumps(run))
            (state / "cifs-receipt.json").write_text(json.dumps({"run_id": state.name, "scope": "fixture"}))
            for path in evidence.glob("*.json"):
                if path.name.startswith("nfs40."):
                    path.unlink()
                    continue
                entry = json.loads(path.read_text())
                if path.name.startswith("cifs."):
                    entry.pop("endpoints", None)
                for field in ("source_cifs_share", "destination_cifs_share", "nfs40"):
                    entry.pop(field, None)
                path.write_text(json.dumps(entry))
            for mode in ("--report-only", "--direct"):
                with self.subTest(mode=mode):
                    result = subprocess.run(
                        [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), state.name, mode],
                        env={**os.environ, "TS_SINGLE_STATE_ROOT": directory}, capture_output=True, timeout=15,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    report = json.loads((evidence / "matrix.json").read_text())
                    self.assertEqual((report["schema_version"], report["status"]), (3, "completed"))
                    self.assertNotIn("nfs40", report["cleanup"])
                    self.assertNotIn("share", report["cifs"])
                    with self.assertRaisesRegex(ValueError, "schema_version"):
                        self.validator.validate_report(report)

            (evidence / "local__local.json").unlink()
            result = subprocess.run(
                [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), state.name, "--direct"],
                env={**os.environ, "TS_SINGLE_STATE_ROOT": directory}, capture_output=True, timeout=15,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(json.loads((evidence / "matrix.json").read_text())["status"], "failed")

    def test_invalid_transfer_cannot_block_or_authorize_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            state = self.write_run_fixture(directory, "finished", local_identity=True)
            evidence = state / "evidence"
            transfer = evidence / "local__local.copy.0001.json"
            original = json.loads(transfer.read_text())
            (evidence / "nfs40.delete.0001.json").unlink()
            (state / "nfs40-receipt.json").write_text("{}")
            driver = state / "driver"
            driver.write_text('#!/bin/sh\necho "$1" >> "$0.calls"\ntest "$1" = --delete-nfs40-run\n')
            driver.chmod(0o700)
            script = ROOT / "tests/lab/reconcile-single-process-matrix.sh"
            env = {**os.environ, "TS_SINGLE_STATE_ROOT": directory, "LAB_NFS40_DATA": "10.128.135.141",
                   "LAB_NFS40_EXPORT": "/labenv-nfs"}
            for index, invalid in enumerate((
                dict(original, operation=None), dict(original, operation=[]), dict(original, status={}),
                dict(original, operation="nfs40.delete"), {}, None, "broken",
            )):
                with self.subTest(invalid=invalid):
                    raw = json.dumps(invalid) if invalid != "broken" else "{"
                    transfer.write_text(raw)
                    mode = "--direct" if index == 0 else "--report-only"
                    result = subprocess.run([script, state.name, mode, "success"], env=env,
                                            capture_output=True, text=True, timeout=20)
                    self.assertNotIn("Traceback", result.stderr)
                    self.assertEqual(result.returncode, 1 if mode == "--direct" else 0)
                    self.assertEqual(transfer.read_text(), raw)
                    self.assertEqual((state / "driver.calls").read_text().splitlines(), ["--delete-nfs40-run"])
                    report = json.loads((evidence / "matrix.json").read_text())
                    self.assertEqual(report["cleanup"]["nfs40"], "passed")
                    self.assertEqual(report["status"], "failed")
                    self.assertIn("validation_error", report)
                    with self.assertRaisesRegex(TypeError, "identify its operation"):
                        self.validator.validate_report(report)
            transfer.write_text(json.dumps(original))
            subprocess.run([script, state.name, "--report-only", "success"], env=env, check=True, timeout=15)
            self.validator.validate(evidence / "matrix.json")

    def test_invalid_nfs_claim_cannot_authorize_cleanup_or_block_other_backends(self):
        with tempfile.TemporaryDirectory() as directory:
            state = self.write_run_fixture(directory, "finished")
            evidence = state / "evidence"
            (evidence / "nfs40.claim.0001.json").write_text('{"operation":"other","status":"passed"}')
            (evidence / "nfs40.delete.0001.json").unlink()
            (evidence / "cifs.delete.source.0001.json").unlink()
            receipt = state / "nfs40-receipt.json"
            receipt.write_text("{}")
            driver = state / "driver"
            driver.write_text('#!/bin/sh\necho "$1" >> "$0.calls"\ntest "$1" = --delete-cifs-run\n')
            driver.chmod(0o700)
            result = subprocess.run(
                [ROOT / "tests/lab/reconcile-single-process-matrix.sh", state.name, "--direct", "success"],
                env={**os.environ, "TS_SINGLE_STATE_ROOT": directory}, capture_output=True, text=True, timeout=20,
            )
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertEqual((state / "driver.calls").read_text().splitlines(), ["--delete-cifs-run"])
            self.assertTrue(receipt.exists() and driver.exists())
            report = json.loads((evidence / "matrix.json").read_text())
            self.assertEqual(report["status"], "failed")
            self.assertEqual(report["cleanup"]["nfs40"], "unknown")
            self.assertEqual(report["cleanup"]["cifs"], "passed")

    def test_invalid_dependency_metadata_does_not_prevent_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            state = self.write_run_fixture(directory, "finished", local_identity=True)
            evidence = state / "evidence"
            run = json.loads((state / "run.json").read_text())
            run.update(dependency_commits=None, phases={"execution": 0, "cleanup": None})
            (state / "run.json").write_text(json.dumps(run))
            (evidence / "nfs40.delete.0001.json").unlink()
            (state / "nfs40-receipt.json").write_text("{}")
            driver = state / "driver"
            driver.write_text('#!/bin/sh\ntest "$1" = --delete-nfs40-run\n')
            driver.chmod(0o700)
            result = subprocess.run(
                [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), state.name, "--direct", "success"],
                env={**os.environ, "TS_SINGLE_STATE_ROOT": directory, "TS_SINGLE_INITIAL_CLEANUP": "true",
                     "LAB_NFS40_DATA": "10.128.135.141", "LAB_NFS40_EXPORT": "/labenv-nfs"},
                capture_output=True, text=True, timeout=20,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn("Traceback", result.stderr)
            report = json.loads((evidence / "matrix.json").read_text())
            self.assertEqual(report["status"], "failed")
            self.assertEqual(report["cleanup"]["nfs40"], "passed")
            self.assertEqual(report["phases"]["cleanup"], 0)
            self.assertIn("dependency_commits", result.stderr)

    def test_validation_error_identifies_endpoint_without_echoing_raw_values(self):
        with tempfile.TemporaryDirectory() as directory:
            state = self.write_run_fixture(directory, "finished")
            evidence = state / "evidence"
            path = evidence / "local__cifs_fas2750.json"
            cell = json.loads(path.read_text())
            cell["destination_cifs_share"] = "do-not-echo"
            path.write_text(json.dumps(cell))
            script = str(ROOT / "tests/lab/reconcile-single-process-matrix.sh")
            env = {**os.environ, "TS_SINGLE_STATE_ROOT": directory}
            result = subprocess.run([script, state.name, "--direct", "success"], env=env,
                                    capture_output=True, text=True, timeout=20)
            expected = "TS-SINGLE/local__cifs_fas2750 destination CIFS share must match the run receipt"
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(expected, result.stderr)
            self.assertNotIn("do-not-echo", result.stderr)
            subprocess.run([script, state.name, "--report-only", "success", "", "failure"],
                           env=env, check=True, capture_output=True, timeout=15)
            report = json.loads((evidence / "matrix.json").read_text())
            self.assertEqual(report["status"], "failed")
            self.assertEqual(report["validation_error"], expected)
            report["validation_error"] = "do-not-echo"
            with self.assertRaisesRegex(ValueError, expected):
                self.validator.validate_report(report)

    def test_cifs_retry_history_before_driver_and_certification(self):
        for case in ("valid", "success_first", "reversed", "overlap", "bad_exit", "missing", "gap", "wrong_role"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                state = self.write_run_fixture(directory, "finished", local_identity=True)
                evidence = state / "evidence"
                first = evidence / "cifs.delete.source.0001.json"
                second = evidence / "cifs.delete.source.0002.json"
                passed = json.loads(first.read_text())
                failure = dict(passed, status="failed", exit_code=124, cause="Timeout", diagnostics=[],
                               write_outcome="unknown", started_at="2026-08-31T00:00:02.500Z")
                if case in ("reversed", "success_first"):
                    failure.update(started_at="2026-08-31T00:00:05Z")
                elif case == "overlap":
                    failure.update(started_at="2026-08-31T00:00:02.950Z")
                elif case == "bad_exit":
                    failure.update(exit_code=0)
                elif case == "missing":
                    del failure["exit_code"], failure["cause"], failure["write_outcome"], failure["diagnostics"]
                elif case == "wrong_role":
                    failure.update(endpoints=["cifs_fas2750:destination"])
                if case == "success_first":
                    second.write_text(json.dumps(failure))
                elif case == "gap":
                    first.rename(second)
                else:
                    first.write_text(json.dumps(failure))
                    if case in ("overlap", "reversed", "bad_exit"):
                        second.write_text(json.dumps(passed))
                driver = state / "driver"
                driver.write_text('#!/bin/sh\necho "$1 $3" >> "$0.calls"\n')
                driver.chmod(0o700)
                before = {p: p.read_bytes() for p in evidence.glob("cifs.delete.*")}
                for mode in ("--report-only", "--direct"):
                    result = subprocess.run([ROOT / "tests/lab/reconcile-single-process-matrix.sh",
                                             state.name, mode, "success"],
                                            env={**os.environ, "TS_SINGLE_STATE_ROOT": directory},
                                            capture_output=True, text=True, timeout=30)
                    self.assertNotIn("Traceback", result.stderr)
                    self.assertEqual(result.returncode, int(mode == "--direct" and case != "valid"), result.stderr)
                    report = json.loads((evidence / "matrix.json").read_text())
                    if case == "valid" and mode == "--direct":
                        self.assertEqual((state / "driver.calls").read_text().splitlines(), ["--delete-cifs-run source"])
                        self.validator.validate_report(report)
                    else:
                        self.assertFalse((state / "driver.calls").exists())
                        self.assertTrue(driver.exists())
                        self.assertNotEqual(report["cleanup"]["cifs"], "passed")
                        with self.assertRaises(ValueError):
                            self.validator.validate_report(report)
                    for path, raw in before.items():
                        self.assertEqual(path.read_bytes(), raw)

    def test_cifs_every_transfer_is_bound_to_verified_roles_and_window(self):
        for name in ("local__cifs_fas2750.copy", "cifs_fas2750__local.preload",
                     "local__cifs_fas2750.readback", "cifs_fas2750__cifs_fas2750.copy"):
            report = self.report()
            op = next(a for a in report["operations"] if a["operation"] == name)
            # 只改变首轮尝试，保证合法对照也满足格内前置关系。
            start = {"preload": "2026-08-30T23:59:59Z", "copy": "2026-08-31T00:00:00.150Z",
                     "readback": "2026-08-31T00:00:00.450Z"}[name.partition(".")[2]]
            failure = dict(op, status="failed", exit_code=124, cause="Timeout",
                           write_outcome="unknown", diagnostics=[], started_at=start)
            candidate = dict(report, operations=[failure, *report["operations"]])
            self.validator.validate_report(candidate)
            for start in ("2026-08-30T23:59:55Z", "2026-08-31T00:00:06Z"):
                with self.subTest(name=name, start=start), self.assertRaisesRegex(ValueError, name):
                    failure["started_at"] = start
                    self.validator.validate_report(candidate)
            events = op["diagnostics"]
            for event in events:
                peer = "source" if event["role"] == "destination" else "destination"
                server = "10.128.61.102" if peer == "source" else "10.128.61.103"
                for change in (dict(role=peer), dict(endpoint=server), dict(role=peer, endpoint=server)):
                    with self.subTest(name=name, change=change), self.assertRaisesRegex(ValueError, "CIFS"):
                        op["diagnostics"] = [dict(e, **change) if e is event else e for e in events]
                        self.validator.validate_report(report)

    def test_recovery_never_certifies_blocked_cifs_cleanup(self):
        for reason in ("receipt", "history"):
            with tempfile.TemporaryDirectory() as directory:
                state = self.write_run_fixture(directory, "finished")
                evidence = state / "evidence"
                if reason == "receipt":
                    path = state / "cifs-receipt.json"
                    path.write_text(json.dumps(dict(json.loads(path.read_text()), phase="Blocked")))
                else:
                    path = evidence / "cifs.delete.source.0001.json"
                    shutil.copy2(path, evidence / "cifs.delete.source.0002.json")
                    denied = dict(json.loads(path.read_text()), status="failed", exit_code=1,
                                  write_outcome="not_indicated", cause="PermissionDenied",
                                  diagnostics=[{"class": "PermissionDenied", "phase": "observe_scope"}])
                    path.write_text(json.dumps(denied))
                for mode in ("--direct", "--report-only"):
                    with self.subTest(reason=reason, mode=mode):
                        result = subprocess.run(
                            [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), state.name, mode, "success"],
                            env={**os.environ, "TS_SINGLE_STATE_ROOT": directory}, capture_output=True, timeout=20,
                        )
                        self.assertEqual(result.returncode, 1 if mode == "--direct" else 0, result.stderr)
                        report = json.loads((evidence / "matrix.json").read_text())
                        self.assertEqual(report["status"], "failed")
                        self.assertEqual(report["cleanup"]["cifs"], "failed")
                        with self.assertRaises(ValueError):
                            self.validator.validate_report(report)

    def test_nfs40_claim_recovery_requires_a_possible_receipt_history(self):
        report = self.report()
        claim = next(op for op in report["operations"] if op["operation"] == "nfs40.claim")
        scope, data = claim["diagnostics"]
        disconnect = dict(namespace_event("disconnect"), operation=None, provenance="classified",
                          write_outcome="not_indicated", **{"class": "Connectivity"})
        failed = dict(claim, status="failed", exit_code=1, cause="Connectivity")
        for events in ([scope, data, disconnect], [namespace_event("create_parent"), scope, data, disconnect]):
            attempt = dict(failed, diagnostics=events)
            self.assertEqual(self.validator.nfs40_history(report["nfs40"], [attempt], []).action, "full")
        for events in ([data, scope, disconnect], [disconnect], [scope, data, data, disconnect],
                       [scope, data, disconnect, disconnect]):
            with self.subTest(events=events), self.assertRaisesRegex(ValueError, "nfs40.claim"):
                attempt = dict(failed, diagnostics=events, write_outcome="not_indicated" if len(events) == 1 else "acknowledged")
                self.validator.nfs40_history(report["nfs40"], [attempt], [])
        for status, code, cause in (("interrupted", None, None), ("failed", 124, "Timeout")):
            attempt = dict(claim, status=status, exit_code=code, cause=cause, diagnostics=[], write_outcome="unknown")
            self.assertEqual(self.validator.nfs40_history(report["nfs40"], [attempt], []).action, "full")

    def test_nfs40_begin_does_not_fill_gaps_or_overwrite_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = pathlib.Path(directory)
            old = evidence / "nfs40.delete.0002.json"
            old.write_bytes(b"previous attempt")
            result = subprocess.run(
                [sys.executable, VALIDATOR_PATH.with_name("single-matrix-evidence.py"),
                 "begin", evidence, "nfs40.delete", "true", "nfs40"],
                env={**os.environ, "LAB_NFS40_DATA": "dxn", "LAB_NFS40_EXPORT": "/isolated"},
                capture_output=True, text=True, timeout=10,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("consecutive", result.stderr)
            self.assertEqual(list(evidence.iterdir()), [old])
            self.assertEqual(old.read_bytes(), b"previous attempt")

    @unittest.skipUnless(sys.platform.startswith("linux"), "lab locking uses Linux flock")
    def test_killed_cleanup_retains_emitted_progress_before_releasing_lock(self):
        for phases, flag in ((["delete_data"], "--scope-only"),
                             (["delete_data", "delete_scope"], "--verify-absent")):
            with self.subTest(phases=phases), tempfile.TemporaryDirectory() as directory:
                state = self.write_run_fixture(directory, "finished", local_identity=True)
                evidence = state / "evidence"
                first = evidence / "nfs40.delete.0001.json"
                first.unlink()
                receipt = state / "nfs40-receipt.json"
                receipt.write_text("{}")
                events = [namespace_event(phase) for phase in phases]
                driver = state / "driver"
                driver.write_text(
                    '#!/bin/sh\necho "${5:-full}" >> "$0.calls"\n'
                    'if [ ! -e "$0.ready" ]; then\necho private-output >&2\n' +
                    "".join("echo 'MATRIX_DIAGNOSTIC=" + json.dumps(event) + "' >&2\n" for event in events) +
                    'touch "$0.ready"\nexec sleep 60\nfi\n'
                )
                driver.chmod(0o700)
                runtime = pathlib.Path(directory) / "runtime"
                runtime.mkdir()
                env = {**os.environ, "TS_SINGLE_STATE_ROOT": directory, "RUNNER_TEMP": str(runtime),
                       "LAB_NFS40_DATA": "10.128.135.141", "LAB_NFS40_EXPORT": "/labenv-nfs"}
                args = [ROOT / "tests/lab/reconcile-single-process-matrix.sh", state.name]
                with subprocess.Popen([*args, "--direct", "cancelled"], env=env) as process:
                    try:
                        deadline = time.monotonic() + 20
                        while not (state / "driver.ready").exists():
                            self.assertIsNone(process.poll())
                            self.assertLess(time.monotonic(), deadline)
                            time.sleep(0.01)
                    finally:
                        process.kill()
                        process.wait(timeout=10)
                shutil.rmtree(runtime)
                runtime.mkdir()
                subprocess.run([*args, "--report-only"], env=env, check=True, timeout=20)
                saved = first.read_bytes()
                self.assertEqual(json.loads(saved)["status"], "interrupted")
                self.assertEqual(json.loads(saved).get("diagnostics"), events)
                self.assertTrue(receipt.exists())
                self.assertFalse(any(b"private-output" in p.read_bytes() for p in state.rglob("*") if p.is_file() and p != driver))
                subprocess.run([*args, "--direct"], env=env, check=True, timeout=30, capture_output=True)
                self.assertEqual(first.read_bytes(), saved)
                self.assertEqual((state / "driver.calls").read_text().splitlines(), ["full", flag])
                self.assertFalse(receipt.exists())

    def test_nfs40_recovery_finishes_after_recording_success_without_redriving_delete(self):
        with tempfile.TemporaryDirectory() as directory:
            state = self.write_run_fixture(directory, "finished", local_identity=True)
            receipt = state / "nfs40-receipt.json"
            receipt.write_text("{}")
            driver = state / "driver"
            driver.write_text('#!/bin/sh\necho retry >> "$0.calls"\nexit 1\n')
            driver.chmod(0o700)
            evidence = state / "evidence"
            saved = (evidence / "nfs40.delete.0001.json").read_bytes()
            for mode in ("--report-only", "--direct", "--direct"):
                result = subprocess.run([ROOT / "tests/lab/reconcile-single-process-matrix.sh",
                                         state.name, mode, "success"],
                                        env={**os.environ, "TS_SINGLE_STATE_ROOT": directory},
                                        capture_output=True, text=True, timeout=30)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(receipt.exists(), mode == "--report-only")
                self.assertEqual(driver.exists(), mode == "--report-only")
                self.assertFalse((state / "driver.calls").exists())
                self.assertEqual([p.read_bytes() for p in evidence.glob("nfs40.delete.*.json")], [saved])
                self.validator.validate(evidence / "matrix.json")

    def test_nfs40_recovery_drives_only_the_remaining_work(self):
        for count, flag in ((1, "--scope-only"), (2, "--verify-absent")):
            with self.subTest(flag=flag), tempfile.TemporaryDirectory() as directory:
                state = self.write_run_fixture(directory, "finished", local_identity=True)
                evidence = state / "evidence"
                first = evidence / "nfs40.delete.0001.json"
                failed = json.loads(first.read_text())
                events = failed["diagnostics"]
                failed.update(status="failed", exit_code=124, cause="Timeout", diagnostics=events[:count],
                              write_outcome="unknown")
                first.write_text(json.dumps(failed))
                receipt = state / "nfs40-receipt.json"
                receipt.write_text("{}")
                driver = state / "driver"
                driver.write_text('#!/bin/sh\n[ "$#" = 5 ] && [ "$5" = ' + flag + ' ] || exit 1\n' +
                                  "".join("echo 'MATRIX_DIAGNOSTIC=" + json.dumps(e) + "'\n" for e in events[count:]))
                driver.chmod(0o700)
                env = {**os.environ, "TS_SINGLE_STATE_ROOT": directory, "LAB_NFS40_DATA": "10.128.135.141",
                       "LAB_NFS40_EXPORT": "/labenv-nfs"}
                result = subprocess.run([ROOT / "tests/lab/reconcile-single-process-matrix.sh",
                                         state.name, "--direct", "success"], env=env,
                                        capture_output=True, text=True, timeout=30)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertFalse(receipt.exists() or driver.exists())
                report = self.validator.validate(evidence / "matrix.json")
                deletes = [op for op in report["operations"] if op["operation"] == "nfs40.delete"]
                self.assertEqual(deletes[0], failed)
                self.assertEqual(deletes[1]["diagnostics"], events[count:])

    def test_cell_history_controls_recovery_before_any_delete_or_receipt_removal(self):
        for case in ("overlap", "done", "cancelled", "gap", "missing_preload", "failed_preload", "missing_diagnostics",
                     "timeout", "interrupted", "cifs_retry", "mixed"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                state = self.write_run_fixture(directory, "finished", local_identity=True)
                evidence = state / "evidence"
                receipt = state / "nfs40-receipt.json"
                driver = state / "driver"
                driver.write_text('#!/bin/sh\necho "$1" >> "$0.calls"\n')
                driver.chmod(0o700)
                cifs = case in ("cifs_retry", "mixed")
                if case != "cifs_retry":
                    receipt.write_text("{}")
                    if case != "done":
                        (evidence / "nfs40.delete.0001.json").unlink()
                if cifs:
                    (evidence / "cifs.delete.source.0001.json").unlink()

                def change(path, **fields):
                    path.write_text(json.dumps(dict(json.loads(path.read_text()), **fields)))

                start = "2026-08-31T00:00:00."
                failed = dict(status="failed", exit_code=124, cause="Timeout", write_outcome="unknown", diagnostics=[])
                valid = case in ("timeout", "interrupted")
                outcome = "cancelled" if case in ("cancelled", "interrupted") else "success"
                if case == "cifs_retry":
                    copy = evidence / "local__cifs_fas2750.copy.0001.json"
                    shutil.copy2(copy, evidence / "local__cifs_fas2750.copy.0002.json")
                    change(copy, **failed, started_at=start + "050Z")
                elif case == "gap":
                    (evidence / "nfs40__nfs40.copy.0001.json").rename(evidence / "nfs40__nfs40.copy.0002.json")
                elif case in ("missing_preload", "failed_preload"):
                    preload = evidence / "local__nfs40.preload.0001.json"
                    if case == "missing_preload":
                        preload.unlink()
                    else:
                        change(preload, **failed)
                elif valid or case == "missing_diagnostics":
                    copy = evidence / "local__nfs40.copy.0001.json"
                    change(copy, **failed)
                    if case != "timeout":
                        record = json.loads(copy.read_text())
                        del record["diagnostics"]
                        if case == "interrupted":
                            record["status"] = "interrupted"
                            for field in ("exit_code", "cause", "duration_ms"):
                                del record[field]
                        copy.write_text(json.dumps(record))
                    (evidence / "local__nfs40.readback.0001.json").unlink()
                    change(evidence / "local__nfs40.json", outcome="failed", readback_sha256=None)
                    change(state / "run.json", phases={"execution": 1, "cleanup": None})
                    if outcome == "success":
                        outcome = "failure"
                else:
                    cell = "nfs40__cifs_fas2750" if case == "mixed" else "nfs40__nfs40"
                    change(evidence / f"{cell}.readback.0001.json",
                           started_at=start + ("350Z" if case == "overlap" else "150Z"))
                before = {p: p.read_bytes() for p in evidence.glob("*.000*.json")}
                modes = ("--report-only", "--direct") if valid else ("--report-only", "--direct", "--direct")
                for mode in modes:
                    result = subprocess.run([ROOT / "tests/lab/reconcile-single-process-matrix.sh",
                                             state.name, mode, outcome],
                                            env={**os.environ, "TS_SINGLE_STATE_ROOT": directory,
                                                 "LAB_NFS40_DATA": "10.128.135.141", "LAB_NFS40_EXPORT": "/labenv-nfs"},
                                            capture_output=True, text=True, timeout=30)
                    cleaned = valid and mode == "--direct"
                    self.assertNotIn("Traceback", result.stderr)
                    self.assertEqual(result.returncode, int(not valid and mode == "--direct"), result.stderr)
                    calls = state / "driver.calls"
                    self.assertEqual(calls.read_text().splitlines() if calls.exists() else [],
                                     ["--delete-nfs40-run"] if cleaned else [])
                    self.assertEqual(receipt.exists(), not cleaned and case != "cifs_retry")
                    self.assertEqual(driver.exists(), not cleaned)
                    report = json.loads((evidence / "matrix.json").read_text())
                    self.assertEqual(report["status"], "cancelled" if outcome == "cancelled" else "failed")
                    if case != "cifs_retry":
                        self.assertEqual(report["cleanup"]["nfs40"] == "passed", cleaned)
                    if cifs:
                        self.assertEqual(report["cleanup"]["cifs"], "failed")
                    if case == "gap":
                        self.assertIn(None, report["operations"])
                    with self.assertRaises(TypeError if case == "gap" else ValueError):
                        self.validator.validate_report(report)
                    self.assertTrue(all(p.read_bytes() == raw for p, raw in before.items()))

    def test_nfs40_recovery_checks_history_before_consuming_driver_or_receipt(self):
        for case in ("bad_exit", "wrong_uid", "prior_success", "prior_invalid", "gap", "short_claim",
                     "short_delete", "overlap", "early_delete", "early_timeout", "future", "invalid_exit", "duplicate_claim", "wrong_route", "bad_retry_result"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                state = self.write_run_fixture(directory, "finished", local_identity=True)
                evidence = state / "evidence"
                claim = evidence / "nfs40.claim.0001.json"
                first = evidence / "nfs40.delete.0001.json"
                second = evidence / "nfs40.delete.0002.json"
                success = json.loads(first.read_text())
                timeout = dict(success, status="failed", exit_code=124, cause="Timeout",
                               write_outcome="unknown", started_at="2026-08-31T00:00:03Z")
                if case == "bad_exit":
                    first.write_text(json.dumps(dict(success, exit_code=1)))
                elif case in ("early_delete", "early_timeout"):
                    record = timeout if case == "early_timeout" else success
                    first.write_text(json.dumps(dict(record, started_at="2026-08-31T00:00:00.150Z")))
                elif case == "future":
                    first.write_text(json.dumps(dict(timeout, started_at="2099-01-01T00:00:00Z", diagnostics=[])))
                elif case == "invalid_exit":
                    first.write_text(json.dumps(dict(timeout, exit_code=256, cause="unclassified", diagnostics=[])))
                elif case == "wrong_uid":
                    success["nfs40"]["uid"] += 1
                    first.write_text(json.dumps(success))
                elif case in ("prior_success", "prior_invalid", "overlap", "gap"):
                    second.write_text(json.dumps(timeout))
                    if case == "prior_invalid":
                        first.write_text("{")
                    elif case == "gap":
                        first.unlink()
                    elif case == "overlap":
                        first.write_text(json.dumps(timeout))
                elif case in ("short_claim", "short_delete"):
                    path = claim if case == "short_claim" else first
                    path.write_text(json.dumps({"operation": json.loads(path.read_text())["operation"], "status": "passed"}))
                    if path == claim:
                        first.unlink()
                elif case == "duplicate_claim":
                    shutil.copy2(claim, evidence / "nfs40.claim.0002.json")
                    first.unlink()
                elif case == "wrong_route":
                    first.unlink()
                else:
                    first.write_text(json.dumps(timeout))
                receipt = state / "nfs40-receipt.json"
                receipt.write_text("{}")
                driver = state / "driver"
                driver.write_text('#!/bin/sh\necho "$*" >> "$0.calls"\n' +
                                  "echo 'MATRIX_DIAGNOSTIC=" + json.dumps(namespace_event("delete_scope")) + "'\n")
                driver.chmod(0o700)
                before = {p: p.read_bytes() for p in evidence.glob("nfs40.*.json")}
                env = {**os.environ, "TS_SINGLE_STATE_ROOT": directory, "LAB_NFS40_EXPORT": "/labenv-nfs",
                       "LAB_NFS40_DATA": "other" if case == "wrong_route" else "10.128.135.141"}
                outcome = "cancelled" if case in ("bad_exit", "early_delete", "bad_retry_result") else "success"
                result = subprocess.run([ROOT / "tests/lab/reconcile-single-process-matrix.sh",
                                         state.name, "--direct", outcome], env=env,
                                        capture_output=True, text=True, timeout=30)
                self.assertNotIn("Traceback", result.stderr)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertTrue(driver.exists() and receipt.exists())
                self.assertEqual((state / "driver.calls").exists(), case == "bad_retry_result")
                for path, raw in before.items():
                    self.assertEqual(path.read_bytes(), raw)
                report = json.loads((evidence / "matrix.json").read_text())
                self.assertNotEqual(report["cleanup"]["nfs40"], "passed")
                self.assertEqual(report["status"], "cancelled" if outcome == "cancelled" else "failed")
                with self.assertRaises((ValueError, TypeError)):
                    self.validator.validate_report(report)

    def test_recovery_revalidates_failed_nfs40_delete_without_rewriting_history(self):
        with tempfile.TemporaryDirectory() as directory:
            state = self.write_run_fixture(directory, "finished")
            evidence = state / "evidence"
            first = evidence / "nfs40.delete.0001.json"
            shutil.copy2(first, evidence / "nfs40.delete.0002.json")
            failed = json.loads(first.read_text())
            failed.update(started_at="2026-08-31T00:00:01Z", status="failed", exit_code=1,
                          cause="Connectivity", write_outcome="unknown", diagnostics=[{
                              "phase": "delete_scope", "role": "destination", "endpoint": None,
                              "operation": None, "provenance": "classified", "class": "Connectivity",
                              "cause": "OutcomeUnknown", "write_outcome": "unknown",
                          }])
            missing = failed.copy()
            del missing["diagnostics"]
            smb = dict(failed["diagnostics"][0], operation="Read", provenance="adapter_diagnostic",
                       cause="smb_session_lost", write_outcome="not_indicated")
            disconnected = dict(failed["diagnostics"][0], phase="disconnect", cause=None, write_outcome="not_indicated")
            removed = [namespace_event("delete_data"), namespace_event("delete_scope"), disconnected]
            for case, attempt in (
                ("valid", failed), ("wrong_outcome", dict(failed, write_outcome="acknowledged")),
                ("repeated_removal", dict(failed, diagnostics=removed, write_outcome="acknowledged")),
                ("missing", missing), ("wrong_protocol", dict(failed, diagnostics=[smb], write_outcome="not_indicated")),
            ):
                first.write_text(json.dumps(attempt))
                saved = first.read_bytes()
                for mode in ("--report-only", "--direct"):
                    with self.subTest(mode=mode, case=case):
                        result = subprocess.run(
                            [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), state.name, mode, "success"],
                            env={**os.environ, "TS_SINGLE_STATE_ROOT": directory}, capture_output=True, timeout=20,
                        )
                        self.assertEqual(first.read_bytes(), saved)
                        report = json.loads((evidence / "matrix.json").read_text())
                        if case == "valid":
                            self.assertEqual(result.returncode, 0, result.stderr)
                            self.validator.validate_report(report)
                        else:
                            self.assertEqual(report["status"], "failed")
                            self.assertIn("nfs40.delete", report["validation_error"])
                            self.assertEqual(result.returncode, 0 if mode == "--report-only" else 1)
                            with self.assertRaisesRegex(ValueError, "nfs40.delete"):
                                self.validator.validate_report(report)

    @unittest.skipUnless(sys.platform.startswith("linux"), "lab recovery uses Linux flock")
    def test_concurrent_nfs40_retry_preserves_timeout_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            state = self.write_run_fixture(directory, "finished", local_identity=True)
            evidence = state / "evidence"
            first = evidence / "nfs40.delete.0001.json"
            failed = json.loads(first.read_text())
            denied = {**namespace_event("delete_data"), "class": "PermissionDenied", "write_outcome": "unknown"}
            failed.update(status="failed", exit_code=124, cause="Timeout", diagnostics=[denied], write_outcome="unknown")
            first.write_text(json.dumps(failed))
            saved = first.read_bytes()
            receipt = state / "nfs40-receipt.json"
            receipt.write_text("{}")
            driver = state / "driver"
            driver.write_text("#!/bin/sh\n[ \"$1\" = --delete-nfs40-run ] || exit 1\necho retry >> \"$0.calls\"\n")
            driver.chmod(0o700)
            env = {**os.environ, "TS_SINGLE_STATE_ROOT": directory, "LAB_NFS40_DATA": "10.128.135.141",
                   "LAB_NFS40_EXPORT": "/labenv-nfs"}
            script = ROOT / "tests/lab/reconcile-single-process-matrix.sh"

            def reconcile(mode):
                return subprocess.run([script, state.name, mode, "success"], env=env, capture_output=True, timeout=40)

            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                for result in pool.map(reconcile, ("--direct", "--report-only", "--direct")):
                    self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual((state / "driver.calls").read_text().splitlines(), ["retry"])
            self.assertFalse(receipt.exists())
            self.assertEqual(first.read_bytes(), saved)
            report = self.validator.validate(evidence / "matrix.json")
            deletes = [op for op in report["operations"] if op["operation"] == "nfs40.delete"]
            self.assertEqual([op["diagnostics"] for op in deletes], [[denied], []])

    def test_report_only_never_certifies_contradictory_evidence(self):
        for change in ("duplicate_claim", "mixed_share", "duplicate_copy", "late_timeout", "interrupted_ack", "incomplete_begin",
                       "claim_denied", "wrong_peer"):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as directory:
                state = self.write_run_fixture(directory, "finished")
                evidence = state / "evidence"
                if change in ("late_timeout", "interrupted_ack", "incomplete_begin"):
                    delete = evidence / "nfs40.delete.0001.json"
                    shutil.copy2(delete, evidence / "nfs40.delete.0002.json")
                    data = json.loads(delete.read_text())
                    if change == "late_timeout":
                        data.update(started_at="2026-08-31T00:00:05Z", status="failed", exit_code=124,
                                    write_outcome="unknown", cause="Timeout")
                    elif change == "incomplete_begin":
                        data.update(started_at="2026-08-31T00:00:01Z", status="running", write_outcome="unknown")
                        del data["exit_code"], data["duration_ms"], data["diagnostics"]
                    else:
                        data.update(started_at="2026-08-31T00:00:01Z", status="interrupted", write_outcome="acknowledged")
                        del data["exit_code"], data["duration_ms"], data["diagnostics"]
                    delete.write_text(json.dumps(data))
                elif change == "claim_denied":
                    claim = evidence / "nfs40.claim.0001.json"
                    data = json.loads(claim.read_text())
                    data["diagnostics"] = [{"phase": "create_data", "class": "PermissionDenied", "write_outcome": "unknown"}]
                    claim.write_text(json.dumps(data))
                elif change == "wrong_peer":
                    copy = evidence / "nfs40__cifs_fas2750.copy.0001.json"
                    data = json.loads(copy.read_text())
                    data["diagnostics"] = [{
                        "phase": "create_cell", "role": "source", "endpoint": "10.128.61.102",
                        "operation": "Namespace", "provenance": "typed", "write_outcome": "acknowledged",
                        "class": None, "cause": None,
                    }]
                    copy.write_text(json.dumps(data))
                elif change == "duplicate_copy":
                    copy = evidence / "local__nfs40.copy.0001.json"
                    shutil.copy2(copy, evidence / "local__nfs40.copy.0002.json")
                elif change == "duplicate_claim":
                    claim = evidence / "nfs40.claim.0001.json"
                    shutil.copy2(claim, evidence / "nfs40.claim.0002.json")
                    data = json.loads(claim.read_text())
                    data.update(status="interrupted", write_outcome="unknown", exit_code=None)
                    claim.write_text(json.dumps(data))
                else:
                    cell = evidence / "local__cifs_fas2750.json"
                    cell.write_text(cell.read_text().replace("deepsync_nightly", "ds_fork_ci"))
                subprocess.run(
                    [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), state.name, "--report-only", "success"],
                    env={**os.environ, "TS_SINGLE_STATE_ROOT": directory}, check=True, capture_output=True, timeout=15,
                )
                report = json.loads((evidence / "matrix.json").read_text())
                self.assertEqual(report["status"], "failed")
                if change == "incomplete_begin":
                    self.assertEqual(json.loads(delete.read_text()), data)
                if change == "late_timeout":
                    self.assertIn("chronological", report["validation_error"])
                if change == "interrupted_ack":
                    self.assertIn("contradicts", report["validation_error"])
                self.assertEqual(len(report["cells"]), 64)

    def test_reconcile_existing_run_checks_identity_before_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            state = self.write_run_fixture(directory, "running")
            run_path = state / "run.json"
            run = json.loads(run_path.read_text())
            for change in ({"run_id": "nightly-other"}, {"schema_version": 99}):
                with self.subTest(change=change):
                    run_path.write_text(json.dumps({**run, **change}))
                    before = run_path.read_bytes()
                    result = subprocess.run(
                        [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), state.name,
                         "--report-only", "cancelled"],
                        env={**os.environ, "TS_SINGLE_STATE_ROOT": directory}, capture_output=True, timeout=15,
                    )
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(run_path.read_bytes(), before)
                    self.assertFalse((state / "evidence/matrix.json").exists())

    def test_reconcile_existing_dotted_run_without_authorizing_nfs(self):
        with tempfile.TemporaryDirectory() as directory:
            run_id = "nightly-a..b"
            state = pathlib.Path(directory) / run_id
            evidence = state / "evidence"
            evidence.mkdir(parents=True)
            run = {"schema_version": 3, "repository": "JayTsu-sh/deepsync-rs", "mode": "deepsync_single_process",
                   "run_id": run_id, "producer": "running", "profiles": self.profiles, "deferred_profiles": [],
                   "phases": {"execution": None, "cleanup": None}, "touched": []}
            (state / "run.json").write_text(json.dumps(run))
            driver = state / "driver"
            driver.write_text('#!/bin/sh\necho "$1" >> "$(dirname "$0")/calls"\n')
            driver.chmod(0o700)
            (state / "cifs-receipt.json").write_text(json.dumps({"run_id": run_id, "scope": "fixture"}))
            command = [str(ROOT / "tests/lab/reconcile-single-process-matrix.sh"), run_id]
            env = {**os.environ, "TS_SINGLE_STATE_ROOT": directory}
            result = subprocess.run([*command, "--report-only"], env=env, capture_output=True, timeout=15)
            self.assertEqual(result.returncode, 0, result.stderr)
            report = json.loads((evidence / "matrix.json").read_text())
            self.assertEqual((report["schema_version"], report["run_id"], report["status"]), (3, run_id, "incomplete"))
            self.assertFalse((state / "calls").exists())
            self.assertEqual(json.loads((state / "run.json").read_text()), run)

            (state / "nfs40-receipt.json").write_text("{}")
            (evidence / "nfs40.claim.0001.json").write_text(json.dumps({"operation": "nfs40.claim", "status": "passed"}))
            result = subprocess.run([*command, "--direct"], env=env, capture_output=True, timeout=15)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual((state / "calls").read_text().splitlines(), ["--delete-cifs-run"] * 2)
            self.assertTrue((state / "nfs40-receipt.json").exists())

    def test_nfs40_uses_fixture_owner_and_run_scoped_path(self):
        runner = (ROOT / "tests/lab/run-single-process-matrix.sh").read_text()
        common = (ROOT / "tests/lab/single-process-matrix-common.sh").read_text()
        functions = common[common.index("nfs40_uid="):common.index("matrix_prefix=")]
        functions += runner[runner.index("profile_root_url()"):runner.index("cell_transfer()")]
        script = """
            set -eu
            id() { case "$1" in -u) echo 1001 ;; -g) echo 2002 ;; esac; }
            LAB_SOURCE_DATA=src LAB_DEST_DATA=dst LAB_NFS40_DATA=dxn LAB_NFS40_EXPORT=/lab
            run_id=nightly-123-1
        """ + functions + "storage_url destination nfs40 local__nfs40"
        result = subprocess.run(["bash", "-c", script], capture_output=True, text=True, check=True)
        self.assertEqual(result.stdout, "nfs://dxn/lab:/ci-1001/nightly-123-1/single-process-matrix/"
                         "local__nfs40/destination?version=4.0&noresvport=true&uid=1001&gid=2002")

    def test_dxn_defaults_target_the_matrix_resources(self):
        result = subprocess.run(
            ["bash", "-ec", 'source tests/lab/common.sh; echo "$LAB_NFS40_DATA:$LAB_NFS40_EXPORT $LAB_DXN_S3_BUCKET"'],
            cwd=ROOT, env={"PATH": "/usr/bin:/bin"}, capture_output=True, text=True, check=True,
        )
        self.assertEqual(result.stdout.strip(), "10.128.135.141:/labenv-nfs deepsync-rs-nightly-dxn")

    def test_hdfs_run_root_preserves_nameservice_case(self):
        command = (
            'source tests/lab/common.sh; '
            'LAB_HDFS_LOCATION="hdfs://HdfsCluster/"; '
            'LAB_HDFS_ADMIN_USER="ci@EXAMPLE"; hdfs_run_root nightly-case'
        )
        result = subprocess.run(["bash", "-c", command], cwd=ROOT, capture_output=True, text=True, check=True)
        self.assertIn("@HdfsCluster/", result.stdout)

    def test_hdfs_defaults_use_the_kerberos_ha_nameservice(self):
        result = subprocess.run(
            ["bash", "-ec", "source tests/lab/common.sh; hdfs_run_root release-defaults"],
            cwd=ROOT, env={"PATH": "/usr/bin:/bin"}, capture_output=True, text=True, check=True,
        )
        self.assertEqual(
            result.stdout.strip(),
            "hdfs://terrasync-lab-ci%40HDFS.INTERNAL@hdfscluster/"
            "tmp/terrasync-nightly/terrasync-lab-ci/release-defaults/hdfs",
        )

MOCK_CARGO = """
import json, os, sys
if sys.argv[1] == "metadata":
    print(json.dumps({"target_directory": os.environ["MOCK_ROOT"] + "/target"}))
elif sys.argv[1] == "build":
    assert "LAB_CIFS_NIGHTLY_PASSWORD" not in os.environ
    open(os.environ["MOCK_ROOT"] + "/built", "w").close()
else:
    raise AssertionError(sys.argv)
"""

# 每格会多次调用监督和证据脚本。仅拦截 S3，转发时避免重复启动解释器。
MOCK_PYTHON = """
case "$1" in
    */s3_helper.py)
        if [ "$MOCK_MODE" = versioned ] && [ "$2" = assert-unversioned ]; then exit 1; fi
        exit 0 ;;
esac
exec "$MATRIX_TEST_PYTHON" "$@"
"""

MOCK_GIT = """
import os, pathlib, sys
args = sys.argv[1:]
mode = os.environ.get("MOCK_MODE", "")
if args == ["rev-parse", "HEAD"]:
    print("a" * 40)
elif args == ["--no-optional-locks", "status", "--porcelain", "--untracked-files=all"]:
    if mode == "dirty" or (mode == "dirty_build" and (pathlib.Path(os.environ["MOCK_ROOT"]) / "built").exists()):
        print("?? untracked-source.rs")
else:
    raise AssertionError(args)
"""

MOCK_DRIVER = r"""
import json, os, pathlib, shutil, signal, sys, time
root = pathlib.Path(os.environ["MOCK_ROOT"])
mode = os.environ.get("MOCK_MODE", "")
args = sys.argv[1:]
receipt = pathlib.Path(os.environ["TS_SINGLE_CIFS_RECEIPT"])
run_id = os.environ["TS_SINGLE_MATRIX_RUN_ID"]

def record(event):
    with (root / "events").open("a") as handle:
        handle.write(json.dumps(event) + "\n")

def emit(phase, role, cause_class, write_outcome, cause=None):
    print("MATRIX_DIAGNOSTIC=" + json.dumps({
        "phase": phase, "role": role,
        "endpoint": None if args[0] in ("--claim-nfs40-run", "--delete-nfs40-run") else (
            "10.128.61.102" if role == "source" else "10.128.61.103"
        ),
        "class": cause_class, "operation": "Namespace", "provenance": "adapter_diagnostic" if cause else "typed",
        "cause": cause, "write_outcome": write_outcome,
    }), file=sys.stderr)

def diagnostic(phase, role, cause_class, write_outcome="not_indicated", cause=None):
    emit(phase, role, cause_class, write_outcome, cause)
    print("MATRIX_DIAGNOSTIC=" + json.dumps({"phase": "redact-this-password"}), file=sys.stderr)
    print("redact-this-password", file=sys.stderr)
    sys.exit(1)

def save(state):
    receipt.write_text(json.dumps(state))

nfs = root / "nfs" / run_id
nfs_receipt = pathlib.Path(os.environ["TS_SINGLE_NFS40_RECEIPT"])
if args[0] == "--claim-nfs40-run":
    record(args)
    assert args[2] == run_id and args[3] == str(os.getuid())
    if nfs.exists():
        diagnostic("create_scope", "destination", "Conflict")
    nfs.mkdir(parents=True)
    if mode == "nfs_unknown":
        diagnostic("create_scope", "destination", "Connectivity", "unknown")
    emit("create_scope", "destination", None, "acknowledged")
    emit("create_data", "destination", None, "acknowledged")
    nfs_receipt.write_text(json.dumps(args[1:]))
    sys.exit(0)
if args[0] == "--delete-nfs40-run":
    assert args[2] == run_id and args[3] == str(os.getuid())
    record(args)
    if mode == "nfs_denied":
        diagnostic("delete_data", "destination", "PermissionDenied", "unknown")
    if mode == "nfs_cleanup_worker":
        if os.fork() == 0:
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            (root / "ready").write_text(str(os.getpid()))
            while True:
                signal.pause()
        signal.pause()
    assert json.loads(nfs_receipt.read_text()) == args[1:]
    if nfs.exists():
        nfs.rmdir()
        emit("delete_data", "destination", None, "acknowledged")
        emit("delete_scope", "destination", None, "acknowledged")
    sys.exit(0)
if args[0] == "--delete-hdfs-run":
    record(args)
    if mode == "hdfs_cleanup_failure":
        print("HDFS_CLEANUP_FAILURE=PermissionDenied", file=sys.stderr)
        sys.exit(1)
    sys.exit(0)
elif len(args) == 3:
    action, actual_run, role = args
    assert actual_run == run_id
    record(args)
    if action == "--prepare-cifs-run":
        assert role == "source"
        save({"run_id": run_id, "scope": "mock-scope", "phase": "Prepared", "token": "b" * 32,
              "share": os.environ.get("LAB_CIFS_NIGHTLY_SHARE", "deepsync_nightly")})
        sys.exit(0)
    state = json.loads(receipt.read_text())
    scope = root / "share" / state["scope"]
    marker = scope / ".owner"
    if action == "--claim-cifs-run":
        assert role == "source" and state["phase"] == "Prepared"
        state["phase"] = "Creating"
        save(state)
        if mode == "kill_scope_create":
            (root / "ready").touch()
            signal.pause()
        scope.mkdir(parents=True)
        if mode == "collision":
            (scope / "peer-data").write_text("foreign")
            diagnostic("create_scope", role, "Conflict")
        state["phase"] = "Created"
        save(state)
        if mode == "marker_denied":
            emit("create_scope", role, None, "acknowledged")
            diagnostic("create_marker", role, "PermissionDenied")
        marker.mkdir()
        if mode == "kill_claim":
            (root / "ready").touch()
            signal.pause()
        state["phase"] = "Claimed"
        save(state)
    elif action == "--verify-cifs-run":
        assert role == "destination" and marker.is_dir() and state["phase"] == "Claimed"
        if mode in ("inaccessible", "cleanup_worker"):
            diagnostic("observe_marker", role, "PermissionDenied")
        state["phase"] = "Ready"
        save(state)
    elif action in ("--delete-cifs-run", "--confirm-cifs-run"):
        if mode == "wrong_share":
            diagnostic("load_receipt", role, "InvalidInput")
        if mode == "cleanup_failure" and role == "source":
            diagnostic("connect", role, "Connectivity")
        if state["phase"] == "Creating":
            diagnostic("check_ownership", role, "Conflict", "unknown", "OutcomeUnknown")
        if not scope.is_dir():
            sys.exit(0)
        assert action == "--delete-cifs-run"
        assert state["phase"] in ("Created", "Claimed", "Ready", "Finalizing", "FinalizingReady")
        if mode == "cleanup_marker_denied" and role == "source":
            diagnostic("observe_marker", role, "PermissionDenied")
        if mode == "cleanup_blocked_receipt" and role == "source":
            state["phase"] = "Blocked"
            save(state)
            sys.exit(137)
        if mode == "cleanup_peer_conflict":
            if role == "source":
                diagnostic("observe_marker", role, "Connectivity")
            diagnostic("check_ownership", role, "Conflict")
        data = scope / "single-process-matrix"
        if data.exists():
            assert state["phase"] in ("Ready", "FinalizingReady")
            shutil.rmtree(data)
        if state["phase"] == "Ready":
            state["phase"] = "FinalizingReady"
        elif state["phase"] != "FinalizingReady":
            state["phase"] = "Finalizing"
        save(state)
        if marker.exists():
            marker.rmdir()
            if mode == "kill_cleanup":
                emit("delete_marker", role, None, "acknowledged")
                (root / "ready").touch()
                signal.pause()
            if mode == "cleanup_worker" and role == "source":
                if os.fork() == 0:
                    signal.signal(signal.SIGTERM, signal.SIG_IGN)
                    (root / "ready").write_text(str(os.getpid()))
                    while True:
                        signal.pause()
                signal.pause()
            if mode == "lost_delete_ack" and role == "source":
                diagnostic("delete_marker", role, "Protocol", "unknown", "OutcomeUnknown")
        scope.rmdir()
    else:
        raise AssertionError(args)
else:
    source, source_role, source_path, destination, destination_role, destination_path, job = args
    record(args)
    if mode == "pause_preload" and job == "matrix-preload-local__nfs40":
        (root / "ready").touch()
        signal.pause()
    if "nfs40" in (source, destination):
        assert nfs_receipt.is_file()
    if "cifs_fas2750" in (source, destination):
        assert json.loads(receipt.read_text())["phase"] == "Ready"
        report = json.loads((receipt.parent / "evidence" / "matrix.json").read_text())
        assert report["cifs"]["setup"] == "passed"
        for profile, role in ((source, source_role), (destination, destination_role)):
            if profile == "cifs_fas2750":
                emit("create_cell", role, None, "acknowledged")
    if mode == "cancel" and destination == "cifs_fas2750":
        def stop(*_):
            record(["transfer-stopped"])
            sys.exit(1)
        signal.signal(signal.SIGTERM, stop)
        (root / "ready").touch()
        signal.pause()
    if mode == "pause_hdfs" and destination == "hdfs":
        (root / "ready").touch()
        signal.pause()
    if mode == "transfer_failure" and destination == "cifs_fas2750":
        diagnostic("Publish", destination_role, "Connectivity", "unknown")
    def payload(profile, role, path):
        if profile == "local":
            return pathlib.Path(path) / "payload.bin"
        if profile == "cifs_fas2750":
            return root / "storage" / profile / path / role / "payload.bin"
        return root / "storage" / f"{profile}-{role}" / path.replace(":", "_").lstrip("/") / "payload.bin"
    target = payload(destination, destination_role, destination_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(payload(source, source_role, source_path), target)
"""


@unittest.skipUnless(sys.platform.startswith("linux"), "lab runner uses Linux process and tool semantics")
class MatrixRunnerTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = pathlib.Path(temp.name)
        self.run_id = f"nightly-cifs-mock-{uuid.uuid4().hex}"
        self.lab_root = pathlib.Path("/tmp/deepsync-lab") / self.run_id
        self.addCleanup(shutil.rmtree, self.lab_root, ignore_errors=True)
        self.state = self.root / "state" / self.run_id
        self.report_path = self.state / "evidence" / "matrix.json"
        self.receipt = self.state / "cifs-receipt.json"
        self.install("bin/git", MOCK_GIT)
        self.install("bin/cargo", MOCK_CARGO)
        self.install("bin/python3", MOCK_PYTHON, interpreter="/bin/sh")
        self.install("target/release/examples/single_process_matrix", MOCK_DRIVER)
        for name in ("core-site.xml", "hdfs-site.xml", "test.keytab"):
            (self.root / name).touch()
        self.env = {
            **os.environ,
            "PATH": f"{self.root / 'bin'}:{os.environ['PATH']}",
            "RUNNER_TEMP": str(self.root),
            "TS_SINGLE_STATE_ROOT": str(self.state.parent),
            "MOCK_ROOT": str(self.root),
            "MATRIX_TEST_PYTHON": sys.executable,
            "TS_SINGLE_DEFER_CIFS": "false",
            "LAB_HDFS_LOCATION": "hdfs://hdfs-fixture/",
            "LAB_HDFS_ADMIN_USER": "test",
            "LAB_HDFS_CONFIG_DIR": str(self.root),
            "LAB_HDFS_KEYTAB": str(self.root / "test.keytab"),
            "LAB_HDFS_BASE_PATH": "/tmp/hdfs-fixture",
            "LAB_S3_ACCESS_KEY": "mock",
            "LAB_S3_SECRET_KEY": "mock",
            "LAB_DXN_S3_ENDPOINT": "http://dxn-fixture",
            "LAB_DXN_S3_BUCKET": "dxn-fixture",
            "LAB_DXN_S3_ACCESS_KEY": "mock",
            "LAB_DXN_S3_SECRET_KEY": "mock",
            "LAB_CIFS_NIGHTLY_USERNAME": r"USMP_TEST\dsnightly",
            "LAB_CIFS_NIGHTLY_PASSWORD": "redact-this-password",
        }

    def install(self, name, program, *, interpreter=sys.executable):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"#!{interpreter}\n" + program)
        path.chmod(0o700)

    def start(self, mode, *, reconcile=False, producer_outcome="", lifecycle_outcome="", finalizer_outcome="",
              reconcile_mode="--direct", lifecycle=False, actions_output=True):
        script = "reconcile-single-process-matrix.sh" if reconcile else "run-single-process-matrix.sh"
        arguments = [str(ROOT / "tests" / "lab" / script), self.run_id]
        env = {**self.env, "MOCK_MODE": mode}
        if reconcile:
            arguments = ["flock", "--no-fork", str(self.root / "lab.lock"), *arguments]
            outcomes = (producer_outcome, lifecycle_outcome, finalizer_outcome)
            if any(outcomes) or reconcile_mode != "--direct":
                arguments += [reconcile_mode, *outcomes]
        if lifecycle:
            arguments = ["flock", "--no-fork", str(self.root / "lab.lock"), str(LIFECYCLE_PATH), self.run_id]
            if actions_output:
                env["GITHUB_OUTPUT"] = str(self.root / "workflow-output")
            else:
                env.pop("GITHUB_OUTPUT", None)
        return subprocess.Popen(
            arguments,
            cwd=ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )

    def finish(self, process):
        try:
            stdout, stderr = process.communicate(timeout=150)
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
        self.assertNotIn("redact-this-password", stdout + stderr)
        self.assertTrue(self.report_path.exists(), stdout + stderr)
        report = json.loads(self.report_path.read_text())
        for path in self.report_path.parent.glob("*.json"):
            self.assertNotIn("redact-this-password", path.read_text())
        events_file = self.root / "events"
        events = [json.loads(line) for line in events_file.read_text().splitlines()] if events_file.exists() else []
        return report, events, stdout, stderr

    def run_mock(self, mode, *, reconcile=True):
        with self.start(mode) as producer:
            report, events, stdout, stderr = self.finish(producer)
        if not reconcile:
            return producer, report, events, stdout, stderr
        with self.start(mode, reconcile=True, producer_outcome="success" if producer.returncode == 0 else "failure") as process:
            report, events, reconcile_stdout, reconcile_stderr = self.finish(process)
        status = process if process.returncode else producer
        return status, report, events, stdout + reconcile_stdout, stderr + reconcile_stderr

    def test_64_cells_use_owned_paths_derived_from_cell_and_role(self):
        self.env["LAB_CIFS_NIGHTLY_SHARE"] = "ds_fork_ci"
        with self.start("", lifecycle=True) as process:
            report, events, stdout, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertIn("64 independent cells", stdout)
        self.assertEqual(report["phases"], {"execution": 0, "cleanup": 0})
        self.assertEqual((self.root / "workflow-output").read_text(), "state_created=true\nproducer_outcome=success\nfinalizer_outcome=success\nreconciled=true\n")
        self.assertEqual(report["initial_finalizer_outcome"], "success")
        load_validator().validate_report(report)
        self.assertEqual(report["cifs"]["run_id"], self.run_id)
        self.assertEqual(report["cifs"]["share"], json.loads(self.receipt.read_text())["share"])
        self.assertEqual(events[:3], [
            ["--prepare-cifs-run", self.run_id, "source"],
            ["--claim-cifs-run", self.run_id, "source"],
            ["--verify-cifs-run", self.run_id, "destination"],
        ])
        self.assertIn([
            "cifs_fas2750", "source", "cifs_fas2750__cifs_fas2750",
            "cifs_fas2750", "destination", "cifs_fas2750__cifs_fas2750",
            "matrix-copy-cifs_fas2750__cifs_fas2750",
        ], events)
        self.assertEqual([event[2] for event in events if event[0] == "--delete-cifs-run"], ["source", "destination"])
        self.assertEqual(sum(event[0] == "--delete-nfs40-run" for event in events), 1)
        hdfs_delete = [event for event in events if event[0] == "--delete-hdfs-run"]
        self.assertEqual(len(hdfs_delete), 1)
        self.assertLess(events.index(hdfs_delete[0]), next(i for i, event in enumerate(events) if event[0] == "--delete-cifs-run"))
        self.assertTrue(self.receipt.exists())
        self.assertFalse(self.lab_root.exists() and (self.lab_root / "single-process-matrix").exists())

    def test_deferred_cifs_runs_and_reconciles_without_cifs_credentials(self):
        self.env["TS_SINGLE_DEFER_CIFS"] = "true"
        del self.env["LAB_CIFS_NIGHTLY_USERNAME"]
        del self.env["LAB_CIFS_NIGHTLY_PASSWORD"]
        with self.start("", lifecycle=True) as process:
            report, _, stdout, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertIn("49 independent cells, deferred=cifs_fas2750", stdout)
        self.assertEqual(report["deferred_profiles"], ["cifs_fas2750"])
        load_validator().validate_report(report)
        self.assertFalse(self.receipt.exists())

    def test_legacy_credentials_do_not_satisfy_the_full_gate(self):
        self.env["LAB_CIFS_USERNAME"] = self.env.pop("LAB_CIFS_NIGHTLY_USERNAME")
        self.env["LAB_CIFS_PASSWORD"] = self.env.pop("LAB_CIFS_NIGHTLY_PASSWORD")
        process, report, events, _, stderr = self.run_mock("", reconcile=False)
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("LAB_CIFS_NIGHTLY_USERNAME is required", stderr)
        self.assertEqual(report["status"], "incomplete")
        self.assertEqual(report["cifs"]["setup"], "not_attempted")
        self.assertEqual(events, [])

    def test_dirty_checkout_is_rejected_before_remote_operations(self):
        process, report, events, _, stderr = self.run_mock("dirty", reconcile=False)
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("clean source checkout", stderr)
        self.assertEqual(report["source_state"], "dirty")
        self.assertIsNone(report["exact_commit"])
        self.assertEqual(events, [])

    def test_source_change_during_build_clears_exact_commit_before_claim(self):
        process, report, events, _, stderr = self.run_mock("dirty_build", reconcile=False)
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("source changed during the build", stderr)
        self.assertEqual(report["source_state"], "dirty")
        self.assertIsNone(report["exact_commit"])
        self.assertEqual(events, [])

    def test_collision_grants_no_delete_authority(self):
        process, report, events, _, stderr = self.run_mock("collision")
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("Conflict", stderr)
        self.assertEqual(report["status"], "incomplete")
        self.assertEqual(report["cifs"]["setup"], "failed")
        self.assertEqual(report["cleanup"]["cifs"], "failed")
        self.assertEqual((self.root / "share/mock-scope/peer-data").read_text(), "foreign")
        self.assertEqual([event[0] for event in events], [
            "--prepare-cifs-run", "--claim-cifs-run", "--delete-cifs-run", "--delete-cifs-run",
        ])

    def test_inaccessible_second_endpoint_rejects_cells_and_preserves_diagnostic(self):
        _, report, _, _, stderr = self.run_mock("inaccessible")
        self.assertIn("PermissionDenied", stderr)
        self.assertEqual(report["cifs"]["setup"], "failed")
        self.assertEqual(report["cells"], [])
        self.assertEqual(report["cifs"]["cleanup"], {"source": "passed", "destination": "passed"})
        diagnostic = next(op["diagnostics"][0] for op in report["operations"] if op["operation"] == "cifs.verify.destination")
        self.assertEqual(
            (diagnostic["endpoint"], diagnostic["phase"], diagnostic["class"], diagnostic["write_outcome"]),
            ("10.128.61.103", "observe_marker", "PermissionDenied", "not_indicated"),
        )

    def test_marker_failure_preserves_the_acknowledged_scope_create(self):
        _, report, _, _, stderr = self.run_mock("marker_denied")
        self.assertIn("PermissionDenied", stderr)
        claim = next(op for op in report["operations"] if op["operation"] == "cifs.claim.source")
        self.assertEqual((claim["status"], claim["cause"], claim["write_outcome"]),
                         ("failed", "PermissionDenied", "acknowledged"))
        self.assertEqual(
            [(item["phase"], item["write_outcome"]) for item in claim["diagnostics"]],
            [("create_scope", "acknowledged"), ("create_marker", "not_indicated")],
        )
        self.assertEqual(report["cleanup"]["cifs"], "passed")

    def test_failed_wrapper_finalizer_survives_argumentless_manual_recovery(self):
        with self.start("cleanup_failure", lifecycle=True, actions_output=False) as process:
            report, _, _, stderr = self.finish(process)
        self.assertEqual(process.returncode, 1, stderr)
        self.assertIn("Connectivity", stderr)
        self.assertEqual(report["cifs"]["cleanup"], {"source": "failed", "destination": "passed"})
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["phases"], {"execution": 0, "cleanup": 1})
        run_path = self.state / "run.json"
        initial = json.loads(run_path.read_text())

        with self.start("", reconcile=True) as retry:
            report, events, stdout, stderr = self.finish(retry)
        self.assertEqual(retry.returncode, 0, stderr)
        self.assertEqual(report["cleanup"], {"nfs40": "passed", "hdfs": "passed", "s3_dxn": "passed", "cifs": "passed"})
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["phases"], {"execution": 0, "cleanup": 1})
        for state in (initial, json.loads(run_path.read_text()), report):
            self.assertEqual(state["producer_outcome"], "success")
            self.assertEqual(state["initial_finalizer_outcome"], "failure")
        self.assertNotIn("independent cells", stdout)
        with self.assertRaisesRegex(ValueError, "matrix run must be completed"):
            load_validator().validate_report(report)
        attempts = [op for op in report["operations"] if op["operation"] == "cifs.delete.source"]
        self.assertEqual([op["status"] for op in attempts], ["failed", "failed", "passed"])
        self.assertEqual(attempts[0]["write_outcome"], "not_indicated")
        self.assertEqual(sum(event[0] == "--delete-hdfs-run" for event in events), 1)
        self.assertTrue(self.receipt.exists())

    def test_cancelled_recovery_preserves_original_phase_outcomes(self):
        self.run_mock("inaccessible", reconcile=False)
        outcomes = {"producer_outcome": "failure", "lifecycle_outcome": "failure", "initial_finalizer_outcome": "failure"}
        with self.start("", reconcile=True, reconcile_mode="--report-only", producer_outcome="failure",
                        lifecycle_outcome="failure", finalizer_outcome="failure") as record:
            report, _, _, stderr = self.finish(record)
        self.assertEqual(record.returncode, 0, stderr)
        self.assertEqual(report["status"], "incomplete")
        self.assertEqual({key: report[key] for key in outcomes}, outcomes)

        with self.start("kill_cleanup", reconcile=True) as cancelled:
            self.stop_when_ready(cancelled, signal.SIGTERM)
        self.assertEqual(cancelled.returncode, 143)
        after_cancel = json.loads(self.report_path.read_text())
        durable_after_cancel = json.loads((self.state / "run.json").read_text())

        with self.start("", reconcile=True) as retry:
            report, _, _, stderr = self.finish(retry)
        self.assertEqual(retry.returncode, 0, stderr)
        self.assertEqual(report["cleanup"]["cifs"], "passed")
        self.assertEqual(durable_after_cancel["workflow_outcome"], "cancelled")
        for published in (after_cancel, report):
            self.assertEqual(published["status"], "cancelled")
        for state in (after_cancel, durable_after_cancel, report):
            self.assertEqual({key: state[key] for key in outcomes}, outcomes)

    def test_failed_producer_hdfs_cleanup_is_never_retried_by_reconciliation(self):
        with self.start("hdfs_cleanup_failure", lifecycle=True) as producer:
            report, events, _, stderr = self.finish(producer)
        self.assertNotEqual(producer.returncode, 0)
        self.assertIn("hdfs.delete failed: PermissionDenied", stderr)
        self.assertEqual(report["phases"], {"execution": 0, "cleanup": 1})
        self.assertEqual(report["cleanup"], {"nfs40": "passed", "hdfs": "failed", "s3_dxn": "passed", "cifs": "passed"})
        self.assertEqual(sum(event[0] == "--delete-hdfs-run" for event in events), 1)
        with self.start("", reconcile=True) as retry:
            report, events, _, _ = self.finish(retry)
        self.assertEqual(report["cleanup"]["hdfs"], "failed")
        self.assertEqual(sum(event[0] == "--delete-hdfs-run" for event in events), 1)

    def test_crash_after_hdfs_was_touched_only_recovers_cifs_and_dxn(self):
        with self.start("pause_hdfs") as producer:
            self.stop_when_ready(producer, signal.SIGKILL)
        with self.start("", reconcile=True, producer_outcome="cancelled") as retry:
            report, events, _, _ = self.finish(retry)
        self.assertEqual(retry.returncode, 0)
        self.assertEqual(report["status"], "cancelled")
        self.assertEqual(report["phases"], {"execution": None, "cleanup": None})
        self.assertEqual(report["cleanup"], {"nfs40": "passed", "hdfs": "unknown", "s3_dxn": "passed", "cifs": "passed"})
        self.assertNotIn("--delete-hdfs-run", [event[0] for event in events])

    def test_recovery_rechecks_dxn_versioning_before_any_mutation(self):
        with self.start("pause_hdfs") as producer:
            self.stop_when_ready(producer, signal.SIGKILL)
        with self.start("versioned", reconcile=True, producer_outcome="cancelled") as retry:
            report, _, _, stderr = self.finish(retry)
        self.assertNotEqual(retry.returncode, 0, stderr)
        attempts = {op["operation"]: op["status"] for op in report["operations"]}
        self.assertEqual(attempts["dxn.recheck"], "failed")
        self.assertTrue(attempts.keys().isdisjoint({"dxn.abort", "dxn.delete"}))
        self.assertEqual(report["cleanup"]["s3_dxn"], "failed")

    def test_graceful_cancel_after_hdfs_was_touched_cleans_up_in_producer(self):
        with self.start("pause_hdfs", lifecycle=True) as producer:
            self.stop_when_ready(producer, signal.SIGTERM)
        self.assertEqual(producer.returncode, 143)
        with self.start("", reconcile=True, producer_outcome="cancelled") as retry:
            report, events, _, _ = self.finish(retry)
        self.assertEqual(retry.returncode, 0)
        self.assertEqual(report["phases"], {"execution": 143, "cleanup": None})
        self.assertEqual(report["status"], "cancelled")
        self.assertEqual(report["cleanup"], {"nfs40": "passed", "hdfs": "passed", "s3_dxn": "passed", "cifs": "passed"})
        self.assertEqual(sum(event[0] == "--delete-hdfs-run" for event in events), 1)

    def test_missing_receipt_blocks_reconciliation_with_a_claim_in_evidence(self):
        self.run_mock("inaccessible", reconcile=False)
        self.receipt.unlink()
        with self.start("", reconcile=True, producer_outcome="failure") as process:
            report, events, _, stderr = self.finish(process)
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("requires the private receipt", stderr)
        self.assertEqual(report["cleanup"]["cifs"], "not_attempted")
        self.assertNotIn("--delete-cifs-run", [event[0] for event in events])

    def test_peer_cleanup_rechecks_source_after_lost_delete_ack(self):
        self.run_mock("inaccessible", reconcile=False)
        with self.start("lost_delete_ack", reconcile=True, producer_outcome="failure") as process:
            report, events, _, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertEqual(report["cleanup"]["cifs"], "passed")
        source = [op for op in report["operations"] if op["operation"] == "cifs.delete.source"]
        self.assertEqual([op["status"] for op in source], ["failed", "passed"])
        self.assertEqual(source[0]["write_outcome"], "unknown")
        self.assertEqual(source[0]["cause"], "Protocol")
        self.assertEqual(source[0]["diagnostics"][0]["cause"], "OutcomeUnknown")
        self.assertEqual(events[-1], ["--confirm-cifs-run", self.run_id, "source"])

    def assert_cleanup_blocked(self, failure, attempted):
        with self.start("cancel") as producer:
            self.stop_when_ready(producer, signal.SIGTERM)
        scope = self.root / "share/mock-scope"
        sentinel = scope / "single-process-matrix/sentinel"
        sentinel.parent.mkdir()
        sentinel.write_text("inspect")
        for mode in (failure, ""):
            with self.start(mode, reconcile=True) as process:
                report, events, _, stderr = self.finish(process)
            self.assertNotEqual(process.returncode, 0, stderr)
            self.assertEqual(report["cifs"]["cleanup"], {
                role: "failed" if role in attempted else "not_attempted" for role in ("source", "destination")
            })
            self.assertEqual(
                [event for event in events if event[0] in ("--delete-cifs-run", "--confirm-cifs-run")],
                [["--delete-cifs-run", self.run_id, role] for role in attempted],
            )
            self.assertEqual(sentinel.read_text(), "inspect")
            self.assertTrue((scope / ".owner").is_dir())
            self.assertTrue((self.state / "driver").exists())

    def test_corrected_share_retries_the_same_ready_receipt(self):
        with self.start("cancel") as producer:
            self.stop_when_ready(producer, signal.SIGTERM)
        with self.start("wrong_share", reconcile=True) as process:
            report, _, _, stderr = self.finish(process)
        self.assertNotEqual(process.returncode, 0, stderr)
        self.assertEqual(json.loads(self.receipt.read_text())["phase"], "Ready")
        self.assertEqual(report["cifs"]["cleanup"], {"source": "failed", "destination": "failed"})
        with self.start("", reconcile=True) as retry:
            report, _, _, stderr = self.finish(retry)
        self.assertEqual(retry.returncode, 0, stderr)
        self.assertEqual(report["cleanup"]["cifs"], "passed")
        for role in ("source", "destination"):
            attempts = [op for op in report["operations"] if op["operation"] == f"cifs.delete.{role}"]
            self.assertEqual([op["status"] for op in attempts], ["failed", "passed"])
            self.assertEqual(attempts[0]["cause"], "InvalidInput")

    def test_denied_cleanup_observation_preserves_both_endpoints_across_retries(self):
        self.assert_cleanup_blocked("cleanup_marker_denied", ["source"])

    def test_peer_ownership_conflict_after_disconnect_blocks_source_retry(self):
        self.assert_cleanup_blocked("cleanup_peer_conflict", ["source", "destination"])

    def test_blocked_receipt_stops_cleanup_even_if_driver_diagnostics_were_lost(self):
        self.assert_cleanup_blocked("cleanup_blocked_receipt", ["source"])

    def test_failed_transfer_carries_phase_and_unknown_write_to_evidence(self):
        with self.start("transfer_failure", lifecycle=True) as process:
            report, _, _, stderr = self.finish(process)
        self.assertEqual(report["producer_outcome"], "failure")
        self.assertEqual(report["initial_finalizer_outcome"], "success")
        self.assertEqual(report["phases"]["cleanup"], 0)
        self.assertNotEqual(process.returncode, 0, stderr)
        self.assertEqual(report["status"], "failed", stderr)
        self.assertEqual(report["phases"]["execution"], 1)
        operation = next(op for op in report["operations"] if op["operation"] == "local__cifs_fas2750.copy")
        self.assertEqual(operation["write_outcome"], "unknown")
        self.assertEqual([d["phase"] for d in operation["diagnostics"]], ["create_cell", "Publish"])
        cell = next(item for item in report["cells"] if item["gate_id"] == "TS-SINGLE/local__cifs_fas2750")
        self.assertEqual(cell["outcome"], "failed")
        self.assertIsNone(cell["readback_sha256"])

    def stop_when_ready(self, process, sig):
        deadline = time.monotonic() + 20
        try:
            while not (self.root / "ready").exists():
                self.assertIsNone(process.poll())
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
            if sig == signal.SIGKILL:
                os.killpg(process.pid, sig)
            else:
                process.send_signal(sig)
            process.communicate(timeout=10)
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)

    def test_graceful_cancel_reaps_active_transfer_before_reconciliation(self):
        with self.start("cancel", lifecycle=True) as producer:
            self.stop_when_ready(producer, signal.SIGTERM)
        self.assertEqual(producer.returncode, 143)
        self.assertEqual((self.root / "workflow-output").read_text(), "state_created=true\nproducer_outcome=cancelled\n")
        with self.start("", reconcile=True, producer_outcome="cancelled") as process:
            report, events, _, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertEqual(report["status"], "cancelled")
        self.assertEqual(report["cleanup"]["cifs"], "passed")
        transfer = next(op for op in report["operations"] if op["operation"] == "local__cifs_fas2750.copy")
        self.assertEqual((transfer["status"], transfer["cause"], transfer["write_outcome"]), ("failed", "Cancelled", "unknown"))
        self.assertLess(events.index(["transfer-stopped"]), next(i for i, event in enumerate(events) if event[0] == "--delete-cifs-run"))

    def test_cancel_before_first_nfs_write_leaves_foreign_run_untouched(self):
        sentinel = self.root / "nfs" / self.run_id / "sentinel"
        sentinel.parent.mkdir(parents=True)
        sentinel.write_text("foreign")
        with self.start("pause_preload") as producer:
            self.stop_when_ready(producer, signal.SIGTERM)
        with self.start("", reconcile=True, producer_outcome="cancelled") as retry:
            report, events, _, stderr = self.finish(retry)
        self.assertEqual(retry.returncode, 0, stderr)
        self.assertFalse(any(event[0] in ("--claim-nfs40-run", "--delete-nfs40-run") for event in events))
        self.assertEqual(report["cleanup"]["nfs40"], "not_attempted")
        self.assertEqual(sentinel.read_text(), "foreign")

    def test_nfs_collision_never_grants_cleanup_authority(self):
        sentinel = self.root / "nfs" / self.run_id / "sentinel"
        sentinel.parent.mkdir(parents=True)
        sentinel.write_text("foreign")
        process, report, events, _, stderr = self.run_mock("")
        self.assertNotEqual(process.returncode, 0, stderr)
        self.assertEqual(sum(event[0] == "--claim-nfs40-run" for event in events), 1)
        self.assertFalse(any("nfs40" in event or event[0] == "--delete-nfs40-run" for event in events))
        self.assertEqual(report["cleanup"]["nfs40"], "unknown")
        self.assertTrue((self.state / "driver").exists())
        self.assertEqual(sentinel.read_text(), "foreign")

    def test_unconfirmed_nfs_claim_stays_blocked_on_retry(self):
        self.run_mock("nfs_unknown", reconcile=False)
        with self.start("", reconcile=True, producer_outcome="failure") as retry:
            report, events, _, stderr = self.finish(retry)
        self.assertNotEqual(retry.returncode, 0, stderr)
        self.assertEqual(report["cleanup"]["nfs40"], "unknown")
        self.assertNotIn("--delete-nfs40-run", [event[0] for event in events])
        self.assertTrue((self.root / "nfs" / self.run_id).exists())
        self.assertTrue((self.state / "driver").exists())

    def test_nfs_cleanup_redacts_raw_output_and_records_failure(self):
        with self.start("cancel") as producer:
            self.stop_when_ready(producer, signal.SIGTERM)
        with self.start("nfs_denied", reconcile=True, producer_outcome="cancelled") as retry:
            report, _, _, stderr = self.finish(retry)
        self.assertNotEqual(retry.returncode, 0)
        self.assertIn("nfs40.delete failed: PermissionDenied", stderr)
        self.assertEqual(report["cleanup"]["nfs40"], "failed")
        attempt = next(op for op in report["operations"] if op["operation"] == "nfs40.delete")
        self.assertEqual(attempt["diagnostics"][0]["phase"], "delete_data")
        self.assertEqual(attempt["write_outcome"], "unknown")
        self.assertTrue((self.state / "nfs40-receipt.json").exists())
        with self.start("", reconcile=True) as retry:
            report, _, _, stderr = self.finish(retry)
        self.assertEqual(retry.returncode, 0, stderr)
        self.assertEqual(report["cleanup"]["nfs40"], "passed")
        self.assertFalse((self.state / "nfs40-receipt.json").exists())
        attempts = [op for op in report["operations"] if op["operation"] == "nfs40.delete"]
        self.assertEqual([op["write_outcome"] for op in attempts], ["unknown", "acknowledged"])

    def test_legacy_nfs_mount_never_authorizes_the_saved_driver(self):
        self.run_mock("inaccessible", reconcile=False)
        (self.state / "nfs40.mount").write_text("legacy")
        with self.start("", reconcile=True, producer_outcome="failure") as retry:
            _, events, _, stderr = self.finish(retry)
        self.assertNotEqual(retry.returncode, 0, stderr)
        self.assertIn("cannot establish ownership", stderr)
        self.assertNotIn("--delete-nfs40-run", [event[0] for event in events])
        self.assertTrue((self.state / "driver").exists())

    def test_nfs_cancel_reaps_worker_and_preserves_receipt(self):
        with self.start("cancel") as producer:
            self.stop_when_ready(producer, signal.SIGTERM)
        (self.root / "ready").unlink()
        receipt = self.state / "nfs40-receipt.json"
        with self.start("nfs_cleanup_worker", reconcile=True, producer_outcome="failure") as process:
            self.stop_when_ready(process, signal.SIGTERM)
        self.assertEqual(process.returncode, 143)
        self.assertFalse(pathlib.Path(f"/proc/{int((self.root / 'ready').read_text())}").exists())
        self.assertTrue(receipt.exists())
        report = json.loads(self.report_path.read_text())
        attempt = next(op for op in report["operations"] if op["operation"] == "nfs40.delete")
        self.assertEqual((attempt["cause"], attempt["write_outcome"]), ("Cancelled", "unknown"))
        self.assertTrue((self.state / "driver").exists())
        subprocess.run(["flock", "--nonblock", str(self.state / "run.lock"), "true"], check=True)

    def test_lifecycle_keeps_locks_until_cancelled_cleanup_workers_exit(self):
        with self.start("cleanup_worker", lifecycle=True) as process:
            deadline = time.monotonic() + 15
            ready = self.root / "ready"
            while not (ready.exists() and ready.stat().st_size):
                self.assertIsNone(process.poll())
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
            worker = int(ready.read_text())
            process.send_signal(signal.SIGTERM)
            for lock in (self.root / "lab.lock", self.state / "run.lock"):
                probe = subprocess.run(["flock", "--nonblock", str(lock), "true"], check=False)
                self.assertEqual(probe.returncode, 1)
            report, events, _, _ = self.finish(process)
        self.assertEqual(process.returncode, 143)
        self.assertFalse(pathlib.Path(f"/proc/{worker}").exists())
        self.assertEqual(report["status"], "cancelled")
        self.assertEqual(report["initial_finalizer_outcome"], "cancelled")
        self.assertNotIn("lifecycle_outcome", report)
        self.assertEqual([event[2] for event in events if event[0] == "--delete-cifs-run"], ["source"])
        self.assertEqual(report["cifs"]["cleanup"], {"source": "failed", "destination": "not_attempted"})

    def test_expired_operation_reaps_its_term_resistant_worker(self):
        worker_path = self.root / "worker"
        worker = textwrap.dedent("""\
            import os, pathlib, signal, sys
            if os.fork() == 0:
                signal.signal(signal.SIGTERM, signal.SIG_IGN)
                pathlib.Path(sys.argv[1]).write_text(str(os.getpid()))
                while True:
                    signal.pause()
            signal.pause()
            """)
        result = subprocess.run(
            [sys.executable, str(OPERATION_PATH), str(os.getpid()), "1s", "1",
             sys.executable, "-c", worker, str(worker_path)],
            check=False, timeout=8,
        )
        self.assertEqual(result.returncode, 137)
        self.assertFalse(pathlib.Path(f"/proc/{worker_path.read_text()}").exists())

    def test_kill_during_claim_recovers_from_durable_receipt_after_runtime_loss(self):
        with self.start("kill_claim", lifecycle=True) as producer:
            self.stop_when_ready(producer, signal.SIGKILL)
        self.assertEqual((self.root / "workflow-output").read_text(), "state_created=true\n")
        self.assertTrue(self.receipt.exists())
        shutil.rmtree(self.lab_root)
        with self.start("", reconcile=True, producer_outcome="cancelled") as process:
            report, _, _, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertEqual(report["status"], "cancelled")
        self.assertEqual(report["cells"], [])
        self.assertEqual(report["cifs"]["setup"], "interrupted")
        self.assertEqual(report["cleanup"]["cifs"], "passed")
        self.assertFalse((self.root / "share/mock-scope").exists())
        claim = next(op for op in report["operations"] if op["operation"] == "cifs.claim.source")
        self.assertEqual(claim["write_outcome"], "unknown")

    def test_unconfirmed_scope_create_keeps_driver_and_can_never_pass_by_absence(self):
        with self.start("kill_scope_create") as producer:
            self.stop_when_ready(producer, signal.SIGKILL)
        scope = self.root / "share" / "mock-scope"
        self.assertFalse(scope.exists())
        for late_commit in (False, True):
            if late_commit:
                scope.mkdir(parents=True)
            with self.start("", reconcile=True, producer_outcome="cancelled") as process:
                report, _, _, stderr = self.finish(process)
            self.assertNotEqual(process.returncode, 0, stderr)
            self.assertEqual(report["cifs"]["cleanup"], {"source": "failed", "destination": "failed"})
            self.assertTrue(self.receipt.exists())
            self.assertTrue((self.state / "driver").exists())
            self.assertEqual(scope.exists(), late_commit)
            deletes = [op for op in report["operations"] if op["operation"].startswith("cifs.delete.")]
            self.assertTrue(deletes and all(op["write_outcome"] == "unknown" for op in deletes))

    def test_report_only_finalizes_interrupted_operations_without_remote_calls(self):
        with self.start("kill_claim") as producer:
            self.stop_when_ready(producer, signal.SIGKILL)
        self.env["RUNNER_TEMP"] = str(self.root / "unavailable-runner-temp")
        with self.start("", reconcile=True, producer_outcome="cancelled", reconcile_mode="--report-only") as process:
            report, events, _, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertEqual(report["status"], "cancelled")
        self.assertEqual(report["cifs"]["setup"], "interrupted")
        self.assertEqual(report["cleanup"]["cifs"], "not_attempted")
        self.assertEqual([event[0] for event in events], ["--prepare-cifs-run", "--claim-cifs-run"])

    def test_kill_after_marker_delete_preserves_the_interrupted_attempt_and_retries(self):
        self.run_mock("inaccessible", reconcile=False)
        with self.start("kill_cleanup", reconcile=True, producer_outcome="failure") as interrupted:
            self.stop_when_ready(interrupted, signal.SIGKILL)
        self.assertEqual(json.loads(self.receipt.read_text())["phase"], "Finalizing")
        with self.start("", reconcile=True) as process:
            report, _, _, stderr = self.finish(process)
        self.assertEqual(process.returncode, 0, stderr)
        self.assertEqual(report["status"], "incomplete")
        self.assertEqual(report["cleanup"]["cifs"], "passed")
        attempts = [op for op in report["operations"] if op["operation"] == "cifs.delete.source"]
        self.assertEqual([op["status"] for op in attempts], ["interrupted", "passed"])
        self.assertEqual(attempts[0].get("diagnostics"), [namespace_event("delete_marker", "source", "10.128.61.102")])


if __name__ == "__main__":
    unittest.main()
