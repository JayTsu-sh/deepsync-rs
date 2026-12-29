"""Nightly inventory and independent assertions for isolated lab observations."""
import argparse
import contextlib
import signal
import time
from collections import Counter
import lab_session
import local_scope
import single_callbacks
import nfs_rpc
from lab_session import RestoreFailed
import guest_session
import guest_storage
import fault_steps
import fixture_cleanup
import importlib
import shutil
from fixtures.smb_tree import prepare, same_size_updates
from smb_cases import PHASES, profiles
from suite_report import SuiteReport
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

engine = importlib.import_module("run-fault-case")
LOCAL = {"MT_DSET-ANY-0001", "FI_PRC-CSYNC_LOC_LOC-0001", "FI_NET-FSYNC_LOC_LOC-0001"}


def matrix():
    return (c.raw["scenario"] for c in engine.load_cases() if "scenario" in c.raw)


def require(ok, field):
    if not ok:
        raise ValueError(field)


valid_id = fault_steps.valid_id


def verify_interruption(data, scan):
    before = data["interruption"]
    require(valid_id(before["execution"]) and valid_id(data["execution"])
            and before["execution"] != data["execution"]
            and before["job_id"] == data["job_id"] and valid_id(data["job_id"])
            and before["exit_observed"] is True and 0 < before["progress"] < 1
            and all(type(t) is int for t in (before["exit_ms"], before["snapshot_ms"], data["resume_ms"]))
            and 0 <= before["exit_ms"] <= before["snapshot_ms"] < data["resume_ms"],
            "interruption evidence")
    if scan:
        fault_steps.verify_scan_snapshot(before)


def verify_scan_outage(spec, data):
    from fixtures.d1_tree.build import plan

    verify_interruption(data, True)
    point = data["interruption"]
    trigger, = [s["trigger"] for s in spec["steps"] if s.get("hook") == "pve-guest-stop"]
    wait, = [s["expect"] for s in spec["steps"] if s["kind"] == "expect-exit" and s["expect"].get("nonzero")]
    total = sum(map(len, plan()))
    observed = point.get("trigger_rows")
    require(type(observed) is int and trigger["min_pct"] * total <= observed * 100 <= trigger["max_pct"] * total
            and point["progress"] == observed / total and observed <= point["durable_rows"] <= total,
            "scan injection progress")
    require(point["exit_ms"] == data["recovered_or_stopped_ms"]
            and 0 <= point["exit_ms"] - data["injected_ms"] <= engine.parse_duration(wait["within"]) * 1000,
            "scan exit timing")


def verify_copy_history(phase, data, interrupted, failed):
    # There may be two distinct interruptions: preparation of a checkpoint,
    # then loss of the executor while the successor is running.
    rounds = data.get("rounds", [])
    incremental = phase == "migrate.incremental"
    resume = phase == "migrate.resume"
    stages = ["baseline"] if incremental else (["interrupted"] if resume else [])
    if interrupted:
        stages.append("interrupted")
    if failed:
        stages.append("failed")
    stages.append("after" if incremental else "baseline")
    require([r["stage"] for r in rounds] == stages
            and all(type(r["generation"]) is int and r["generation"] == i and valid_id(r["execution"])
                    for i, r in enumerate(rounds, 1))
            and len({r["execution"] for r in rounds}) == len(rounds)
            and data["execution"] == rounds[-1]["execution"], "copy history")
    if resume or interrupted:
        require(valid_id(data.get("job_id")) and all(r.get("job_id") == data["job_id"] for r in rounds
                if r["stage"] != "failed"), "copy job")
    if resume:
        require(rounds[0]["execution"] == data.get("checkpoint_execution")
                and rounds[0].get("checkpoint_before") == data["checkpoint_before"], "copy checkpoint identity")
    if interrupted or failed:
        point = data["interruption"] if interrupted else data["fault_round"]
        require(point["execution"] == rounds[-2]["execution"]
                and type(point.get("generation")) is int and point["generation"] == rounds[-2]["generation"],
                "copy interruption identity")


def verify_timing(data, detect_ms, recovery_ms):
    keys = ["injected_ms", "detected_ms"]
    if recovery_ms is not None:
        keys.append("recovered_or_stopped_ms")
    require(all(type(data.get(k)) is int and data[k] >= 0 for k in keys), "missing or invalid fault timing")
    detected = data["detected_ms"]
    require(0 <= detected - data["injected_ms"] <= detect_ms, "detection")
    if recovery_ms is not None:
        require(0 <= data["recovered_or_stopped_ms"] - detected <= recovery_ms, "recovery")


def verify_uploads(data):
    prefix = data["run_prefix"]
    pages = data["upload_pages"]
    require(type(data["CompleteMultipartUpload_503"]) is int and 0 < data["CompleteMultipartUpload_503"] <= data["hits"]
            and data["size_mib"] == 64 and data["part_mib"] == 8 and prefix and pages
            and data["list_operation"] == "ListMultipartUploads", "multipart")
    marker = (None, None)
    seen = set()
    for index, page in enumerate(pages):
        require(not page.get("Delimiter") and not page.get("CommonPrefixes"), "grouped listing")
        require(page["Prefix"] == prefix and page["Uploads"] == [], "incomplete upload")
        require((page.get("KeyMarker") or None, page.get("UploadIdMarker") or None) == marker
                and marker not in seen, "pagination gap")
        seen.add(marker)
        more = index < len(pages) - 1
        require(page["IsTruncated"] is more, "missing or extra page")
        if more:
            marker = (page["NextKeyMarker"], page.get("NextUploadIdMarker") or None)
            require(marker[0], "missing next key")


def verify_power(case, data):
    cluster = case.get("fault") == "cluster-power"
    interval = fault_steps.power_interval(case, data["offline"], data["power_windows"])
    start, end, _ = interval
    if cluster or case.get("role") == "executor":
        point = data["interruption"]
        fault_steps.check_outage(interval, point["exit_ms"], point["snapshot_ms"])
        require(type(data["resume_ms"]) is int and data["resume_ms"] > point["snapshot_ms"],
                "restart before snapshot")
    if cluster:
        require(data["rerun"] is True, "missing cluster rerun")
    else:
        executor = data["executor_node"]
        require(data["role"] == case["role"] and type(executor) is int and executor in range(3)
                and (executor == case["node"]) == (case["role"] == "executor"), "executor role")
        require(type(data["probe_ms"]) is int and start <= data["probe_ms"] < end and data["degraded_write_ok"] is True,
                "degraded write")
        if case["role"] == "before-start":
            require(type(data["task_started_ms"]) is int and start <= data["task_started_ms"] < end, "startup window")


verify_restore = guest_session.verify_restore


def expected_target(fixture):
    # delete_target=false preserves old paths, including the source of a rename.
    files = dict(fixture["baseline"]["files"])
    if "after" in fixture:
        files.update(fixture["after"]["files"])
    return {path: item["sha256"] for path, item in files.items()}


def verify_report(data, errors):
    report = data["callback"]
    require(valid_id(data["execution"]) and report["execution"] == data["execution"]
            and report["errors"] == errors, "callback")
    require(all(e["category"] in ("task", "entry") for e in errors), "error category")
    tasks = sum(e["category"] == "task" for e in errors)
    require(type(report["task_error_count"]) is int and report["task_error_count"] == tasks
            and type(report["error_count"]) is int and report["error_count"] == len(errors) - tasks,
            "count")
    require(data["ch_report"] == report, "ch_report")


def verify_sessions(case, sessions):
    endpoints = {side for side, backend in zip(("source", "target"), case["path"].split("->"))
                 if backend == "smb-rs"}
    require(set(sessions) == endpoints, "SMB endpoints")
    for session in sessions.values():
        require(session["dialect"] in ("2.0.2", "2.1", "3.0", "3.0.2", "3.1.1"), "SMB dialect")
        require(type(session["signing_required"]) is bool and type(session["signed"]) is bool
                and (not session["signing_required"] or session["signed"]), "SMB signing")


def verify_versions(fixture, rounds, *, scan=True):
    names = same_size_updates(fixture)
    require(names and [r["stage"] for r in rounds] == ["baseline", "after"], "incremental version rounds")
    before, after = rounds
    require(before["generation"] != after["generation"] and (not scan or int(before["epoch"]) < int(after["epoch"])),
            "incremental generation")
    if not scan:
        baseline = fixture["baseline"]["files"]
        changed = {path for path, value in fixture["after"]["files"].items() if value != baseline.get(path)}
        sequences = after["changed_sequences"]
        require(set(sequences) == changed and all(type(seq) is int and
                before["generation"] < seq <= after["generation"] for seq in sequences.values()),
                "stale copy version")
    for row in rounds:
        source, archived = row["source_versions"], row["ch_versions"]
        require(sorted(source) == names and source == archived
                and all(type(v) is int and v > 0 for v in [*source.values(), *archived.values()]),
                "incremental version evidence")
    require(all(before["source_versions"][name] != after["source_versions"][name] for name in names),
            "indistinguishable source versions")


def verify_scan_events(fixture, after):
    # 同一改名可表示为保留身份的 rename，也可由无稳定身份的后端报告一删一增。
    # 以多重集核对，不能让重复事件抵消其他路径的遗漏。
    changes = fixture["changes"]
    renames = {(c["path"], c["to"]) for c in changes if c["operation"] == "rename"}
    expected = Counter()
    for change in changes:
        op, path = change["operation"], change["path"]
        if op == "rename":
            expected["deleted", path] += 1
            expected["new", change["to"]] += 1
        else:
            expected[{"add":"new", "delete":"deleted", "modify":"changed",
                      "overwrite-same-size":"changed"}[op], path] += 1
    actual = Counter()
    directories = set(fixture["after"]["dirs"])
    for row in after["events"]:
        require(str(row["epoch"]) == str(after["epoch"]), "foreign scan event epoch")
        op, path = row["operation_type"], row["relative_path"]
        if op == "rename":
            old = row.get("comment")
            require((old, path) in renames, "wrong rename source")
            actual["deleted", old] += 1
            actual["new", path] += 1
        elif op in ("data_changed", "both_changed"):
            actual["changed", path] += 1
        elif op == "metadata_changed" and path in directories:
            directories.remove(path)
        else:
            require(op in ("new", "deleted"), "unexpected scan event")
            actual[op, path] += 1
    # 对象或文件被整体替换、跨轮身份改变时会产生同路径的一删一增。
    for op, path in expected:
        if op == "changed" and actual["new", path] and actual["deleted", path]:
            actual["new", path] -= 1
            actual["deleted", path] -= 1
            actual["changed", path] += 1
    require(+actual == expected, "incremental event mismatch")


def verify_unfinished_scan(phase, data, point):
    fault_steps.verify_scan_snapshot(point, phase)
    rounds = data["rounds"]
    current = rounds[-1]
    epoch = int(point["epoch"])
    require(current["attempt"] == data["execution"] and epoch > 0
            and 0 < point["durable_rows"] < len(data["expected_rows"]), "partial scan")
    if phase == "scan.incremental":
        require(point["generation_before"] == rounds[0]["generation"]
                and int(rounds[0]["epoch"]) < epoch, "wrong incremental baseline")
    if phase == "scan.resume":
        require(epoch == int(current["epoch"]), "wrong resumed scan")
    else:
        require(epoch < int(current["epoch"]), "wrong restarted scan")


def verify_hits(data):
    require(type(data.get("hits")) is int and data["hits"] > 0, "missing fault hits")


def verify_exits(spec, data):
    exits = data.get("exits")
    waits = [step for step in spec["steps"] if step["kind"] == "expect-exit"]
    require(isinstance(exits, dict) and set(exits) == {s["spawn"] for s in waits}, "missing step exits")
    for step in waits:
        code = exits[step["spawn"]]
        require(type(code) is int and ((code != 0) if step["expect"].get("nonzero") else (code == 0)),
                "unexpected step exit")


def verify(case, data, fixture=None, *, budget=None):
    if "manifest" in case:
        spec = case["manifest"]
        require(data["id"] == spec["id"], "manifest")
        require(type(data.get("exit_code")) is int and data["exit_code"] == 0, "final exit")
        if "scenario" in spec:
            guest_session.check_dacl(spec, data.get("checkpoint_dacl"))
            return verify(spec["scenario"], data, fixture, budget=spec.get("budget", {}))
        verify_hits(data)
        verify_exits(spec, data)
        for check in spec["keywords"]["verify"]:
            require(data["checks"][check] is True, check)
        if "interruption" in spec["keywords"]["verify"]:
            verify_scan_outage(spec, data)
        if spec["keywords"]["phase"].startswith("scan."):
            budget = spec["budget"]
            verify_timing(data, engine.parse_duration(budget["detect"]) * 1000,
                          engine.parse_duration(budget["scan_recovery_window"]) * 1000)
        if spec["id"] == "FI_PWR-FSYNC_NFS3_LOC-0001":
            require(len(data["offline"]) == 1 and data["offline"][0] in range(3), "offline node")
            verify_power(dict(role="before-start", node=data["offline"][0]), data)
        if "callback-error-count" in spec["keywords"]["verify"]:
            single_callbacks.verify(spec, data, fixture)
        if "CIFS_S3" in spec["id"]:
            verify_uploads(data)
        return
    phase = case["phase"]
    fault = case["fault"]
    require(data["case"] == case, "identity")
    if "protocol_code" in case:
        require(data["observed_profiles"] == profiles(case), "actual storage profiles")
    if "smb-rs" in case["path"].split("->"):
        require(data["client"] == "smb-rs", "SMB client")
    if phase.endswith("incremental"):
        require(data["baseline_committed"] and data["delta_applied"], "delta")
        require(fixture is not None, "incremental fixture")
        rounds = data["rounds"]
        if phase == "scan.incremental":
            verify_versions(fixture, rounds)
            first, after = rounds
            require(valid_id(first.get("attempt")) and after.get("attempt") == data["execution"]
                    and first["attempt"] != after["attempt"]
                    and data["callback"].get("round_id") == f"scan_result:{after['epoch']}",
                    "incremental attempt")
            verify_scan_events(fixture, after)
        else:
            require(len(rounds) >= 2, "copy history")
            verify_versions(fixture, [rounds[0], rounds[-1]], scan=False)
    if phase.endswith("resume"):
        require(type(data["checkpoint_before"]) is int and data["checkpoint_before"] > 0
                and data["resume_started"] is True, "resume")
        if phase == "scan.resume":
            point = data["interrupted_snapshot"]
            verify_unfinished_scan(phase, data, point)
            require(point["checkpoint"] == data["checkpoint_before"], "wrong interrupted checkpoint")
        if phase == "migrate.resume":
            facts = fault_steps.copy_checkpoint(case, data["checkpoint_before"], data)
            if "multipart_checkpoint_persisted" in facts:
                require(data["remaining_uploads"] == [], "multipart resume")
    interrupted = fault == "cluster-power" or case.get("role") == "executor"
    permanent = fault in ("access-denied", "share-unavailable", "disk-full", "rename-denied", "sharing-violation")
    if phase.startswith("migrate.") and (interrupted or permanent or phase != "migrate.full"):
        verify_copy_history(phase, data, interrupted, permanent)
    if fault != "normal":
        verify_hits(data)
        require(data["injected"] == fault, "fault")
        if case.get("role") != "before-start":
            require(0 < data["progress"] < 1, "trigger")
        if fault in ("node-power", "cluster-power"):
            verify_power(case, data)
        if fault == "node-power" and case["role"] == "before-start":
            # A healthy rerun cannot establish that the degraded start succeeded.
            require(valid_id(data["degraded_execution"])
                    and data["degraded_execution"] == data["execution"]
                    and data["degraded_exit_code"] == 0, "degraded execution")
        if interrupted:
            verify_interruption(data, phase.startswith("scan"))
            if phase.startswith("scan"):
                point = data["restart_snapshot"]
                verify_unfinished_scan(phase, data, point)
                require(all(point[k] == data["interruption"].get(k) for k in (
                    "epoch", "generation_before", "generation_at_snapshot", "checkpoint", "durable_rows")),
                    "power snapshot mismatch")
                if phase == "scan.resume":
                    fault_steps.verify_resume_progress(data["interrupted_snapshot"], point)
        if fault.endswith("loss"):
            require(data["other_network_up"] is True, "network")
            allowed = ("source", "clickhouse") if phase.startswith("scan.") else ("source", "target", "clickhouse")
            require(data.get("dependency") in allowed, "network dependency")
        scan = phase.startswith("scan.")
        if scan or fault.endswith("-loss"):
            limits = budget if budget is not None else {"detect":"30s", "scan_recovery_window":"3s"}
            require("detect" in limits and (not scan or "scan_recovery_window" in limits), "missing timing budget")
            verify_timing(data, engine.parse_duration(limits["detect"]) * 1000,
                          engine.parse_duration(limits["scan_recovery_window"]) * 1000 if scan else None)
            if scan and fault in ("node-power", "cluster-power"):
                stopped = fault == "cluster-power" or case.get("role") == "executor"
                require(data["detected_ms"] == max(w["off_ms"] for w in data["power_windows"])
                        and data["recovered_or_stopped_ms"] == (data["interruption"]["exit_ms"]
                                                               if stopped else data["probe_ms"]),
                        "power timing mismatch")
    verify_sessions(case, data.get("smb_sessions", {}))
    errors = data["expected_errors"]
    if permanent:
        failed = data["fault_round"]
        require(failed["execution"] != data["execution"] and failed["committed"] is False
                and failed["exit_code"] != 0, "failed attempt")
        if fault == "share-unavailable":
            require(len(errors) == 1 and errors[0]["category"] == "task"
                    and errors[0]["reason"] == fault and errors[0]["path"] in ("", "."), "share cause")
        else:
            require(errors and all(e["reason"] == fault and e["path"] for e in errors), "cause")
        verify_report(failed, errors)
        if phase.startswith("scan."):
            point = failed["snapshot"]
            verify_unfinished_scan(phase, data, point)
            require(failed["round_id"] == f"scan_result:{point['epoch']}", "wrong failed scan")
        else:
            require(failed["phase"] == "failed", "copy retry history")
    else:
        require(errors == [], "recovered fault counted as error")
    if fault == "session-reset":
        require(data["reconnected"] is True, "transient")
    verify_report(data, [])
    expected = data["expected_rows"]
    if fixture is not None:
        final = fixture.get("after", fixture["baseline"])
        expected = final["dirs"] + list(final["files"])
        require(sorted(data["expected_rows"]) == sorted(expected), "fixture rows")
    require(expected and sorted(data["ch_rows"]) == sorted(expected)
            and len(set(expected)) == len(expected), "ch_rows")
    require(data["committed"] is True and data.get("premature_commit", False) is False, "generation")
    if phase.startswith("scan"):
        require(data.get("premature_delete", False) is False and type(data["checkpoint"]) is int
                and data["checkpoint"] == len(expected), "checkpoint")
    else:
        target = expected_target(fixture) if fixture is not None else data["source_hashes"]
        require(data["source_hashes"] and target == data["target_hashes"]
                and not data["partial_files"], "target")


@contextlib.contextmanager
def driver_work():
    work = Path(tempfile.mkdtemp(prefix="fi-driver-"))
    failed = False
    try:
        yield str(work)
    except RestoreFailed:
        failed = True
        raise
    finally:
        # Never bypass a failed ownership check by deleting its parent.
        receipts = ("owned-nfs-path", "local-claims", "hdfs-receipt")
        if failed or any((work/name).exists() for name in receipts):
            try:
                fixture_cleanup.remove_private_files(work, "guard-ready")
            except OSError as exc:
                raise RestoreFailed("private work cleanup failed") from exc
        else:
            try:
                shutil.rmtree(work)
            except OSError as exc:
                raise RestoreFailed("private work cleanup failed") from exc


def stop_on_termination(signum, frame):
    # 使工作流取消也经过驱动和租约的 finally 清理。
    raise SystemExit(128 + signum)


def run_driver(command, *, input, timeout):
    """单个驱动动作独占进程组。恢复前必须收束同组的负载和观察程序。"""
    process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               text=True, start_new_session=True)
    try:
        try:
            stdout, _ = process.communicate(input, timeout=timeout)
        finally:
            local_scope.terminate_group(process)
        if process.returncode:
            raise subprocess.CalledProcessError(process.returncode, command)
        return subprocess.CompletedProcess(command, process.returncode, stdout)
    finally:
        process.stdin.close()
        process.stdout.close()


def isolated(driver, case, evidence=None):
    spec = case.get("manifest", {})
    if evidence is None:
        evidence = engine.EVIDENCE_ROOT / uuid.uuid4().hex / spec.get("id", "driver")
    total = engine.parse_duration(spec.get("budget", {}).get("total"), 1800)
    if not nfs_rpc.applicable(spec) or len(spec["keywords"]["fault_mode"]) == 1:
        run_window(driver, case, evidence, total)
        return
    evidence.mkdir(mode=0o700, parents=True)
    summary = {"hits": 0, "rpc_variants": {m: {"status":"not_run"} for m in spec["keywords"]["fault_mode"]}}
    attempts = set()
    for mode in spec["keywords"]["fault_mode"]:
        variant = nfs_rpc.variant(spec, mode)
        summary["rpc_variants"][mode] = {"status": "failed"}
        try:
            result, used = run_window(driver, dict(case, manifest=variant), evidence/mode, total)
            total -= used
            ids = {v["attempt_id"] for v in result["ch_attempts"].values()}
            require(not ids.intersection(attempts), "reused attempt across RPC variants")
            attempts.update(ids)
            summary["hits"] += result["hits"]
            summary["rpc_variants"][mode] = dict(status="passed", **{
                k:result[k] for k in ("hits", "injected_ms", "detected_ms", "recovered_or_stopped_ms") if k in result})
        except BaseException:
            # A reporting failure must not mask unconfirmed restoration or cancellation.
            with contextlib.suppress(OSError):
                (evidence/"run.json").write_text(json.dumps(summary))
            raise
        (evidence/"run.json").write_text(json.dumps(summary))


def run_window(driver, case, evidence, total):
    spec = case.get("manifest", {})
    require(total > 0, "exhausted workload budget")
    evidence.mkdir(mode=0o700, parents=True)
    (evidence / "case.json").write_text(json.dumps(case))
    with driver_work() as work, contextlib.ExitStack() as listeners:
        case, observations = single_callbacks.bind(listeners, case, evidence)
        if "scenario" in spec or "D2" in spec.get("keywords", {}).get("dataset", []):
            root = Path(work) / "dataset"
            digest = prepare(root, spec["keywords"]["dataset"])
            case = dict(case, dataset_sha256=digest)
            shutil.copyfile(root / "manifest.json", evidence / "dataset.json")

        def call(action, timeout):
            out = run_driver([driver, action, work], input=json.dumps(case), timeout=timeout)
            result = json.loads(out.stdout)
            if action == "run" and observations:
                listeners.close()  # Drain in-flight HTTP handlers before taking the evidence snapshot.
                result["http_callbacks"] = single_callbacks.read(observations)
            (evidence / (action + ".json")).write_text(json.dumps(result))
            return result

        stepped = False
        try:
            ready = call("prepare", 540)
            stepped = ready.get("protocol") == "lisa-steps-v1"
            if stepped:
                fault_steps.verify_step(spec, "prepare", ready)
            require(ready["isolated"] is True and ready["watchdog_armed"] is True, "isolation")
            guest_session.check_dacl(spec, ready.get("checkpoint_dacl"))
            started = time.monotonic()
            if stepped:
                result = fault_steps.execute(spec, call, total)
                (evidence / "run.json").write_text(json.dumps(result))
            else:
                result = call("run", total)
            if "protected-checkpoint-dacl" in spec.get("preconditions", []):
                require(result.get("checkpoint_dacl", ready["checkpoint_dacl"]) == ready["checkpoint_dacl"],
                        "conflicting DACL preflight")
                result["checkpoint_dacl"] = ready["checkpoint_dacl"]
                (evidence / "run.json").write_text(json.dumps(result))
            fixture = None
            if "dataset_sha256" in case:
                require(result["dataset_sha256"] == case["dataset_sha256"], "dataset identity")
                fixture = json.loads((evidence / "dataset.json").read_text())
                final = fixture.get("after", fixture["baseline"])
                if "scenario" in spec:
                    require(sorted(result["observed_paths"]) == sorted(final["dirs"] + list(final["files"])),
                            "independent path inventory")
                    if spec["scenario"]["phase"].startswith("migrate"):
                        require(result["source_hashes"] == {k: v["sha256"] for k, v in final["files"].items()},
                                "fixture bytes")
            verify(case, result, fixture)
            elapsed = time.monotonic() - started
            require(elapsed <= total, "workload deadline exceeded")
            return result, elapsed
        finally:
            try:
                restored = call("restore", 1200)
                if stepped or "case_id" in restored or "action" in restored:
                    fault_steps.verify_step(spec, "restore", restored)
                verify_restore(case, restored)
            except Exception as exc:
                raise RestoreFailed("restore failed, stop suite and recover lab") from exc


def verified_guest(case, evidence):
    evidence.mkdir(mode=0o700, parents=True)
    with tempfile.TemporaryDirectory() as work:
        root = Path(work) / "dataset"
        digest = prepare(root, case.keywords["dataset"])
        fixture = json.loads((root/"manifest.json").read_text())
        final = fixture.get("after", fixture["baseline"])
        result = guest_session.execute(case, evidence, total=engine.parse_duration(case.budget["total"]))
        try:
            verify_restore({"manifest": case.raw}, result["restoration"])
        except (KeyError, ValueError, TypeError, AttributeError) as exc:
            raise RestoreFailed("missing guest restoration evidence") from exc
        require(result["dataset_sha256"] == digest, "guest dataset")
        require(sorted(result["observed_paths"]) == sorted(final["dirs"] + list(final["files"])),
                "guest source inventory")
        if case.raw["scenario"]["phase"].startswith("migrate"):
            require(result["source_hashes"] == {k: v["sha256"] for k, v in final["files"].items()},
                    "guest source bytes")
        verify({"manifest": case.raw}, result, fixture)


def adapter_for(case):
    if guest_storage.services(case.raw.get("scenario") or {}):
        return "guest-storage"
    if guest_session.supports(case):
        return "guest"
    if guest_session.runner_network(case.raw.get("scenario") or {}):
        return "runner-network"
    if lab_session.nfs_case(case) or lab_session.object_case(case) or lab_session.hdfs_case(case):
        return "runner-normal"
    return "external"


def configured(adapter):
    guest = Path(os.getenv("FI_GUEST_SOCKET", "")).is_socket()
    lease = Path(os.getenv("FI_LEASE_SOCKET", "")).is_socket()
    return {"guest": guest, "guest-storage": guest, "runner-network": guest and lease,
            "runner-normal": lease, "external": False}[adapter]


def resolve_adapter(case):
    route = adapter_for(case)
    if configured(route):
        return route, None
    driver = os.getenv("LISA_FI_DRIVER")
    return "external", shutil.which(driver) if driver else None


def run_isolated(c, summary=None):
    evidence = engine.EVIDENCE_ROOT / uuid.uuid4().hex / c.id
    verdict = dict(case_id=c.id, started_at=engine.utcnow(), status="failed")
    try:
        route, driver = resolve_adapter(c)
        if route.startswith("runner-"):
            with lab_session.lease(c) as adapter:
                isolated(adapter, {"manifest": c.raw}, evidence)
        elif route in ("guest", "guest-storage"):
            verified_guest(c, evidence)
        elif not driver:
            evidence.mkdir(mode=0o700, parents=True)
            verdict.update(status="blocked", reason="missing executable LISA_FI_DRIVER")
            return 2
        else:
            isolated(driver, {"manifest": c.raw}, evidence)
        verdict["status"] = "passed"
        return 0
    except RestoreFailed:
        evidence.mkdir(mode=0o700, parents=True, exist_ok=True)
        verdict["reason"] = "restore_unconfirmed"
        raise
    except guest_session.MissingStorage:
        verdict.update(status="blocked", reason="guest storage profile unavailable")
        return 2
    except (ValueError, KeyError, TypeError, subprocess.SubprocessError, OSError) as exc:
        verdict["reason"] = type(exc).__name__
        return 1
    finally:
        if evidence.is_dir():
            engine.finish_verdict(verdict, evidence, verdict["status"])
        if summary:
            observed = evidence / "run.json"
            result = json.loads(observed.read_text()) if observed.is_file() else None
            summary.update(c, verdict["status"], result if isinstance(result, dict) else None,
                           restore_failed=verdict.get("reason") == "restore_unconfirmed")
        print(verdict["status"], c.id, verdict.get("reason", ""), evidence)


def run_selected(cases, overrides):
    for c in cases:
        issues = engine.validate_structure(c)
        if issues:
            raise engine.Blocked(f"{c.id}: {issues}")
    path = os.environ.get("FI_SUITE_REPORT")
    summary = SuiteReport(path, cases) if path else None
    status = 0
    for c in cases:
        if summary:
            summary.update(c, "running")
        if c.id in LOCAL:
            try:
                result = local_scope.dispatch(engine, c, overrides)
            except RestoreFailed:
                if summary:
                    summary.update(c, "failed", restore_failed=True)
                raise
            if summary:
                summary.update(c, {0: "passed", 2: "blocked"}.get(result, "failed"))
        else:
            with engine.acquire_lock():
                result = run_isolated(c, summary)
        status = max(status, result)
    return status


def smb_inventory():
    cases = [c for c in engine.load_cases() if c.source == "manifest/smb-lisa.json"]
    require(len(cases) == 156 and all("scenario" in c.raw for c in cases), "SMB inventory")
    return cases


def protocol_inventory():
    cases = [c for c in engine.load_cases() if c.source == "manifest/protocol-lisa.json"]
    require(len(cases) == 195 and all("protocol_code" in c.raw["scenario"] for c in cases),
            "protocol inventory")
    return cases


def network_inventory():
    cases = [c for c in protocol_inventory() if guest_session.runner_network(c.raw["scenario"])]
    require(len(cases) == 48, "runner network inventory")
    return cases


def storage_inventory():
    cases = [case for case in protocol_inventory() if adapter_for(case) == "guest-storage"]
    require(len(cases) == 48, "guest storage inventory")
    return cases


def guest_inventory():
    cases = [case for case in protocol_inventory() if adapter_for(case) == "guest"]
    require(len(cases) == 63, "guest inventory")
    return cases


def nfs_inventory():
    selected = [c for c in protocol_inventory() if lab_session.nfs_case(c)]
    require(len(selected) == 12, "NFS inventory")
    return selected


def object_inventory():
    selected = [c for c in protocol_inventory() if lab_session.object_case(c)]
    require(len(selected) == 15, "S3 inventory")
    return selected


def hdfs_inventory():
    selected = [c for c in protocol_inventory() if lab_session.hdfs_case(c)]
    require(len(selected) == 9, "HDFS inventory")
    return selected


def preflight(cases):
    # No driver calls or changes to any shared storage during preflight.
    driver = os.getenv("LISA_FI_DRIVER")
    available = bool(driver and shutil.which(driver))
    print(f"LISA_FI_DRIVER executable: {available}", flush=True)
    with tempfile.TemporaryDirectory() as work:
        checked = {}
        for c in cases:
            require(not engine.validate_structure(c), c.id)
            datasets = tuple(c.keywords["dataset"])
            if datasets not in checked:
                root = Path(work) / "-".join(datasets)
                digest = prepare(root, list(datasets))
                require(prepare(root, list(datasets), verify=True) == digest, "fixture digest")
                checked[datasets] = digest
            print("validated", c.id, "+".join(datasets), checked[datasets][:12])
        print(f"Validated {len(cases)} LiSA plans and {len(checked)} fixture sets. E2E executed: 0.")
    routes = Counter(map(adapter_for, cases))
    missing = 0
    for route, count in sorted(routes.items()):
        ready = configured(route)
        print(f"{route}: {count} plans, built-in sockets present={ready}")
        if not ready and not available:
            missing += count
    if routes.get("guest-storage"):
        print("Guest credentials and endpoint reachability are only checked during execution.")
    if missing:
        print(f"BLOCKED: {missing} plans lack a configured adapter or executable LISA_FI_DRIVER.")
        return 2
    return 0


def select_ids(cases, suite, raw):
    if not raw:
        return cases
    require(suite in ("smb-lisa", "nfs-lisa", "object-lisa", "hdfs-lisa", "guest-lisa", "network-lisa", "storage-lisa"), "case selection requires a scoped suite")
    ids = [part.strip() for part in raw.split(",")]
    require(len(set(ids)) == len(ids) and set(ids) <= {case.id for case in cases},
            "unknown or duplicated case ID")
    return [case for case in cases if case.id in ids]


def partition(cases, shard):
    index, count = map(int, shard.split("/"))
    require(0 <= index < count <= len(cases), "shard range")
    # Interleave phases and fault families. The full manifest order is stable for a given SHA.
    return cases[index::count]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--shard", help="zero-based index/count, e.g. 0/6")
    parser.add_argument("--suite", choices=["all", "storage-lisa", "network-lisa", "guest-lisa", "nfs-lisa", "object-lisa", "hdfs-lisa", "smb-lisa", "smb-lisa-preflight", "protocol-lisa", "protocol-lisa-preflight"], default="all")
    args = parser.parse_args()
    suite = args.suite
    inventory = {"all": engine.load_cases, "guest-lisa": guest_inventory, "storage-lisa": storage_inventory, "network-lisa": network_inventory, "nfs-lisa": nfs_inventory, "object-lisa": object_inventory, "hdfs-lisa": hdfs_inventory, "smb-lisa": smb_inventory, "protocol-lisa": protocol_inventory}
    cases = inventory[suite.removesuffix("-preflight")]()
    require(all(c.gate == "nightly" for c in cases), "non-nightly case")
    if suite == "all":
        require(LOCAL <= {c.id for c in cases}, "missing local cases")
    if suite.endswith("-preflight"):
        return preflight(cases)
    cases = select_ids(cases, suite, os.getenv("FI_CASE_IDS", ""))
    if args.shard:
        cases = partition(cases, args.shard)
    return run_selected(cases, {})


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, stop_on_termination)
    sys.exit(main())
