#!/usr/bin/env python3
# TS-SINGLE matrix report v3
"""Durable progress and redacted evidence for the single-process lab matrix."""

import json
import os
import re
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path

CIFS_SERVERS = ("10.128.61.102", "10.128.61.103")
CIFS_SHARE = "deepsync_nightly"
CLASSES = {
    "Authentication", "PermissionDenied", "Connectivity", "Timeout", "InvalidInput", "Unsupported",
    "NotFound", "Conflict", "Capacity", "Corruption", "Protocol", "Throttled", "Cancelled", "Internal",
}
OPERATIONS = {
    "Connect", "Traverse", "Observe", "Read", "Prepare", "Write", "Verify", "Publish", "Namespace",
    "Metadata",
}
PHASES = {
    "endpoint", "cell_path", "load_receipt", "persist_receipt", "connect", "connect_cell", "claim_scope",
    "create_scope", "create_marker", "observe_scope", "observe_marker", "observe_data", "check_ownership",
    "delete_data", "delete_marker", "delete_scope", "confirm_absence", "create_cell", "observe_source",
    "cleanup_stage", "Preflight", "Prepare", "Transfer", "Verify", "Publish", "Metadata", "Describe",
    "Checkpoint",
}
CAUSES = {
    "TimedOut", "ConnectionLost", "SessionInvalidated", "OutcomeUnknown", "smb_logon_rejected",
    "smb_access_denied", "smb_io_timeout", "smb_session_lost", "smb_status", "smb_deadline",
    "smb_transport",
}
OUTCOME_ORDER = ("not_indicated", "acknowledged", "published", "changed_or_unknown", "unknown")


def read(path):
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def durable_write(path, contents):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as handle:
        tmp = Path(handle.name)
        try:
            json.dump(contents, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
            os.replace(tmp, path)
            sync_directory(path.parent)
        finally:
            tmp.unlink(missing_ok=True)


def sync_directory(path):
    directory = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def init(evidence, run_id, commit, dependency, source_state, profiles, deferred):
    durable_write(evidence.parent / "run.json", {
        "schema_version": 3,
        "phases": {"execution": None, "cleanup": None},
        "repository": "JayTsu-sh/deepsync-rs",
        "exact_commit": commit or None,
        "dependency_commits": {"data-mover-rs": dependency},
        "source_state": source_state,
        "run_id": run_id,
        "mode": "terrasync_single_process",
        "profiles": profiles.split(","),
        "deferred_profiles": deferred.split(",") if deferred else [],
        "producer": "running",
        "touched": [],
    })
    sync_directory(evidence.parent.parent)
    sync_directory(evidence.parent.parent.parent)
    publish(evidence)


def mark(evidence, field, value):
    path = evidence.parent / "run.json"
    run = read(path)
    if field == "touched":
        if value in run[field]:
            return
        run[field].append(value)
    else:
        run[field] = value
    if field == "source_state" and value != "clean":
        run["exact_commit"] = None
    durable_write(path, run)
    if field == "touched":
        publish(evidence)


def begin(evidence, operation, mutates, *endpoints):
    files = sorted(evidence.glob(f"{operation}.*.json"))
    path = evidence / f"{operation}.{len(files) + 1:04d}.json"
    status = {
        "operation": operation,
        "endpoints": list(endpoints),
        "status": "running",
        "write_outcome": "unknown" if mutates == "true" else "not_indicated",
        "started_at": datetime.now(UTC).isoformat(),
        "started_ns": time.monotonic_ns(),
    }
    durable_write(path, status)
    print(path)


def redacted_diagnostics(log):
    rules = {
        "phase": PHASES,
        "role": {"source", "destination", "orchestration"},
        "endpoint": {None, *CIFS_SERVERS},
        "class": CLASSES | {None},
        "operation": OPERATIONS | {None},
        "provenance": {"typed", "classified", "adapter_diagnostic", "unclassified"},
        "cause": CAUSES | {None},
        "write_outcome": OUTCOME_ORDER,
    }
    with open(log, encoding="utf-8", errors="replace") as handle:
        for line in handle:
            if line.startswith("MATRIX_DIAGNOSTIC="):
                try:
                    item = json.loads(line.partition("=")[2])
                except ValueError:
                    continue
                if (
                    isinstance(item, dict)
                    and item.keys() == rules.keys()
                    and all(isinstance(value, (str, type(None))) and value in rules[key] for key, value in item.items())
                ):
                    yield item
            elif line.startswith("HDFS_CLEANUP_FAILURE="):
                reason = line.rstrip().partition("=")[2]
                if reason in CLASSES or reason == "connection_unknown":
                    yield {"class": reason, "operation": "Namespace", "role": "destination"}


def finish(path, exit_code, log):
    path = Path(path)
    status = read(path)
    exit_code = int(exit_code)
    diagnostics = list(redacted_diagnostics(log))
    status["duration_ms"] = (time.monotonic_ns() - status.pop("started_ns")) // 1_000_000
    status["exit_code"] = exit_code
    status["diagnostics"] = diagnostics
    if exit_code == 0:
        status["status"] = "passed"
        if status["write_outcome"] == "unknown":
            status["write_outcome"] = "acknowledged"
    else:
        cause = {124: "Timeout", 137: "Killed", 130: "Cancelled", 143: "Cancelled"}.get(exit_code)
        cause = cause or next((item["class"] for item in diagnostics if item["class"]), "unclassified")
        status.update(status="failed", cause=cause)
        if diagnostics and exit_code not in (124, 130, 137, 143):
            status["write_outcome"] = max(
                (item.get("write_outcome", status["write_outcome"]) for item in diagnostics),
                key=OUTCOME_ORDER.index,
            )
        print(f"{status['operation']} failed: {cause} (exit {exit_code})", file=sys.stderr)
    durable_write(path, status)


def fingerprint(profile, env):
    """Only include public routing fields. A storage URL can contain credentials."""
    if profile == "local":
        return "vm102-data-mover-rs/local-filesystem"
    if profile == "nfs40":
        return f"dxn-nfs40/{env['LAB_NFS40_DATA']}{env['LAB_NFS40_EXPORT']}"
    if profile == "cifs_fas2750":
        return f"fas2750/{'+'.join(CIFS_SERVERS)}/{CIFS_SHARE}"
    if profile == "s3_dxn":
        return f"shared-real-dxn/{env['LAB_DXN_S3_ENDPOINT']}/{env['LAB_DXN_S3_BUCKET']}"
    if profile == "hdfs":
        return env.get("LAB_HDFS_FINGERPRINT") or "hdfs-kerberos/direct"
    name = {"s3_standard": "standard-s3", "nfs3": "nfs3", "nfs41": "nfs41"}[profile]
    return f"shared-{name}/{env['LAB_SOURCE_DATA']}-to-{env['LAB_DEST_DATA']}"


def cell(evidence, source, destination, outcome, started, completed, expected, actual):
    name = f"{source}__{destination}.json"
    durable_write(evidence / name, {
        "gate_id": f"TS-SINGLE/{source}__{destination}",
        "source_profile": source,
        "destination_profile": destination,
        "outcome": outcome,
        "fixture_set": "single-process-functional-v1",
        "started_at": started,
        "completed_at": completed,
        "environment_fingerprint": f"{fingerprint(source, os.environ)} -> {fingerprint(destination, os.environ)}",
        "artifact_links": [f"artifact:{name}"],
        "expected_sha256": expected,
        "readback_sha256": actual or None,
    })


def interrupt(evidence):
    for path in attempt_paths(evidence):
        attempt = read(path)
        if attempt["status"] == "running":
            attempt.pop("started_ns")
            attempt["status"] = "interrupted"
            durable_write(path, attempt)


def attempt_paths(evidence):
    return sorted(evidence.glob("*.[0-9][0-9][0-9][0-9].json"))


def cifs_cleanup_allowed(evidence):
    if read(evidence.parent / "cifs-receipt.json").get("phase") == "Blocked":
        return False
    # 两个端点共享目录。检查历次清理（含只读复核），不能用后一次成功覆盖拒绝证据。
    for path in evidence.glob("cifs.delete.*.json"):
        attempt = read(path)
        for item in attempt.get("diagnostics", []):
            if item["class"] in {"Authentication", "PermissionDenied"}:
                return False
            # 延迟创建导致的目录残留也会报告 Conflict，仍允许按回执恢复。
            if item["class"] == "Conflict":
                if item["phase"] in {"observe_scope", "observe_marker"}:
                    return False
                # 创建未确认时，驱动在连接前就拒绝删除，保留双端各自的未知结果。
                if item["phase"] == "check_ownership" and item["cause"] != "OutcomeUnknown":
                    return False
    return True


def record_phase(evidence, name, code):
    """A recovery may finish cleanup but cannot rewrite the initial result."""
    path = evidence.parent / "run.json"
    run = read(path)
    if run["phases"][name] is None:
        run["phases"][name] = int(code)
        durable_write(path, run)


def phase_status(run):
    """Return the status dictated by phase outcomes, or None if evidence decides."""
    lifecycle = run.get("lifecycle_outcome")
    finalizer = run.get("initial_finalizer_outcome")
    producer = run["producer"]
    producer_outcome = run.get("producer_outcome")
    if "cancelled" in (run.get("workflow_outcome"), producer_outcome, lifecycle, finalizer):
        return "cancelled"
    # 隧道意外中止会向子进程发送 TERM，外层明确报告失败时保留该原因。
    if producer == "cancelled":
        return "failed" if producer_outcome == "failure" else "cancelled"
    if producer == "finished" and run["phases"]["execution"] not in (None, 0):
        return "failed"
    if producer != "finished" or producer_outcome != "success":
        return "incomplete"
    if "failure" in (lifecycle, finalizer):
        return "failed"
    return None


def record_outcomes(evidence, producer_outcome, lifecycle_outcome, finalizer_outcome):
    if not any((producer_outcome, lifecycle_outcome, finalizer_outcome)):
        return
    run_path = evidence.parent / "run.json"
    run = read(run_path)
    outcome_rank = {"success": 0, "failure": 1, "cancelled": 2}
    changed = False
    for field, outcome in (("producer_outcome", producer_outcome),
                           ("lifecycle_outcome", lifecycle_outcome),
                           ("initial_finalizer_outcome", finalizer_outcome)):
        previous = run.get(field, "")
        if outcome and (not previous or outcome_rank[outcome] > outcome_rank[previous]):
            run[field] = outcome
            changed = True
    if changed:
        durable_write(run_path, run)


def publish(evidence):
    report = read(evidence.parent / "run.json")
    overall = phase_status(report)
    touched = report.pop("touched")
    for field in ("producer", "workflow_outcome", "hdfs_target", "dxn_target"):
        report.pop(field, None)
    operations = [read(path) for path in attempt_paths(evidence)]
    latest = {op["operation"]: op for op in operations}

    def status(name):
        return latest.get(name, {}).get("status", "not_attempted")

    def combined(names):
        statuses = {status(name) for name in names}
        for result in ("failed", "interrupted", "running", "not_attempted"):
            if result in statuses:
                return result
        return "passed"

    receipt = evidence.parent / "cifs-receipt.json"
    ownership = {}
    if receipt.exists():
        try:
            candidate = read(receipt)
            if (
                isinstance(candidate, dict)
                and candidate.get("run_id") == report["run_id"]
                and re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", str(candidate.get("scope", "")))
                and isinstance(candidate.get("scope"), str)
            ):
                ownership = candidate
        except (OSError, ValueError):
            pass
    cifs_roles = {role: status(f"cifs.delete.{role}") for role in ("source", "destination")}
    report["cifs"] = {
        "scope": ownership.get("scope"),
        "run_id": ownership.get("run_id"),
        "setup": combined(("cifs.prepare.source", "cifs.claim.source", "cifs.verify.destination")),
        "cleanup": cifs_roles,
    }

    def cleanup_result(backend, *operations):
        if backend not in touched:
            return "not_attempted"
        result = combined(operations)
        return "unknown" if result == "not_attempted" else result

    cleanup = {
        "hdfs": cleanup_result("hdfs", "hdfs.delete"),
        "s3_dxn": cleanup_result("dxn", "dxn.recheck", "dxn.abort", "dxn.delete", "dxn.verify"),
        "cifs": combined(("cifs.delete.source", "cifs.delete.destination")),
    }
    cells = [read(path) for path in sorted(path for path in evidence.glob("*__*.json") if path.name.count(".") == 1)]
    required_cleanup = ("hdfs", "s3_dxn") if report["deferred_profiles"] else ("hdfs", "s3_dxn", "cifs")
    if overall is None:
        cifs_ready = report["deferred_profiles"] or (ownership and report["cifs"]["setup"] == "passed")
        overall = "completed" if (
            report["source_state"] == "clean"
            and report["phases"] == {"execution": 0, "cleanup": 0}
            and cifs_ready
            and all(cleanup[name] == "passed" for name in required_cleanup)
            and len(cells) == len(report["profiles"]) ** 2
            and all(item["outcome"] == "passed" for item in cells)
        ) else "failed"
    report.update(status=overall, cleanup=cleanup, cells=cells, operations=operations)
    durable_write(evidence / "matrix.json", report)


def main(args):
    command, root, *values = args
    evidence = Path(root)
    if command == "init":
        init(evidence, *values)
    elif command == "phase":
        record_phase(evidence, *values)
    elif command == "mark":
        mark(evidence, *values)
    elif command == "begin":
        begin(evidence, *values)
    elif command == "finish":
        finish(*values)
    elif command == "cell":
        cell(evidence, *values)
    elif command == "record-outcomes":
        record_outcomes(evidence, *values)
    elif command == "publish":
        publish(evidence)
    elif command == "validation":
        run = read(evidence.parent / "run.json")
        print("required" if phase_status(run) is None else "skipped")
    elif command == "interrupt":
        interrupt(evidence)
    elif command == "cifs-cleanup-allowed":
        sys.exit(not cifs_cleanup_allowed(evidence))
    elif command in {"status", "retryable"}:
        latest = sorted(evidence.glob(f"{values[0]}.*.json"))
        attempt = read(latest[-1]) if latest else {}
        if command == "status":
            print(attempt.get("status", "not_attempted"))
        else:
            cause = attempt.get("cause")
            unknown_write = attempt.get("write_outcome") == "unknown" and cause not in {
                "Authentication", "PermissionDenied", "Conflict",
            }
            sys.exit(attempt.get("status") != "failed" or not (
                unknown_write or cause in {"Connectivity", "Timeout", "Killed"}
            ))
    elif command == "field":
        print(read(evidence.parent / "run.json").get(values[0], ""))
    elif command == "touched":
        sys.exit(values[0] not in read(evidence.parent / "run.json")["touched"])
    else:
        raise ValueError(f"unknown evidence command {command}")


if __name__ == "__main__":
    main(sys.argv[1:])
