#!/usr/bin/env python3
# TS-SINGLE matrix report v4, checks v9
"""Durable progress and redacted evidence for the single-process lab matrix."""

import hashlib
import json
import os
import re
import runpy
import sys
import tempfile
import time
from datetime import UTC, datetime
from functools import cache
from pathlib import Path

CIFS_SERVERS = ("10.128.61.102", "10.128.61.103")
CIFS_SHARE = "deepsync_nightly"
CIFS_SHARES = (CIFS_SHARE, "ds_fork_ci")
OPERATIONS = {
    "Connect", "Traverse", "Observe", "Read", "Prepare", "Write", "Verify", "Publish", "Namespace",
    "Metadata",
}
PHASES = {
    "endpoint", "cell_path", "load_receipt", "persist_receipt", "connect", "connect_cell", "claim_scope",
    "create_scope", "create_marker", "observe_scope", "observe_marker", "observe_data", "check_ownership",
    "delete_data", "delete_marker", "delete_scope", "confirm_absence", "create_cell", "observe_source",
    "cleanup_stage", "Preflight", "Prepare", "Transfer", "Verify", "Publish", "Metadata", "Describe",
    "Checkpoint", "create_parent", "create_data", "disconnect",
}
CAUSES = {
    "TimedOut", "ConnectionLost", "SessionInvalidated", "OutcomeUnknown", "smb_logon_rejected",
    "smb_access_denied", "smb_io_timeout", "smb_session_lost", "smb_status", "smb_deadline",
    "smb_transport", "OwnershipConflict",
}
HDFS_GATEWAYS = {"10.128.135.164", "10.128.135.161"}
HDFS_RETRYABLE = {"Connectivity", "Timeout", "Killed", "Cancelled"}
HDFS_DELETE_ATTEMPTS = 3


def read(path):
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def durable_write(path, contents, *, create=False):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as handle:
        tmp = Path(handle.name)
        try:
            json.dump(contents, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
            if create:
                # 同目录硬链接只发布完整的新记录，目标已存在时绝不覆盖。
                os.link(tmp, path)
            else:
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


def nfs40_route(env):
    # 只发布挂载所用的公开字段。不得复制挂载 URL、私有回执或文件句柄。
    server, export = env["LAB_NFS40_DATA"], env["LAB_NFS40_EXPORT"]
    if not re.fullmatch(r"[a-zA-Z0-9.-]+", server) or not re.fullmatch(r"/[a-zA-Z0-9._/-]*", export):
        raise ValueError("invalid nfs40 server or export")
    return server, export


def nfs40_identity(env):
    server, export = nfs40_route(env)
    return {"server": server, "export": export, "uid": os.geteuid(), "gid": os.getegid()}


def init(evidence, run_id, commit, dependency, source_state, profiles, deferred):
    run = {
        "schema_version": 4,
        "phases": {"execution": None, "cleanup": None},
        "repository": "JayTsu-sh/deepsync-rs",
        "exact_commit": commit or None,
        "dependency_commits": {"data-mover-rs": dependency},
        "source_state": source_state,
        "run_id": run_id,
        "mode": "deepsync_single_process",
        "profiles": profiles.split(","),
        "deferred_profiles": deferred.split(",") if deferred else [],
        "producer": "running",
        "touched": [],
    }
    if "nfs40" in run["profiles"]:
        run["nfs40"] = nfs40_identity(os.environ)
    durable_write(evidence.parent / "run.json", run)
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


def hdfs_intent(run, scope, base, anchor, block_pool, gateway, driver_sha):
    run_id = run["run_id"]
    expected = f"{run_id.split('-', 1)[0]}-{hashlib.sha256(run_id.encode()).hexdigest()}-matrix"
    if (
        run["source_state"] != "clean"
        or scope != expected
        or not base.startswith("hdfs://")
        or not anchor.startswith("/")
        or not block_pool
        or gateway not in HDFS_GATEWAYS
        or not re.fullmatch(r"[0-9a-f]{64}", driver_sha)
    ):
        raise SystemExit("Invalid HDFS cleanup intent")
    return dict(scope=scope, base=base, anchor=anchor, block_pool=block_pool,
                gateway=gateway, driver_sha=driver_sha)


def register_hdfs(evidence, *values):
    path = evidence.parent / "run.json"
    run = read(path)
    if "hdfs" in run["touched"]:
        raise SystemExit("HDFS scope already registered")
    run["hdfs_guard"] = hdfs_intent(run, *values)
    run["touched"].append("hdfs")
    durable_write(path, run)
    publish(evidence)


def hdfs_recovery(evidence, run_id):
    run = read(evidence.parent / "run.json")
    guard = run.get("hdfs_guard")
    if guard is None:
        return "legacy"
    if run["run_id"] != run_id or run["source_state"] != "clean":
        return "blocked"
    deletes = []
    for path in attempt_paths(evidence):
        attempt = read_record(path)
        if not valid_attempt_header(path, attempt):
            # 只有文件名和端点都排除 HDFS 时，损坏的旁路证据才不影响恢复。
            endpoints = attempt.get("endpoints")
            if ("hdfs" in attempt_name(path) or "hdfs" in str(attempt.get("operation"))
                    or not isinstance(endpoints, list) or not endpoints
                    or any(not isinstance(ep, str) or ep.partition(":")[0] == "hdfs" for ep in endpoints)):
                return "blocked"
            continue
        if attempt["operation"] == "hdfs.delete":
            deletes.append(attempt)
        elif attempt["status"] != "passed" and any(
            endpoint.startswith("hdfs:") for endpoint in attempt["endpoints"]
        ):
            # Even a source connection can create a directory (ensure_dir).
            # A dead local process does not prove the remote mutation settled.
            return "blocked"
    if any(
        any(item["class"] not in HDFS_RETRYABLE for item in attempt.get("diagnostics", []))
        or not (
            attempt["status"] in {"interrupted", "passed"}
            or attempt["status"] == "failed" and attempt["cause"] in HDFS_RETRYABLE
        )
        for attempt in deletes
    ):
        return "blocked"
    if deletes and deletes[-1]["status"] == "passed":
        return "done"
    if len(deletes) >= HDFS_DELETE_ATTEMPTS or guard.get("gateway") not in HDFS_GATEWAYS:
        return "blocked"
    return guard["gateway"]


def match_hdfs(evidence, scope, base, anchor, block_pool, driver_sha):
    run = read(evidence.parent / "run.json")
    guard = run["hdfs_guard"]
    candidate = hdfs_intent(run, scope, base, anchor, block_pool, guard["gateway"], driver_sha)
    if candidate != guard:
        raise SystemExit("HDFS recovery target or driver differs from the recorded run")


def numbered_attempts(evidence, operation):
    paths = sorted(evidence.glob(f"{operation}.*.json"))
    for index, path in enumerate(paths, 1):
        if index > 9999 or path.name != f"{operation}.{index:04d}.json":
            raise ValueError(f"{operation} requires consecutive attempt numbers starting at 0001")
    return paths


def read_attempts(evidence, version):
    paths = attempt_paths(evidence)
    if version == 3:
        return {path: read_attempt(path) for path in paths}
    # 先核对文件编号再聚合，避免首条记录丢失后把重试当成首次尝试。
    transfers = validator()["TRANSFER_ENDPOINTS"]
    counts = {}
    records = {}
    for path in sorted(set(paths).union(evidence.glob("*__*.*.json"))):
        name = attempt_name(path)
        if name in transfers:
            counts[name] = counts.get(name, 0) + 1
            if path.name != f"{name}.{counts[name]:04d}.json":
                records[path] = None
                continue
        records[path] = read_attempt(path)
    return records


def backend_attempts(evidence, profile, records=None):
    # 仅隔离无关后端的损坏记录。按文件名推导实际端点，不能让损坏的明细自行排除检查。
    prefix = "cifs." if profile == "cifs_fas2750" else "nfs40."
    uses = validator()["cell_uses_profile"]
    if records is None:
        records = read_attempts(evidence, 4)
    operations = []
    for path, attempt in records.items():
        name = attempt_name(path)
        relevant = name.startswith(prefix) or uses(name, profile)
        if attempt is None:
            if relevant:
                raise ValueError(f"{profile} has invalid attempt evidence")
            continue
        operations.append(attempt)
    return operations, validator()["transfer_history"](operations, profile)


def nfs40_history(evidence, run, records=None):
    claims = numbered_attempts(evidence, "nfs40.claim")
    deletes = numbered_attempts(evidence, "nfs40.delete")
    if not claims and not deletes:
        return None
    if run["schema_version"] != 4:
        raise ValueError("nfs40 cleanup requires matrix v4")
    operations, windows = backend_attempts(evidence, "nfs40", records)
    return validator()["validate_nfs40"](operations, run.get("nfs40"), windows, complete=False)


def nfs40_recovery(evidence):
    run = read(evidence.parent / "run.json")
    try:
        history = nfs40_history(evidence, run)
        if history is None:
            return "none"
        if history.action != "done":
            if nfs40_identity(os.environ) != run["nfs40"]:
                raise ValueError("nfs40 recovery identity differs from the recorded run")
            if datetime.now(UTC) <= history.last_end:
                raise ValueError("nfs40 recovery would overlap a recorded attempt")
        return history.action
    except ValueError as error:
        print(error, file=sys.stderr)
        return "blocked"


def pending_log(path):
    return path.parent.parent / (path.name + ".pending")


def begin(evidence, operation, mutates, *endpoints):
    try:
        files = numbered_attempts(evidence, operation)
    except ValueError as error:
        raise SystemExit(str(error)) from None
    if len(files) >= 9999:
        raise SystemExit("matrix operation attempt limit reached")
    path = evidence / f"{operation}.{len(files) + 1:04d}.json"
    if pending_log(path).exists():
        raise SystemExit("cannot reuse a pending matrix operation")
    status = {
        "operation": operation,
        "endpoints": list(endpoints),
        "status": "running",
        "write_outcome": "unknown" if mutates == "true" else "not_indicated",
        "started_at": datetime.now(UTC).isoformat(),
        "started_ns": time.monotonic_ns(),
    }
    if any(endpoint.partition(":")[0] == "nfs40" for endpoint in endpoints):
        status["nfs40"] = nfs40_identity(os.environ)
    durable_write(path, status, create=True)
    print(path)


@cache
def validator():
    return runpy.run_path(str(Path(__file__).with_name("validate-single-process-matrix.py")))


@cache
def diagnostic_rules():
    return {
        "phase": PHASES,
        "role": {"source", "destination", "orchestration"},
        "endpoint": {None, *CIFS_SERVERS},
        "class": validator()["FAILURE_CLASSES"] | {None},
        "operation": OPERATIONS | {None},
        "provenance": {"typed", "classified", "adapter_diagnostic", "unclassified"},
        "cause": CAUSES | {None},
        "write_outcome": validator()["OUTCOME_ORDER"],
    }


def redacted_diagnostics(log):
    with open(log, encoding="utf-8", errors="replace") as handle:
        for line in handle:
            if line.startswith("MATRIX_DIAGNOSTIC="):
                rules = diagnostic_rules()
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
                if reason in validator()["FAILURE_CLASSES"] or reason == "connection_unknown":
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
        cause, outcome = validator()["failure_summary"](
            status["operation"], exit_code, diagnostics, status["write_outcome"]
        )
        status.update(status="failed", cause=cause, write_outcome=outcome)
        print(f"{status['operation']} failed: {cause} (exit {exit_code})", file=sys.stderr)
    durable_write(path, status)
    if Path(log) == pending_log(path):
        Path(log).unlink()


def cifs_share(env):
    share = env.get("LAB_CIFS_NIGHTLY_SHARE", CIFS_SHARE)
    if share not in CIFS_SHARES:
        raise ValueError("unknown CIFS matrix share")
    return share


def fingerprint(profile, env):
    """Only include public routing fields. A storage URL can contain credentials."""
    if profile == "local":
        return "vm102-data-mover-rs/local-filesystem"
    if profile == "nfs40":
        server, export = nfs40_route(env)
        return f"dxn-nfs40/{server}{export}"
    if profile == "cifs_fas2750":
        return f"fas2750/{'+'.join(CIFS_SERVERS)}/{cifs_share(env)}"
    if profile == "s3_dxn":
        return f"shared-real-dxn/{env['LAB_DXN_S3_ENDPOINT']}/{env['LAB_DXN_S3_BUCKET']}"
    if profile == "hdfs":
        return env.get("LAB_HDFS_FINGERPRINT") or "hdfs-kerberos/direct"
    name = {"s3_standard": "standard-s3", "nfs3": "nfs3", "nfs41": "nfs41"}[profile]
    return f"shared-{name}/{env['LAB_SOURCE_DATA']}-to-{env['LAB_DEST_DATA']}"


def cell(evidence, source, destination, outcome, started, completed, expected, actual):
    name = f"{source}__{destination}.json"
    entry = {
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
    }
    for role, profile in (("source", source), ("destination", destination)):
        if profile == "cifs_fas2750":
            entry[f"{role}_cifs_share"] = cifs_share(os.environ)
    durable_write(evidence / name, entry)


def attempt_name(path):
    return path.name.rsplit(".", 2)[0]


def read_record(path):
    try:
        record = read(path)
    except ValueError:
        return {}
    return record if isinstance(record, dict) else {}


def valid_attempt_header(path, attempt):
    if attempt.get("operation") != attempt_name(path):
        return False
    if attempt.get("status") == "running":
        # 只有完整的 begin 记录才能转为 interrupted，不能把坏记录修成可重试的中断。
        return type(attempt.get("started_ns")) is int
    return attempt.get("status") in ("interrupted", "passed", "failed")


def read_attempt(path):
    # 损坏的记录留在原处，报告保留空位使验收失败。
    attempt = read_record(path)
    return attempt if valid_attempt_header(path, attempt) else None


def interrupt(evidence):
    for path in attempt_paths(evidence):
        attempt = read_attempt(path)
        if attempt is None:
            continue
        pending = pending_log(path)
        if attempt["status"] == "running":
            attempt.pop("started_ns")
            attempt["status"] = "interrupted"
            if pending.exists():
                attempt["diagnostics"] = list(redacted_diagnostics(pending))
            durable_write(path, attempt)
        # finish 或上一次 interrupt 可能在发布证据后、移除日志前退出。
        if pending.exists():
            pending.unlink()


def attempt_paths(evidence):
    return sorted(evidence.glob("*.[0-9][0-9][0-9][0-9].json"))


def cifs_cleanup_allowed(evidence, receipt, version, records=None):
    if receipt.get("phase") == "Blocked":
        return False
    if version == 3:
        blocked = validator()["cifs_cleanup_blocked"]
        deletes = (read_attempt(path) for path in evidence.glob("cifs.delete.*.json"))
        return not any(attempt is None or blocked(attempt) for attempt in deletes)
    for role in ("source", "destination"):
        numbered_attempts(evidence, f"cifs.delete.{role}")
    operations, windows = backend_attempts(evidence, "cifs_fas2750", records)
    last = validator()["validate_cifs_history"](operations, windows)
    if records is None and last is not None and datetime.now(UTC) <= last:
        raise ValueError("CIFS recovery would overlap a recorded attempt")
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
    for field in ("producer", "workflow_outcome", "hdfs_target", "dxn_target", "hdfs_guard", "validation_error"):
        report.pop(field, None)
    records = read_attempts(evidence, report["schema_version"])
    operations = list(records.values())
    latest = {attempt_name(path): item["status"] if item else "failed" for path, item in records.items()}

    def status(name):
        return latest.get(name, "not_attempted")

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

    if report["schema_version"] == 4 and ownership.get("share") in CIFS_SHARES:
        report["cifs"]["share"] = ownership["share"]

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
    history_error = None
    if report["schema_version"] == 4:
        try:
            if not cifs_cleanup_allowed(evidence, ownership, 4, records):
                cleanup["cifs"] = "failed"
        except ValueError as error:
            cleanup["cifs"] = "failed"
            history_error = str(error)
        try:
            history = nfs40_history(evidence, report, records)
            cleanup["nfs40"] = history.cleanup if history else "not_attempted"
        except ValueError as error:
            cleanup["nfs40"] = "unknown" if status("nfs40.delete") == "not_attempted" else "failed"
            history_error = str(error)
    cells = [read(path) for path in sorted(path for path in evidence.glob("*__*.json") if path.name.count(".") == 1)]
    report.update(status=overall or "completed", cleanup=cleanup, cells=cells, operations=operations)
    # 初次验收失败后，包装脚本还会发布一次收尾结果。保留具体的证据错误。
    if overall is None or (overall == "failed" and report["phases"] == {"execution": 0, "cleanup": 0}):
        check = validator()["validate_report" if overall is None else "validate_evidence"]
        try:
            if history_error:
                raise ValueError(history_error)
            check(report, version=report["schema_version"])
        except (ValueError, TypeError) as error:
            report["status"] = "failed"
            # 校验器的 ValueError 只使用固定文案和核对过的操作名、格子名。
            report["validation_error"] = str(error) if isinstance(error, ValueError) else "invalid evidence type"
    durable_write(evidence / "matrix.json", report)


def main(args):
    command, root, *values = args
    evidence = Path(root)
    if command == "init":
        init(evidence, *values)
    elif command == "recovery-version":
        run = read(evidence.parent / "run.json")
        version = run.get("schema_version")
        if (type(version) is not int or version not in (3, 4) or run.get("run_id") != values[0]
                or run.get("repository") != "JayTsu-sh/deepsync-rs" or run.get("mode") != "deepsync_single_process"):
            raise SystemExit("matrix recovery requires a matching run and known schema")
        print(version)
    elif command == "phase":
        record_phase(evidence, *values)
    elif command == "mark":
        mark(evidence, *values)
    elif command == "register-hdfs":
        register_hdfs(evidence, *values)
    elif command == "nfs40-recovery":
        print(nfs40_recovery(evidence))
    elif command == "hdfs-recovery":
        print(hdfs_recovery(evidence, *values))
    elif command == "match-hdfs":
        match_hdfs(evidence, *values)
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
        required = phase_status(run) is None
        # v3 只由发布端按原版本验收，直接恢复仍须返回验收失败。
        if required and run["schema_version"] == 3 and read(evidence / "matrix.json").get("status") != "completed":
            raise SystemExit("legacy matrix report failed validation")
        print("required" if required else "skipped")
    elif command == "interrupt":
        interrupt(evidence)
    elif command == "cifs-cleanup-allowed":
        receipt = read(evidence.parent / "cifs-receipt.json")
        version = read(evidence.parent / "run.json")["schema_version"]
        try:
            sys.exit(not cifs_cleanup_allowed(evidence, receipt, version))
        except ValueError as error:
            raise SystemExit(str(error)) from None
    elif command in {"status", "retryable"}:
        latest = sorted(evidence.glob(f"{values[0]}.*.json"))
        attempt = read_attempt(latest[-1]) if latest else {}
        if attempt is None:
            if command == "retryable":
                sys.exit(1)
            print("invalid")
            return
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
