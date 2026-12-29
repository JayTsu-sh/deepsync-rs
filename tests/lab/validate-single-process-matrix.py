#!/usr/bin/env python3
# TS-SINGLE matrix report v4, checks v9
"""Validate an independently produced deepsync single-process evidence report."""

import json
import re
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import NamedTuple

PROFILES = (
    "local",
    "nfs3",
    "nfs40",
    "nfs41",
    "cifs_fas2750",
    "s3_standard",
    "s3_dxn",
    "hdfs",
)
DEFERRED_PROFILES = ("cifs_fas2750",)
FAILURE_CLASSES = {
    "Authentication", "PermissionDenied", "Connectivity", "Timeout", "InvalidInput", "Unsupported",
    "NotFound", "Conflict", "Capacity", "Corruption", "Protocol", "Throttled", "Cancelled", "Internal",
}
OUTCOME_ORDER = ("not_indicated", "acknowledged", "published", "changed_or_unknown", "unknown")
DENIALS = ("Authentication", "PermissionDenied")
SUPERVISOR_CAUSES = {124: "Timeout", 137: "Killed", 130: "Cancelled", 143: "Cancelled"}
CIFS_SERVERS = {"source": "10.128.61.102", "destination": "10.128.61.103"}
CIFS_OPERATIONS = {
    "cifs.prepare.source": {"not_indicated"},
    "cifs.claim.source": {"acknowledged"},
    "cifs.verify.destination": {"not_indicated"},
    # 只读复核沿用对应端的删除操作名。
    "cifs.delete.source": {"acknowledged", "not_indicated"},
    "cifs.delete.destination": {"acknowledged", "not_indicated"},
}
SHA = re.compile(r"^[0-9a-f]{40}$")
DIGEST = re.compile(r"[0-9a-f]{64}")
RUN_ID = re.compile(r"(nightly|release)-[A-Za-z0-9._-]{1,80}")
CELL_FIELDS = (
    "gate_id",
    "source_profile",
    "destination_profile",
    "outcome",
    "fixture_set",
    "started_at",
    "completed_at",
    "environment_fingerprint",
    "artifact_links",
)


def operation_window(attempt, *, interrupted=False):
    # 调用方已按预期操作名筛选记录。只在中断后允许缺失耗时。
    name = attempt["operation"]
    try:
        start = datetime.fromisoformat(attempt.get("started_at"))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} requires a valid start time") from exc
    if start.tzinfo is None:
        raise ValueError(f"{name} requires a timezone")
    duration = attempt.get("duration_ms", 0 if interrupted else None)
    if type(duration) is not int or duration < 0:
        raise ValueError(f"{name} requires a non-negative duration")
    try:
        return start, start + timedelta(milliseconds=duration)
    except OverflowError as exc:
        raise ValueError(f"invalid duration for {name}") from exc


def failure_summary(operation, code, diagnostics, initial_outcome):
    """发布失败记录和独立验收时，从同一批诊断重新计算原因与写入结果。"""
    if code is None or code in SUPERVISOR_CAUSES:
        return SUPERVISOR_CAUSES.get(code), initial_outcome
    cause = None
    if operation == "nfs40.delete":
        # 条目失败后会话仍可能以鉴权失败结束，摘要优先报告拒绝。
        cause = next((item["class"] for item in diagnostics
                      if item["class"] in DENIALS), None)
    cause = cause or next((item["class"] for item in diagnostics if item["class"]), "unclassified")
    outcome = max((item.get("write_outcome", initial_outcome) for item in diagnostics),
                  default=initial_outcome, key=OUTCOME_ORDER.index)
    return cause, outcome


def namespace_ack(phase, role="destination", endpoint=None):
    return {"phase": phase, "role": role, "endpoint": endpoint, "operation": "Namespace", "provenance": "typed",
            "class": None, "cause": None, "write_outcome": "acknowledged"}


NFS40_DIAGNOSTIC_FIELDS = frozenset(namespace_ack("delete_data"))
# 原生调用没有 data-mover 操作名。其余操作来自挂载、目录 stat 及递归枚举和删除。
NFS40_DELETE_OPERATIONS = {
    "load_receipt": (None,),
    "connect": (None, "Connect"),
    "observe_scope": (None, "Namespace", "Observe", "Traverse"),
    "observe_data": (None, "Namespace", "Observe", "Traverse"),
    "delete_data": (None, "Namespace", "Traverse", "Observe", "Connect"),
    "delete_scope": (None,),
    "disconnect": (None,),
    "confirm_absence": (None, "Namespace", "Observe", "Traverse"),
}


def valid_delete_event(item):
    if (not isinstance(item, dict) or item.keys() != NFS40_DIAGNOSTIC_FIELDS
            or not all(value is None or isinstance(value, str) for value in item.values())
            or item["role"] != "destination" or item["endpoint"] is not None):
        return False
    phase, op, source = item["phase"], item["operation"], item["provenance"]
    if item["write_outcome"] == "acknowledged":
        return phase in ("delete_data", "delete_scope") and item == namespace_ack(phase)
    if op not in NFS40_DELETE_OPERATIONS.get(phase, ()):
        return False
    uncertain = phase == "delete_data" or item["cause"] == "OutcomeUnknown"
    if item["write_outcome"] != ("unknown" if uncertain else "not_indicated"):
        return False
    if source == "unclassified":
        return phase == "connect" and op == "Connect" and item["class"] is None and item["cause"] is None
    if item["class"] not in FAILURE_CLASSES:
        return False
    if source == "typed":
        return op is not None and item["cause"] is None
    if source != "classified" or item["cause"] not in (None, "OutcomeUnknown"):
        return False
    # 无底层操作的本地错误来自回执、归属检查或会话终止，不携带传输原因。
    if op is None and phase in ("load_receipt", "observe_data", "confirm_absence", "delete_data"):
        local_classes = ("Internal", "Cancelled") if phase == "delete_data" else ("Internal", "Conflict")
        return item["class"] in local_classes and item["cause"] is None
    return True


def valid_delete_trace(events):
    # 递归删除失败即停止，最多记录首次条目失败、后续拒绝和会话终态。
    if events and events[0]["phase"] == "delete_data":
        if events[0]["write_outcome"] != "acknowledged":
            if any(item["phase"] != "delete_data" or item["write_outcome"] != "unknown" for item in events):
                return False
            # 无底层操作名的取消或内部错误只会由会话收尾发出。
            if any(item["operation"] is None for item in events[:-1]):
                return False
            # 两项也可能是同类的条目和会话错误。三项必须含有后到的首个拒绝。
            return len(events) <= 2 or (
                len(events) == 3 and events[0]["class"] not in DENIALS and events[1]["class"] in DENIALS
            )
        events = events[1:]
        if events and events[0]["phase"] in ("load_receipt", "observe_data"):
            return False
        # 递归删除确认后，重新挂载和核对空目录使用原生客户端。
        if events and events[0]["phase"] in ("connect", "observe_scope") and events[0]["operation"] is not None:
            return False
    # 卸载可能在查找或删除失败后再次失败。只有空目录删除已确认才会复查。
    phases = [item["phase"] for item in events]
    if phases == ["observe_scope", "disconnect"] and events[0]["operation"] is not None:
        return False
    if phases == ["delete_scope", "confirm_absence"]:
        return events[0]["write_outcome"] == "acknowledged"
    return phases in ([], ["load_receipt"], ["connect"], ["observe_data"], ["observe_scope"],
                      ["observe_scope", "disconnect"], ["delete_scope"], ["delete_scope", "disconnect"])


def validate_nfs40_delete_failure(attempt):
    code = attempt.get("exit_code")
    # 中断可能早于驱动启动，也可能已有删除确认。退出码未知时保留未知写入结论。
    diagnostics = attempt.get("diagnostics", [] if code is None else None)
    if (not isinstance(diagnostics, list) or len(diagnostics) > 3
            or not all(valid_delete_event(item) for item in diagnostics) or not valid_delete_trace(diagnostics)):
        raise ValueError("nfs40.delete has invalid failure diagnostics")
    cause, expected = failure_summary("nfs40.delete", code, diagnostics, "unknown")
    if attempt.get("write_outcome") != expected or attempt.get("cause") != cause:
        raise ValueError("nfs40.delete failure contradicts its diagnostics or exit status")


class Nfs40History(NamedTuple):
    claimed: datetime
    first_delete: datetime | None
    last_end: datetime
    cleanup: str
    action: str


def validate_nfs40_identity(identity):
    if (
        not isinstance(identity, dict) or set(identity) != {"server", "export", "uid", "gid"}
        or not isinstance(identity["server"], str) or not re.fullmatch(r"[a-zA-Z0-9.-]+", identity["server"])
        or not isinstance(identity["export"], str) or not re.fullmatch(r"/[a-zA-Z0-9._/-]*", identity["export"])
        or any(type(identity[k]) is not int or not 0 <= identity[k] < 2**32 for k in ("uid", "gid"))
    ):
        raise ValueError("nfs40 requires the run server, export and numeric identity")


def check_nfs40_endpoint(attempt, identity, endpoints):
    name = attempt["operation"]
    if attempt.get("endpoints") != endpoints:
        raise ValueError(f"{name} must match the nfs40 operation endpoints")
    endpoint = attempt.get("nfs40")
    if endpoint != identity or any(type(endpoint[k]) is not int for k in ("uid", "gid")):
        raise ValueError(f"{name} must match the nfs40 run identity")


def attempt_window(attempt):
    status, code = attempt.get("status"), attempt.get("exit_code")
    interrupted = status == "interrupted" and code is None
    finished = (status in ("failed", "passed") and type(code) is int and 0 <= code <= 255
                and (code == 0) == (status == "passed"))
    if not (interrupted or finished):
        raise ValueError(f"{attempt['operation']} attempt has inconsistent status or exit code")
    return operation_window(attempt, interrupted=interrupted)


def nfs40_attempt_window(attempt, identity):
    check_nfs40_endpoint(attempt, identity, ["nfs40"])
    window = attempt_window(attempt)
    status, code = attempt["status"], attempt.get("exit_code")
    if status == "passed":
        validate_nfs40_success(attempt)
    elif attempt["operation"] == "nfs40.delete":
        validate_nfs40_delete_failure(attempt)
    else:
        # 排他创建后可能在持久化回执或卸载时失败。可凭私有回执恢复，不能通过验收。
        events = attempt.get("diagnostics", [] if code is None else None)
        if not isinstance(events, list) or not valid_claim_failure(events, code):
            raise ValueError("nfs40.claim has invalid failure diagnostics")
        cause, outcome = failure_summary("nfs40.claim", code, events, "unknown")
        if attempt.get("cause") != cause or attempt.get("write_outcome") != outcome:
            raise ValueError("nfs40.claim failure contradicts its diagnostics or exit status")
    return window


NFS40_CLAIM_PHASES = (["create_scope", "create_data"], ["create_parent", "create_scope", "create_data"])


def valid_claim_failure(events, code):
    # 中断可能丢失整个日志。其余可恢复的失败发生在排他创建成功后的回执持久化或卸载。
    if not events:
        return code is None or code in SUPERVISOR_CAUSES
    if code is None or not all(isinstance(item, dict) for item in events):
        return False
    if events[-1].get("phase") == "disconnect":
        if not valid_delete_event(events[-1]):
            return False
        events = events[:-1]
    persist_error = dict(namespace_ack("persist_receipt"), operation=None, provenance="classified",
                         write_outcome="not_indicated", **{"class": "Internal"})
    if events and events[-1] == persist_error:
        events = events[:-1]
    return any(events == [namespace_ack(phase) for phase in phases] for phases in NFS40_CLAIM_PHASES)


def absence_check_event(item):
    # 首次连接由 data-mover 报告 Connect。无操作名的原生挂载只能在找到目录后发生。
    if item["phase"] == "connect":
        return item["operation"] == "Connect"
    if item["phase"] == "observe_scope":
        return item["operation"] is not None or (
            item["class"] in ("Conflict", "Internal") and item["cause"] is None
        )
    return item["phase"] == "load_receipt"


def nfs40_history(identity, claims, deletes):
    """恢复、发布和独立验收共同使用。操作内按诊断顺序，尝试间按编号推进。"""
    validate_nfs40_identity(identity)
    if len(claims) != 1:
        raise ValueError("nfs40.claim must occur exactly once")
    _, claimed = nfs40_attempt_window(claims[0], identity)
    first = None
    previous_end = claimed
    action, cleanup = "full", "unknown"
    for attempt in deletes:
        if action == "done":
            raise ValueError("nfs40.delete cannot retry after confirmed success")
        start, end = nfs40_attempt_window(attempt, identity)
        if start <= previous_end:
            raise ValueError("nfs40.delete attempts must be chronological and non-overlapping")
        if first is None:
            first = start
        previous_end = end
        events = attempt.get("diagnostics", [])
        if action == "verify-absent" and not all(absence_check_event(item) for item in events):
            raise ValueError("nfs40.delete may only recheck absence after scope removal")
        if action == "scope-only" and any(item["phase"] == "delete_data" for item in events):
            raise ValueError("nfs40.delete cannot delete confirmed data twice")
        # 超时或取消可使总结果未知，但不能撤销已经收到的目录删除确认。
        for item in events:
            if item["write_outcome"] == "acknowledged":
                action = "verify-absent" if item["phase"] == "delete_scope" else "scope-only"
        cleanup = attempt["status"]
        if cleanup == "passed":
            action = "done"
    return Nfs40History(claimed, first, previous_end, cleanup, action)


def validate_nfs40_success(attempt):
    name = attempt["operation"]
    diagnostics = attempt.get("diagnostics")
    if attempt.get("cause") is not None or attempt.get("write_outcome") != "acknowledged":
        raise ValueError(f"{name} success contradicts nfs40 outcome")
    if not isinstance(diagnostics, list):
        raise ValueError(f"{name} diagnostics must be an array")
    if name == "nfs40.claim":
        sequences = NFS40_CLAIM_PHASES
    else:
        # 重试时运行目录可能已经消失，fresh stat 确认缺失时不会再有目录写入。
        sequences = ([], ["delete_scope"], ["delete_data", "delete_scope"])

    if not any(diagnostics == [namespace_ack(phase) for phase in phases] for phases in sequences):
        raise ValueError(f"{name} success contradicts nfs40 diagnostics")


def cell_phases(source, destination):
    return {
        "preload": ["local:source", f"{source}:source"],
        "copy": [f"{source}:source", f"{destination}:destination"],
        "readback": [f"{destination}:destination", "local:destination"],
    }


# 从格子和阶段推导真实端点。不能只相信报告自述，也不能按格子名把本地预加载算作远端写入。
TRANSFER_ENDPOINTS = {
    f"{source}__{destination}.{phase}": endpoints
    for source in PROFILES for destination in PROFILES
    for phase, endpoints in cell_phases(source, destination).items()
}


def uses_profile(name, profile):
    return any(ep.partition(":")[0] == profile for ep in TRANSFER_ENDPOINTS.get(name, ()))


def cell_uses_profile(name, profile):
    return name in TRANSFER_ENDPOINTS and profile in name.partition(".")[0].split("__")


def validate_transfer(attempt):
    name = attempt["operation"]
    roles = [ep.partition(":")[2] for ep in TRANSFER_ENDPOINTS[name] if ep.startswith("cifs_fas2750:")]
    if attempt["status"] == "passed":
        expected = [namespace_ack("create_cell", role, CIFS_SERVERS[role]) for role in roles]
        if (attempt.get("diagnostics") != expected or attempt.get("cause") is not None
                or attempt.get("write_outcome") != "acknowledged"):
            raise ValueError(f"{name} success contradicts transfer outcome or CIFS endpoint diagnostics")
        return
    # 只有 begin 被中断时才可能没有日志。完成的失败也须与 finish 计算的摘要一致。
    events = attempt.get("diagnostics", [] if attempt["status"] == "interrupted" else None)
    if not isinstance(events, list):
        raise ValueError(f"{name} requires transfer diagnostics")
    for item in events:
        if (not isinstance(item, dict) or "class" not in item
                or not isinstance(item["class"], (str, type(None)))
                or (item["class"] is not None and item["class"] not in FAILURE_CLASSES)
                or item.get("write_outcome") not in OUTCOME_ORDER):
            raise ValueError(f"{name} has invalid transfer diagnostics")
        if item.get("phase") == "create_cell" or item.get("endpoint") is not None:
            role = item.get("role")
            if role not in roles or item.get("endpoint") != CIFS_SERVERS[role]:
                raise ValueError(f"{name} diagnostics must match its CIFS endpoint")
    summary = failure_summary(name, attempt.get("exit_code"), events, "unknown")
    if (attempt.get("cause"), attempt.get("write_outcome")) != summary:
        raise ValueError(f"{name} failure contradicts its diagnostics or exit status")


def transfer_history(operations, profile=None):
    """恢复仅核对相关格子。格内按阶段、同阶段按记录顺序核对，不能按时间重排。"""
    cells = {}
    for attempt in operations:
        name = attempt["operation"]
        # 伪装成其他格子或操作的端点也不能绕过所属后端的检查。
        endpoints = attempt.get("endpoints")
        if isinstance(endpoints, list):
            for endpoint in endpoints:
                backend = endpoint.partition(":")[0] if isinstance(endpoint, str) else None
                if backend not in ("nfs40", "cifs_fas2750") or (profile and backend != profile):
                    continue
                prefix = "cifs." if backend == "cifs_fas2750" else "nfs40."
                if not name.startswith(prefix) and not uses_profile(name, backend):
                    raise ValueError(f"unexpected {backend} operation or endpoint")
        if name not in TRANSFER_ENDPOINTS or (profile and not cell_uses_profile(name, profile)):
            continue
        cell, _, phase = name.partition(".")
        cells.setdefault(cell, {}).setdefault(phase, []).append(attempt)

    windows = []
    for cell, phases in cells.items():
        previous_end = None
        preceding_passed = True
        for phase, endpoints in cell_phases(*cell.split("__")).items():
            name = f"{cell}.{phase}"
            attempts = phases.get(phase, [])
            if attempts and not preceding_passed:
                raise ValueError(f"{name} requires the preceding phase to have passed")
            if len(attempts) > 1 and uses_profile(name, "nfs40"):
                raise ValueError(f"{name} may not retry an nfs40 transfer")
            for index, attempt in enumerate(attempts):
                if index and attempts[index - 1]["status"] == "passed":
                    raise ValueError(f"{name} cannot retry after confirmed success")
                if attempt.get("endpoints") != endpoints:
                    raise ValueError(f"{name} must match the expected operation endpoints")
                start, end = attempt_window(attempt)
                if previous_end is not None and start < previous_end:
                    raise ValueError(f"{name} must follow earlier attempts and phases without overlap")
                validate_transfer(attempt)
                windows.append((attempt, start, end))
                previous_end = end
            preceding_passed = bool(attempts) and attempts[-1]["status"] == "passed"
    return windows


def transfers_for(windows, profile):
    # 归属窗口只适用于实际接触该后端的阶段，不包含同一格的纯本地操作。
    return [(op, start, end) for op, start, end in windows if uses_profile(op["operation"], profile)]


def validate_nfs40(operations, identity, windows, *, complete):
    claims = [op for op in operations if op["operation"] == "nfs40.claim"]
    deletes = [op for op in operations if op["operation"] == "nfs40.delete"]
    history = nfs40_history(identity, claims, deletes)
    if complete and claims[0]["status"] != "passed":
        raise ValueError("nfs40.claim must confirm success")
    if complete and history.cleanup != "passed":
        raise ValueError("nfs40.delete must confirm success")
    for op in operations:
        name = op["operation"]
        if name in ("nfs40.claim", "nfs40.delete"):
            continue
        if name.startswith("nfs40.") or ("nfs40" in op and not uses_profile(name, "nfs40")):
            raise ValueError("unexpected nfs40 operation or endpoint")
    last = history.last_end
    for attempt, start, end in transfers_for(windows, "nfs40"):
        name = attempt["operation"]
        check_nfs40_endpoint(attempt, identity, TRANSFER_ENDPOINTS[name])
        if (claims[0]["status"] != "passed" or start <= history.claimed
                or (history.first_delete is not None and end >= history.first_delete)):
            raise ValueError(f"{name} must run after nfs40.claim and before nfs40.delete")
        last = max(last, end)
    return history._replace(last_end=last)


def cifs_cleanup_blocked(attempt):
    """两端共享目录。后续删除或只读复核成功都不能覆盖明确拒绝。"""
    if not isinstance(attempt.get("cause"), (str, type(None))) or attempt.get("cause") in DENIALS:
        return True
    diagnostics = attempt.get("diagnostics", [])
    if not isinstance(diagnostics, list):
        return True
    for item in diagnostics:
        if not isinstance(item, dict) or "class" not in item or not isinstance(item["class"], (str, type(None))):
            return True
        if item["class"] in DENIALS or item.get("cause") == "OwnershipConflict":
            return True
        # 延迟创建造成的残留允许恢复，归属冲突则必须保留现场。
        if item["class"] == "Conflict":
            if not isinstance(item.get("phase"), str) or item["phase"] in {"observe_scope", "observe_marker"}:
                return True
            if item.get("phase") == "check_ownership" and item.get("cause") != "OutcomeUnknown":
                return True
            if item["phase"] in {"observe_data", "confirm_absence"} and item.get("provenance") != "classified":
                return True
    return False


def validate_cifs_attempt(attempt, previous):
    name = attempt["operation"]
    if name not in CIFS_OPERATIONS:
        raise ValueError("unexpected CIFS operation")
    if previous is not None:
        if not name.startswith("cifs.delete."):
            raise ValueError(f"{name} must occur exactly once")
        if previous.get("status") not in ("failed", "interrupted"):
            raise ValueError(f"{name} cannot retry after confirmed success")
    role = name.rsplit(".", 1)[1]
    if attempt.get("endpoints") != [f"cifs_fas2750:{role}"]:
        raise ValueError(f"{name} must match its CIFS endpoint")
    if name.startswith("cifs.delete.") and cifs_cleanup_blocked(attempt):
        raise ValueError("CIFS cleanup blocked by a previous refusal")
    diagnostics = attempt.get("diagnostics", [])
    if not isinstance(diagnostics, list) or any(
        not isinstance(item, dict) or item.get("role") != role or item.get("endpoint") != CIFS_SERVERS[role]
        for item in diagnostics
    ):
        raise ValueError(f"{name} diagnostics must match its CIFS endpoint")
    if attempt.get("status") == "passed" and (
        attempt.get("cause") is not None or any(item.get("class") is not None or item.get("cause") is not None
                                                for item in diagnostics)
    ):
        raise ValueError(f"{name} success contradicts CIFS failure evidence")


def validate_cifs_delete(attempt):
    name = attempt["operation"]
    status, code = attempt["status"], attempt.get("exit_code")
    outcome = attempt.get("write_outcome")
    if status == "passed":
        if outcome not in ("acknowledged", "not_indicated"):
            raise ValueError(f"{name} success contradicts CIFS write outcome")
        return
    # 删除和只读确认共用操作名，中断时分别保留 unknown 和 not_indicated。
    events = attempt.get("diagnostics", [] if status == "interrupted" else None)
    if events is None or any(item.get("write_outcome", "unknown") not in OUTCOME_ORDER for item in events):
        raise ValueError(f"{name} has invalid CIFS failure diagnostics")
    if not any((attempt.get("cause"), outcome) == failure_summary(name, code, events, initial)
               for initial in ("unknown", "not_indicated")):
        raise ValueError(f"{name} failure contradicts its CIFS diagnostics or exit status")


def validate_cifs_history(operations, transfer_windows):
    latest = {}
    windows = []
    for attempt in operations:
        name = attempt["operation"]
        if not name.startswith("cifs."):
            continue
        previous = latest.get(name)
        validate_cifs_attempt(attempt, previous)
        latest[name] = attempt
        if not name.startswith("cifs.delete."):
            continue
        start, end = attempt_window(attempt)
        validate_cifs_delete(attempt)
        if previous and start <= attempt_window(previous)[1]:
            raise ValueError(f"{name} CIFS retries must be chronological and non-overlapping")
        windows.append((start, end))
    # 两端共享一个目录和回执。跨端按时间核对，同端还须遵守尝试编号。
    windows.sort()
    if any(current[0] < previous[1] for previous, current in zip(windows, windows[1:])):
        raise ValueError("CIFS cleanup attempts must not overlap")
    transfers = transfers_for(transfer_windows, "cifs_fas2750")
    last = windows[-1][1] if windows else None
    if not transfers:
        return last
    verified = None
    for name in ("cifs.prepare.source", "cifs.claim.source", "cifs.verify.destination"):
        if name not in latest or latest[name].get("status") != "passed":
            raise ValueError(f"{name} must confirm CIFS ownership before transfer")
        start, end = attempt_window(latest[name])
        if verified is not None and start < verified:
            raise ValueError("CIFS preparation, claim and verification must run in order")
        verified = end
    for attempt, start, end in transfers:
        if start < verified or (windows and end > windows[0][0]):
            raise ValueError(f"{attempt['operation']} must run after CIFS verification and before cleanup")
        last = end if last is None else max(last, end)
    return last


def validate_operation_evidence(report, profiles, deferred):
    operations = report.get("operations")
    version = report["schema_version"]
    if not isinstance(operations, list):
        raise TypeError("operation evidence must be an array")
    latest = {}
    # The producer lists attempts oldest first within each operation.
    for attempt in operations:
        if not isinstance(attempt, dict) or not isinstance(attempt.get("operation"), str):
            raise TypeError("each operation attempt must identify its operation")
        name = attempt["operation"]
        endpoints = attempt.get("endpoints", [])
        if version == 4 and (not isinstance(endpoints, list) or not all(isinstance(item, str) for item in endpoints)):
            raise ValueError("invalid operation endpoints")
        if deferred and (name.startswith("cifs.") or "cifs_fas2750" in name.rpartition(".")[0].split("__")):
            raise ValueError("deferred CIFS must have no operation attempts")
        latest[name] = attempt

    required = {
        "hdfs.delete": {"acknowledged"},
        "dxn.recheck": {"not_indicated"},
        "dxn.abort": {"acknowledged"},
        "dxn.delete": {"acknowledged"},
        "dxn.verify": {"not_indicated"},
    }
    if not deferred:
        required.update(CIFS_OPERATIONS)

    def confirm(name, outcomes, endpoints=None):
        attempt = latest.get(name, {})
        if (
            attempt.get("status") != "passed"
            or type(attempt.get("exit_code")) is not int
            or attempt["exit_code"] != 0
            or not isinstance(attempt.get("write_outcome"), str)
            or attempt["write_outcome"] not in outcomes
            or (endpoints is not None and attempt.get("endpoints") != endpoints)
        ):
            raise ValueError(f"latest operation attempt for {name} must confirm success")

    for name, outcomes in required.items():
        confirm(name, outcomes)
    for source in profiles:
        for destination in profiles:
            cell = f"{source}__{destination}"
            phases = cell_phases(source, destination)
            for phase, endpoints in phases.items():
                name = f"{cell}.{phase}"
                confirm(name, {"acknowledged"}, endpoints)
    if version == 4:
        windows = transfer_history(operations)
        validate_nfs40(operations, report.get("nfs40"), windows, complete=True)
        if not deferred:
            validate_cifs_history(operations, windows)


def validate_endpoints(cell, cifs, nfs40):
    fingerprints = cell["environment_fingerprint"]
    if not isinstance(fingerprints, str) or len(parts := fingerprints.split(" -> ")) != 2:
        raise ValueError(f"{cell['gate_id']} requires two endpoint fingerprints")
    for role, fingerprint in zip(("source", "destination"), parts, strict=True):
        if cell[f"{role}_profile"] == "nfs40":
            if fingerprint != f"dxn-nfs40/{nfs40['server']}{nfs40['export']}":
                raise ValueError(f"{cell['gate_id']} {role} must match the nfs40 export")
        elif fingerprint.startswith("dxn-nfs40/"):
            raise ValueError(f"{cell['gate_id']} {role} must omit nfs40 evidence")
        field = f"{role}_cifs_share"
        if cell[f"{role}_profile"] == "cifs_fas2750":
            expected = f"fas2750/{'+'.join(CIFS_SERVERS.values())}/{cifs['share']}"
            if cell.get(field) != cifs["share"] or fingerprint != expected:
                raise ValueError(f"{cell['gate_id']} {role} CIFS share must match the run receipt")
        elif field in cell or fingerprint.startswith("fas2750/"):
            raise ValueError(f"{cell['gate_id']} {role} must omit CIFS evidence")


def validate_report(report, *, version=4):
    # 重新生成失败原因，不回显外部报告中提供的诊断文本。
    if report.get("status") == "completed" or "validation_error" in report:
        validate_evidence(report, version=version)
    if report.get("status") != "completed":
        raise ValueError("matrix run must be completed")
    if "validation_error" in report:
        raise ValueError("completed report must omit validation_error")

    if report.get("producer_outcome") != "success" or any(
        report.get(field, "success") != "success" for field in ("lifecycle_outcome", "initial_finalizer_outcome")
    ):
        raise ValueError("completed report contradicts phase outcomes")


def validate_evidence(report, *, version):
    # 仅恢复既有状态时由发布端指定 v3。独立验收始终要求 v4。
    if version not in (3, 4) or type(report.get("schema_version")) is not int or report["schema_version"] != version:
        raise ValueError(f"schema_version must be {version}")
    if report.get("repository") != "JayTsu-sh/deepsync-rs":
        raise ValueError("repository must identify deepsync-rs")
    if report.get("mode") != "deepsync_single_process":
        raise ValueError("mode must be deepsync_single_process")
    if report.get("source_state") != "clean":
        raise ValueError("exact-commit evidence requires a clean source")
    if not SHA.fullmatch(str(report.get("exact_commit", ""))):
        raise ValueError("deepsync exact commit is required")
    dependencies = report.get("dependency_commits", {})
    if not isinstance(dependencies, dict):
        raise ValueError("dependency_commits must be an object")
    dependency = dependencies.get("data-mover-rs", "")
    if not SHA.fullmatch(str(dependency)):
        raise ValueError("data-mover-rs exact commit is required")
    run_id = report.get("run_id")
    if not isinstance(run_id, str) or not RUN_ID.fullmatch(run_id) or (version == 4 and ".." in run_id):
        raise ValueError("valid run_id is required")
    phases = report.get("phases")
    if not isinstance(phases, dict) or any(
        type(phases.get(name)) is not int or phases[name] != 0 for name in ("execution", "cleanup")
    ):
        raise ValueError("execution and cleanup must both finish successfully")

    deferred = tuple(report.get("deferred_profiles", ()))
    profiles = tuple(report.get("profiles", PROFILES))
    if deferred:
        if deferred != DEFERRED_PROFILES:
            raise ValueError("only the explicitly deferred CIFS profile is permitted")
        expected_profiles = tuple(profile for profile in PROFILES if profile not in deferred)
        if profiles != expected_profiles:
            raise ValueError("deferred profile report has an invalid active profile set")
    elif profiles != PROFILES:
        raise ValueError("non-default profile set requires an explicit deferred profile")

    cleanup = {"hdfs": "passed", "s3_dxn": "passed", "cifs": "not_attempted" if deferred else "passed"}
    if version == 4:
        cleanup["nfs40"] = "passed"
    cifs = report.get("cifs", {})
    if not isinstance(cifs, dict):
        raise TypeError("CIFS evidence must be an object")
    if deferred:
        if cifs != {
            "scope": None,
            "run_id": None,
            "setup": "not_attempted",
            "cleanup": {"source": "not_attempted", "destination": "not_attempted"},
        }:
            raise ValueError("deferred CIFS must have no setup or cleanup activity")
    else:
        if version == 4 and cifs.get("share") not in ("deepsync_nightly", "ds_fork_ci"):
            raise ValueError("CIFS share must identify an allowed share for this run")
        scope = cifs.get("scope")
        # Scope is opaque to the report reader. The CIFS driver associates it with the run.
        if cifs.get("run_id") != run_id or not isinstance(scope, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", scope):
            raise ValueError("CIFS scope must identify this matrix run")
        if cifs.get("setup") != "passed" or cifs.get("cleanup") != {"source": "passed", "destination": "passed"}:
            raise ValueError("CIFS ownership verification and cleanup on both endpoints must pass")

    validate_operation_evidence(report, profiles, deferred)
    if report.get("cleanup") != cleanup:
        raise ValueError("all active backend cleanup must pass")

    cells = report.get("cells")
    expected_count = len(profiles) ** 2
    if not isinstance(cells, list) or len(cells) != expected_count:
        raise ValueError(f"report must contain exactly {expected_count} cells")
    expected = {(source, destination) for source in profiles for destination in profiles}
    actual = set()
    artifact_identities = set()
    for index, cell in enumerate(cells):
        if not isinstance(cell, dict):
            raise ValueError(f"cell {index} must be an object")
        missing = [field for field in CELL_FIELDS if field not in cell]
        if missing:
            raise ValueError(f"cell {index} is missing fields: {', '.join(missing)}")
        pair = (cell["source_profile"], cell["destination_profile"])
        if pair not in expected or pair in actual:
            raise ValueError("cells must equal the complete ordered profile product")
        actual.add(pair)
        expected_gate = f"TS-SINGLE/{pair[0]}__{pair[1]}"
        if cell["gate_id"] != expected_gate:
            raise ValueError(f"cell {index} has invalid gate_id")
        if cell["outcome"] != "passed":
            raise ValueError(f"{expected_gate} did not pass")
        expected_hash = cell.get("expected_sha256")
        if not isinstance(expected_hash, str) or not DIGEST.fullmatch(expected_hash) or cell.get("readback_sha256") != expected_hash:
            raise ValueError(f"{expected_gate} requires matching fixture and readback checksums")
        if not all(str(cell[field]).strip() for field in CELL_FIELDS[4:8]):
            raise ValueError(f"{expected_gate} has blank evidence fields")
        if version == 4:
            validate_endpoints(cell, cifs, report["nfs40"])
        links = cell["artifact_links"]
        if not isinstance(links, list) or not links or not all(str(link).strip() for link in links):
            raise ValueError(f"{expected_gate} requires artifact links")
        identity = tuple(links)
        if identity in artifact_identities:
            raise ValueError("each cell requires an independent artifact identity")
        artifact_identities.add(identity)
    if actual != expected or len(actual) != len(cells):
        raise ValueError("cells must equal the complete ordered profile product")


def validate(path):
    with Path(path).open(encoding="utf-8") as handle:
        report = json.load(handle)
    validate_report(report)
    return report


def main(argv):
    if len(argv) != 2:
        raise SystemExit("usage: validate-single-process-matrix.py REPORT.json")
    report = validate(Path(argv[1]))
    deferred = report.get("deferred_profiles", [])
    print(
        f"deepsync single-process matrix: {len(report.get('profiles', PROFILES))} profiles, "
        f"{len(report['cells'])} independent cells, deferred={','.join(deferred) or 'none'}"
    )


if __name__ == "__main__":
    try:
        main(sys.argv)
    except (OSError, ValueError, TypeError) as error:
        print(f"single-process matrix error: {error}", file=sys.stderr)
        raise SystemExit(1)
