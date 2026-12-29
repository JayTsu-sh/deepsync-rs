"""Coordinate a step-capable LiSA lab driver. The caller always owns final restore."""
import time
import guest_session
from smb_cases import checkpoint_minimum


def check(ok, message):
    if not ok:
        raise ValueError(message)


def valid_id(value):
    return isinstance(value, str) and bool(value.strip())


def verify_step(spec, name, response):
    check(response.get("case_id") == spec["id"] and response.get("action") == name,
          "foreign step evidence")


def scan_epoch(point):
    epoch = str(point.get("epoch"))
    check(epoch.isascii() and epoch.isdecimal() and not epoch.startswith("0"), "invalid scan epoch")
    return int(epoch)


def verify_resume_progress(first, later):
    check(scan_epoch(first) == scan_epoch(later) and later["checkpoint"] > first["checkpoint"],
          "no resume progress")


def copy_checkpoint(case, size, observed):
    destination = case["path"].split("->")[1]
    name = "transfer/large.bin" if "protocol_code" in case else "SMB 专项/large file.bin"
    check(type(size) is int and checkpoint_minimum(destination) <= size < 96 * 1024**2
          and observed.get("checkpoint_file") == name, "durable prefix")
    facts = dict(checkpoint_before=size, checkpoint_file=name)
    if destination.startswith("s3_"):
        check(observed.get("multipart_checkpoint_persisted") is True, "multipart checkpoint")
        facts["multipart_checkpoint_persisted"] = True
    return facts


def power_interval(case, offline, windows):
    expected = [0, 1, 2] if case.get("fault") == "cluster-power" else [case["node"]]
    check(all(type(i) is int for i in offline)
          and all(type(w[k]) is int and w[k] >= 0 for w in windows for k in ("node","off_ms","on_ms"))
          and sorted(offline) == expected == sorted(w["node"] for w in windows), "power targets")
    start = max(w["off_ms"] for w in windows)
    end = min(w["on_ms"] for w in windows)
    check(start < end, "no simultaneous outage")
    return start, end, max(w["on_ms"] for w in windows)


def check_outage(interval, exit_ms, snapshot_ms):
    start, end, restored = interval
    check(type(exit_ms) is int and start <= exit_ms < end, "exit outside power window")
    check(type(snapshot_ms) is int and restored <= snapshot_ms, "snapshot before power restoration")


def verify_scan_snapshot(before, phase=None):
    generation = before["generation_before"]
    # A fresh scan may have no published generation. Require explicit read evidence.
    check((type(generation) is int and generation >= 0) or (isinstance(generation, str) and generation.strip())
            or (generation is None and before.get("confirmed_absent_before") is True
                and before.get("confirmed_absent_at_snapshot") is True), "generation evidence")
    check(before["delete_detection_started"] is False
            and type(generation) is type(before["generation_at_snapshot"])
            and before["generation_before"] == before["generation_at_snapshot"]
            and type(before["checkpoint"]) is int and type(before["durable_rows"]) is int
            and 0 <= before["checkpoint"] <= before["durable_rows"], "scan snapshot")
    if phase is not None:
        check(before["durable_rows"] > 0 and scan_epoch(before) > 0, "empty scan window")
        check((generation is not None) == (phase == "scan.incremental"), "wrong scan baseline")
        expected = before["durable_rows"] if phase == "scan.resume" else 0
        check(before["checkpoint"] == expected, "wrong scan mode")


def execute(spec, call, total):
    case = spec["scenario"]
    fault = case["fault"]
    phase = case["phase"]
    role = case.get("role")
    power = fault in ("cluster-power", "node-power")
    check(fault in ("business-loss", "management-loss", "node-power", "cluster-power"),
          "unsupported fault")
    deadline = time.monotonic() + total

    def step(name):
        remaining = deadline - time.monotonic()
        check(remaining > 0, "fault budget exhausted")
        response = call(name, remaining)
        verify_step(spec, name, response)
        return response

    placement = step("placement")
    executor = placement["executor_node"]
    check(type(executor) is int and executor in range(3), "executor node")
    if fault == "node-power":
        check(role in ("before-start", "executor", "peer")
              and (executor == case["node"]) == (role == "executor"), "executor role")
    if not power:
        path = step("network-baseline")
        check(path["business_up"] is True and path["management_up"] is True
              and path["dependency"] in ("source", "target", "clickhouse")
              and path["active_network"] == fault.removesuffix("-loss"), "inactive fault path")
    if phase.endswith(".incremental"):
        check(step("baseline")["committed"] is True, "baseline")
        check(step("delta")["verified"] is True, "delta")
    checkpoint = None
    checkpoint_facts = {}
    if phase.endswith(".resume"):
        checkpoint = step("checkpoint")
        check(valid_id(placement.get("job_id")) and checkpoint.get("job_id") == placement["job_id"]
              and valid_id(checkpoint.get("execution")), "foreign checkpoint identity")
        check(checkpoint["exit_observed"] is True and type(checkpoint["durable"]) is int
              and checkpoint["durable"] > 0, "checkpoint")
        if phase == "migrate.resume":
            checkpoint_facts = copy_checkpoint(case, checkpoint["durable"], checkpoint)
        checkpoint_facts.update(checkpoint_execution=checkpoint["execution"])
        if phase == "scan.resume":
            verify_scan_snapshot(checkpoint["snapshot"], phase)
            check(checkpoint["snapshot"]["checkpoint"] == checkpoint["durable"], "foreign checkpoint")
    before = role == "before-start"
    def start():
        task = step("start")
        check(task["executor_node"] == executor and valid_id(task["execution"])
              and valid_id(task["job_id"]), "execution placement")
        if checkpoint:
            check(task["job_id"] == checkpoint["job_id"] and task["execution"] != checkpoint["execution"],
                  "foreign resume")
        return task

    if not before:
        started = start()
        progress = step("progress")
        check(progress["execution"] == started["execution"] and 0 < progress["progress"] < 1,
              "no active task")
    window = step("inject")
    check(window["injected"] == fault and window["hits"] > 0, "injection")
    interrupted = fault == "cluster-power" or role == "executor"
    if before:
        started = start()
    if fault == "node-power":
        probe = step("degraded-write")
        check(probe["degraded_write_ok"] is True, "degraded write")
    if not power:
        detected = step("detect")
        check(detected["other_network_up"] is True and detected["dependency"] == path["dependency"]
              and detected["execution"] == started["execution"], "network detection")
    if interrupted:
        stopped = step("exit")
        check(stopped["execution"] == started["execution"] and stopped["exit_observed"] is True,
              "interrupted task still running")
    if before:
        degraded = step("degraded-finish")
        check(degraded["execution"] == started["execution"] and type(degraded["exit_code"]) is int
              and degraded["exit_code"] == 0,
              "degraded execution failed")
    restored = step("recover")
    check(restored["restored"] is True, "window not restored")
    if power:
        interval = power_interval(case, window["offline"], restored["power_windows"])
        guest_session.verify_replicas(step("replicas"))
    if interrupted:
        snapshot = step("snapshot")
        check(snapshot["execution"] == started["execution"] and snapshot["job_id"] == started["job_id"],
              "foreign snapshot")
        check_outage(interval, stopped["exit_ms"], snapshot["snapshot_ms"])
        if phase.startswith("scan."):
            verify_scan_snapshot(snapshot, phase)
            if phase == "scan.resume":
                verify_resume_progress(checkpoint["snapshot"], snapshot)
        rerun = step("restart")
        check(type(rerun["resume_ms"]) is int and rerun["resume_ms"] > snapshot["snapshot_ms"],
              "premature restart")
        check(rerun["job_id"] == started["job_id"] and valid_id(rerun["execution"])
              and rerun["execution"] not in (started["execution"], checkpoint_facts.get("checkpoint_execution")),
              "invalid restart")
    result = step("collect")["result"]
    check(result["execution"] == (rerun if interrupted else started)["execution"]
          and result["job_id"] == started["job_id"], "foreign terminal result")
    facts = dict(injected=window["injected"], hits=window["hits"], **checkpoint_facts)
    if phase == "scan.resume":
        facts.update(interrupted_snapshot=checkpoint["snapshot"], checkpoint_before=checkpoint["durable"])
    if not before:
        facts["progress"] = progress["progress"]
    if power:
        facts.update(offline=window["offline"], power_windows=restored["power_windows"],
                     injected_ms=window["injected_ms"], detected_ms=interval[0],
                     recovered_or_stopped_ms=stopped["exit_ms"] if interrupted else probe["probe_ms"])
    else:
        facts.update(injected_ms=window["injected_ms"], detected_ms=detected["detected_ms"],
                     other_network_up=detected["other_network_up"], dependency=path["dependency"])
        if "recovered_or_stopped_ms" in restored:
            facts["recovered_or_stopped_ms"] = restored["recovered_or_stopped_ms"]
    if fault == "node-power":
        facts.update(executor_node=executor, role=role, probe_ms=probe["probe_ms"],
                     degraded_write_ok=probe["degraded_write_ok"])
    if before:
        facts.update(task_started_ms=started["task_started_ms"], degraded_execution=degraded["execution"],
                     degraded_exit_code=degraded["exit_code"])
    if interrupted:
        if phase.startswith("scan."):
            facts["restart_snapshot"] = snapshot
        facts.update(interruption=dict(snapshot, exit_observed=stopped["exit_observed"],
                                       exit_ms=stopped["exit_ms"], progress=progress["progress"]),
                     resume_ms=rerun["resume_ms"], rerun=True)
    check(all(k not in result or result[k] == v for k, v in facts.items()), "conflicting step evidence")
    return dict(result, **facts)
