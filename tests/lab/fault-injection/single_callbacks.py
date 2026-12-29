"""原始单进程清单以作业 ID 绑定单机表和每个进程独立的 HTTP 接收端。"""
from remote_callback import (attempt_diagnostics, capture, complete_summary, error_events,
                             index_deliveries, require, verify_commit, verify_counts)
from fault_steps import scan_epoch
import nfs_rpc
import re
import copy
import json


def jobs(spec):
    for step in spec.get("steps", []):
        cmd = step.get("command") or []
        if (step.get("kind") != "spawn" or cmd[:1] != ["${DEEPSYNC_BIN}"]
                or not ("scan" in cmd or "sync" in cmd) or "--remote" in cmd):
            continue
        job = cmd[cmd.index("--id")+1]
        if job.startswith("${"):
            job = spec["variables"][job[2:-1]]
        yield step, job


def validate(spec):
    if spec.get("keywords", {}).get("ch_deployment") != "single":
        return
    processes = list(jobs(spec))
    callbacks = "callback-error-count" in spec["keywords"]["verify"]
    if callbacks and (not processes or not all(s.get("capture_callback") is True for s, _ in processes)):
        raise ValueError("single callback not wired")
    if not spec["keywords"]["phase"].startswith("scan."):
        return
    job, = {job for _, job in processes}
    for step in spec["steps"]:
        trigger = step.get("trigger", {})
        if trigger.get("kind") == "ch-observed-window" and trigger.get("table") != "scan_resume_"+job:
            raise ValueError("foreign scan progress table")
        if step.get("hook") == "ch-dump":
            if sorted(step["args"]["tables"]) != sorted(f"{t}_{job}" for t in ("scan_resume","base","state","incremental")):
                raise ValueError("foreign scan snapshot tables")


def bind(stack, case, evidence):
    spec = case.get("manifest", {})
    if "scenario" in spec or "callback-error-count" not in spec.get("keywords", {}).get("verify", []):
        return case, {}
    spec = copy.deepcopy(spec)
    observations = {}
    combined = evidence/"callback.jsonl"
    for step, _ in jobs(spec):
        folder = evidence/step["name"]
        folder.mkdir(mode=0o700)
        port = stack.enter_context(capture(folder, combined))
        step.setdefault("env", {})["LAB_SINGLE_CALLBACK_PORT"] = port
        observations[step["name"]] = folder/"callback.jsonl"
    for check in spec["checks"]:
        args = check.get("args", {})
        if "callback_capture" in args:
            args["callback_capture"] = str(combined)
    return dict(case, manifest=spec), observations


def read(observations):
    return {name: [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
            for name, path in observations.items()}


def fault_expectation(spec, data, fixture):
    """Derive affected paths from the injector, never from the callback under test."""
    hit = data.get("fault_observation")
    require(isinstance(hit, dict) and isinstance(hit.get("paths"), list), "fault observation")
    paths = hit["paths"]
    task_error = hit.get("task_error", False)
    require(type(task_error) is bool and (paths or task_error)
            and not (task_error and nfs_rpc.applicable(spec)), "missing entry observations")
    require(all(isinstance(path, str) and path.strip() for path in paths)
            and len(set(paths)) == len(paths), "affected paths")
    if nfs_rpc.applicable(spec):
        nfs_rpc.verify_hits(spec, data, paths, fixture)
        reason = r"connection reset|connectionreset|econnreset|reset by peer"
    elif "interruption" in spec["keywords"]["verify"]:
        reason = r"timed?\s*out|etimedout|deadline exceeded"
    else:
        reason = r"\b503\b|serviceunavailable|service unavailable"
    return hit, re.compile(reason, re.I)


def verify(spec, data, fixture=None):
    observed = data.get("http_callbacks")
    archived = data.get("ch_attempts")
    processes = list(jobs(spec))
    names = {s["name"] for s, _ in processes}
    require(processes and isinstance(observed, dict) and set(observed) == names, "missing HTTP callbacks")
    require(isinstance(archived, dict) and set(archived) == names, "missing CH attempts")
    hit, reason = fault_expectation(spec, data, fixture)
    attempts = set()
    delay = spec["keywords"]["fault_mode"] == ["delay"]
    for step, job in processes:
        name = step["name"]
        identities, batches = index_deliveries(observed[name], {job})
        finals = {seq: row for (_, seq), row in batches.items() if row["is_final"]}
        summary = complete_summary(finals)
        counts = verify_counts(batches, job)
        round_id, attempt = identities[job]
        require(attempt not in attempts, "reused attempt")
        attempts.add(attempt)
        if "scan" in step["command"]:
            require(re.fullmatch(re.escape(job)+r":[1-9][0-9]*", round_id), "foreign scan round")
        else:
            require(all(r["migration"]["execution_id"] == attempt for r in finals.values()), "migration attempt")
        events, omitted = attempt_diagnostics(batches.values(), attempt)
        require(not omitted, "omitted diagnostic")
        errors = error_events(summary, events)
        identity = dict(job_id=job, round_id=round_id, attempt_id=attempt)
        failed = data["exits"][name] != 0
        outcome = verify_commit(finals, failed)
        saved = archived[name]
        require(isinstance(saved, dict) and all(saved.get(k) == v for k,v in identity.items())
                and saved.get("generation_commit_result") == outcome
                and all(type(saved.get(k)) is int for k in ("task_error_count", "error_count"))
                and (saved["task_error_count"], saved["error_count"]) == counts
                and len(saved["events"]) == len(events)
                and {event["event_id"]: event for event in saved["events"]} == events, "CH attempt mismatch")
        if failed or (delay and step == processes[-1][0]):
            require(all(hit.get(k) == v for k,v in identity.items()), "foreign injection")
        if failed:
            paths = hit["paths"]
            observed_paths = [e.get("path") for e in errors.values() if e.get("path") not in (None, "")]
            require(counts[0] == int(hit.get("task_error", False)),
                    "unexpected task error, expected entry diagnostics" if counts[0] else "missing task error")
            require(counts[1] == len(paths) and len(errors) == sum(counts)
                    and sorted(observed_paths) == sorted(paths),
                    "fault paths or counts")
            for event in errors.values():
                text = event["code"] + " " + event["message"]
                require(reason.search(text) and not re.search(r"permission denied|access.?denied|authenticat", text, re.I),
                        "wrong fault reason")
        else:
            require(counts == (0,0) and not errors, "recovered fault counted as error")
        if "interruption" in spec["keywords"]["verify"]:
            require(round_id == f"{job}:{scan_epoch(data['interruption'])}", "foreign interruption round")
            expected = data["interruption"] if failed else data
            require(expected["execution"] == attempt and expected["job_id"] == job, "foreign interruption callback")
