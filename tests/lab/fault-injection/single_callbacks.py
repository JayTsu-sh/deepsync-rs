"""原始单进程清单以作业 ID 绑定单机表和每个进程独立的 HTTP 接收端。"""
from remote_callback import capture, complete_summary, index_deliveries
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


def verify(spec, data):
    observed = data.get("http_callbacks")
    processes = list(jobs(spec))
    if not processes or not isinstance(observed, dict) or set(observed) != {s["name"] for s, _ in processes}:
        raise ValueError("missing HTTP callbacks")
    attempts = set()
    for step, job in processes:
        name = step["name"]
        identities, batches = index_deliveries(observed[name], {job})
        finals = {seq: row for (_, seq), row in batches.items() if row["is_final"]}
        summary = complete_summary(finals)
        attempt = identities[job][1]
        if attempt in attempts or max(finals) != max(batches)[1]:
            raise ValueError("reused attempt or progress after summary")
        attempts.add(attempt)
        counts = summary["task_error_count"], summary["detail"]["error_count"]
        if (any(type(v) is not int or v < 0 for v in counts)
                or bool(sum(counts)) != bool(data["exits"][name])
                or any((r.get("diagnostics") or {}).get("omitted_count", 0) for r in batches.values())):
            raise ValueError("single callback counts")
        if "interruption" in spec["keywords"]["verify"]:
            expected = data["interruption"] if data["exits"][name] else data
            if expected["execution"] != attempt or expected["job_id"] != job:
                raise ValueError("foreign interruption callback")
