"""Trigger a real SMB server fault only while a durable operation is in flight."""
import json
import os
from pathlib import PurePosixPath
import re
import signal
import subprocess as sp
import sys
import tempfile
import time

from guest_checkpoint import active_snapshot, observation_env, require
from guest_network import migration_progress

CAUSES = {
    "access-denied": ("status_access_denied", "accessdenied", "permissiondenied", "permission denied"),
    "disk-full": ("status_disk_full", "diskfull", "no space left"),
    "rename-denied": ("status_access_denied", "accessdenied", "permissiondenied", "permission denied"),
    "sharing-violation": ("sharingviolation", "status_sharing_violation", "sharing violation"),
    "share-unavailable": ("bad_network_name", "badnetworkname", "network_name_deleted"),
}


def expected_error(case, hit, paths):
    fault = case["fault"]
    if fault == "share-unavailable":
        # A share-level failure must identify the root of the tested endpoint.
        return dict(path=".", category="task", reason=fault)
    name = hit["path"]
    artifact = PurePosixPath(name)
    token = re.fullmatch(r"\.data-mover-([a-f0-9]{32})\.(stage|pointer)", artifact.name)
    if name not in paths and token:
        from nfs_scan_driver import b3
        # Resolve a durable staging artifact using the independent dataset manifest.
        for path in sorted(paths):
            file = PurePosixPath(path)
            if file.parent == artifact.parent:
                value = file.name.encode()
                if b3(b"data-mover/artifact-name/v1\0" + len(value).to_bytes(8, "little") + value)[:32] == token[1]:
                    name = path
                    break
    require(name in paths, "fault path outside manifest")
    if fault != "sharing-violation":
        require(hit["errno"] == (28 if fault == "disk-full" else 13), "wrong server errno")
    return dict(path=name, category="entry", reason=fault)


def failure(case, hit, paths, out, sql, db, job, rc):
    from nfs_scan_driver import match_reports
    require(rc != 0, "permanent failure not reported")
    expected = expected_error(case, hit, paths)
    deliveries = [json.loads(line) for line in (out/"callback.jsonl").read_text().splitlines()]
    final, archived, events, saved = match_reports(sql, db, job, deliveries, failed=True)
    attempt = final["callback_identity"]["attempt_id"]
    require(events, "incomplete diagnostics")
    fault = case["fault"]

    def decoded(row, diagnostics):
        tasks, entries = row["task_error_count"], row["detail"]["error_count"]
        require(type(tasks) is int and type(entries) is int and (tasks, entries) in ((1, 0), (0, 1)),
                "unexpected fault count")
        category = "task" if tasks else "entry"
        details = []
        for event in diagnostics.values():
            reason = (event["code"] + " " + event["message"]).lower()
            require(any(word in reason for word in CAUSES[fault]), "wrong fault reason or path")
            path = event.get("path")
            # record_task_failures uses an empty PathBuf. The raw HTTP and CH
            # events already matched before projecting a share-wide task error.
            if category == "task" and path == "":
                path = "."
            details.append(dict(reason=fault, category=category, path=path))
        require(details == [expected], "wrong fault reason or path")
        return dict(execution=row["callback_identity"]["attempt_id"], errors=details,
                    task_error_count=tasks, error_count=entries)

    failed = dict(
        execution=attempt, committed=False, exit_code=rc,
        callback=decoded(final, events), ch_report=decoded(archived, saved))
    if job == "scan_result":
        failed["round_id"] = final["callback_identity"]["round_id"]
    if job == "mig_result":
        failed.update(generation=final["migration"]["generation"], phase=final["migration"]["phase"])
    return dict(expected_errors=[expected], fault_round=failed)


def run(command, env, work, sql, db, case, expected, interrupted, rounds, prior, read_prefix, out, job, previous):
    from nfs_scan_driver import record_failed_copy, task_failure
    migration = case["phase"].startswith("migrate.")
    paths = set(expected["files"]) | set(expected["dirs"])
    flags = env if migration else observation_env(env, 250 if interrupted else 3000)

    def progress():
        if migration:
            return migration_progress(sql, db, len(paths), len(rounds)+1, prior, read_prefix)
        snapshot = active_snapshot(sql, db, len(paths), resume=bool(interrupted), previous=previous)
        if snapshot and (not interrupted or snapshot["checkpoint"] > int(interrupted["observed_entries"])):
            return snapshot
    with tempfile.TemporaryFile() as trace, sp.Popen(command, env=flags, cwd=work,
                                                    stdout=trace, stderr=sp.STDOUT) as proc:
        try:
            deadline = time.monotonic()+220
            while proc.poll() is None and time.monotonic()<deadline:
                if progress():
                    break
                time.sleep(0.1)
            else:
                trace.seek(0)
                if proc.poll() not in (None,0):
                    raise task_failure(trace.read(), proc.returncode)
                raise ValueError("no SMB injection window")
            proc.send_signal(signal.SIGSTOP)
            require(os.WIFSTOPPED(os.waitpid(proc.pid, os.WUNTRACED)[1]), "task already exited")
            point = progress()
            require(point and 0 < point["progress"] < 1,"finished before SMB fault")
            injected = time.monotonic_ns() // 1000000
            print(json.dumps(dict(fault=case["fault"],progress=point["progress"])),flush=True)
            require(sys.stdin.readline().strip()=="active","server window not armed")
            proc.send_signal(signal.SIGCONT)
            rc = proc.wait(timeout=120)
            stopped = time.monotonic_ns() // 1000000
            print(json.dumps(dict(finished=True)), flush=True)
            proof = json.loads(sys.stdin.readline())
            require(proof["restored"] and proof["hit"], "unobserved SMB fault")
            evidence = dict(hits=1,injected=case["fault"],progress=point["progress"])
            if case["fault"] == "session-reset":
                require(proof["hit"]["reconnected"] is True,"no new SMB connection")
                evidence["reconnected"] = True
                if not migration:
                    for key in ("injected_ms", "detected_ms", "recovered_or_stopped_ms"):
                        evidence[key] = proof["hit"][key]
                trace.seek(0)
                return sp.CompletedProcess(command,rc,stdout=trace.read()), evidence
            evidence.update(failure(case, proof["hit"], paths, out, sql, db, job, rc))
            if migration:
                record_failed_copy(sql, db, rounds, evidence["fault_round"])
            else:
                stopped_point = progress()
                require(stopped_point and stopped_point["epoch"] == point["epoch"]
                        and evidence["fault_round"]["round_id"] == f"scan_result:{point['epoch']}",
                        "missing failed scan snapshot")
                evidence["fault_round"]["snapshot"] = stopped_point
                attempt = evidence["fault_round"]["execution"]
                observed = [stamp for key, stamp in map(json.loads, (out/"error-times.jsonl").read_text().splitlines())
                            if key == attempt]
                require(observed, "missing failure callback timestamp")
                evidence.update(injected_ms=injected, detected_ms=min(observed), recovered_or_stopped_ms=stopped)
            (out/"callback.jsonl").rename(out/"fault.jsonl")
            return sp.run(command, env=env, cwd=work, stdout=sp.PIPE, stderr=sp.STDOUT,timeout=500), evidence
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
