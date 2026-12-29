#!/usr/bin/env python3
"""Normal NFS scan and migration adapter. Requires an isolated, empty database per invocation."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import guest_session
import guest_checkpoint
import fixture_cleanup
import guest_storage
import json
import os
from pathlib import Path
import re
import shutil
import subprocess as sp
import sys
import time
import tempfile
import urllib.request
from urllib.parse import parse_qs, urlsplit

from remote_callback import capture, complete_summary, index_deliveries
from fixtures.smb_tree import same_size_updates
from object_fixture import Objects
from hdfs_fixture import HdfsTree


def require(ok, field):
    if not ok:
        raise ValueError(field)


def inventory(root, expected):
    paths = []
    for path in root.rglob("*"):
        name = path.relative_to(root).as_posix()
        require(not path.is_symlink(), "symlink")
        if path.is_file():
            require(hashlib.sha256(path.read_bytes()).hexdigest() == expected["files"][name]["sha256"], "hash")
        else:
            require(name in expected["dirs"], "directory")
        paths.append(name)
    require(sorted(paths) == sorted(expected["dirs"] + list(expected["files"])), "paths")
    return paths


def endpoint_profile(endpoint):
    """Classify the actual workload URI without persisting its authority or credentials."""
    if os.path.isabs(endpoint):
        return "local"
    uri = urlsplit(endpoint)
    require(uri.hostname, "missing endpoint")
    options = parse_qs(uri.query, keep_blank_values=True)
    if uri.scheme == "nfs":
        version, = options.get("version", [])
        require(version in ("3", "4.0", "4.1"), "unknown NFS version")
        return "nfs" + version.replace(".", "")
    if uri.scheme == "s3":
        require("compat" not in options or options["compat"] == ["dxn"], "unknown S3 compatibility")
        return "s3_dxn" if "compat" in options else "s3_standard"
    require(uri.scheme in ("smb", "hdfs"), "unknown storage scheme")
    return "cifs_fas2750" if uri.scheme == "smb" else "hdfs"


def nfs_endpoint(profile, mount):
    version = {"nfs3": "3", "nfs40": "4.0", "nfs41": "4.1"}[profile]
    device, options = sp.check_output(["findmnt", "-n", "-o", "SOURCE,OPTIONS", "--mountpoint", mount], text=True).split()
    require("vers=" + version in options.split(","), "NFS version")
    host, export = device.split(":", 1)
    require(re.fullmatch(r"[0-9.]+", host) and re.fullmatch(r"/[a-zA-Z0-9_/-]+", export), "mount")
    return f"nfs://{host}{export}:/{{name}}?version={version}&noresvport=true&uid={os.getuid()}&gid={os.getgid()}"


def record_failed_copy(sql, db, rounds, failed):
    sequence = len(rounds) + 1
    execution = failed["execution"]
    require(failed["phase"] == "failed" and failed["generation"] == sequence
            and execution not in {r["execution"] for r in rounds}, "failed copy identity")
    generation, = sql(f"SELECT execution_id,JSONExtractString(descriptor,'phase') AS phase "
                      f"FROM {db}.generations_mig_result FINAL WHERE sequence={sequence}")
    state, = sql(f"SELECT copy_execution_id,baseline_committed FROM {db}.state_mig_result FINAL")
    require(generation["phase"] == "failed" and generation["execution_id"] == execution
            and state["copy_execution_id"] == execution and state["baseline_committed"] == 0,
            "failed copy publication")
    rounds.append(dict(stage="failed", generation=sequence, execution=execution))


def check_copy(sql, db, stage, final, expected, target, fixture, rounds, source_versions):
    execution = final["migration"]["execution_id"]
    sequence = len(rounds) + 1
    require(final["migration"]["phase"] == "completed" and int(final["migration"]["generation"]) == sequence,
            "copy generation")
    state, = sql(f"SELECT scan_state,baseline_committed,copy_execution_id,copy_baseline_sequence FROM {db}.state_mig_result FINAL")
    require(state["baseline_committed"] and state["copy_execution_id"] == execution and
            int(state["copy_baseline_sequence"]) == 1, "migration state")
    facts = sql(f"SELECT current_state,relative_path,copy_sequence,copy_execution_id,copy_path_confirmed,copy_data_confirmed, "
                f"toString(modified_unix_nanos) AS modified_ns "
                f"FROM {db}.base_mig_result FINAL")
    old = set(fixture["baseline"]["files"]) - set(expected["files"])
    history = [r for r in facts if r["current_state"] != state["scan_state"]]
    require(sorted(r["relative_path"] for r in history) == sorted(old), "retained paths")
    if old:
        require(all(r["copy_path_confirmed"] and not r["copy_data_confirmed"] for r in history), "retained flags")
        require(re.fullmatch("[a-zA-Z0-9_-]+", execution), "execution id")
        events = sql(f"SELECT relative_path FROM {db}.incremental_mig_result FINAL "
                     f"WHERE copy_execution_id='{execution}' AND operation_type='source_deleted' "
                     "AND source_presence='absent' AND target_outcome='preserved'")
        require(sorted(r["relative_path"] for r in events) == sorted(old), "retention evidence")
    facts = [r for r in facts if r["current_state"] == state["scan_state"]]
    executions = [r["execution"] for r in rounds] + [execution]
    require(len(set(executions)) == sequence and
            all(r["generation"] == i for i, r in enumerate(rounds, 1)), "copy history")
    baseline = fixture["baseline"]["files"]
    ch_versions = {}
    changed_sequences = {}
    if stage == "after":
        require(rounds and rounds[0]["stage"] == "baseline", "missing copy baseline")
    for fact in facts:
        seq = int(fact["copy_sequence"])
        require(0 < seq <= sequence and fact["copy_execution_id"] == executions[seq-1], "copy identity")
        name = fact["relative_path"]
        if stage == "after" and name in expected["files"] and expected["files"][name] != baseline.get(name):
            require(seq > rounds[0]["generation"], "stale copy sequence")
            changed_sequences[name] = seq
        if name in source_versions:
            ch_versions[name] = int(fact["modified_ns"]) // 10**9
        require(fact["copy_path_confirmed"] and fact["copy_data_confirmed"], "copy facts")
    require(ch_versions == source_versions, "copy version mismatch")
    paths = [r["relative_path"] for r in facts]
    require(sorted(paths) == sorted(expected["dirs"] + list(expected["files"])), "copy paths")
    # delete_target=false retains the original names of removed or renamed files.
    retained = {**fixture["baseline"]["files"], **expected["files"]}
    inventory(target, dict(dirs=expected["dirs"], files=retained))
    rounds.append(dict(stage=stage, job_id="mig_result", execution=execution, generation=sequence, paths=len(paths),
                       source_versions=source_versions, ch_versions=ch_versions, changed_sequences=changed_sequences,
                       files=len(expected["files"]), task_errors=final["task_error_count"],
                       entry_errors=final["detail"]["error_count"]))
    return paths


def error_events(row, events):
    # Mirror consumer/stats/consumer.rs. The journal also stores informational
    # retention and skip events, which are not task or entry failures.
    errors = {}
    retained = skipped = 0
    for key, event in events.items():
        kind = (event.get("origin"), event.get("code"))
        if kind == ("target", "target_preserved"):
            scope = event["retention"]["scope"]
            require(scope in ("entry", "source_range"), "retention scope")
            retained += int(scope == "entry")
        elif kind == ("copy", "copy_skipped"):
            skipped += 1
        else:
            errors[key] = event
    # Integrity skips can also increment skipped_count without a copy diagnostic.
    preserved, total_skips = row.get("target_preserved_count", 0), row.get("skipped_count", 0)
    require(type(preserved) is int and preserved == retained
            and type(total_skips) is int and total_skips >= skipped, "diagnostic counters")
    return errors


def terminal_reports(deliveries, job):
    _, batches = index_deliveries(deliveries, {job})
    finals = {seq: row for (_, seq), row in batches.items() if row["is_final"]}
    if finals:
        require(batches[max(batches)]["is_final"], "progress after final")
    return finals


def archived_finals(sql, db, job, attempt):
    records = sql(f"SELECT payload_json FROM {db}.notifications_{job} FINAL WHERE kind=2 AND attempt_id='{attempt}'")
    saved = {}
    for record in records:
        row = json.loads(json.loads(record["payload_json"])["payload_json"])
        seq = row["callback_identity"]["sequence"]
        require(type(seq) is int and saved.setdefault(seq, row) == row, "conflicting archive")
    return saved


def match_reports(sql, db, job_id, deliveries, *, failed=False):
    received = terminal_reports(deliveries, job_id)
    require(received, "missing HTTP final")
    latest = max(received)
    final = received[latest]
    attempt = final["callback_identity"]["attempt_id"]
    require(re.fullmatch("[a-zA-Z0-9_-]+", attempt), "attempt")
    if not failed:
        for row in deliveries:
            counts = (row["task_error_count"], row["detail"]["error_count"])
            require(all(type(n) is int and n == 0 for n in counts), "unexpected error count")
    outcome = "not_committed" if failed else "committed"
    for row in received.values():
        require(row["generation_commit_result"] == outcome, "attempt")
        if job_id == "mig_result":
            require(row["migration"]["execution_id"] == attempt, "migration attempt")
    for retry in range(6):
        saved = archived_finals(sql, db, job_id, attempt)
        if saved == received:
            complete_summary(received)
            events, omitted = attempt_diagnostics(deliveries, attempt)
            require(not omitted, "omitted diagnostics")
            journal = archived_diagnostics(sql, db, job_id, attempt, events)
            errors = error_events(final, events)
            require(failed or not errors, "unexpected diagnostics")
            return final, saved[latest], errors, error_events(saved[latest], journal)
        if retry < 5:
            time.sleep(1)
    missing = sorted(received.keys() - saved.keys())
    extra = sorted(saved.keys() - received.keys())
    changed = sorted(seq for seq in received.keys() & saved.keys() if received[seq] != saved[seq])
    raise ValueError(f"HTTP and CH terminal reports differ: missing_in_ch={missing}, "
                     f"extra_in_ch={extra}, changed={changed}")


def archived_diagnostics(sql, db, job_id, attempt, events):
    # kind=1 is the original diagnostic event, not a copy of the HTTP final.
    records = sql(f"SELECT payload_json FROM {db}.notifications_{job_id} FINAL WHERE kind=1 AND attempt_id='{attempt}'")
    saved = {}
    for record in records:
        event = json.loads(record["payload_json"])
        require(event["attempt_id"] == attempt and event["event_id"] not in saved,
                "duplicate or foreign archived diagnostic")
        saved[event["event_id"]] = event
    require(saved == events, "fault archive mismatch")
    return saved


def read_checkpoint(sql, statement):
    # A distributed table can be visible locally before the remote DDL is applied.
    for attempt in range(5):
        try:
            return sql(statement)
        except urllib.error.HTTPError as error:
            error.close()
            if (attempt == 4 or error.code != 404
                    or error.headers.get("X-ClickHouse-Exception-Code") != "60"):
                raise
            time.sleep(0.15)


def interrupt_scan(command, env, work, db, sql, count):
    """Terminate only our own test child, after ClickHouse persisted a partial cursor."""
    statement = (f"SELECT phase,observed_entries,event_time,notEmpty(checkpoint) AS saved "
                 f"FROM {db}.scan_resume FINAL WHERE job_id='scan_result'")
    deadline = time.monotonic() + 180
    with sp.Popen(command, env=dict(env, DEEPSYNC_LAB_SCAN_CHECKPOINT_EVERY_MS="1",
                                    DEEPSYNC_LAB_SCAN_PAUSE_AFTER_CHECKPOINT_MS="3000"), cwd=work, stdout=sp.DEVNULL, stderr=sp.DEVNULL) as child:
        try:
            while time.monotonic() < deadline and child.poll() is None:
                if sql(f"EXISTS TABLE {db}.scan_resume")[0]["result"]:
                    snapshots = read_checkpoint(sql, statement)
                    if snapshots and partial(snapshots[0], count):
                        child.kill()
                        require(child.wait(timeout=10) == -9, "interruption")
                        break
                time.sleep(0.1)
            else:
                raise ValueError("no durable partial checkpoint")
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
    persisted, = read_checkpoint(sql, statement)
    require(partial(persisted, count), "partial cursor after interruption")
    require(not read_checkpoint(sql, f"SELECT epoch FROM {db}.state FINAL WHERE job_id='scan_result'"), "premature baseline")
    point = guest_checkpoint.active_snapshot(sql, db, count)
    require(point and point["epoch"] == persisted["event_time"]
            and point["checkpoint"] == int(persisted["observed_entries"]), "interrupted scan snapshot")
    return dict(persisted, snapshot=point)


def partial(snapshot, count):
    return (snapshot["phase"] == 0 and snapshot["saved"] == 1
            and 0 < int(snapshot["observed_entries"]) < count)


def b3(data):
    return sp.check_output(["b3sum"], input=data).split()[0].decode()


def prefix_at(pointer):
    try:
        data = pointer.read_bytes()
    except FileNotFoundError:
        return 0
    # DestinationPointer v2 in the locked data-mover storage-core.
    if data[:8] != b"DMDPTR02" or len(data) < 121:
        return 0
    require(data[8:10] == bytes([1, 0]) and b3(data[:-32]) == data[-32:].hex(), "pointer checksum")
    pos = 84 + int.from_bytes(data[10:12], "little")
    length = int.from_bytes(data[pos:pos+4], "little")
    require(length > 0 and pos + 4 + length + 32 == len(data), "checkpoint payload")
    return int.from_bytes(data[76:84], "little")


def attempt_diagnostics(deliveries, attempt):
    events, batches = {}, {}
    for row in deliveries:
        if row["callback_identity"]["attempt_id"] != attempt:
            continue
        batch = row.get("diagnostics")
        if not batch:
            continue
        require(type(batch["omitted_count"]) is int and batch["omitted_count"] >= 0, "omitted count")
        require(batches.setdefault(batch["batch_id"], batch) == batch, "conflicting diagnostic batch")
        for event in batch["events"]:
            require(event["attempt_id"] == attempt, "foreign diagnostic event")
            require(events.setdefault(event["event_id"], event) == event, "conflicting diagnostic event")
    return events, sum(b["omitted_count"] for b in batches.values())


def failed_terminal(out, sql, db, job):
    """Report only counts and archive equality. Never return callback payloads to logs."""
    path = out / "callback.jsonl"
    try:
        deliveries = list(map(json.loads, path.read_text().splitlines())) if path.exists() else []
        finals = terminal_reports(deliveries, job)
    except (ValueError, KeyError, TypeError, AttributeError):
        return "HTTP invalid delivery"
    if not finals:
        return "HTTP final absent"
    last = finals[max(finals)]
    attempt = last["callback_identity"]["attempt_id"]
    require(re.fullmatch(r"[a-zA-Z0-9_-]+", attempt), "failure attempt")
    tasks = last["task_error_count"]
    entries = last["detail"]["error_count"]
    require(type(tasks) is int and type(entries) is int, "failure counters")
    events, omitted = attempt_diagnostics(deliveries, attempt)
    summary = f"task_errors={tasks} entry_errors={entries} diagnostic_events={len(events)} omitted_count={omitted}"
    markers = diagnostic_markers(json.dumps(events).encode())
    if markers:
        summary += " markers=" + ",".join(markers)
    for retry in range(6):
        try:
            archived = archived_finals(sql, db, job, attempt)
        except OSError:
            return summary + " CH unavailable"
        except (TypeError, KeyError, json.JSONDecodeError):
            return summary + " CH_invalid_payload"
        except ValueError:
            return summary + " CH_final_equal=False CH_final_changed"
        if archived == finals:
            return summary + " CH_final_equal=True" + (" CH_final_delayed" if retry else "")
        if any(finals.get(seq) != row for seq, row in archived.items()):
            return summary + " CH_final_equal=False CH_final_changed"
        if retry < 5:
            time.sleep(1)
    return summary + " CH_final_equal=False CH_final_missing"


def diagnostic_markers(output):
    # Object URLs and configuration can occur anywhere in a Rust error chain.
    # Export only fixed diagnostic labels, never the raw chain.
    markers = ("MetadataVerification", "TargetPublicationChanged", "TargetPersistenceUnconfirmed",
               "SourceMetadataAcquisitionFailed", "TransferAndMetadata", "TargetVersionUnconfirmed",
               "InvalidPath", "FileNotFound", "DirectoryNotFound", "IntegrityMissing",
               "IntegrityComparison", "MismatchData", "MismatchMeta", "IntegrityMetadataUnverified",
               "MetadataApplication", "CreateDirectory", "IoError", "OperationError", "SharingViolation",
               "STATUS_ACCESS_DENIED", "OBJECT_NAME_COLLISION", "AccessDenied", "FileClosed",
               "FileNotAvailable", "NameCollision", "InvalidParameter", "AlreadyExists", "NotFound",
               "ArtifactConflict", "ConnectionReset", "Stale", "Timeout", "ChannelClosed",
               "PublishedDataMetadata", "OwnerAndGroupDropped", "OwnerAndGroupUnmapped",
               "OwnerAndGroupNotPermitted", "RequireExact", "PermissionDenied",
               "InvalidArgument", "NotSupported", "ConnectionRefused", "TimedOut", "NoSuchKey",
               "MetadataPlanError", "SourceMetadataChanged", "ReadBackMismatch", "CopyEntryFailed",
               "ChecksumMismatch", "NoSuchUpload", "InvalidPart", "NFS4ERR", "StaleFileHandle")
    return [name for name in markers if name.encode() in output]


def task_failure(output, code):
    found = diagnostic_markers(output)
    return ValueError(f"task exit={code}, markers={','.join(found) or 'unknown'}")


def hdfs_prefix(dst, pointer):
    # File status and read_range are separate HDFS calls. A pointer replacement
    # between them can mix the old length with a new payload. Validate every read.
    for attempt in range(3):
        dst.pointer(pointer)
        try:
            return prefix_at(pointer)
        except ValueError as exc:
            if str(exc) not in ("pointer checksum", "checkpoint payload") or attempt == 2:
                raise
            time.sleep(0.1)
        finally:
            pointer.unlink(missing_ok=True)


def resumed_prefix(target, dst, minimum, relative="transfer/large.bin"):
    """Read the actual D7 destination checkpoint while the successor is prepared."""
    if isinstance(dst, Objects):
        part = dst.checkpoint()
        size = part[1] if part else 0
    else:
        name = Path(relative).name.encode()
        digest = b3(b"data-mover/artifact-name/v1\0" + len(name).to_bytes(8, "little") + name)[:32]
        pointer = target / Path(relative).parent / (".data-mover-" + digest + ".pointer")
        size = hdfs_prefix(dst, pointer) if isinstance(dst, HdfsTree) else prefix_at(pointer)
    return size if size >= minimum else 0


def interrupt_copy(command, env, work, target, source, objects=None, relative="transfer/large.bin"):
    name = Path(relative).name.encode()
    digest = b3(b"data-mover/artifact-name/v1\0" + len(name).to_bytes(8, "little") + name)[:32]
    stem = target / Path(relative).parent / (".data-mover-" + digest)
    pointer = stem.with_suffix(".pointer")
    stage = stem.with_suffix(".stage")
    deadline = time.monotonic() + 180
    with tempfile.TemporaryFile() as trace, sp.Popen(
            command, cwd=work, env=dict(env, LAB_COPY_RESULT_QOS="4MiB/s"),
            stdout=trace, stderr=sp.STDOUT) as child:
        try:
            while child.poll() is None and time.monotonic() < deadline:
                if isinstance(objects, HdfsTree):
                    ready = 64 * 1024**2 <= hdfs_prefix(objects, pointer) < 96 * 1024**2
                elif objects:
                    part = objects.checkpoint()
                    ready = part and 5 * 1024**2 <= part[1] < 96 * 1024**2
                else:
                    ready = 64 * 1024**2 <= prefix_at(pointer) < 96 * 1024**2
                if ready:
                    child.kill()
                    require(child.wait(timeout=10) == -9, "copy interruption")
                    break
                time.sleep(0.1)
            else:
                if child.poll() not in (None, 0):
                    trace.seek(0)
                    raise task_failure(trace.read(), child.returncode)
                raise ValueError("missing durable migration prefix")
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
    if isinstance(objects, HdfsTree):
        objects.pointer(pointer)
        before = prefix_at(pointer)
        require(64 * 1024**2 <= before < 96 * 1024**2, "HDFS durable prefix")
        pointer.unlink()
        return before
    if objects:
        persisted = objects.checkpoint()
        require(persisted and persisted[0] == part[0] and part[1] <= persisted[1] < 96 * 1024**2, "multipart prefix")
        return persisted[1]
    before = prefix_at(pointer)
    require(64 * 1024**2 <= before < 96 * 1024**2, "durable migration prefix")
    require(stage.stat().st_size >= before and not (target/relative).exists(), "stage size")
    with stage.open("rb") as dest, (source/relative).open("rb") as src:
        require(dest.read(before) == src.read(before), "stage contents")
    return before


def network_workload(work, window, workload):
    # The parent only sees a process exit code. Preserve uncertainty across restore.
    pending = work / "network-unconfirmed"
    pending.touch(exist_ok=False)
    try:
        with window:
            result = workload(window)
            result.update(window.evidence)
            return result
    finally:
        if window.restored:
            pending.unlink()


def run(action, work, request, *, guest=None):
    manifest = request["manifest"]
    case = manifest["scenario"]
    migration = case["phase"] in ("migrate.full", "migrate.incremental", "migrate.resume")
    degraded = (guest is not None and case["fault"] == "node-power"
                and case.get("role") == "before-start" and case["phase"].startswith("scan.")
                and case["path"] in ("local->local", "nfs3->local", "nfs40->local", "nfs41->local"))
    power_scan = (guest is not None and (case["fault"] == "cluster-power"
                  or (case["fault"] == "node-power" and case.get("role") == "executor"))
                  and case["phase"] in ("scan.full", "scan.incremental", "scan.resume")
                  and case["path"] in ("local->local", "nfs3->local", "nfs40->local", "nfs41->local"))
    network_scan = (guest is not None and case["fault"] in ("management-loss", "business-loss")
                    and case["phase"] in ("scan.full", "scan.incremental", "scan.resume")
                    and case["path"] in ("local->local", "nfs3->local", "nfs40->local", "nfs41->local"))
    peer = (guest is not None and case["fault"] == "node-power" and case.get("role") == "peer"
            and case["phase"] in ("scan.full", "scan.incremental", "scan.resume")
            and case["path"] in ("local->local", "nfs3->local", "nfs40->local", "nfs41->local"))
    if migration and guest is not None:
        degraded = (case["fault"] == "node-power" and case.get("role") == "before-start"
                    and case["path"] in ("local->nfs41", "nfs3->smb-rs"))
        network_scan = (case["fault"] == "business-loss"
                        and case["path"] in ("nfs3->nfs40", "nfs40->nfs41"))
    power_copy = (guest is not None and migration and
                  ((case["fault"] == "cluster-power" and case["path"] == "nfs41->nfs3") or
                   (case["fault"] == "node-power" and case["path"] in ("local->nfs41", "nfs3->smb-rs")
                    and case["role"] in ("peer", "executor"))))
    if guest is not None and guest_storage.services(case):
        degraded = case.get("role") == "before-start"
        peer = not migration and case.get("role") == "peer"
        interrupt = case["fault"] == "cluster-power" or case.get("role") == "executor"
        power_scan = not migration and interrupt
        power_copy = migration and (interrupt or case.get("role") == "peer")
    smb = guest is not None and guest_session.smb_window(case)
    relative = "SMB 专项/large file.bin" if smb else "transfer/large.bin"
    rpc = smb and case["fault"] in guest_session.SMB_RPC and guest.mode == "inject"
    if smb:
        degraded = case.get("role") == "before-start"
        peer = not migration and case.get("role") == "peer"
        interrupt = case["fault"] == "cluster-power" or case.get("role") == "executor"
        power_scan = not migration and interrupt
        power_copy = migration and (interrupt or case.get("role") == "peer")
        network_scan = case["fault"] in ("business-loss", "management-loss")
    runner_network = guest is None and guest_session.runner_network(case)
    network_scan = network_scan or runner_network
    restart = guest.restart if power_scan or power_copy else None
    require(smb or degraded or power_scan or power_copy or peer or network_scan or (case["fault"] == "normal" and (case["phase"] in ("scan.full", "scan.incremental", "scan.resume") or
            (migration and case["path"] in ("nfs3->nfs41", "nfs40->s3_standard",
                                           "nfs41->s3_dxn", "s3_dxn->nfs3", "hdfs->nfs40", "s3_standard->hdfs")))), "unsupported scenario")
    if guest is not None and getattr(guest, "mode", "") == "control":
        degraded = peer = network_scan = power_scan = power_copy = False
    profile, destination_profile = case["path"].split("->")
    binary = "LAB_COPY_RESULT_CALLBACK_DRIVER" if migration else "LAB_SCAN_CALLBACK_DRIVER"
    job_id = "mig_result" if migration else "scan_result"
    watchdog = action == "restore" and guest is not None and guest.mode == "watchdog"
    if watchdog:
        # The workload may already have discarded its session. Cleanup never queries CH.
        db = guest.db
        require(work == Path("/var/tmp") / db / "work" and re.fullmatch("fi8_[0-9a-f]{12}", db), "lease")
    else:
        session = Path(os.environ["FI_CH_SESSION"])
        require(session.is_file() and not session.is_symlink() and not session.stat().st_mode & 0o077,
                "private session file")
        db, password = session.read_text().splitlines()
        require(re.fullmatch("fi8_[0-9a-f]{12}", db) and re.fullmatch("[0-9a-f]{48}", password), "session")
    url = "http://10.43.168.195:8123" if guest else "http://127.0.0.1:29123"
    task_url = url
    if network_scan:
        from guest_network import HOSTS
        task_url = "http://" + HOSTS[case["fault"]] + ":29137"

    def sql(statement):
        req = urllib.request.Request(url, data=(statement + " FORMAT JSONEachRow").encode(),
                                     headers={"X-ClickHouse-User": db, "X-ClickHouse-Key": password})
        with urllib.request.urlopen(req, timeout=45) as reply:
            return [json.loads(line) for line in reply]
    src = Objects(profile, db, "src") if profile.startswith("s3_") else None
    dst = Objects(destination_profile, db, "dst") if destination_profile.startswith("s3_") else None
    hdfs = None
    if profile == "hdfs":
        hdfs = src = HdfsTree(db, work, "src")
    if destination_profile == "hdfs":
        hdfs = dst = HdfsTree(db, work, "dst")
    mount = work if src or profile == "local" else Path(os.environ["FI_NFS_ROOT"])
    root = mount / db / "data"
    if profile == "smb-rs":
        require(smb and mount == Path("/mnt/fi8-nfs3/smb-target"), "SMB source observer path")
        source = None if watchdog else f"smb://fi_smb_test:{os.environ['FI_SMB_TEST_PASSWORD']}@10.131.5.8:1445/fi/{db}/data"
    elif profile == "local":
        source = str(root)
    else:
        source = src.url if src else nfs_endpoint(profile, mount).format(name=db + "/data")
    roots = [root.parent]
    objects = [o for o in (src, dst) if isinstance(o, Objects)]
    if migration:
        destination = work if dst or destination_profile == "local" else Path(os.environ["FI_NFS_TARGET"])
        target = destination / (db + "_dst") / "data"
        if destination_profile == "local":
            target_url = str(target)
        elif destination_profile == "smb-rs":
            # The independent observer sees server files through a separate NFS mount.
            require(guest and destination == Path("/mnt/fi8-nfs3/smb-target"), "SMB observer path")
            target_url = None if watchdog else f"smb://fi_smb_test:{os.environ['FI_SMB_TEST_PASSWORD']}@10.131.5.8:1445/fi/{target.parent.name}/data"
        else:
            target_url = dst.url if dst else nfs_endpoint(destination_profile, destination).format(name=target.parent.name + "/data")
        roots.append(target.parent)
    ownership = json.dumps([str(path) for path in roots] +
                           [[o.profile, o.host, o.bucket, o.prefix] for o in objects] +
                           ([[hdfs.base, hdfs.side, hdfs.url]] if hdfs else []))
    marker = work / "owned-nfs-path"
    timer = "cleanup-" + db
    if action == "prepare":
        guest_session.check_dacl(manifest, request.get("checkpoint_dacl"))
        require(os.access(os.environ[binary], os.X_OK), "callback binary")
        expected_tables = [{"name": "fi_probe"}] if guest else []
        require(not any(p.exists() for p in roots) and sql(f"SHOW TABLES FROM {db}") == expected_tables,
                "dirty session")
        for obj in objects:
            obj.check_versioning()
            require(not obj.objects() and not obj.uploads(), "dirty object prefix")
        if guest:
            require(guest.watchdog(), "guest watchdog")
        else:
            fixture_cleanup.arm(work, db, roots, ownership, objects, hdfs)
        try:
            fixture_cleanup.claim_local(work, roots, ownership)
            if migration and destination_profile == "smb-rs":
                target.chmod(0o770)
            if hdfs:
                hdfs.run("init")
            # Only completed remote claims may authorize recursive removal.
            fixture_cleanup.record(work, marker.name, json.loads(ownership))
        except BaseException:
            fixture_cleanup.cleanup(work, roots, ownership, objects, hdfs)
            raise
        return dict(isolated=True, watchdog_armed=True)
    if action == "restore":
        if not marker.exists() and not (work/"local-claims").exists() and not (work/"hdfs-receipt").exists():
            require(not any(p.exists() for p in roots), "unowned path")
        fixture_cleanup.cleanup(work, roots, ownership, objects, hdfs)
        if not guest and (work/"guard-ready").exists():
            sp.run(["systemctl", "--user", "stop", timer + ".service"], check=True, timeout=30)
        require(not (work/"network-unconfirmed").exists(), "network restoration unconfirmed")
        if watchdog:
            return dict(healthy=not any(p.exists() for p in roots))
        return dict(healthy=not any(p.exists() for p in roots) and sql("SELECT 1 AS alive") == [{"alive": 1}])
    require(marker.read_text() == ownership and not any(p.is_symlink() for p in roots), "unowned path")
    require(action == "run", "action")
    fixture_cleanup.verify_local(work, roots, ownership)
    guest_session.check_dacl(manifest, request.get("checkpoint_dacl"))
    data = work / "dataset"
    payload = (data / "manifest.json").read_bytes()
    fixture = json.loads(payload)
    require(("after" in fixture) == case["phase"].endswith("incremental"), "fixture phase")
    config = work / "config.toml"
    config.touch(mode=0o600, exist_ok=bool(restart))
    config.write_text(f'''[sync]
is_source_reserved = true
enable_integrity_check = true
concurrency = 4
[scan]
concurrency = 4
[database]
enabled = true
batch_size = 100
[database.clickhouse]
mode = "cluster"
cluster = "clickhouse"
dsn = "{task_url}"
database = "{db}"
username = "{db}"
password = "{password}"
dial_timeout = 5
read_timeout = 30
''')
    if hdfs:
        with config.open("a") as handle:
            handle.write(hdfs.config())
    def workload(window):
        rpc_evidence = {}
        job = work / "jobs" / job_id
        job.mkdir(parents=True, exist_ok=bool(restart))
        interrupted = restart["interrupted"] if restart else None
        previous = restart["previous"] if restart else None
        rounds = restart["rounds"] if restart else []
        updates = same_size_updates(fixture) if "after" in fixture else []
        for stage in ("baseline", "after") if "after" in fixture else ("baseline",):
            if restart:
                if stage != restart["stage"]:
                    continue
            elif stage == "baseline":
                require(root.is_dir(), "missing isolated root")
                for directory in fixture["baseline"]["dirs"]:
                    (root / directory).mkdir(parents=True, exist_ok=True)
                with ThreadPoolExecutor(16) as pool:
                    list(pool.map(lambda f: shutil.copyfile(data / stage / f, root / f), fixture["baseline"]["files"]))
            else:
                if updates:
                    # S3 LastModified can have whole-second precision.
                    time.sleep(1.01)
                for change in fixture["changes"]:
                    path = root / change["path"]
                    if change["operation"] == "delete":
                        path.unlink()
                    elif change["operation"] == "rename":
                        path.rename(root / change["to"])
                    else:
                        shutil.copyfile(data / stage / change["path"], path)
            expected = fixture[stage]
            inventory(root, expected)
            if src:
                if not restart:
                    src.stage(root, fixture, stage)
                src.read_tree(expected)
            out = work / ("restarted" if restart else stage)
            source_versions = {name: src.modified_seconds(name) if src else (root/name).stat().st_mtime_ns // 10**9
                               for name in updates}
            out.mkdir()
            with capture(out) as port:
                env = dict(os.environ, CARGO_MANIFEST_DIR=str(out/"fixture"), RUST_MIN_STACK="8388608")
                cb = f"http://127.0.0.1:{port}/callback"
                if migration:
                    env.update(LAB_COPY_RESULT_CONFIG=str(config), LAB_COPY_RESULT_JOB_DIR=str(job),
                               LAB_COPY_RESULT_SOURCE=source, LAB_COPY_RESULT_TARGET=target_url,
                               LAB_COPY_RESULT_CALLBACK=cb, LAB_COPY_RESULT_RESUME="1")
                    if (isinstance(dst, Objects) or destination_profile == "local") and case["phase"] != "migrate.resume":
                        env.pop("LAB_COPY_RESULT_RESUME", None)
                    test = "copy_generation_callback_entrypoint"
                else:
                    env.update(LAB_SCAN_CALLBACK_CONFIG=str(config), LAB_SCAN_CALLBACK_JOB_DIR=str(job),
                               LAB_SCAN_CALLBACK_SOURCE=source, LAB_SCAN_CALLBACK_URL=cb)
                    for key in ("LAB_SCAN_CALLBACK_RESUME", "DEEPSYNC_LAB_SCAN_PAUSE_AFTER_BATCH_MS",
                                "DEEPSYNC_LAB_SCAN_PAUSE_AFTER_CHECKPOINT_MS", "DEEPSYNC_LAB_SCAN_CHECKPOINT_EVERY_MS"):
                        env.pop(key, None)
                    if case["phase"] == "scan.resume":
                        env["LAB_SCAN_CALLBACK_RESUME"] = "1"
                    test = "scan_generation_callback_entrypoint"
                if migration:
                    observed = dict(source=endpoint_profile(env["LAB_COPY_RESULT_SOURCE"]),
                                    target=endpoint_profile(env["LAB_COPY_RESULT_TARGET"]))
                else:
                    observed = dict(source=endpoint_profile(env["LAB_SCAN_CALLBACK_SOURCE"]))
                command = [env[binary], "--ignored", "--exact", test, "--nocapture"]
                if case["phase"] == "migrate.resume" and not restart:
                    before = interrupt_copy(command, env, work, target, root, dst, relative)
                    first, = sql(f"SELECT sequence,execution_id,JSONExtractString(descriptor,'phase') AS phase "
                                 f"FROM {db}.generations_mig_result FINAL")
                    require(int(first["sequence"]) == 1 and first["phase"] == "prepared", "interrupted generation")
                    rounds.append(dict(stage="interrupted", job_id=job_id, execution=first["execution_id"], generation=1,
                                       checkpoint_before=before))
                prior = read_prefix = None
                if case["phase"] == "migrate.resume" and (power_copy or network_scan or rpc):
                    env["LAB_COPY_RESULT_QOS"] = "4MiB/s"
                    prior = rounds[0]["execution"]
                    def read_prefix():
                        return resumed_prefix(target, dst, rounds[0]["checkpoint_before"], relative)
                if case["phase"] == "scan.resume" and not restart:
                    interrupted = interrupt_scan(command, env, work, db, sql,
                                                 len(expected["dirs"]) + len(expected["files"]))
                if (interrupted or prior or case["phase"] == "migrate.resume") and not restart:
                    path = out/"callback.jsonl"
                    if path.exists():
                        _, previous_batches = index_deliveries(
                            map(json.loads, path.read_text().splitlines()), {job_id})
                        require(not any(row["is_final"] for row in previous_batches.values()),
                                "terminal before interruption")
                        path.rename(out/"interrupted.jsonl")
                if power_scan and stage == ("after" if "after" in fixture else "baseline"):
                    total = len(expected["dirs"]) + len(expected["files"])
                    if not restart:
                        guest_checkpoint.barrier(command, env, work, sql, db, total, out, previous, rounds, interrupted)
                    guest_checkpoint.check_restored(restart, sql, db, total)
                if degraded and stage == ("after" if "after" in fixture else "baseline"):
                    guest.before_start(sql, db)
                if power_copy and stage == ("after" if "after" in fixture else "baseline"):
                    import guest_copy
                    total = len(expected["dirs"]) + len(expected["files"])
                    if not restart:
                        result = guest_copy.power(command, env, work, sql, db, total, out, rounds,
                                                  case.get("role") == "peer", read_prefix)
                    else:
                        guest_copy.restored(restart, sql, db, total, read_prefix)
                        before = rounds[0].get("checkpoint_before")
                        result = sp.run(command, env=env, cwd=work, stdout=sp.PIPE,
                                        stderr=sp.STDOUT, timeout=900)
                elif peer and stage == ("after" if "after" in fixture else "baseline"):
                    total = len(expected["dirs"]) + len(expected["files"])
                    result = guest_checkpoint.peer_scan(command, env, work, sql, db, total, interrupted, previous)
                elif rpc and stage == ("after" if "after" in fixture else "baseline"):
                    import guest_smb
                    result, rpc_evidence = guest_smb.run(command, env, work, sql, db, case, expected,
                                                        interrupted, rounds, prior, read_prefix, out, job_id, previous)
                elif network_scan and stage == ("after" if "after" in fixture else "baseline"):
                    import guest_network
                    total = len(expected["dirs"]) + len(expected["files"])
                    result = guest_network.run(command, env, work, sql, db, total, case["fault"], interrupted,
                                               len(rounds) + 1 if migration else None, window, prior, read_prefix, previous)
                else:
                    result = sp.run(command, env=env, cwd=work, stdout=sp.PIPE, stderr=sp.STDOUT,
                                    timeout=100 if degraded else 900)
                if result.returncode:
                    print(failed_terminal(out, sql, db, job_id), file=sys.stderr)
                    raise task_failure(result.stdout, result.returncode)
            deliveries = list(map(json.loads, (out/"callback.jsonl").read_text().splitlines()))
            final, archived, events, journal = match_reports(sql, db, job_id, deliveries)
            attempt = final["callback_identity"]["attempt_id"]
            require(not final["task_error_count"] and not final["detail"]["error_count"], "unexpected errors")
            if migration:
                if dst:
                    retained = {**fixture["baseline"]["files"], **expected["files"]}
                    dst.read_tree(dict(dirs=expected["dirs"], files=retained), target)
                    if isinstance(dst, Objects):
                        require(not dst.uploads(), "multipart leftovers")
                paths = check_copy(sql, db, stage, final, expected, target, fixture, rounds, source_versions)
                continue
            state, = sql(f"SELECT generation AS scan_state,epoch AS scan_epoch FROM {db}.state FINAL WHERE job_id='scan_result'")
            require(int(state["scan_epoch"]) > 0, "epoch")
            if previous:
                require(int(state["scan_epoch"]) > int(previous["scan_epoch"]) and state["scan_state"] != previous["scan_state"], "advance")
            version_column = ",toString(modified_unix_nanos) AS modified_ns" if updates else ""
            rows = sql(f"SELECT relative_path,size,is_regular_file,current_state{version_column} FROM {db}.base FINAL WHERE job_id='scan_result' AND is_deleted=0")
            require(all(r["current_state"] == state["scan_state"] for r in rows), "generation")
            files = {r["relative_path"]: int(r["size"]) for r in rows if r["is_regular_file"]}
            require(files == {p: f["size"] for p, f in expected["files"].items()}, "CH files")
            cursor, = sql(f"SELECT phase,observed_entries,incremental,event_time FROM {db}.scan_resume FINAL WHERE job_id='scan_result'")
            require(cursor["phase"] == 2, "scan not completed")
            require(int(cursor["event_time"]) == int(state["scan_epoch"]), "publication epoch")
            require(final["callback_identity"]["round_id"] == f"{job_id}:{cursor['event_time']}",
                    "scan callback round")
            require(bool(cursor["incremental"]) == (stage == "after"), "round kind")
            paths = [r["relative_path"] for r in rows]
            require(sorted(paths) == sorted(expected["dirs"] + list(expected["files"])), "CH paths")
            require(int(cursor["observed_entries"]) == len(paths), "cursor count")
            ch_versions = {row["relative_path"]: int(row["modified_ns"]) // 10**9
                           for row in rows if row["relative_path"] in source_versions}
            require(ch_versions == source_versions, "CH version mismatch")
            rounds.append(dict(stage=stage, attempt=attempt, source_versions=source_versions,
                               ch_versions=ch_versions, epoch=state["scan_epoch"], generation=state["scan_state"],
                               paths=len(paths), files=len(files), observed=int(cursor["observed_entries"]),
                               archive_equal=archived == final, task_errors=final["task_error_count"],
                               entry_errors=final["detail"]["error_count"]))
            if stage == "after":
                epoch = int(state["scan_epoch"])
                rounds[-1]["events"] = sql(
                    f"SELECT epoch,relative_path,operation_type,comment FROM {db}.incremental FINAL "
                    f"WHERE job_id='scan_result' AND epoch={epoch}")
            previous = state
        def report(r, diagnostics):
            return dict(execution=r["callback_identity"]["attempt_id"], round_id=r["callback_identity"]["round_id"],
                        task_error_count=r["task_error_count"],
                        error_count=r["detail"]["error_count"], errors=list(diagnostics.values()))
        evidence = dict(id=manifest["id"], job_id=job_id, rounds=rounds, case=case, execution=attempt, exit_code=result.returncode,
                    dataset_sha256=hashlib.sha256(payload).hexdigest(), observed_profiles=observed,
                    observed_paths=src.read_tree(expected) if src else inventory(root, expected), baseline_committed=bool(rounds), delta_applied=stage=="after",
                    callback=report(final, events), ch_report=report(archived, journal), expected_errors=[],
                    expected_rows=expected["dirs"] + list(expected["files"]), ch_rows=paths,
                    committed=final["generation_commit_result"] == "committed")
        if migration:
            def hashes(folder):
                return {str(p.relative_to(folder)): hashlib.sha256(p.read_bytes()).hexdigest()
                        for p in folder.rglob("*") if p.is_file()}
            evidence.update(source_hashes=hashes(root), target_hashes=hashes(target),
                            partial_files=[str(p.relative_to(target)) for p in target.rglob("*.part")])
        else:
            evidence["checkpoint"] = int(cursor["observed_entries"])
            if restart:
                evidence["restart_snapshot"] = restart["point"]
        if case["phase"] == "migrate.resume":
            transferred = int(final["detail"]["transferred_bytes"])
            # The contract is final convergence. A backend may retransmit the whole file.
            require(transferred >= 0, "negative transfer count")
            if isinstance(dst, Objects):
                evidence.update(multipart_checkpoint_persisted=True, remaining_uploads=dst.uploads())
            evidence.update(checkpoint_execution=rounds[0]["execution"], transferred_after_resume=transferred, checkpoint_before=before, checkpoint_file=relative, resume_started=True)
        if interrupted:
            require(cursor["event_time"] == interrupted["event_time"], "restarted instead of resuming")
            evidence.update(checkpoint_before=int(interrupted["observed_entries"]), resume_started=True,
                            interrupted_snapshot=interrupted["snapshot"])
        if "cifs_fas2750" in observed.values():
            evidence["client"] = "smb-rs"
        if "protected-checkpoint-dacl" in manifest.get("preconditions", []):
            evidence["checkpoint_dacl"] = request["checkpoint_dacl"]
        evidence.update(rpc_evidence)
        return evidence

    if runner_network:
        return network_workload(work, guest_session.NetworkWindow(manifest["id"], db), workload)
    return workload(None)



if __name__ == "__main__":
    print(json.dumps(run(sys.argv[1], Path(sys.argv[2]), json.load(sys.stdin))))
