"""Verify persisted scan generation results through the CLI and real ClickHouse."""

from datetime import datetime
import hashlib
import http.client
import http.server
import json
import os
import re
from pathlib import Path
import signal
import socket
import subprocess
import threading
import time
import urllib.parse
import uuid

from rust_cases import binary_case
from copy_takeover import generations, request_body, rows, sql

LIMIT_CODES = {"extension-limit": "158", "extension-memory": "241", "extension-disk": "396"}

CANCEL_FAULTS = ("cancel-extension", "cancel-before", "cancel-commit", "cancel-cleanup", "cancel-stage")


class Fault:
    def __init__(self, mode=None):
        self.mode = mode
        self.writes = 0
        self.published = 0
        self.preflight_rejections = 0
        self.probes = 0
        self.cleanups = 0
        self.archive_delayed = False
        self.archive_setup = None
        self.archive_checks = 0
        self.snapshot_collections = []
        self.snapshot_creates = 0
        self.candidate_cleanups = 0
        self.event_summaries = 0
        self.quorums = set()
        self.topology_queries = 0
        self.registration_queries = 0
        self.early_insert = False
        self.quorum_probe = None
        self.restore_refused = False
        self.extension_queries = 0
        self.extension_started = None
        self.extension_error = None
        self.old_metadata_reads = 0
        self.stage_drops = []
        self.disconnected_at = None
        self.first_probe_at = None
        self.scan_exit_at = None
        self.stopped_at = None
        self.cancel_ready = threading.Event()
        self.held = None
        self.replayed = False
        self.database = None


def is_snapshot_collection(sql_prefix):
    # 只计按作业前缀列举快照的查询。集群通过所有副本去重，存在性和布局检查不计入。
    return "STARTSWITH(NAME,'SCAN_CUT_" in sql_prefix and bool(re.match(
        r"\s*SELECT\s+DISTINCT\s+NAME\s+FROM\s+"
        r"(?:SYSTEM\.TABLES|CLUSTERALLREPLICAS\([^,]+,\s*SYSTEM\.TABLES\))\s+WHERE\b",
        sql_prefix,
    ))


class Relay(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def disconnect(self):
        self.close_connection = True
        self.connection.shutdown(socket.SHUT_RDWR)

    def hold_until_cancel(self, fault):
        fault.cancel_ready.set()
        time.sleep(1.5)
        self.disconnect()

    def do_POST(self):
        body = request_body(self)
        if self.path == "/callback":
            self.server.callbacks.append(json.loads(body))
            self.send_response(204)
            self.end_headers()
            return
        sql_prefix = body[:512].decode(errors="ignore").upper()
        query = urllib.parse.unquote_plus(self.path).upper() + sql_prefix
        fault = self.server.fault
        archive_layout = False
        if fault.archive_setup is not None:
            statement = body[:4096].decode(errors="ignore").upper()
            if "NOTIFICATIONS_SCAN_RESULT" in statement:
                if "SYSTEM.PROCESSES" in statement:
                    fault.archive_checks += 1
                    if fault.archive_checks == 1:
                        fault.archive_setup = time.monotonic()
                archive_layout = "SYSTEM.TABLES" in statement and "ENGINE_FULL" in statement
        topology = "FROM SYSTEM.CLUSTERS" in query and "GROUP BY SHARD_NUM" in query
        registration = "SYSTEM.REPLICAS" in query and "TOTAL_REPLICAS != 1" in query
        if "INSERT INTO" in query:
            options = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
            if fault.quorum_probe:
                fault.quorum_probe.record_insert(options)
            fault.quorums.add(options.get("insert_quorum", [None])[0])
            if fault.mode == "registration-flash" and fault.registration_queries < 2:
                fault.early_insert = True
        if topology:
            fault.topology_queries += 1
            if fault.mode == "topology-flash" and fault.topology_queries == 1:
                self.disconnect()
                return
        if registration:
            fault.registration_queries += 1
            if fault.mode == "registration-flash" and fault.registration_queries == 1:
                self.disconnect()
                return
        probe = fault.quorum_probe
        if probe and (registration if probe.registration else topology):
            owner = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)["log_comment"][0]
            if probe.block(owner):
                self.disconnect()
                return
        else:
            probe = None
        extension_query = "GROUPARRAYSORTEDIF(" in query and "TOP_EXTENSIONS" in query
        if extension_query:
            fault.extension_queries += 1
            if fault.extension_started is None:
                fault.extension_started = time.time()
            if fault.mode == "extension-limit":
                # 让真实服务端执行超限查询，不伪造错误响应。
                self.path += ("&" if "?" in self.path else "?") + "max_rows_to_group_by=2"
            if fault.mode in ("extension-memory", "extension-disk"):
                # 仅覆盖这次请求的内联上限，保留真实数据、聚合和服务端响应。
                prefix, separator, settings = body.rpartition(b"SETTINGS ")
                assert separator and b"max_memory_usage=" in settings, self.path
                limits = {"max_untracked_memory": 1, "max_threads": 2}
                if fault.mode == "extension-memory":
                    limits.update(max_memory_usage=1, memory_overcommit_ratio_denominator=0)
                else:
                    limits.update(max_bytes_before_external_group_by=1, group_by_two_level_threshold=1,
                                  max_temporary_data_on_disk_size_for_query=1, max_block_size=4)
                for key, value in limits.items():
                    option = f"{key}={value}".encode()
                    settings, count = re.subn(rb"\b" + key.encode() + rb"=\d+", option, settings)
                    if not count:
                        settings += b", " + option
                body = prefix + separator + settings
            if fault.mode == "extension-flash" and fault.extension_queries == 1:
                self.disconnect()
                return
            if fault.mode == "extension-offline":
                if fault.disconnected_at is None:
                    fault.disconnected_at = time.monotonic()
                self.disconnect()
                return
            if fault.mode == "extension-timeout":
                time.sleep(self.server.extension_timeout + 0.5)
                self.disconnect()
                return
            if fault.mode == "cancel-extension":
                self.hold_until_cancel(fault)
                return
        if (fault.mode == "extension-committed" and fault.published
                and "INSERT INTO" in query and "SCAN_RESUME" in query):
            self.send_error(403, "owned fixture refuses completed manifest")
            return
        write = "INSERT INTO STATE (JOB_ID,GENERATION,EPOCH,VER)" in query or (
            "INSERT INTO STATE_SCAN_RESULT " in query and "SCAN_EPOCH" in query
        )
        if fault.mode == "preflight" and "LOG_COMMENT=DEEPSYNC-SCAN-" in query:
            # 成员探针包含长 WITH 子句。只匹配探针投影，不能把布局或清理检查当作启动失败。
            statement = urllib.parse.unquote_plus(self.path).upper() + body[:2048].decode(errors="ignore").upper()
            ping = (r"SELECT\s+TOUINT8\(COVERED\)\s+FROM\s+CLUSTERALLREPLICAS\([^,]+,\s*SYSTEM\.ONE\)"
                    if self.server.mode == "cluster" else r"SELECT\s+1\b")
            if re.search(ping, statement):
                fault.preflight_rejections += 1
                self.send_error(403, "owned fixture rejects the initial scanner ping")
                return
        headers = {key: value for key, value in self.headers.items()
                   if key.lower() not in ("host", "content-length", "connection", "transfer-encoding")}
        headers["Content-Length"] = str(len(body))
        rollback = " DROP PARTITION " in query and any(table in query for table in ("BASE_LOCAL", "BASE_SCAN_RESULT"))
        if fault.mode == "extension-restore-refused" and rollback:
            fault.restore_refused = True
            self.send_error(403, "owned fixture rejects restore after non-commit")
            return
        if fault.held and not fault.replayed and (
            fault.mode == "rollback" and rollback or fault.mode == "resume-commit" and write
        ):
            if rollback:
                assert manifest(fault.database, self.server.mode)["phase"] == 4
            check_delayed_replay(fault.held)
            fault.replayed = True
        if write:
            fault.writes += 1
            if fault.mode == "missing":
                fault.held = (self.path, body, headers)
                fault.disconnected_at = time.monotonic()
                self.disconnect()
                return
        readback = "SELECT SCAN_STATE,SCAN_EPOCH FROM STATE_SCAN_RESULT" in query or (
            "SELECT JOB_ID,GENERATION,EPOCH,VER FROM " in query and ".STATE FINAL" in query
        )
        if readback:
            if fault.mode == "resume-refused":
                fault.probes += 1
                self.send_error(403, "owned fixture rejects resume commit readback")
                return
            if fault.disconnected_at is not None:
                fault.probes += 1
                if fault.first_probe_at is None:
                    fault.first_probe_at = time.monotonic()
                if fault.mode == "pending":
                    self.disconnect()
                    return
                if fault.mode == "pending-timeout":
                    time.sleep(1.5)
                    self.disconnect()
                    return
        if is_snapshot_collection(sql_prefix):
            fault.snapshot_collections.append(fault.published)
        if "CREATE TABLE " in query and "SCAN_CUT_" in query:
            fault.snapshot_creates += 1
        if "ALTER TABLE " in query and "DELETE WHERE" in query and "CANDIDATE_NEW" in query:
            fault.candidate_cleanups += 1
        if fault.mode == "deletion-boundary" and body.startswith(b"SELECT"):
            # 流式查询也使用键集合，只有试读旧元数据的子查询带一页加一行的上限。
            if (b"AND (relative_path,version_id) IN (SELECT relative_path,version_id FROM" in body[:8192]
                    and b"LIMIT 4097)" in body[:8192]):
                fault.old_metadata_reads += 1
        if "SELECT OPERATION_TYPE,IS_DIR,IS_SYMLINK,IS_REGULAR_FILE,COUNT()" in query:
            fault.event_summaries += 1
            if fault.mode == "summary-refused":
                self.send_error(403, "owned fixture rejects the event summary")
                return
        if fault.published and fault.mode == "batch-cleanup" and "SCAN_RESUME_BATCH" in query and (
            "DROP TABLE IF EXISTS " in query or "SELECT DISTINCT TOUINT8(0) AS STAGE" in query
        ):
            fault.cleanups += 1
            self.send_error(403, "owned fixture denies post-commit batch cleanup")
            return
        if fault.published and "DROP TABLE IF EXISTS " in query and "SCAN_CUT_" in query:
            if fault.mode == "cleanup":
                fault.cleanups += 1
                self.send_error(403, "owned fixture denies post-commit snapshot cleanup")
                return
            if fault.mode == "cancel-cleanup":
                self.hold_until_cancel(fault)
                return

        upstream = http.client.HTTPConnection("127.0.0.1", 8123, timeout=30)
        try:
            upstream.request("POST", self.path, body=body, headers=headers)
            response = upstream.getresponse()
            payload = response.read()
            if probe and response.status == 200:
                probe.resolved = owner
            if extension_query and response.status != 200:
                fault.extension_error = response.getheader("X-ClickHouse-Exception-Code")
            if archive_layout and fault.mode != "slow-archive" and not fault.archive_delayed and response.status == 200:
                # 整段目录检查跨过原明细阶段的 500 ms，不额外叠加一次完整延迟。
                assert fault.archive_checks == 1
                time.sleep(max(0, 0.54 - (time.monotonic() - fault.archive_setup)))
                fault.archive_delayed = True
            if (fault.mode == "slow-archive" and not fault.archive_delayed and response.status == 200
                    and "CREATE TABLE " in query and "NOTIFICATIONS_SCAN_RESULT" in query):
                # 首次建表响应跨过 500 ms。集群预查也在这一段内，不能再叠加固定延迟。
                if self.server.mode == "cluster":
                    assert fault.archive_checks == 1 and "__CATALOGUE_NOTIFICATIONS_SCAN_RESULT" in query
                    time.sleep(max(0, 0.55 - (time.monotonic() - fault.archive_setup)))
                else:
                    time.sleep(0.55)
                fault.archive_delayed = True
            if (fault.mode in ("stage-flash", "stage-timeout", "cancel-stage") and not fault.published
                    and response.status == 200 and "SCAN_RESUME_BATCH_LOCAL" in query and " DROP PARTITION " in query):
                fault.stage_drops.append(body)
                if fault.mode == "cancel-stage":
                    self.hold_until_cancel(fault)
                    return
                if fault.disconnected_at is None:
                    fault.disconnected_at = time.monotonic()
                if fault.mode == "stage-timeout":
                    time.sleep(1.5)
                    self.disconnect()
                    return
                if len(fault.stage_drops) == 1:
                    self.disconnect()
                    return
            if fault.mode == "cancel-before" and response.status == 200 and not write and "INSERT INTO" in query and "SCAN_RESUME" in query:
                if manifest(fault.database, self.server.mode)["phase"] == 1:
                    self.hold_until_cancel(fault)
                    return
            if write and response.status == 200:
                fault.published += 1
                if fault.mode == "cancel-commit":
                    self.hold_until_cancel(fault)
                    return
                if fault.mode in ("verified", "pending", "pending-timeout", "gateway"):
                    fault.disconnected_at = time.monotonic()
                    if fault.mode == "gateway":
                        self.send_error(504, "owned gateway lost the upstream commit response")
                    else:
                        self.disconnect()
                    return
            self.send_response(response.status)
            for key, value in response.getheaders():
                if key.lower() not in ("content-length", "transfer-encoding", "connection"):
                    self.send_header(key, value)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            upstream.close()


def canonical(value):
    # Python 的 True、1、1.0 比较相等，JSON 载荷必须区分类型，同时允许对象键乱序。
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def identity_key(value):
    assert all(isinstance(value[k], str) and value[k] for k in ("round_id", "attempt_id")), value
    assert type(value["sequence"]) is int and value["sequence"] > 0, value
    return value["round_id"], value["attempt_id"], value["sequence"]


def checked_diagnostics(reports, summary):
    # 调用方已按 HTTP 批次去重。此次交付中，每条明细的存储键和事件 ID 都只能出现一次。
    round_id, attempt, _ = identity_key(summary["callback_identity"])
    sent = {}
    event_ids = set()
    errors = []
    for report in reports:
        for event in report.get("diagnostics", {}).get("events", []):
            key = identity_key(event)
            event_id = event["event_id"]
            assert key[0] == round_id and isinstance(event_id, str) and event_id, key
            assert key not in sent and event_id not in event_ids, ("duplicate diagnostic", key)
            sent[key] = canonical(event)
            event_ids.add(event_id)
            if key[1] == attempt:
                errors.append((event["origin"], event["code"]))

    # 只有本次扫描失败并同时报告归档故障，才允许内存明细缺少归档行。
    degraded = (summary["diagnostics_complete"] is False and summary.get("task_error_count", 0) >= 2
                and ("operation", "Scan") in errors and ("diagnostics", "journal_unavailable") in errors)
    return sent, errors, degraded


def diagnostics_match(current, periodic, stored, callback):
    if not current:
        return False
    summary = max(current, key=lambda item: item["callback_identity"]["sequence"])
    round_id, attempt, _ = identity_key(summary["callback_identity"])
    sent, _, degraded = checked_diagnostics([*periodic, *current], summary)
    for key, payload in sent.items():
        if key not in stored:
            if degraded and key[1] == attempt:
                continue
            return False
        if stored[key] != (payload, int(callback)):
            return False
    for key, (_, revision) in stored.items():
        # 同轮 CLI 重试允许保留旧执行待投递的行，当前执行的行必须全部出现在报告中。
        if key[1] == attempt and key not in sent:
            return False
        if callback and summary["diagnostics_complete"] and key[0] == round_id and not revision:
            return False
    return True


def archived_reports(database, job, deadline=None, *, attempt=None, callback=False, periodic=()):
    if sql(f"EXISTS TABLE {database}.notifications_{job}", deadline=deadline).strip() == "0":
        return []
    reports = []
    stored = {}
    kinds = "kind=2" if attempt is None else "kind IN (1,2)"
    for row in rows(
        "SELECT round_id,attempt_id,sequence,kind,delivery_revision,payload_json "
        f"FROM {database}.notifications_{job} FINAL WHERE {kinds}",
        deadline=deadline,
    ):
        revision = str(row["delivery_revision"])
        assert revision in ("0", "1"), (row["attempt_id"], revision)
        payload = json.loads(row["payload_json"])
        if row["kind"] == 1:
            identity = payload
            key = identity_key(identity)
            assert key not in stored, ("duplicate diagnostic", key)
            stored[key] = (canonical(payload), int(revision))
        else:
            assert row["kind"] == 2
            report = json.loads(payload["payload_json"])
            identity = report["callback_identity"]
            identity_key(identity)
            assert payload["job_id"] == report["job_id"] == job, identity
            assert canonical(payload["identity"]) == canonical(identity), identity
            if identity["attempt_id"] == attempt and int(revision) != int(callback):
                return []
            reports.append(report)
        for field in ("round_id", "attempt_id", "sequence"):
            assert str(row[field]) == str(identity[field]), (field, identity)
    # 归档及确认可能先后可见。只接受单次读取即能证明投递结果的快照。
    if attempt is not None:
        current = [item for item in reports if item["callback_identity"]["attempt_id"] == attempt]
        if not diagnostics_match(current, periodic, stored, callback):
            return []
    return reports


def process_final_range(log):
    matches = re.findall(
        r"^Lab final report identity attempt_id=(\S+) first=([0-9]+) last=([0-9]+)$", log, re.MULTILINE
    )
    assert len(matches) == 1, ("expected one final report identity", matches)
    attempt, first, last = matches[0]
    assert 0 < int(first) <= int(last), matches
    return str(uuid.UUID(attempt)), int(first), int(last)


def check_report_identities(reports, attempt):
    # 同一批可以重投，但同一序号不能对应不同的载荷，也不能跨轮次合并。
    by_sequence = {}
    rounds = set()
    for report in reports:
        identity = report["callback_identity"]
        assert identity["attempt_id"] == attempt, (identity, attempt)
        identity_key(identity)
        rounds.add(identity["round_id"])
        previous = by_sequence.setdefault(identity["sequence"], report)
        assert canonical(previous) == canonical(report), identity
    assert len(rounds) <= 1, rounds
    return by_sequence


def wait_for_reports(database, job, attempt, received, periodic=()):
    # 超时退出后服务端仍可能落库。只接受本次执行，在同一份回读中逐批核对。
    deadline = time.monotonic() + 2
    assert isinstance(attempt, str) and attempt
    delivered = check_report_identities(received, attempt)
    progress = check_report_identities(periodic, attempt)
    if delivered:
        assert not delivered[max(delivered)].get("diagnostics"), ("missing callback summary", attempt)
    while time.monotonic() < deadline:
        snapshot = archived_reports(database, job, deadline, attempt=attempt, callback=bool(delivered),
                                    periodic=progress.values())
        new = [report for report in snapshot if report["callback_identity"]["attempt_id"] == attempt]
        saved = check_report_identities(new, attempt)
        # HTTP 可重投。FINAL 后同一批次的多行代表不同归档记录，即便解析出的 JSON 相同。
        assert len(saved) == len(new), ("duplicate archive", attempt)
        matched = saved and (not delivered or canonical(saved) == canonical(delivered))
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        if matched:
            return new
        time.sleep(min(0.05, remaining))
    return []


def check_final_delivery(received, first, last, *, failed=False, preflight=False, resume=False, periodic=(),
                         callback=True):
    # 周期回调可能占用前面的序号。两端同时缺批时，只有进程记录的终报范围能证明完整性。
    assert received
    attempt = received[0]["callback_identity"]["attempt_id"]
    batches = check_report_identities(received, attempt)
    assert len(batches) == last - first + 1 and min(batches) == first and max(batches) == last, (
        "missing final batch", first, last, sorted(batches)
    )
    summary = batches[last]
    identity = summary["callback_identity"]
    progress = check_report_identities(periodic, attempt)
    for sequence, item in progress.items():
        assert sequence < first and item["callback_identity"]["round_id"] == identity["round_id"], identity
        assert item["diagnostics_complete"] is False, identity
    items = [*progress.values(), *batches.values()]
    for item in items:
        count = item.get("task_error_count", 0)
        assert type(count) is int and count >= 0, identity
        omitted = item.get("diagnostics", {}).get("omitted_count", 0)
        assert type(omitted) is int and omitted == 0, ("omitted diagnostics", identity)
    # 旧执行的诊断允许重放，但不能解释本次错误或本次汇总不完整。
    sent, errors, degraded = checked_diagnostics(items, summary)
    if ("diagnostics", "journal_unavailable") in errors:
        assert (failed or preflight) and degraded, identity
    if callback:
        assert not summary.get("diagnostics"), identity
        assert summary.get("diagnostics_complete") is (not degraded), identity
        for i in range(first, last):
            assert batches[i].get("diagnostics", {}).get("events"), identity
            assert batches[i]["diagnostics_complete"] is False, identity
    else:
        # CLI 只归档一批，内含的明细没有 HTTP 接收端确认。
        assert first == last and len(received) == 1 and not periodic, identity
        assert summary["diagnostics_complete"] is (not bool(summary.get("diagnostics"))), identity
    if failed or preflight:
        assert ("operation", "Scan") in errors, ("missing scan diagnostic", identity)
        if preflight:
            assert first == 1 and not periodic and len(sent) == len(errors), identity
            check_preflight_errors(summary, errors, resume)


def check_preflight_errors(summary, errors, resume):
    # 预检先于统计恢复。恢复未确认代次时可能同时报告归档故障，计数和明细必须对应。
    expected = [("operation", "Scan")]
    if resume and summary["task_error_count"] == 2:
        expected.append(("diagnostics", "journal_unavailable"))
    assert summary["task_error_count"] == len(expected) and sorted(errors) == sorted(expected), summary


def check_report(report, outcome, *, failed):
    assert report["is_final"] is True and report.get("generation_commit_result") == outcome, report
    assert "generation_committed" not in report, report
    if failed is not None:
        assert (report["detail"]["error_count"] > 0 or report["task_error_count"] > 0) == failed, report


def check_startup_log(log, mode, rejected):
    stages = re.findall(r'Scan startup stage finished stage="([a-z_]+)" elapsed_ms=(\d+) success=(true|false)', log)
    expected = ["preflight"]
    if not rejected:
        expected.append("drain")
        if mode == "cluster":
            expected.extend(["schema", "staging"])
        expected.append("manifest")
    assert [name for name, _, _ in stages] == expected, stages
    assert all(success == ("false" if rejected else "true") for _, _, success in stages), stages
    startup = log.split('Scan startup stage finished stage="drain"', 1)[0]
    polls = re.findall(r'Scan drain poll poll=(\d+) wait_ms=(\d+) submitters_ms=(\d+) ddl_ms=(\d+) '
                       r'mutations_ms=(\d+) submitters=(\d+) ddl=(\d+) mutations=(\d+)', startup)
    if rejected:
        assert not polls
    else:
        assert polls and polls[-1][-3:] == ("0", "0", "0"), polls
        assert [int(p[0]) for p in polls] == list(range(1, len(polls) + 1))
        assert polls[0][1] == "0"
        if mode == "single":
            assert all(p[3] == p[6] == "0" for p in polls)


def log_time(line):
    return datetime.fromisoformat(line.split()[0].replace("Z", "+00:00"))


def exhausted_window(log_lines):
    # 先前的副本滞后可能已经恢复。全部请求恢复后才会重置窗口，取唯一耗尽记录前的最后一次开始。
    end, = [i for i, line in enumerate(log_lines) if "ClickHouse connection recovery window exhausted" in line]
    start = next(line for line in reversed(log_lines[:end]) if "ClickHouse connection recovery started" in line)
    return (log_time(log_lines[end]) - log_time(start)).total_seconds()


def run_scan(binary, work, config, source, database, name, relay, *, resume=False,
             fault=None, outcome="committed", failed=False, kind="Incremental", callback_driver=None, replay=None,
             slow_archive_setup=False):
    job = "scan_result"
    command = [str(binary), "-c", str(config), "scan", "--id", job]
    if resume:
        command.append("--resume")
    environment = {key: value for key, value in os.environ.items() if not key.startswith("DEEPSYNC_LAB_SCAN_")}
    environment["DEEPSYNC_LAB_SCAN_REPORT_IDENTITY"] = "1"
    environment["RUST_LOG"] = "info,db::scan::checkpoint=debug,app::scan::persisted=debug,db::scan::rows=debug"
    if fault in ("before", "rollback"):
        environment["DEEPSYNC_LAB_SCAN_FAIL_AFTER_FINALIZING"] = "1"
    # 将每个子进程的内部诊断日志放到本轮证据目录，与同键的其他实验隔离。
    log_root = work / name
    environment["CARGO_MANIFEST_DIR"] = str(log_root / "fixture")
    scanner_log = log_root / "logs" / job / "app.log"
    seen = {report["callback_identity"]["attempt_id"] for report in archived_reports(database, job)}
    relay.fault = Fault(fault)
    if slow_archive_setup or (fault == "slow-archive" and relay.mode == "cluster"):
        relay.fault.archive_setup = 0.0
    relay.fault.held = replay
    relay.fault.database = database
    relay.callbacks.clear()
    if callback_driver:
        environment.pop("LAB_SCAN_CALLBACK_RESUME", None)
        command = [str(callback_driver), "--ignored", "--exact", "scan_generation_callback_entrypoint", "--nocapture"]
        environment.update(
            LAB_SCAN_CALLBACK_CONFIG=str(config),
            LAB_SCAN_CALLBACK_SOURCE=str(source),
            LAB_SCAN_CALLBACK_JOB_DIR=str(work / "jobs" / job),
            LAB_SCAN_CALLBACK_URL=f"http://127.0.0.1:{relay.server_port}/callback",
        )
        if resume:
            environment["LAB_SCAN_CALLBACK_RESUME"] = "1"
    with (work / f"{name}.log").open("wb") as log:
        with subprocess.Popen([*command, str(source)], cwd=work, env=environment,
                              stdout=log, stderr=subprocess.STDOUT) as process:
            try:
                if fault in CANCEL_FAULTS:
                    assert relay.fault.cancel_ready.wait(15), (name, log.name)
                    when = time.monotonic()
                    process.send_signal(signal.SIGINT)
                    result = process.wait(timeout=2)
                    relay.fault.stopped_at = time.monotonic() - when
                else:
                    result = process.wait(timeout=60)
                relay.fault.scan_exit_at = time.monotonic()
            except BaseException:
                process.kill()
                process.wait()
                raise
    if fault == "preflight":
        assert relay.fault.preflight_rejections == 1, (name, relay.fault.preflight_rejections, log.name)
    assert (result != 0) == (failed is not False), (name, result, log.name)
    received, periodic = [], []
    if callback_driver:
        for item in relay.callbacks:
            assert type(item["is_final"]) is bool, item["callback_identity"]
            (received if item["is_final"] else periodic).append(item)
        # 在验收前保留接收端原始顺序和重投。归档缺行时也能独立核实周期明细。
        for suffix, items in (("callbacks", received), ("periodic", periodic)):
            (work / f"{name}-{suffix}.json").write_text(json.dumps(items, ensure_ascii=False, indent=2) + "\n")
        assert all("generation_commit_result" not in item for item in periodic)
        assert received, (name, log.name)
    output = Path(log.name).read_text()
    attempt, first, last = process_final_range(output)
    assert attempt not in seen, (name, "reused attempt", attempt)
    try:
        new = wait_for_reports(database, job, attempt, received, periodic)
    except (OSError, http.client.HTTPException) as error:
        raise AssertionError((name, "archive read failed", log.name)) from error
    assert new, (name, "archive did not match within 2 seconds", log.name)
    for report in new:
        check_report(report, outcome, failed=failed)
        assert report["detail"]["kind"] == kind, (name, report)
    if outcome is None:
        assert "Generation commit result:" not in output, name
    else:
        assert f"Generation commit result: {outcome}" in output, name
    if fault in CANCEL_FAULTS and fault != "cancel-extension":
        assert "ClickHouse request termination could not be confirmed" in output, (name, log.name)
    check_final_delivery(received or new, first, last, failed=failed, preflight=fault == "preflight",
                         resume=resume, periodic=periodic, callback=bool(callback_driver))
    report = max(received or new, key=lambda value: value["callback_identity"]["sequence"])
    if slow_archive_setup:
        assert relay.fault.archive_delayed and relay.fault.archive_checks == 1, (name, relay.fault.archive_checks)
        assert report["task_error_count"] == 1, (name, report)
    (work / f"{name}.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    if not callback_driver:
        check_startup_log(scanner_log.read_text(), relay.mode, fault == "preflight")
    result = relay.fault
    lower = None if result.first_probe_at is None else result.scan_exit_at - result.first_probe_at
    upper = None if result.disconnected_at is None else result.scan_exit_at - result.disconnected_at
    recovery_window = None
    if fault in ("pending", "pending-timeout", "missing"):
        assert 2.6 <= lower <= upper < 5.5, (name, lower, upper)
    if not callback_driver and fault in ("pending", "pending-timeout", "missing", "stage-timeout",
                                         "extension-offline", "extension-timeout"):
        log_lines = scanner_log.read_text().splitlines()
        recovery_window = exhausted_window(log_lines)
        assert 2.9 <= recovery_window <= 3.25, (name, recovery_window)
        if fault in ("extension-offline", "extension-timeout"):
            detected = next(log_time(line).timestamp()
                            for line in reversed(log_lines) if "ClickHouse connection recovery started" in line)
            detection = detected - result.extension_started
            print(f"{name} detection_seconds={detection:.3f}", flush=True)
            if fault == "extension-timeout":
                assert relay.extension_timeout - 0.2 <= detection <= relay.extension_timeout + 0.5, detection
    print(f"{work.parent.name}/{work.name} {name} {outcome} failed={failed} writes={result.writes} "
          f"readbacks={result.probes} recovery_seconds=({lower},{upper}) internal_window={recovery_window} "
          f"cancel_seconds={result.stopped_at}", flush=True)
    return report


def manifest(database, mode):
    table = "scan_resume FINAL WHERE job_id='scan_result'" if mode == "cluster" else "scan_resume_scan_result FINAL"
    current, = rows(f"SELECT event_time,phase,baseline_snapshot FROM {database}.{table}")
    return current


def evidence(database, mode):
    if mode == "cluster":
        state = "state FINAL WHERE job_id='scan_result'"
        epoch = "epoch"
    else:
        state = "state_scan_result FINAL WHERE baseline_committed"
        epoch = "scan_epoch"
    current = manifest(database, mode)
    committed, = rows(f"SELECT {epoch} AS epoch FROM {database}.{state}")
    return int(current["event_time"]), int(committed["epoch"]), current["phase"]


def snapshot_tables(database, mode):
    table = "clusterAllReplicas('notification_cluster',system.tables)" if mode == "cluster" else "system.tables"
    return {row["name"] for row in rows(f"SELECT name FROM {table} WHERE database='{database}' "
                                        "AND startsWith(name,'scan_cut_')")}


def check_baseline_snapshot(database, mode):
    token = manifest(database, mode)["baseline_snapshot"]
    tables = rows(f"SELECT name,engine FROM system.tables WHERE database='{database}' "
                  f"AND startsWith(name,'scan_cut_') AND position(name,'_{token}_') ORDER BY name")
    suffix = "_local" if mode == "cluster" else ""
    assert len(tables) == 2 and all(
        table["name"].endswith(f"_{kind}{suffix}") and table["engine"] != "Distributed"
        for table, kind in zip(tables, ("base", "events"))
    ), tables
    base = f"{database}.{tables[0]['name']}"
    predicate = ""
    if mode == "cluster":
        base = f"cluster('notification_cluster', {base})"
        predicate = "WHERE job_id='scan_result' AND is_deleted=0"
    entries = rows(f"SELECT relative_path,size FROM {base} FINAL {predicate} ORDER BY relative_path")
    assert [(row["relative_path"], int(row["size"])) for row in entries] == [("file", 8)], entries


def check_delayed_replay(held):
    path, body, headers = held
    upstream = http.client.HTTPConnection("127.0.0.1", 8123, timeout=5)
    try:
        upstream.request("POST", path, body=body, headers=headers)
        response = upstream.getresponse()
        payload = response.read()
        assert response.status >= 400 and b"Scan manifest changed before commit" in payload, (response.status, payload)
    finally:
        upstream.close()


def check_handoff(binary, work, config, source, database, relay):
    target = work / "target"
    target.mkdir()
    relay.fault = Fault()
    with (work / "copy-handoff.log").open("wb") as log:
        subprocess.run([str(binary), "-c", str(config), "sync", "--id", "scan_result", str(source), str(target)],
                       cwd=work, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=60)
    manifest = generations(database, "scan_result")[-1]
    assert manifest["phase"] == "completed" and manifest["plan"]["mode"] == "full", manifest
    assert {path.name: path.read_bytes() for path in target.iterdir()} == {"file": b"baseline", "added": b"modified and longer"}
    print(f"{work.name} scan-to-copy handoff completed", flush=True)


def check_stage_recovery(scan, config, source, database, relay):
    def lose_first_drop(name):
        scan(name, fault="stage-flash")
        drops = relay.fault.stage_drops
        assert drops and drops[0] and drops[0] in drops[1:] and relay.fault.published == 1

    # 上一次在提交后取消清理，启动时必须先排空遗留分区。
    pending = f"SELECT batch_id FROM {database}.scan_resume_batch WHERE job_id='scan_result' LIMIT 1"
    assert rows(pending)
    # 补两份遗留分区，确认已执行的多分区清理丢失响应后，按同一集合重试。
    sql(f"INSERT INTO {database}.scan_resume_batch (job_id, batch_id, relative_path) "
        "SETTINGS insert_distributed_sync=1 VALUES ('scan_result',1,'a'),('scan_result',2,'b')")
    lose_first_drop("abandoned-flash")
    assert relay.fault.stage_drops[0].count(b"DROP PARTITION") >= 2
    assert not rows(pending)
    # 五个以上条目强制至少一个 worker 轮换分区。故障只注入发布前已执行的旧分区 DROP。
    original = config.read_text()
    config.write_text(original.replace("batch_size = 10", "batch_size = 1"))
    extra = [source / f"stage-{index}" for index in range(6)]
    for path in extra:
        path.write_bytes(b"staged")
    lose_first_drop("stage-flash")
    for fault in ("stage-timeout", "cancel-stage"):
        _, baseline, _ = evidence(database, "cluster")
        scan(fault, resume=True, fault=fault, outcome="not_committed", failed=True)
        active, prior, phase = evidence(database, "cluster")
        assert active > prior == baseline and phase == 0 and relay.fault.writes == 0
        assert relay.fault.stage_drops
        scan(f"{fault}-retry", resume=True)
        assert evidence(database, "cluster") == (active, active, 2)
        live = rows(f"SELECT relative_path FROM {database}.base FINAL WHERE job_id='scan_result' AND is_deleted=0")
        assert sorted(row["relative_path"] for row in live) == sorted(path.name for path in source.iterdir())
        assert not rows(pending)
    for path in extra:
        path.unlink()
    config.write_text(original)


def check_pending_ddl(scan, work, database):
    # 旧请求已返回，但 Keeper 中的任务仍未完成。使用独立表，避免 base 的 mutation 检查掩盖漏检。
    table = f"`{database}`.old_scan_work"
    sql(f"CREATE TABLE {table} ON CLUSTER notification_cluster (job_id String) ENGINE=MergeTree ORDER BY tuple()")
    sql(f"INSERT INTO {table} VALUES ('scan_result')")
    sql(f"ALTER TABLE {table} ON CLUSTER notification_cluster DELETE WHERE job_id='scan_result' AND sleep(2)=0 "
        "SETTINGS distributed_ddl_task_timeout=0, mutations_sync=2, allow_nondeterministic_mutations=1")
    scan("pending-ddl")
    log = (work / "pending-ddl/logs/scan_result/app.log").read_text()
    assert re.search(r"Scan drain poll .* submitters=0 ddl=[1-9]\d* mutations=0 .*mutations_checked=false", log)
    assert not rows(f"SELECT job_id FROM {table}")


def check_deletion_boundary(scan, source, database, mode, relay):
    # 两轮各混入一条 4096 字符的 ASCII 路径。用目录描述符创建文件，避免绝对路径超过 PATH_MAX。
    files = [source / f"item-{index:05}" for index in range(8191)]
    for path in files:
        path.touch()
    parts = [f"{index:03}" + "d" * 237 for index in range(16)]
    names = ["a" * 240, "b" * 240]
    fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in parts:
            os.mkdir(part, dir_fd=fd)
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY, dir_fd=fd)
            os.close(fd)
            fd = child
        for name in names:
            os.close(os.open(name, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600, dir_fd=fd))
        scan("full", kind="Full")
        log = (source.parent / "full/logs/scan_result/app.log").read_text()
        expected = sum(len(path.name) for path in files) + len("file") + 2 * 4096
        expected += sum(len("/".join(parts[:i])) for i in range(1, len(parts) + 1))
        for stage in ("started", "references released"):
            sizes = re.findall(rf"Scan batch {stage} .*path_bytes=(\d+)", log)
            assert sum(map(int, sizes)) == expected, (stage, sizes, expected)
        requests = re.findall(r"Scan native request encoded rows=(\d+) estimated_bytes=(\d+)", log)
        assert sum(int(n) for n, _ in requests) == len(files) + 3 + len(parts), requests
        assert sum(int(size) for _, size in requests) > expected, requests
        table = "incremental" if mode == "cluster" else "incremental_scan_result"
        for name, count, reads in zip(names, (4096, 4097), (1, 0), strict=True):
            for _ in range(count - 1):
                files.pop().unlink()
            os.unlink(name, dir_fd=fd)
            detail = scan(f"delete-{count}", fault="deletion-boundary")["detail"]
            assert detail["deleted_count"] == count, detail
            assert relay.fault.old_metadata_reads == reads, relay.fault.old_metadata_reads
            path = "/".join([*parts, name])
            assert len(path.encode("ascii")) == 4096
            match, = rows(f"SELECT count() AS n FROM {database}.{table} FINAL "
                          f"WHERE relative_path='{path}' AND operation_type='deleted'")
            assert int(match["n"]) == 1, match
        assert scan("stable")["detail"]["deleted_count"] == 0
    finally:
        os.close(fd)


def check_limit_cleanup(database):
    # 隔离环境覆盖所有节点，等待远端执行器完成异步清理。
    deadline = time.monotonic() + 5
    while True:
        busy = sql(f"""SELECT count() FROM clusterAllReplicas('notification_cluster',system.processes)
            WHERE query_kind='Select' AND position(query,'system.processes')=0
            AND (current_database='{database}' OR position(query,'{database}')>0)""")
        files = sql("""SELECT sum(value) FROM clusterAllReplicas('notification_cluster',system.metrics)
            WHERE metric='TemporaryFilesForAggregation'""")
        if int(busy) == int(files) == 0:
            return
        assert time.monotonic() < deadline, (busy, files)
        time.sleep(0.1)


def check_extensions(scan, source, relay, work, callback_driver):
    # file 为无后缀的 8 字节文件；24 个同大小的后缀中只有前 17 个进入排名。
    for i in range(24):
        (source / f"a.x{i:02}").write_bytes(b"a")
    (source / "a.JPG").write_bytes(b"a" * 10)
    (source / "b.jpg").write_bytes(b"b" * 11)
    (source / "literal.(others)").write_bytes(b"c" * 9)
    (source / "zero.bin").touch()

    def check(report, jpg):
        final = report["final_stats"]
        assert (final["regular_files"], final["regular_file_size"]) == (29, 41 + jpg), final
        entries = final["extension_stats"]
        expected = [("jpg", jpg, 2), ("(others)", 9, 1), ("", 8, 1)]
        expected += [(f"x{i:02}", 1, 1) for i in range(17)]
        assert [(e["extension"], e["total_size"], e["count"]) for e in entries[:-1]] == expected, entries
        assert all(not e["is_other"] for e in entries[:-1])
        assert not any(e["approximate"] for e in entries)
        assert entries[-1]["is_other"] and (entries[-1]["total_size"], entries[-1]["count"]) == (7, 8)
        assert report["scan"]["distributions_reconciled"]

    check(scan("extension-full", kind="Full"), 21)
    if relay.mode == "cluster":
        assert relay.fault.quorums == {relay.expected_quorum}, relay.fault.quorums
        if not callback_driver:
            check(scan("topology-retry", fault="topology-flash"), 21)
            assert relay.fault.topology_queries >= 2
            assert relay.fault.quorums == {relay.expected_quorum}, relay.fault.quorums
            if relay.expected_quorum == "1":
                check(scan("registration-retry", fault="registration-flash"), 21)
                assert relay.fault.registration_queries >= 2 and not relay.fault.early_insert
                assert relay.fault.quorums == {"1"}, relay.fault.quorums
    (source / "b.jpg").write_bytes(b"d" * 21)
    check(scan("extension-incremental", fault="extension-flash"), 31)
    assert relay.fault.extension_queries >= 2

    # 已对账的 FINALIZING 未发布。续扫先确认未提交，再让聚合失败，不能沿用旧排名。
    pending = scan("extension-unpublished", resume=True, fault="missing",
                   outcome="pending_confirmation", failed=True)
    check(pending, 31)
    assert relay.fault.writes and not relay.fault.published
    active, baseline, phase = evidence(relay.fault.database, relay.mode)
    assert active > baseline and phase == 1

    def check_unpublished(failure, report):
        assert not relay.fault.writes and not relay.fault.published
        assert report["scan"]["complete"] and not report["scan"]["distributions_reconciled"]
        assert not report["scan"]["distributions_complete"]
        assert not {"extension_stats", "time_range_stats", "file_size_range_stats"} & report["final_stats"].keys()
        assert "TOP 5 FILE EXTENSIONS" not in (work / f"{failure}.log").read_text()

    # 先让恢复自身失败，覆盖确认未提交与再次对账之间的错误出口。
    refused = scan("extension-restore-refused", resume=True, fault="extension-restore-refused",
                   outcome="not_committed", failed=True)
    assert relay.fault.restore_refused and not relay.fault.extension_queries
    assert refused["callback_identity"]["round_id"] == pending["callback_identity"]["round_id"]
    assert evidence(relay.fault.database, relay.mode) == (active, baseline, 4)
    check_unpublished("extension-restore-refused", refused)

    failures = list(LIMIT_CODES)
    if not callback_driver:
        failures.extend(["extension-offline", "extension-timeout", "cancel-extension"])
    for failure in failures:
        report = scan(failure, resume=True, fault=failure, outcome="not_committed",
                      failed=None if failure == "cancel-extension" else True)
        assert relay.fault.extension_queries
        if failure == failures[0]:
            assert report["callback_identity"]["round_id"] == pending["callback_identity"]["round_id"]
            assert evidence(relay.fault.database, relay.mode) == (active, baseline, 4)
        if failure in LIMIT_CODES:
            code = LIMIT_CODES[failure]
            assert relay.fault.extension_error == code, (failure, relay.fault.extension_error)
            runtime = report["scan_runtime"]
            assert runtime["state"] == "failed" and f"Code: {code}." in runtime["current_error"], runtime
            assert runtime["network_faults"] == runtime["recovery_attempts"] == 0, runtime
            assert relay.fault.extension_queries == 1 and report["task_error_count"] == 1
            check_limit_cleanup(relay.fault.database)
        check_unpublished(failure, report)
        check(scan(f"{failure}-retry", resume=True), 31)

    failed = scan("extension-committed", resume=True, fault="extension-committed", failed=True)
    assert relay.fault.published == 1
    check(failed, 31)
    recovered = scan("extension-recovered", resume=True)
    assert recovered["callback_identity"]["round_id"] == failed["callback_identity"]["round_id"]
    assert not relay.fault.writes and not relay.fault.extension_queries
    check(recovered, 31)
    assert "TOP 5 FILE EXTENSIONS:" in (work / "extension-recovered.log").read_text()

    # 只删除当前临时目录中由本用例生成的普通文件，成功对账后空数组有实际意义。
    for path in source.iterdir():
        path.unlink()
    empty = scan("extension-empty")
    assert empty["scan"]["distributions_reconciled"]
    assert empty["final_stats"]["regular_files"] == empty["final_stats"]["regular_file_size"] == 0
    assert empty["final_stats"]["extension_stats"] == []
    assert "TOP 5 FILE EXTENSIONS" not in (work / "extension-empty.log").read_text()


def run_mode(binary, work, mode, database, relay, callback_driver, *, group, cluster_name="notification_cluster"):
    relay.mode = mode
    relay.expected_quorum = "1" if cluster_name == "solo" else "auto"
    # 两分片各两副本的同步变更可能超过一秒。单独区分请求超时与识别后的三秒恢复窗口。
    relay.extension_timeout = 3 if mode == "cluster" and group == "extensions" else 1
    source = work / "source"
    source.mkdir(parents=True)
    (source / "file").write_bytes(b"baseline")
    config = work / "config.toml"
    config.write_text(f"""
[log]
level = "info"
[scan]
concurrency = 2
[database]
enabled = true
batch_size = {10000 if group == "deletions" else 10}
[database.clickhouse]
mode = "{mode}"
{('cluster = "' + cluster_name + '"' if mode == "cluster" else '')}
dsn = "http://127.0.0.1:{relay.server_port}"
database = "{database}"
username = "default"
dial_timeout = 1
read_timeout = {relay.extension_timeout}
""")

    def scan(name, **kwargs):
        return run_scan(binary, work, config, source, database, name, relay, callback_driver=callback_driver, **kwargs)

    if group == "extensions":
        check_extensions(scan, source, relay, work, callback_driver)
        return
    if group == "deletions":
        check_deletion_boundary(scan, source, database, mode, relay)
        return
    full_only = group == "cli-resume"
    pending = None
    if callback_driver or full_only:
        full_attempt = scan("full-before", resume=True, fault="before", outcome="not_committed",
                            failed=True, kind="Full")["callback_identity"]
        # 请求提前超时也会返回未提交。确认已持久化 FINALIZING，避免把一次新扫描误判成续扫。
        pending = manifest(database, mode)
        assert pending["phase"] == 1 and relay.fault.writes == 0, (pending, relay.fault.writes)
        full_retry = scan("full-retry", resume=True, kind="Full")["callback_identity"]
        assert full_retry["round_id"] == full_attempt["round_id"]
        assert full_retry["attempt_id"] != full_attempt["attempt_id"]
    else:
        scan("full", kind="Full", fault="slow-archive")
        assert relay.fault.archive_delayed
    full, baseline, phase = evidence(database, mode)
    assert full == baseline and phase == 2
    if pending is not None:
        assert full == int(pending["event_time"])
    assert not snapshot_tables(database, mode)
    if not callback_driver and not full_only:
        assert relay.fault.snapshot_collections == [0, 1], relay.fault.snapshot_collections
    startup = scan("preflight", fault="preflight", outcome="not_committed", failed=True, kind="Full",
                   slow_archive_setup=mode == "cluster" and (full_only or callback_driver is not None))
    assert "extension_stats" not in startup["final_stats"]
    assert relay.fault.writes == 0 and evidence(database, mode) == (full, full, 2)
    if full_only:
        return
    if mode == "cluster" and not callback_driver:
        check_pending_ddl(scan, work, database)
        full, baseline, phase = evidence(database, mode)
        assert full == baseline and phase == 2

    (source / "added").write_bytes(b"new")
    pre = scan("before", resume=True, fault="before", outcome="not_committed", failed=True)["callback_identity"]
    active, baseline, phase = evidence(database, mode)
    assert baseline == full and active > full and phase == 1
    assert relay.fault.writes == 0
    check_baseline_snapshot(database, mode)
    retry = scan("before-retry", resume=True)["callback_identity"]
    assert pre["round_id"] == retry["round_id"] and pre["attempt_id"] != retry["attempt_id"]
    assert evidence(database, mode) == (active, active, 2)

    scan("cleanup", fault="cleanup", failed=True)
    committed, baseline, phase = evidence(database, mode)
    assert committed == baseline and phase == 2 and committed > active
    assert relay.fault.writes == relay.fault.published == 1 and relay.fault.cleanups > 0

    scan("batch-cleanup", fault="batch-cleanup", failed=True)
    previous = committed
    committed, baseline, phase = evidence(database, mode)
    assert committed == baseline and phase == 2 and committed > previous
    assert relay.fault.writes == relay.fault.published == 1 and relay.fault.cleanups > 0

    scan("verified", fault="verified")
    verified, baseline, phase = evidence(database, mode)
    assert verified == baseline and phase == 2 and verified > committed
    # 前一轮提交后的清理被拒。新轮次启动和提交完成后各回收一次。
    assert relay.fault.snapshot_collections == [0, 1], relay.fault.snapshot_collections
    # 没有本轮事件，复用已确认的源末快照；只创建基线与源末两对表。
    assert relay.fault.snapshot_creates == 4 and relay.fault.candidate_cleanups == 0
    assert not snapshot_tables(database, mode)
    assert relay.fault.writes == relay.fault.published == 1 and relay.fault.probes > 0
    if not callback_driver:
        # 不能把汇总读取失败视为没有事件，也不能仅凭最终事件空页忽略直接写入的修改。
        scan("summary-refused", resume=True, fault="summary-refused", outcome="not_committed", failed=True)
        interrupted, prior, phase = evidence(database, mode)
        assert interrupted > verified == prior and phase == 1 and relay.fault.writes == 0
        scan("summary-retry", resume=True)
        assert evidence(database, mode) == (interrupted, interrupted, 2)
        assert relay.fault.snapshot_creates == 2
        assert relay.fault.candidate_cleanups == 1
        (source / "added").write_bytes(b"modified and longer")
        changed = scan("modified")
        assert changed["detail"]["changed_count"] == 1 and changed["detail"]["changed_size"] == 19
        assert relay.fault.snapshot_creates == 6
        requests = (relay.fault.event_summaries, relay.fault.candidate_cleanups)
        assert requests == (1, 0), requests
    scan("gateway", fault="gateway")
    gateway, baseline, phase = evidence(database, mode)
    assert gateway == baseline and phase == 2 and gateway > verified
    assert relay.fault.writes == relay.fault.published == 1 and relay.fault.probes > 0

    fault = "pending-timeout" if callback_driver else "pending"
    pending = scan("pending", resume=True, fault=fault, outcome="pending_confirmation", failed=True)["callback_identity"]
    pending_epoch, baseline, phase = evidence(database, mode)
    assert pending_epoch == baseline and phase == 1 and pending_epoch > gateway
    assert relay.fault.writes == relay.fault.published == 1 and relay.fault.probes > 0

    unbound = scan("pending-restart-preflight", resume=True, fault="preflight", kind="Full",
                   outcome=None, failed=True)
    assert "generation_commit_result" not in unbound and evidence(database, mode) == (pending_epoch, pending_epoch, 1)
    refused = scan("pending-restart-refused", resume=True, fault="resume-refused",
                   outcome="pending_confirmation", failed=True)
    assert refused["callback_identity"]["round_id"] == pending["round_id"]
    assert refused["detail"]["scanned_files"] == 2 and relay.fault.writes == 0 and relay.fault.probes == 1
    recovered = scan("pending-retry", resume=True)["callback_identity"]
    assert pending["round_id"] == recovered["round_id"] and pending["attempt_id"] != recovered["attempt_id"]
    assert evidence(database, mode) == (pending_epoch, pending_epoch, 2)
    assert relay.fault.writes == 0

    missing = scan("missing", resume=True, fault="missing", outcome="pending_confirmation", failed=True)["callback_identity"]
    active, baseline, phase = evidence(database, mode)
    assert active > pending_epoch and baseline == pending_epoch and phase == 1
    assert relay.fault.writes == 1 and relay.fault.published == 0 and relay.fault.probes > 0
    held = relay.fault.held
    if not callback_driver:
        # 首次无变更只保留基线和源末快照，恢复中的最终化仍独立封存。
        cuts = snapshot_tables(database, mode)
        assert len(cuts) == 4, cuts
        repeated = scan("missing-again", resume=True, fault="missing", outcome="pending_confirmation",
                        failed=True)["callback_identity"]
        assert repeated["round_id"] == missing["round_id"] and repeated["attempt_id"] != missing["attempt_id"]
        assert evidence(database, mode) == (active, baseline, 1)
        remaining = snapshot_tables(database, mode)
        assert len(remaining) == 6 and len(remaining & cuts) == 4, remaining
        check_delayed_replay(held)
        held = relay.fault.held
    retry = scan("missing-retry", resume=True, fault="resume-commit", replay=held)["callback_identity"]
    assert missing["round_id"] == retry["round_id"] and missing["attempt_id"] != retry["attempt_id"]
    assert evidence(database, mode) == (active, active, 2)
    assert relay.fault.writes == relay.fault.published == 1 and relay.fault.replayed
    assert not snapshot_tables(database, mode)
    check_delayed_replay(held)
    assert evidence(database, mode) == (active, active, 2)

    if callback_driver is None:
        scan("held-before-rollback", fault="missing", outcome="pending_confirmation", failed=True)
        skipped, baseline, phase = evidence(database, mode)
        assert skipped > active and baseline == active and phase == 1
        held = relay.fault.held
        scan("rollback", fault="rollback", outcome="not_committed", failed=True, replay=held)
        assert relay.fault.replayed and relay.fault.writes == 0
        restarted, baseline, phase = evidence(database, mode)
        assert restarted > skipped and baseline == active and phase == 1

        scan("rollback-retry")
        restored, baseline, phase = evidence(database, mode)
        assert restored == baseline and restored > restarted and phase == 2
        scan("cancel-before", resume=True, fault="cancel-before", outcome="not_committed", failed=True)
        assert relay.fault.writes == 0 and relay.fault.stopped_at < 2
        precommit, baseline, phase = evidence(database, mode)
        assert precommit > restored and baseline == restored and phase == 1
        scan("cancel-commit", resume=True, fault="cancel-commit", outcome="pending_confirmation", failed=True)
        assert relay.fault.published == 1 and relay.fault.stopped_at < 2
        cancelled, baseline, phase = evidence(database, mode)
        assert (cancelled, phase) == (baseline, 1)
        scan("cancel-commit-retry", resume=True)
        assert evidence(database, mode) == (cancelled, cancelled, 2) and relay.fault.writes == 0
        scan("cancel-cleanup", fault="cancel-cleanup", failed=True)
        assert relay.fault.published == 1 and relay.fault.stopped_at < 2
        committed, baseline, phase = evidence(database, mode)
        assert committed == baseline and phase == 2 and committed > cancelled
        if mode == "cluster":
            check_stage_recovery(scan, config, source, database, relay)
        check_handoff(binary, work, config, source, database, relay)


def check_stream(binary, callback_driver, logs, relay):
    work = logs / "streaming"
    source = work / "source"
    source.mkdir(parents=True)
    (source / "file").write_text("stream")
    config = work / "config.toml"
    config.write_text("[database]\nenabled = false\n")
    with (work / "cli.log").open("wb") as log:
        subprocess.run([str(binary), "-c", str(config), "scan", "--id", "scan_result", str(source)],
                       cwd=work, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=15)
    assert "Generation commit result" not in (work / "cli.log").read_text()
    relay.callbacks.clear()
    environment = dict(os.environ, LAB_SCAN_CALLBACK_CONFIG=str(config), LAB_SCAN_CALLBACK_SOURCE=str(source),
                       LAB_SCAN_CALLBACK_JOB_DIR=str(work / "jobs" / "scan_result"),
                       LAB_SCAN_CALLBACK_URL=f"http://127.0.0.1:{relay.server_port}/callback")
    environment.pop("LAB_SCAN_CALLBACK_RESUME", None)
    with (work / "callback.log").open("wb") as log:
        subprocess.run([str(callback_driver), "--ignored", "--exact", "scan_generation_callback_entrypoint"],
                       cwd=work, env=environment, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=15)
    final = [report for report in relay.callbacks if report["is_final"]]
    assert final
    for report in final:
        check_report(report, None, failed=False)
        assert "generation_commit_result" not in report, report
    (work / "callbacks.json").write_text(json.dumps(final, ensure_ascii=False, indent=2) + "\n")
    print("streaming CLI and HTTP report omit generation result", flush=True)


class QuorumProbe:
    """仅阻断第一次执行，重试必须在新执行中取得真实的探测响应。"""

    def __init__(self, registration, fault):
        self.registration = registration
        self.fault = fault
        self.blocked = None
        self.resolved = None
        self.started = threading.Event()
        self.inserts = []
        self.attempts = 0

    def block(self, owner):
        if self.blocked is None:
            self.blocked = owner
        if self.blocked != owner:
            return False
        self.attempts += 1
        self.started.set()
        if self.fault != "offline":
            time.sleep(5 if self.fault == "cancel" else 1.5)
        return True

    def record_insert(self, options):
        self.inserts.append((options.get("log_comment", [None])[0], self.resolved))


def quorum_env(cluster):
    env = {k: v for k, v in os.environ.items() if not k.startswith("LAB_CLICKHOUSE_")}
    env["LAB_CLICKHOUSE_CLUSTER"] = cluster
    return env


def check_quorum_waiters(driver, relay):
    relay.mode = "cluster"
    case = binary_case(driver, "stalled_quorum_probe_releases_all_writers_before_retry")
    for cluster, expected in (("solo", "1"), ("notification_cluster", "auto")):
        for fault in ("offline", "timeout", "cancel"):
            relay.fault = Fault()
            probe = relay.fault.quorum_probe = QuorumProbe(cluster == "solo", fault)
            env = quorum_env(cluster)
            env.update(LAB_QUORUM_FAULT=fault,
                       LAB_QUORUM_PROXY=f"http://127.0.0.1:{relay.server_port}")
            with subprocess.Popen([driver, "--ignored", "--exact", case, "--nocapture"], env=env) as process:
                try:
                    if not probe.started.wait(30):
                        raise TimeoutError((cluster, fault))
                    if fault == "cancel":
                        process.send_signal(signal.SIGINT)
                    status = process.wait(timeout=30)
                    assert status == 0, (cluster, fault, status)
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait()
            assert (probe.attempts == 1 if fault == "cancel" else probe.attempts >= 2), (cluster, fault)
            assert probe.resolved and probe.resolved != probe.blocked
            assert probe.inserts == [(probe.resolved, probe.resolved)], probe.inserts
            assert relay.fault.quorums == {expected}, relay.fault.quorums
            print(f"quorum {cluster} {fault} attempts={probe.attempts} retry={expected}", flush=True)


def run_quorum_cases():
    driver = Path(os.environ["LAB_SCAN_DB_DRIVER"]).resolve(strict=True)
    cases = [
        ("solo", "single_replica_manifest_is_visible_after_acknowledgement"),
        ("notification_cluster", "aggregate_statistics_keep_unique_rows_histograms_and_job_scope"),
        ("notification_cluster", "extension_ranking_uses_global_bytes_with_stable_ties_and_exact_totals"),
    ]
    for cluster, case in cases:
        subprocess.run([driver, "--ignored", "--exact", binary_case(driver, case)],
                       env=quorum_env(cluster), check=True, timeout=180)


def run(*, extensions_only=False):
    callback_driver = Path(os.environ["LAB_SCAN_CALLBACK_DRIVER"]).resolve(strict=True)
    groups = [("extensions", None), ("extensions", callback_driver)]
    if extensions_only:
        run_quorum_cases()
    else:
        groups = [("cli", None), ("cli-resume", None), ("callback", callback_driver), ("deletions", None)] + groups
    binary = Path(os.environ["LAB_DEEPSYNC_BIN"]).resolve(strict=True)
    logs = Path(os.environ["LAB_SCAN_RESULT_LOG_DIR"]).resolve()
    logs.mkdir(parents=True, exist_ok=False)
    for path in (binary, callback_driver):
        with path.open("rb") as executable:
            print(f"{path.name} sha256={hashlib.file_digest(executable, 'sha256').hexdigest()}", flush=True)
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Relay) as relay:
        relay.fault = Fault()
        relay.callbacks = []
        threading.Thread(target=relay.serve_forever, daemon=True).start()
        try:
            if extensions_only:
                check_quorum_waiters(Path(os.environ["LAB_SCAN_DB_DRIVER"]).resolve(strict=True), relay)
            for mode in ("single", "cluster"):
                cluster = " ON CLUSTER notification_cluster" if mode == "cluster" else ""
                for group, driver in groups:
                    database = f"ts_scan_result_{uuid.uuid4().hex}"
                    sql(f"CREATE DATABASE {database}{cluster}")
                    try:
                        directory = "extension-callback" if group == "extensions" and driver else group
                        run_mode(binary, logs / directory / mode, mode, database, relay, driver, group=group)
                    finally:
                        sql(f"DROP DATABASE {database}{cluster} SYNC")
            # 独立库只在第一台服务器建表，确保 Keeper 实际只注册一个副本。
            database = f"ts_scan_solo_{uuid.uuid4().hex}"
            sql(f"CREATE DATABASE {database} ON CLUSTER solo")
            try:
                run_mode(binary, logs / "extensions" / "solo", "cluster", database, relay, None,
                         group="extensions", cluster_name="solo")
            finally:
                sql(f"DROP DATABASE {database} ON CLUSTER solo SYNC")
            if not extensions_only:
                check_stream(binary, callback_driver, logs, relay)
        finally:
            relay.shutdown()
