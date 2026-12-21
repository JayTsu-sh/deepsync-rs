"""Verify publication, generation, final accounting and source deletion independently."""
from copy import copy
from enum import Enum, auto
import hashlib
import http.client
import json
from pathlib import Path
import urllib.parse
import uuid
import xml.etree.ElementTree as ET

from s3_complete import Relay, Reply, is_complete, proxy, run, sync


class Fault(Enum):
    EMBEDDED = auto()
    NO_CODE = auto()
    DISCONNECT = auto()
    COMMITTED = auto()
    LOST_XML = auto()

    @property
    def embedded(self):
        return self in (Fault.EMBEDDED, Fault.NO_CODE)


class RejectComplete(Relay):
    def do_POST(self):
        if not is_complete(self.command, self.path):
            return self.relay()
        body = self.rfile.read(int(self.headers["Content-Length"]))
        with self.server.lock:
            self.server.attempts += 1
        self.close_connection = True
        if self.server.fault is Fault.DISCONNECT:
            self.server.dropped.set()
            return
        # 服务端已丢弃这个 upload。此后 ListParts 返回 404，旧目标仍匹配所有分片。
        upload_id, = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)["uploadId"]
        self.server.abort(upload_id)
        parts = [bytes.fromhex(tag.text.strip('"')) for tag in ET.fromstring(body).findall(".//{*}ETag")]
        self.server.etag = hashlib.md5(b"".join(parts)).hexdigest() + f"-{len(parts)}"
        code = b"" if self.server.fault is Fault.NO_CODE else b"<Code>InternalError</Code>"
        xml = b"<Error>" + code + b"<Message>merge failed</Message></Error>"
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(xml)))
        self.end_headers()
        self.wfile.write(xml)
        self.server.delivered.set()


def query(port, sql):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        connection.request("POST", "/", sql)
        response = connection.getresponse()
        data = response.read()
        if response.status != 200:
            raise RuntimeError(f"ClickHouse returned HTTP {response.status}")
        return data
    finally:
        connection.close()


def check_report(port, database, job, expected_bytes):
    generation = json.loads(query(port, f"SELECT descriptor FROM {database}.generations_{job} FINAL FORMAT RawBLOB"))
    archive = json.loads(query(port, f"SELECT payload_json FROM {database}.notifications_{job} FINAL "
                                     "WHERE kind=2 FORMAT RawBLOB"))
    report = json.loads(archive["payload_json"])
    migration = report["migration"]
    assert migration["execution_id"] == generation["request"]["execution_id"]
    assert migration["generation"] == generation["sequence"]
    assert migration["source_cleanup"] == "delete_selected_ready"
    phase = "completed" if expected_bytes else "failed"
    assert generation["phase"] == migration["phase"] == phase, (generation["phase"], migration["phase"])
    assert report["generation_commit_result"] == ("committed" if expected_bytes else "not_committed")
    assert report["is_final"] and report["in_flight_bytes"] == 0
    assert report["detail"]["transferred_bytes"] == expected_bytes
    errors = report["detail"]["error_count"] + report["task_error_count"]
    assert (errors == 0) == bool(expected_bytes), errors


def exercise(case, client, port, database, fault, data):
    job = ("direct" if case.direct else "staged") + fault.name.lower().replace("_", "")
    case.prefix = database + "/" + job
    payload = Path(case.source) / "payload"
    payload.parent.mkdir(exist_ok=True)
    payload.write_bytes(data)
    obj = dict(Bucket=case.bucket, Key=case.prefix + "/payload")
    reply = {Fault.COMMITTED: Reply.DROP, Fault.LOST_XML: Reply.DROP_XML}.get(fault, Reply.DELIVER)
    success = reply is not Reply.DELIVER
    previous = b"x" * len(data) if fault is Fault.DISCONNECT else data
    if fault.embedded:
        # 用同一客户端预置相同分片的旧目标，验证合并请求的复合 ETag 确实与旧值相同。
        case.config.write_text("[sync]\nis_source_reserved = true\n[database]\nenabled = false\n")
        run(case)
        old_etag = client.head_object(**obj)["ETag"].strip('"')
    elif not success:
        client.put_object(**obj, Body=previous)
    configure(case.config, database, port)
    with proxy(case.endpoint, 0, reply, Relay if success else RejectComplete) as server:
        server.fault = fault
        server.abort = lambda upload_id: client.abort_multipart_upload(**obj, UploadId=upload_id)
        result = sync(case, server.server_port, job)
        assert server.attempts == 1, (job, server.attempts, result.returncode)
        if fault.embedded:
            assert server.delivered.is_set() and server.etag == old_etag, job
        else:
            assert server.dropped.is_set(), job
    assert result.returncode == (0 if success else 1), (job, result.returncode)
    check_report(port, database, job, len(data) if success else 0)
    if success:
        assert not payload.exists(), job
    else:
        assert payload.read_bytes() == data, job
    with client.get_object(**obj)["Body"] as stream:
        assert stream.read() == previous, job
    assert not client.list_multipart_uploads(Bucket=case.bucket, Prefix=case.prefix + "/").get("Uploads"), job
    print(f"verified {job}, generation, final bytes={len(data) if success else 0}, source deleted={success}")


def configure(config, database, port):
    config.write_text(f"""
[sync]
is_source_reserved = false
[database]
enabled = true
[database.clickhouse]
mode = "single"
dsn = "http://127.0.0.1:{port}"
database = "{database}"
username = "default"
""")


def check_cleanup(args, client, port):
    case = copy(args)
    case.delay = 0
    data = (Path(case.source) / "payload").read_bytes()
    database = "completion" + uuid.uuid4().hex
    query(port, f"CREATE DATABASE {database}")
    try:
        for case.direct in (True, False):
            for fault in Fault:
                exercise(case, client, port, database, fault, data)
    finally:
        query(port, f"DROP DATABASE {database} SYNC")
