"""Interrupt a real remote mirror with an outstanding source open, listing or data read."""

from contextlib import contextmanager
import http.client
import http.server
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import threading
import time
import urllib.parse
import uuid

import boto3
from botocore.config import Config

from copy_takeover import request_body
from rust_cases import binary_case


class RemoteFixture(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        body = request_body(self)
        report = json.loads(body)
        if report["is_final"]:
            self.server.finals.append(body)
            if self.server.delivery == "reject":
                self.send_error(503)
                return
            if len(self.server.finals) == 1:
                # The sink read the batch, but the sender never saw the receipt.
                self.connection.shutdown(socket.SHUT_RDWR)
                return
        self.send_response(204)
        self.end_headers()

    def do_GET(self):
        url = urllib.parse.urlsplit(self.path)
        query = urllib.parse.parse_qs(url.query)
        if (self.server.phase == "open"
                or (self.server.phase == "listing" and query.get("prefix") == ["source/dir/"])
                or (self.server.phase == "data" and self.command == "GET"
                    and url.path.endswith("/source/dir/file") and "tagging" not in url.query)):
            self.server.blocked.set()
            self.connection.settimeout(8)
            try:
                if not self.connection.recv(1):
                    self.server.disconnected.set()
            except ConnectionResetError:
                self.server.disconnected.set()
            return
        upstream = http.client.HTTPConnection("127.0.0.1", 19000, timeout=3)
        try:
            upstream.request(self.command, self.path, headers=dict(self.headers))
            response = upstream.getresponse()
            self.send_response(response.status)
            for key, value in response.getheaders():
                if key.lower() not in ("connection", "transfer-encoding"):
                    self.send_header(key, value)
            self.end_headers()
            self.wfile.write(response.read())
        finally:
            upstream.close()

    do_HEAD = do_GET


@contextmanager
def child(args, work, **extra):
    with subprocess.Popen(args, cwd=work, env=dict(os.environ, TMPDIR=str(work), CARGO_MANIFEST_DIR=str(work / "cli"), **extra),
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as process:
        try:
            yield process
        finally:
            if process.poll() is None:
                process.kill()


def verify(job, server):
    if server.delivery == "off":
        assert not server.finals
        return
    delivered = server.delivery == "retry"
    assert len(server.finals) == (3 if delivered else 4)
    finals = [server.finals[0], server.finals[-1]]
    events = json.loads(finals[0])["diagnostics"]["events"]
    assert len(events) == 2 and len({e["event_id"] for e in events}) == 2
    retained, failure = events
    assert retained["code"] == "target_preserved" and retained["path"] is None
    assert retained["retention"] == dict(scope="source_range", source_path=None, target_path=None,
                                         source_presence="unknown", reason="source_deletion_unconfirmed")
    reason = "cancelled by caller" if server.phase == "open" else "Receiver outcome unconfirmed"
    assert failure["code"] == "Copy" and reason in failure["message"]
    for body in finals:
        assert b"migration-test-isolated-only" not in body
        report = json.loads(body)
        assert report["is_final"] and report["job_id"] == job
        assert report["task_error_count"] == 1 and report["target_preserved_count"] == 0
        identity = report["callback_identity"]
        assert all(event[k] == identity[k] for event in events for k in ("attempt_id", "round_id"))
    first = json.loads(finals[0])
    assert not first["diagnostics_complete"] and first["diagnostics"]["events"] == events
    if delivered:
        assert server.finals == [finals[0], finals[0], finals[1]]
        # 中断时没有收到对端的完整保留范围，HTTP 确认不能证明明细齐全。
        assert not report["diagnostics_complete"] and not report.get("diagnostics")
        assert identity["sequence"] > first["callback_identity"]["sequence"]
    else:
        assert server.finals == [finals[0]] * 4


def interrupt(binary, driver, work, source):
    dest = work / "target"
    dest.mkdir()
    sentinel = dest / "retain"
    sentinel.write_bytes(b"not verified")
    config = work / "config.toml"
    config.write_text("""[scan]
concurrency=1
operation_timeout_secs=10
[sync]
is_source_reserved=true
""")
    cert = work / "server.crt"
    addr = "127.0.0.1:25963"
    job = "remote_interrupt" if source.delivery == "off" else "mig_result"
    command = [binary, "-c", config]
    token = os.urandom(32).hex()
    serve = [*command, "serve", "--exclusive-target", "--token", token, "--listen", addr, "--tls-cert-out", cert, dest]
    with child(serve, work) as receiver:
        for _ in range(250):
            if receiver.poll() is not None:
                raise AssertionError(f"receiver exited before publishing certificate, status {receiver.returncode}")
            if cert.is_file() and cert.stat().st_size:
                break
            time.sleep(.02)
        else:
            raise RuntimeError("Receiver did not publish a certificate")
        if source.delivery == "off":
            launch = [*command, "sync", "--id", job, "--delete-target", "--remote", addr,
                      "--token", token, "--tls-server-cert", cert, source.uri, dest]
            env = {}
        else:
            case = binary_case(driver, "remote_interruption_callback_entrypoint")
            launch = [driver, "--ignored", "--exact", case, "--nocapture"]
            env = dict(LAB_COPY_RESULT_CONFIG=str(config), LAB_COPY_RESULT_JOB_DIR=str(work),
                       LAB_COPY_RESULT_SOURCE=source.uri, LAB_COPY_RESULT_TARGET=str(dest),
                       LAB_COPY_RESULT_CALLBACK=f"http://127.0.0.1:{source.server_port}/callback",
                       LAB_REMOTE_ADDR=addr, LAB_REMOTE_CERT=str(cert), LAB_REMOTE_TOKEN=token)
        with child(launch, work, **env) as sender:
            for _ in range(200):
                if source.blocked.wait(.05):
                    break
                if sender.poll() is not None:
                    raise AssertionError(f"sender exited before {source.phase}, status {sender.returncode}")
            else:
                raise RuntimeError(f"source {source.phase} not reached")
            start = time.monotonic()
            sender.send_signal(signal.SIGINT)
            output = sender.communicate(timeout=5)[0].decode()
            assert "migration-test-isolated-only" not in output
            if source.delivery == "off":
                expected = "cancelled by caller" if source.phase == "open" else "Receiver outcome unconfirmed"
                assert sender.returncode > 0 and expected in output, (sender.returncode, output[-800:])
            else:
                assert sender.returncode == 0 and "1 passed" in output, output[-500:]
            receiver.communicate(timeout=5)
            elapsed = time.monotonic() - start
            assert receiver.returncode > 0 and elapsed < 5 and source.disconnected.wait(1)
    assert sentinel.read_bytes() == b"not verified"
    assert not (dest / "dir/file").exists()
    verify(job, source)
    print(f"remote terminal phase={source.phase} callback={source.delivery} posts={len(source.finals)} "
          f"signal_to_exit_ms={elapsed*1000:.0f} target_preserved=true", flush=True)


def run():
    binary = Path(os.environ["LAB_DEEPSYNC_BIN"]).resolve(strict=True)
    driver = Path(os.environ["LAB_COPY_RESULT_CALLBACK_DRIVER"]).resolve(strict=True)
    client = boto3.client("s3", endpoint_url="http://127.0.0.1:19000", aws_access_key_id="migration-test",
                          aws_secret_access_key="migration-test-isolated-only", region_name="us-east-1",
                          config=Config(proxies={}, connect_timeout=2, read_timeout=3))
    bucket = "terminal-" + uuid.uuid4().hex[:12]
    client.create_bucket(Bucket=bucket)
    key = "source/dir/file"
    client.put_object(Bucket=bucket, Key=key, Body=b"source")
    scenarios = [
        ("open", "off"), ("listing", "off"), ("listing", "retry"), ("listing", "reject"), ("data", "off"),
    ]
    for phase, delivery in scenarios:
        run_case(binary, driver, bucket, phase, delivery)
        assert client.get_object(Bucket=bucket, Key=key)["Body"].read() == b"source"


def run_case(binary, driver, bucket, phase, delivery):
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), RemoteFixture) as server, tempfile.TemporaryDirectory() as work:
        server.phase = phase
        server.delivery = delivery
        server.finals = []
        server.blocked = threading.Event()
        server.disconnected = threading.Event()
        server.uri = f"s3://migration-test:migration-test-isolated-only@{bucket}.127.0.0.1:{server.server_port}/source"
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            interrupt(binary, driver, Path(work), server)
        finally:
            server.shutdown()
