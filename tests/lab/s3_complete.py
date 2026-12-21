"""Run the real sync CLI through a loopback delay on the final S3 XML only."""
import argparse
from contextlib import contextmanager, nullcontext
from enum import Enum, auto
import hashlib
import http.client
import http.server
import os
from pathlib import Path
import re
import select
import shutil
import subprocess
import tempfile
import threading
import urllib.parse

import boto3
from botocore.config import Config


def is_complete(method, path):
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
    return method == "POST" and "uploadId" in query


class Reply(Enum):
    DELIVER = auto()
    DROP = auto()
    DROP_XML = auto()


class Relay(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def relay(self):
        upstream = http.client.HTTPConnection(self.server.endpoint, timeout=120)
        try:
            # 保留签名中的 Host，按块转发请求体。
            headers = dict(self.headers)
            if self.headers.get("Transfer-Encoding"):
                raise ValueError("expected fixed-length S3 requests")
            upstream.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
            for name, value in headers.items():
                upstream.putheader(name, value)
            upstream.endheaders()
            remaining = int(self.headers.get("Content-Length", 0))
            while remaining:
                chunk = self.rfile.read(min(remaining, 65536))
                if not chunk:
                    raise ConnectionError("incomplete request")
                upstream.send(chunk)
                remaining -= len(chunk)
            complete = is_complete(self.command, self.path)
            if complete:
                with self.server.lock:
                    self.server.attempts += 1
            response = upstream.getresponse()
            if complete and response.status == 200 and self.server.reply is not Reply.DELIVER:
                # 后端已提交。分别模拟丢掉整个回复、只收到 200 与空白保活后断开。
                response.read()
                if self.server.reply is Reply.DROP_XML:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(b" \n")
                self.server.dropped.set()
                self.close_connection = True
                return
            self.send_response_only(response.status)
            for name, value in response.getheaders():
                if name.lower() not in ("connection", "transfer-encoding", "content-type"):
                    self.send_header(name, value)
            self.send_header("Content-Type", "text/event-stream" if complete else
                             response.getheader("Content-Type", "application/octet-stream"))
            self.send_header("Connection", "close")
            self.end_headers()
            if complete:
                if response.status != 200 or select.select([self.connection], [], [], self.server.delay)[0]:
                    raise ConnectionError("Complete failed or client disconnected during merge")
                xml = response.read()
                if b"CompleteMultipartUploadResult" not in xml or b"ETag" not in xml:
                    raise ValueError("missing successful Complete XML")
                self.wfile.write(xml)
                self.server.delivered.set()
            else:
                shutil.copyfileobj(response, self.wfile, 65536)
        finally:
            upstream.close()

    do_HEAD = do_GET = do_PUT = do_POST = do_DELETE = relay


@contextmanager
def proxy(endpoint, delay, reply, handler=Relay):
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        server.endpoint, server.delay = endpoint, delay
        server.attempts, server.lock, server.delivered = 0, threading.Lock(), threading.Event()
        server.reply, server.dropped = reply, threading.Event()
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


def sync(args, port, job, *, receiver=None):
    # split_s3_url 原样提取凭据。百分号编码会改变含 +、/ 或 = 的密钥。
    credentials = os.environ["LAB_S3_ACCESS_KEY"] + ":" + os.environ["LAB_S3_SECRET_KEY"]
    target = f"s3://{credentials}@{args.bucket}.127.0.0.1:{port}/{args.prefix}"
    cli = [str(args.binary.resolve()), "-c", str(args.config.resolve())]
    cmd = [*cli, "sync", "--id", job, "--enable-integrity-check"]
    if not args.direct:
        cmd.append("--resume")
    with tempfile.TemporaryDirectory() as work:
        try:
            with receiver(cli, work, target) if receiver else nullcontext([]) as extra:
                return subprocess.run([*cmd, *extra, args.source, target], cwd=work, timeout=900,
                                      stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        except subprocess.TimeoutExpired:
            raise RuntimeError("slow Complete sync exceeded 900 seconds") from None


def run(args, *, drop_reply=False, receiver=None):
    access, secret = os.environ["LAB_S3_ACCESS_KEY"], os.environ["LAB_S3_SECRET_KEY"]
    client = boto3.client("s3", endpoint_url="http://" + args.endpoint, aws_access_key_id=access,
                          aws_secret_access_key=secret, region_name="us-east-1",
                          config=Config(s3={"addressing_style": "path"}, proxies={}))
    with proxy(args.endpoint, args.delay, Reply.DROP if drop_reply else Reply.DELIVER) as server:
        result = sync(args, server.server_port, "slow_complete", receiver=receiver)
        expected = server.dropped if drop_reply else server.delivered
        if result.returncode or server.attempts != 1 or not expected.is_set():
            raise RuntimeError(f"sync exit={result.returncode}, Complete attempts={server.attempts}, "
                               f"delivered={server.delivered.is_set()}, dropped={server.dropped.is_set()}")
        # 不回显完整命令或日志，避免暴露实验室凭据。
        summary = result.stdout
        if (not re.search(rb"Regular Files:\s+1\s+\(", summary)
                or b"Skipped entries: 0" not in summary
                or b"ERROR STATISTICS:" in summary or b"Task errors:" in summary):
            raise RuntimeError("expected one regular file, no skips and no task or entry errors")
    key = args.prefix + "/payload"
    obj = client.get_object(Bucket=args.bucket, Key=key)
    digest = hashlib.sha256()
    with obj["Body"] as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    if obj["ContentLength"] != args.size or digest.hexdigest() != args.sha256:
        raise RuntimeError("S3 payload size or SHA-256 mismatch")
    if client.list_multipart_uploads(Bucket=args.bucket, Prefix=args.prefix + "/").get("Uploads"):
        raise RuntimeError("multipart upload left open")
    mode = "lost reply reconciled" if drop_reply else f"{args.delay}s silent body"
    print(f"verified one Complete, {mode}, one file, no errors, {args.size} bytes and SHA-256")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for name in ("endpoint", "bucket", "prefix", "source", "sha256"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--size", type=int, required=True)
    parser.add_argument("--delay", type=int, default=44)
    parser.add_argument("--direct", action="store_true")
    run(parser.parse_args())
