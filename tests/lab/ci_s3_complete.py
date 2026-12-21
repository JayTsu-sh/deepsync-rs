"""Exercise the locked CLI and real SDK with an isolated, in-memory S3 endpoint."""
import argparse
from contextlib import contextmanager
import hashlib
import logging
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time

import boto3
from moto.server import ThreadedMotoServer

from s3_complete import run
from s3_complete_cleanup import check_cleanup


@contextmanager
def remote_receiver(cli, work, target):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{sock.getsockname()[1]}"
    cert = Path(work) / "receiver.der"
    cmd = [*cli, "serve", "--listen", address, "--tls-cert-out", str(cert), target]
    with subprocess.Popen(cmd, cwd=work, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as process:
        try:
            deadline = time.monotonic() + 10
            while not cert.exists() or not cert.stat().st_size:
                if process.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError("receiver did not publish its TLS certificate")
                time.sleep(0.05)
            yield ["--remote", address, "--tls-server-cert", str(cert)]
            if process.wait(timeout=40):
                raise RuntimeError("receiver failed during slow Complete")
        finally:
            if process.poll() is None:
                process.kill()


def main(binary, clickhouse_port):
    os.environ.update(LAB_S3_ACCESS_KEY="ci-test", LAB_S3_SECRET_KEY="isolated+/ci=only",
                      NO_PROXY="127.0.0.1", S3_IGNORE_SUBDOMAIN_BUCKETNAME="true")
    os.environ.pop("S3_OPERATION_TIMEOUT", None)
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f"{host}:{port}"
        client = boto3.client("s3", endpoint_url="http://" + endpoint, region_name="us-east-1",
                              aws_access_key_id=os.environ["LAB_S3_ACCESS_KEY"],
                              aws_secret_access_key=os.environ["LAB_S3_SECRET_KEY"])
        client.create_bucket(Bucket="slow-complete")
        with tempfile.TemporaryDirectory() as root:
            source = Path(root) / "source"
            source.mkdir()
            payload = source / "payload"
            data = bytes(range(256)) * (12 * 4096)
            payload.write_bytes(data)
            config = Path(root) / "config.toml"
            config.write_text("[sync]\nis_source_reserved = true\n[database]\nenabled = false\n")
            case = argparse.Namespace(binary=binary, config=config, endpoint=endpoint, bucket="slow-complete",
                                      source=str(source), prefix="direct", size=len(data), delay=44,
                                      sha256=hashlib.sha256(data).hexdigest(), direct=True)
            if clickhouse_port:
                check_cleanup(case, client, clickhouse_port)
                return
            run(case)
            case.prefix = "lost-reply"
            run(case, drop_reply=True)
            if payload.read_bytes() != data:
                raise RuntimeError("source changed")
            # 两端的无进度时限独立于 S3 请求时限。只在本次双进程测试中显式配置。
            # Keep the normal session timeout: slow publication must use its file-specific budget.
            case.prefix, case.direct = "remote", False
            run(case, receiver=remote_receiver)
            if payload.read_bytes() != data:
                raise RuntimeError("source changed in remote sync")
    finally:
        server.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("--clickhouse-port", type=int)
    args = parser.parse_args()
    main(args.binary, args.clickhouse_port)
