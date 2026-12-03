"""Check HDFS TCP routes through the selected SSH session."""

import socket
import struct
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# TCP 无法辨别 active 和 standby，两个 NameNode 路由都必须可达。
MINIMUM_ROUTES = (("NameNode", "8020", 2), ("DataNode", "9866", 2), ("KDC", "88", 1))


def remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError("readiness budget exhausted")
    return seconds


def read_exactly(stream, size, deadline):
    reply = bytearray()
    while len(reply) < size:
        stream.settimeout(remaining(deadline))
        chunk = stream.recv(size - len(reply))
        if not chunk:
            raise ConnectionError("gateway closed SOCKS connection")
        reply.extend(chunk)
    return reply


def check_destination(stream, address, port, deadline):
    # SOCKS4 CONNECT 仅发送 IPv4 地址和端口，不向目标服务发送应用数据。
    request = struct.pack("!BBH4sx", 4, 1, port, socket.inet_aton(address))
    stream.settimeout(remaining(deadline))
    stream.sendall(request)
    if read_exactly(stream, 8, deadline)[:2] != b"\x00\x5a":
        raise ConnectionError("gateway refused the TCP connection")


def check_route(path, endpoint, deadline):
    address, port = endpoint.split(":")
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
            while True:
                stream.settimeout(remaining(deadline))
                try:
                    stream.connect(path)
                    break
                except (FileNotFoundError, ConnectionRefusedError):
                    time.sleep(min(0.05, remaining(deadline)))
            check_destination(stream, address, int(port), deadline)
    except OSError as error:
        return f"HDFS forwarded target {endpoint} unavailable ({error})"
    return None


def main():
    path, budget, *endpoints = sys.argv[1:]
    deadline = time.monotonic() + int(budget)
    # 等待监听和所有目标共用同一个截止时间。
    while not Path(path).is_socket():
        if time.monotonic() >= deadline:
            print("HDFS SSH readiness socket did not appear", file=sys.stderr)
            return 1
        time.sleep(0.05)
    unique_endpoints = dict.fromkeys(endpoints)
    reachable = []
    with ThreadPoolExecutor(max_workers=max(1, len(unique_endpoints))) as pool:
        checks = {
            endpoint: pool.submit(check_route, path, endpoint, deadline)
            for endpoint in unique_endpoints
        }
        for endpoint, check in checks.items():
            if error := check.result():
                print(error, file=sys.stderr)
            else:
                reachable.append(endpoint)

    counts = Counter(endpoint.rsplit(":", 1)[1] for endpoint in reachable)
    ready = True
    for role, port, required in MINIMUM_ROUTES:
        if counts[port] < required:
            print(
                f"HDFS {role} routes: {counts[port]} reachable, need {required}",
                file=sys.stderr,
            )
            ready = False
    if not ready:
        return 1
    for endpoint in reachable:
        print(endpoint)
    return 0


if __name__ == "__main__":
    sys.exit(main())
