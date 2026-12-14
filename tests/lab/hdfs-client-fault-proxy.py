"""Inject faults on the current lab run's HDFS forwards."""
import asyncio
import json
import os
import socket
import struct
import sys
from collections import Counter

NODES = {
    "nn1": ("127.0.0.160", 8020, "10.30.3.160"),
    "nn2": ("127.0.0.162", 8020, "10.30.3.162"),
    "dn1": ("127.0.0.161", 9866, "10.30.3.161"),
    "dn2": ("127.0.0.163", 9866, "10.30.3.163"),
    "dn3": ("127.0.0.164", 9866, "10.30.3.164"),
}
GROUPS = {"namenodes": {"nn1", "nn2"}, "datanodes": {"dn1", "dn2", "dn3"}}


class RunProxy:
    def __init__(self, upstream):
        self.upstream = upstream
        self.connections = {name: {} for name in NODES}
        self.blocked = {}
        self.hits = Counter()

    async def pump(self, stalled, reader, writer, *, to_client):
        while True:
            try:
                data = await reader.read(65536)
            except (OSError, EOFError):
                if to_client and stalled.is_set():
                    return
                raise
            if not data:
                if not stalled.is_set():
                    writer.write_eof()
                return
            if stalled.is_set():
                continue
            try:
                writer.write(data)
                await writer.drain()
            except OSError:
                # 背压期间进入静默后，即使上游断开也继续丢弃客户端数据。
                if to_client or not stalled.is_set():
                    raise

    async def bridge(self, name, reader, writer):
        task = asyncio.current_task()
        stalled = asyncio.Event()
        self.connections[name][task] = stalled
        upstream = None
        pumps = []
        try:
            if mode := self.blocked.get(name):
                self.hits[name] += 1
                if mode == "stall":
                    while await reader.read(65536):
                        pass
                return
            _, port, address = NODES[name]
            async with asyncio.timeout(5):
                response, upstream = await asyncio.open_unix_connection(self.upstream)
                upstream.write(struct.pack("!BBH4sx", 4, 1, port, socket.inet_aton(address)))
                await upstream.drain()
                if (await response.readexactly(8))[:2] != b"\x00\x5a":
                    raise OSError("HDFS forwarding target refused connection")
            pumps = [
                asyncio.create_task(self.pump(stalled, reader, upstream, to_client=False)),
                asyncio.create_task(self.pump(stalled, response, writer, to_client=True)),
            ]
            await asyncio.wait(pumps, return_when=asyncio.FIRST_EXCEPTION)
        except (OSError, EOFError, TimeoutError):
            if stalled.is_set():
                while await reader.read(65536):
                    pass
        finally:
            for pump_task in pumps:
                pump_task.cancel()
            writer.close()
            if upstream is not None:
                upstream.close()
            await asyncio.gather(*pumps, return_exceptions=True)
            del self.connections[name][task]

    async def command(self, request):
        if request == ["state"]:
            return {
                "active": {name: len(tasks) for name, tasks in self.connections.items()},
                "rejected": dict(self.hits),
            }
        if request == ["clear"]:
            tasks = {task for name, mode in self.blocked.items() if mode == "stall"
                     for task in self.connections[name]}
            self.blocked.clear()
        elif len(request) == 2 and request[0] in ("down", "stall"):
            mode, target = request
            names = GROUPS.get(target, {target})
            if names - NODES.keys():
                return {"error": "unknown HDFS target"}
            if mode == "stall":
                # 标志随连接保留，clear 取消旧任务时不会短暂恢复转发。
                for name in names:
                    for stalled in self.connections[name].values():
                        stalled.set()
            self.hits.clear()
            self.blocked.update(dict.fromkeys(names, mode))
            tasks = {task for name in names for task in self.connections[name]} if mode == "down" else set()
            self.hits.update({name: len(self.connections[name]) for name in names})
        else:
            return {"error": "invalid HDFS fault command"}
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        return {"ok": True}

    async def control(self, reader, writer):
        try:
            async with asyncio.timeout(3):
                request = (await reader.readline()).decode("ascii").split()
                writer.write(json.dumps(await self.command(request)).encode() + b"\n")
                await writer.drain()
        except (OSError, ValueError, TimeoutError):
            pass
        finally:
            writer.close()


async def serve(upstream, control):
    proxy = RunProxy(upstream)
    listeners = []
    try:
        for name, (host, port, _) in NODES.items():
            listeners.append(await asyncio.start_server(
                lambda reader, writer, name=name: proxy.bridge(name, reader, writer), host, port
            ))
        # 所有受保护的监听地址均就绪后才开放控制接口。
        listeners.append(await asyncio.start_unix_server(proxy.control, control, limit=256))
        await asyncio.Future()
    finally:
        for listener in listeners:
            listener.close()
        await asyncio.gather(*(server.wait_closed() for server in listeners))


def call(control, command):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(5)
        connection.connect(control)
        connection.sendall(" ".join(command).encode("ascii") + b"\n")
        response = json.loads(connection.makefile("rb").readline(4096))
    if "error" in response:
        raise SystemExit(response["error"])
    print(json.dumps(response))


if __name__ == "__main__":
    if sys.argv[1] == "serve":
        os.umask(0o077)
        asyncio.run(serve(*sys.argv[2:]))
    else:
        call(sys.argv[1], sys.argv[2:])
