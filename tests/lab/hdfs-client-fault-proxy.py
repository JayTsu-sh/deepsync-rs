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


async def pump(reader, writer):
    while data := await reader.read(65536):
        writer.write(data)
        await writer.drain()
    writer.write_eof()


class RunProxy:
    def __init__(self, upstream):
        self.upstream = upstream
        self.connections = {name: set() for name in NODES}
        self.blocked = {}
        self.hits = Counter()

    async def bridge(self, name, reader, writer):
        task = asyncio.current_task()
        self.connections[name].add(task)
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
                asyncio.create_task(pump(reader, upstream)),
                asyncio.create_task(pump(response, writer)),
            ]
            await asyncio.wait(pumps, return_when=asyncio.FIRST_EXCEPTION)
        except (OSError, EOFError, TimeoutError):
            pass
        finally:
            for pump_task in pumps:
                pump_task.cancel()
            writer.close()
            if upstream is not None:
                upstream.close()
            await asyncio.gather(*pumps, return_exceptions=True)
            self.connections[name].discard(task)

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
            self.hits.clear()
            self.blocked.update(dict.fromkeys(names, mode))
            tasks = {task for name in names for task in self.connections[name]}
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
        # The socket appears only after all guarded TCP listeners are ready.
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
