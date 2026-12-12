"""Exercise the isolated HDFS proxy's TCP and private control interfaces."""
import asyncio
import importlib.util
import json
import re
import socket
import tempfile
import unittest
from contextlib import AsyncExitStack
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "hdfs_client_fault_proxy", Path(__file__).with_name("lab") / "hdfs-client-fault-proxy.py"
)
proxy_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(proxy_module)


class FaultProxyTests(unittest.IsolatedAsyncioTestCase):
    def test_proxy_covers_exactly_the_tunnel_data_routes(self):
        tunnel = Path(__file__).with_name("lab") / "with-hdfs-tunnel.sh"
        forwards = set(re.findall(r"^  (127[.0-9]+:[0-9]+:[.0-9]+:[0-9]+)$", tunnel.read_text(), re.MULTILINE))
        self.assertEqual(forwards, {
            f"{host}:{port}:{address}:{port}" for host, port, address in proxy_module.NODES.values()
        })

    async def test_stall_masks_upstream_close_until_clear(self):
        await self.check_upstream_close(backpressure=False)

    async def test_stall_masks_reset_during_backpressure(self):
        await self.check_upstream_close(backpressure=True)

    async def check_upstream_close(self, *, backpressure):
        close = asyncio.Event()
        received = asyncio.Event()

        async def upstream(reader, writer):
            await reader.readexactly(9)
            writer.write(bytes([0, 90]) + bytes(6) + b"ok")
            await writer.drain()
            if backpressure:
                await reader.readexactly(1)
                received.set()
            await close.wait()
            writer.close()
            await writer.wait_closed()

        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "upstream")
            relay = proxy_module.RunProxy(path)
            async with (
                await asyncio.start_unix_server(upstream, path),
                await asyncio.start_server(lambda r, w: relay.bridge("dn1", r, w), "127.0.0.1", 0) as server,
                asyncio.timeout(5),
            ):
                reader, writer = await asyncio.open_connection(*server.sockets[0].getsockname())
                try:
                    self.assertEqual(await reader.readexactly(2), b"ok")
                    if backpressure:
                        writer.write(b"x" * (8 * 1024 * 1024))
                        await received.wait()
                        await asyncio.sleep(0.05)
                    await relay.command(["stall", "dn1"])
                    close.set()
                    with self.assertRaises(TimeoutError):
                        await asyncio.wait_for(reader.read(1), 0.1)
                    await writer.drain()
                    await relay.command(["clear"])
                    self.assertEqual(await reader.read(), b"")
                finally:
                    close.set()
                    writer.close()
                    await writer.wait_closed()

    async def test_down_and_stall_affect_only_the_selected_connections(self):
        async def upstream(reader, writer):
            try:
                await reader.readexactly(9)
                writer.write(b"\x00\x5a" + b"\0" * 6)
                await writer.drain()
                while data := await reader.read(128):
                    writer.write(data)
                    await writer.drain()
                writer.write(b"closed")
                await writer.drain()
            except ConnectionError:
                pass
            finally:
                writer.close()

        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "upstream")
            control = str(Path(directory) / "control")
            relay = proxy_module.RunProxy(path)
            async with (
                await asyncio.start_unix_server(upstream, path),
                await asyncio.start_unix_server(relay.control, control),
                await asyncio.start_server(lambda r, w: relay.bridge("dn1", r, w), "127.0.0.1", 0) as dn1,
                await asyncio.start_server(lambda r, w: relay.bridge("dn2", r, w), "127.0.0.1", 0) as dn2,
                asyncio.timeout(5),
                AsyncExitStack() as clients,
            ):
                async def command(value):
                    reader, writer = await asyncio.open_unix_connection(control)
                    writer.write(value + b"\n")
                    await writer.drain()
                    reply = json.loads(await reader.readline())
                    writer.close()
                    await writer.wait_closed()
                    return reply

                async def connect(listener):
                    host, port = listener.sockets[0].getsockname()
                    reader, writer = await asyncio.open_connection(host, port, family=socket.AF_INET)
                    clients.callback(writer.close)
                    return reader, writer

                async def echo(reader, writer):
                    writer.write(b"fixture")
                    await writer.drain()
                    self.assertEqual(await reader.readexactly(7), b"fixture")

                first, first_writer = await connect(dn1)
                other, other_writer = await connect(dn2)
                await echo(first, first_writer)
                await echo(other, other_writer)
                self.assertEqual(await command(b"down dn1"), {"ok": True})
                self.assertEqual(await first.read(), b"")
                await echo(other, other_writer)
                self.assertEqual((await command(b"state"))["rejected"], {"dn1": 1})

                self.assertEqual(await command(b"stall dn1"), {"ok": True})
                stalled, stalled_writer = await connect(dn1)
                stalled_writer.write(b"request")
                await stalled_writer.drain()
                with self.assertRaises(TimeoutError):
                    await asyncio.wait_for(stalled.read(1), 0.05)
                self.assertEqual((await command(b"state"))["rejected"], {"dn1": 1})
                await command(b"clear")
                self.assertEqual(await stalled.read(), b"")
                restored, restored_writer = await connect(dn1)
                await echo(restored, restored_writer)
                await echo(other, other_writer)
                self.assertEqual(await command(b"stall dn1"), {"ok": True})
                restored_writer.write(b"silent")
                await restored_writer.drain()
                with self.assertRaises(TimeoutError):
                    await asyncio.wait_for(restored.read(1), 0.1)
                await echo(other, other_writer)
                await command(b"clear")
                self.assertEqual(await restored.read(), b"")
                restored_writer.close()
                await restored_writer.wait_closed()
                restored, restored_writer = await connect(dn1)
                await echo(restored, restored_writer)
                restored_writer.write_eof()
                self.assertEqual(await restored.read(), b"closed")
                for writer in (first_writer, other_writer, stalled_writer, restored_writer):
                    writer.close()
                    await writer.wait_closed()
