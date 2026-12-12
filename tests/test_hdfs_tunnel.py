import importlib.util
import os
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

LAB = Path(__file__).resolve().parent / "lab"
PRIMARY = "10.128.135.164"
BACKUP = "10.128.135.161"


spec = importlib.util.spec_from_file_location("probe_hdfs_forwards", LAB / "probe-hdfs-forwards.py")
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


class HdfsTunnelTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        credentials = self.root / "credentials"
        credentials.mkdir()
        for name in ("tunnel_key", "known_hosts", "client.keytab"):
            (credentials / name).touch()
        nss = credentials / "pkg/usr/lib/x86_64-linux-gnu/libnss_wrapper.so"
        nss.parent.mkdir(parents=True)
        nss.symlink_to("/usr/lib/x86_64-linux-gnu/libc.so.6")
        self.starts = self.root / "starts"
        self.env = {
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "LAB_HDFS_CI_DIR": str(credentials),
            "RUNNER_TEMP": str(self.root),
            "STARTS": str(self.starts),
            "FAULT": "",
        }

        # 只有本地 Unix socket，SSH、宿主机防火墙和远端路由均由夹具模拟。
        self.install("id", "#!/bin/sh\necho 1000\n")
        self.install_firewall((LAB / "hdfs-runner/loopback.nft").read_text())
        self.install(
            "ssh",
            f"#!{sys.executable}\n"
            + """
import os
import socket
import struct
import sys
from pathlib import Path

gateway = sys.argv[-1].split("@")[1]
with Path(os.environ["STARTS"]).open("a") as log:
    print(gateway, file=log)
fault = os.environ["FAULT"]
if gateway == "10.128.135.164" and fault == "startup":
    sys.exit(255)
with socket.socket(socket.AF_UNIX) as server:
    server.bind(sys.argv[sys.argv.index("-D") + 1])
    server.listen(8)
    while True:
        connection, _ = server.accept()
        with connection:
            request = connection.makefile("rb").read(9)
            port, address = struct.unpack("!H4s", request[2:8])
            endpoint = socket.inet_ntoa(address)
            unavailable = fault == "both" or (
                fault == "route" and gateway == "10.128.135.164" and endpoint.endswith(".162")
            ) or (
                gateway == "10.128.135.161" and port == 88 and endpoint.endswith(".164")
            )
            connection.sendall(bytes([0, 91 if unavailable else 90]) + bytes(6))
""",
        )

    def install_firewall(self, rules):
        self.install(
            "sudo",
            "#!/bin/sh\ncat <<'RULES'\n"
            + rules.replace("reject", "reject with icmp port-unreachable")
            + "RULES\n",
        )

    def install(self, name, source):
        path = self.bin / name
        path.write_text(source)
        path.chmod(0o700)

    def invoke(self, fault="", managed=False):
        env = dict(self.env, FAULT=fault)
        if managed:
            attempt = self.root / "attempt"
            attempt.mkdir(mode=0o700)
            env["LAB_HDFS_MANAGED_DIR"] = str(attempt)
        return subprocess.run(
            [
                str(LAB / "with-hdfs-tunnel.sh"),
                sys.executable,
                "-c",
                (
                    "import os; from pathlib import Path; print(os.environ['LAB_HDFS_FINGERPRINT']);"
                    "print(Path(os.environ['KRB5_CONFIG']).read_text())"
                ),
            ],
            check=False,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )

    def test_primary_start_failure_uses_backup_and_prioritizes_reachable_kdc(self):
        result = self.invoke("startup")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY, BACKUP])
        self.assertIn(f"ssh-gateway-{BACKUP}", result.stdout)
        self.assertLess(
            result.stdout.index("127.0.0.161:10088"),
            result.stdout.index("127.0.0.164:10088"),
        )

    def test_primary_with_both_name_node_routes_keeps_primary(self):
        result = self.invoke()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY])
        self.assertLess(
            result.stdout.index("127.0.0.164:10088"),
            result.stdout.index("127.0.0.161:10088"),
        )

    def test_missing_primary_name_node_route_uses_backup_in_managed_attempt(self):
        result = self.invoke("route", managed=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY, BACKUP])
        self.assertIn(f"ssh-gateway-{BACKUP}", result.stdout)
        self.assertEqual(list((self.root / "attempt").iterdir()), [])

    def test_cancel_fast_exit_reaps_watchdog_and_releases_lock(self):
        lock = self.root / "lock"
        ready = self.root / "ready"
        with subprocess.Popen(
            ["flock", "--no-fork", str(lock), str(LAB / "with-hdfs-tunnel.sh"),
             sys.executable, "-c", "import signal,sys; open(sys.argv[1], 'w').close(); signal.pause()", str(ready)],
            env=self.env, start_new_session=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        ) as process:
            try:
                deadline = time.monotonic() + 5
                while not ready.exists():
                    self.assertIsNone(process.poll())
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(0.02)
                process.terminate()
                self.assertEqual(process.wait(timeout=3), 143)
                subprocess.run(["flock", "-n", str(lock), "true"], check=True)
                self.assertEqual(list(self.root.glob("terrasync-hdfs-tunnel.*")), [])
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)

    def test_no_ready_gateway_never_runs_the_gate(self):
        result = self.invoke("both")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY, BACKUP])
        self.assertEqual(result.stdout, "")

    def test_legacy_firewall_only_allows_the_primary_gateway_and_kdc(self):
        rules = (LAB / "hdfs-runner/loopback.nft").read_text()
        self.install_firewall(
            rules.replace(
                "{ 127.0.0.161, 127.0.0.164 } tcp dport", "127.0.0.164 tcp dport"
            )
        )
        result = self.invoke()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY])
        self.assertIn("127.0.0.164:10088", result.stdout)
        self.assertNotIn("127.0.0.161:10088", result.stdout)


class SocksReadinessTest(unittest.TestCase):
    def verify_exchange(self, reply, error=None):
        received = []
        client, server = socket.socketpair()
        with client, server:
            def serve():
                with server, server.makefile("rb") as request:
                    server.settimeout(1)
                    received.append(request.read(9))
                    for fragment in reply:
                        server.sendall(fragment)
                        time.sleep(0.02)

            responder = threading.Thread(target=serve)
            responder.start()
            stream = client
            deadline = time.monotonic() + 0.5
            if error:
                with self.assertRaisesRegex(ConnectionError, error):
                    probe.check_destination(stream, "10.30.3.161", 88, deadline)
            else:
                probe.check_destination(stream, "10.30.3.161", 88, deadline)
            responder.join(timeout=2)
        self.assertFalse(responder.is_alive())
        self.assertEqual(received, [struct.pack("!BBH4sx", 4, 1, 88, socket.inet_aton("10.30.3.161"))])

    def test_fragmented_confirmation(self):
        self.verify_exchange([b"\x00", b"\x5a" + bytes(6)])

    def test_rejected_destination(self):
        self.verify_exchange([b"\x00\x5b" + bytes(6)], error="refused")

    def test_closed_or_truncated_connection_is_not_ready(self):
        self.verify_exchange([b"\x00\x5a"], error="closed")

    def test_silent_destination_is_bounded(self):
        client, server = socket.socketpair()
        with client, server, self.assertRaises(TimeoutError):
            probe.check_destination(client, "10.30.3.161", 88, time.monotonic() + 0.1)
