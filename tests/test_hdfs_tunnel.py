import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

LAB = Path(__file__).resolve().parent / "lab"
PRIMARY = "10.128.135.164"
BACKUP = "10.128.135.161"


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
        libc = next(
            (
                path
                for path in (
                    Path("/usr/lib/x86_64-linux-gnu/libc.so.6"),
                    Path("/usr/lib64/libc.so.6"),
                    Path("/lib64/libc.so.6"),
                    Path("/lib/x86_64-linux-gnu/libc.so.6"),
                )
                if path.is_file()
            ),
            None,
        )
        if libc is None:
            self.fail("system libc fixture is unavailable")
        nss.symlink_to(libc)
        self.starts = self.root / "starts"
        self.users = self.root / "users"
        self.tickets = self.root / "tickets"
        self.env = {
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "LAB_HDFS_CI_DIR": str(credentials),
            "RUNNER_TEMP": str(self.root),
            "STARTS": str(self.starts),
            "USERS": str(self.users),
            "TICKETS": str(self.tickets),
            "FAULT": "",
        }

        # 只有本地 Unix socket，SSH、宿主机防火墙和远端路由均由夹具模拟。
        self.install("id", "#!/bin/sh\necho 1000\n")
        self.install(
            "kinit",
            f"#!{sys.executable}\n"
            + """
import os
import sys
from pathlib import Path

assert os.environ["KRB5CCNAME"].startswith("MEMORY:")
assert sys.argv[1:3] == ["-k", "-t"]
assert Path(sys.argv[3]).name == "client.keytab"
assert sys.argv[4] == "terrasync-lab-ci@HDFS.INTERNAL"
config = Path(os.environ["KRB5_CONFIG"]).read_text()
kdcs = [line.split("=", 1)[1].strip() for line in config.splitlines() if line.strip().startswith("kdc =")]
assert len(kdcs) == 1
with Path(os.environ["TICKETS"]).open("a") as log:
    print(kdcs[0], file=log)
if kdcs[0] == os.environ["REJECT_KDC"]:
    print("private ticket diagnostic", file=sys.stderr)
    sys.exit(1)
""",
        )
        self.install_firewall((LAB / "hdfs-runner/loopback.nft").read_text())
        self.install(
            "ssh",
            f"#!{sys.executable}\n"
            + """
import os
import socket
import struct
import sys
import time
from pathlib import Path

gateway = sys.argv[-1].split("@")[1]
Path(os.environ["STARTS"]).with_suffix(".pid").write_text(str(os.getpid()))
with Path(os.environ["STARTS"]).open("a") as log:
    print(gateway, file=log)
with Path(os.environ["USERS"]).open("a") as log:
    print(sys.argv[-1].split("@")[0], file=log)
fault = os.environ["FAULT"]
unreachable = set(os.environ.get("UNREACHABLE", "").split())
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
            unavailable = f"{endpoint}:{port}" in unreachable or fault == "both" or (
                fault == "route" and gateway == "10.128.135.164" and endpoint.endswith(".162")
            ) or (
                gateway == "10.128.135.161" and port == 88 and endpoint.endswith(".164")
            )
            reply = bytes([0, 91 if unavailable else 90]) + bytes(6)
            if fault == "fragmented":
                connection.sendall(reply[:1])
                time.sleep(0.01)
                connection.sendall(reply[1:])
            elif fault == "truncated":
                connection.sendall(reply[:2])
            elif fault == "silent" and gateway == "10.128.135.164":
                time.sleep(30)
            else:
                connection.sendall(reply)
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

    def invoke(self, fault="", managed=False, *, certify_kdcs=False, reject_kdc="", after_gateway=None):
        env = dict(self.env, FAULT=fault, REJECT_KDC=reject_kdc)
        wrapper = LAB / "with-hdfs-tunnel.sh"
        if managed:
            # 托管服务只暂存既有的隧道脚本、验收脚本和 common.sh。
            wrapper = shutil.copy2(wrapper, self.root)
            attempt = self.root / "attempt"
            attempt.mkdir(mode=0o700)
            env["LAB_HDFS_MANAGED_DIR"] = str(attempt)
        return subprocess.run(
            [
                str(wrapper),
                *(["--certify-kdcs"] if certify_kdcs else []),
                *(["--after-gateway", after_gateway] if after_gateway else []),
                sys.executable,
                "-c",
                (
                    "import os; from pathlib import Path; print(os.environ['LAB_HDFS_FINGERPRINT']);"
                    "print(Path(os.environ['KRB5_CONFIG']).read_text());"
                    "print(os.environ['LAB_HDFS_BASE_PATH'])"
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
        self.assertEqual(self.users.read_text().splitlines(), ["terrasync-fwd", "terrasync-fwd"])
        self.assertIn("/tmp/terrasync-nightly/terrasync-lab-ci", result.stdout)
        self.assertIn(f"ssh-gateway-{BACKUP}", result.stdout)
        self.assertLess(
            result.stdout.index("127.0.0.161:10088"),
            result.stdout.index("127.0.0.164:10088"),
        )

    def test_recovery_starts_with_the_other_gateway(self):
        result = self.invoke(after_gateway=PRIMARY)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.starts.read_text().splitlines(), [BACKUP])
        self.assertIn(f"ssh-gateway-{BACKUP}", result.stdout)

    def test_primary_with_both_name_node_routes_keeps_primary(self):
        result = self.invoke()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY])
        self.assertLess(
            result.stdout.index("127.0.0.164:10088"),
            result.stdout.index("127.0.0.161:10088"),
        )
        self.assertFalse(self.tickets.exists())

    def test_dual_kdc_certification_uses_independent_tickets(self):
        result = self.invoke(certify_kdcs=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.tickets.read_text().splitlines(), ["127.0.0.164:10088", "127.0.0.161:10088"])
        self.assertIn("primary KDC ticket: passed", result.stderr)
        self.assertIn("replica KDC ticket: passed", result.stderr)
        self.assertIn(f"ssh-gateway-{PRIMARY}", result.stdout)

    def test_primary_ticket_does_not_hide_replica_authentication_failure(self):
        result = self.invoke(certify_kdcs=True, reject_kdc="127.0.0.161:10088")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(self.tickets.read_text().splitlines(), ["127.0.0.164:10088", "127.0.0.161:10088"])
        self.assertIn("primary KDC ticket: passed", result.stderr)
        self.assertIn("replica KDC ticket: failed", result.stderr)
        self.assertNotIn("private ticket diagnostic", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_missing_primary_name_node_route_uses_backup_in_managed_attempt(self):
        result = self.invoke("route", managed=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY, BACKUP])
        self.assertIn(f"ssh-gateway-{BACKUP}", result.stdout)
        self.assertEqual(list((self.root / "attempt").iterdir()), [])

    def test_single_name_node_route_rejects_both_gateways(self):
        self.env["UNREACHABLE"] = "10.30.3.160:8020"
        result = self.invoke()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("NameNode routes: 1 reachable, need 2", result.stderr)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY, BACKUP])
        self.assertEqual(result.stdout, "")

    def test_no_kdc_route_rejects_both_gateways(self):
        self.env["UNREACHABLE"] = "10.30.3.164:88 10.30.3.161:88"
        result = self.invoke()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("KDC routes: 0 reachable, need 1", result.stderr)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY, BACKUP])
        self.assertEqual(result.stdout, "")

    def test_missing_replica_kdc_keeps_primary_gateway_and_primary_kdc_first(self):
        self.env["UNREACHABLE"] = "10.30.3.161:88"
        result = self.invoke()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("forwarded target 10.30.3.161:88 unavailable", result.stderr)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY])
        self.assertIn(f"ssh-gateway-{PRIMARY}", result.stdout)
        self.assertLess(
            result.stdout.index("127.0.0.164:10088"),
            result.stdout.index("127.0.0.161:10088"),
        )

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
                self.assertEqual(list(self.root.glob("deepsync-hdfs-tunnel.*")), [])
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)

    def test_tunnel_exit_during_kdc_selection_prevents_command_start(self):
        # 模拟探测通过后、任务启动前 SSH 退出。
        self.install("grep", """#!/bin/sh
kill -TERM "$(cat "$STARTS.pid")"
sleep 0.15
exec /usr/bin/grep "$@"
""")
        result = self.invoke()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY])

    def test_tunnel_exit_stops_the_running_command_without_restarting_it(self):
        result = subprocess.run(
            [str(LAB / "with-hdfs-tunnel.sh"), sys.executable, "-c",
             ("import os,signal,time,sys; from pathlib import Path; "
             "os.kill(int(Path(sys.argv[1]).read_text()), signal.SIGTERM); "
             "time.sleep(1); print('continued after tunnel loss')"), str(self.starts.with_suffix(".pid"))],
            env=self.env, check=False, capture_output=True, text=True, timeout=5,
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY])

    def test_managed_tunnel_loss_bounds_wait_for_term_resistant_command(self):
        attempt = self.root / "attempt"
        attempt.mkdir(mode=0o700)
        result = subprocess.run(
            [str(LAB / "with-hdfs-tunnel.sh"), sys.executable, "-c",
             ("import os,signal,time,sys; from pathlib import Path; "
              "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
              "os.kill(int(Path(sys.argv[1]).read_text()), signal.SIGTERM); "
              "time.sleep(13); print('ignored termination')"), str(self.starts.with_suffix(".pid"))],
            env=dict(self.env, LAB_HDFS_MANAGED_DIR=str(attempt)),
            check=False, capture_output=True, text=True, timeout=20,
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertEqual(list(attempt.iterdir()), [])

    def test_command_failure_keeps_its_exit_code(self):
        result = subprocess.run(
            [str(LAB / "with-hdfs-tunnel.sh"), "bash", "-c", "exit 23"],
            env=self.env, check=False, capture_output=True, timeout=5,
        )
        self.assertEqual(result.returncode, 23, result.stderr)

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
        result = self.invoke(certify_kdcs=True)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("requires the dual-KDC runner firewall", result.stderr)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY])
        self.assertFalse(self.tickets.exists())

    def test_fragmented_confirmation(self):
        result = self.invoke("fragmented")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY])

    def test_rejected_destination(self):
        result = self.invoke("route")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("gateway refused the TCP connection", result.stderr)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY, BACKUP])

    def test_closed_or_truncated_connection_is_not_ready(self):
        result = self.invoke("truncated")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("gateway closed SOCKS connection", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_silent_destinations_share_one_budget(self):
        started = time.monotonic()
        result = self.invoke("silent")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertLess(time.monotonic() - started, 16)
        self.assertEqual(self.starts.read_text().splitlines(), [PRIMARY, BACKUP])
