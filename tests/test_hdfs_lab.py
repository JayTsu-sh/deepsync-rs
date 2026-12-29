import fcntl
import hashlib
import importlib.util
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

LAB = Path(__file__).resolve().parent / "lab"
RUN_ID = "nightly-hdfs-test"
HDFS_SCOPE = f"nightly-{hashlib.sha256(RUN_ID.encode()).hexdigest()}-e2e"
HDFS_TARGET = {
    "base_path": "/fixtures/deepsync-nightly",
    "authority": "hdfs-ha",
    "routing_fingerprint": "test-route",
}


def load_controller():
    spec = importlib.util.spec_from_file_location("hdfs_lab", LAB / "hdfs_lab.py")
    controller = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(controller)
    return controller


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path, value):
    path.write_text(json.dumps(value), encoding="utf-8")


class FakeManager:
    def __init__(self, unit, lab_lock):
        self.unit = unit
        self.lab_lock = lab_lock
        self.state = {
            "ActiveState": "inactive",
            "LoadState": "loaded",
            "Type": "notify",
            "FileDescriptorStorePreserve": "yes",
            "Job": "",
            "NFileDescriptorStore": "0",
            "ControlGroup": "",
            "InvocationID": "",
        }
        self.commands = []
        self.on_start = None
        self.before_clean = None
        self.lock_stream = None

    def hold_lock(self):
        self.lock_stream = self.lab_lock.open("a+")
        fcntl.flock(self.lock_stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.state["NFileDescriptorStore"] = "1"

    def close(self):
        if self.lock_stream is not None:
            self.lock_stream.close()
            self.lock_stream = None

    def __call__(self, command, *arguments, required=True, deadline=None):
        if command == "show":
            if arguments[0] != self.unit:
                raise AssertionError(arguments)
            properties = "\n".join(
                f"{key}={value}" for key, value in self.state.items()
            )
            return subprocess.CompletedProcess((command, *arguments), 0, properties, "")

        expected = {
            "start": ("--no-block", self.unit),
            "stop": ("--no-block", self.unit),
            "reset-failed": (self.unit,),
            "clean": ("--what=fdstore", self.unit),
        }
        if arguments != expected.get(command):
            raise AssertionError((command, arguments))
        self.commands.append(command)
        if command == "start" and self.on_start is not None:
            self.on_start()
        if command == "reset-failed":
            self.state["ActiveState"] = "inactive"
        if command == "clean":
            if self.before_clean is not None:
                self.before_clean()
            self.close()
            self.state["NFileDescriptorStore"] = "0"
        return subprocess.CompletedProcess((command, *arguments), 0, "", "")


class HdfsLabTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.controller = load_controller()
        self.systemctl = self.controller.systemctl
        self.state = self.root / "state"
        self.attempt = self.state / RUN_ID
        self.work = self.attempt / "work"
        self.scratch_root = self.root / "scratch"
        self.scratch = self.scratch_root / RUN_ID
        self.output = self.root / "output"
        self.certification = self.output / f"{RUN_ID}-hdfs.json"
        self.diagnostics = self.output / f"{RUN_ID}-hdfs-cleanup.json"
        self.lab_lock = self.root / "lab.lock"
        self.cgroup_root = self.root / "cgroup"
        unit = self.controller.unit(RUN_ID)
        self.group = f"/lab.slice/{unit}"
        self.events = self.cgroup_root / self.group.lstrip("/") / "cgroup.events"
        self.manager = FakeManager(unit, self.lab_lock)
        self.addCleanup(self.manager.close)
        self.candidate = {
            "deepsync_candidate": "a" * 40,
            "data_mover_candidate": "b" * 40,
        }

        self.now = 1000
        clock = SimpleNamespace(
            time=lambda: self.now, monotonic=lambda: self.now, sleep=self.advance
        )
        self.enterContext(
            patch.multiple(
                self.controller,
                STATE=self.state,
                SCRATCH=self.scratch_root,
                INSTALL=LAB,
                LAB_LOCK=self.lab_lock,
                CGROUP=self.cgroup_root,
                BOOT="current-boot",
                systemctl=self.manager,
                service_commands=self.service_commands,
                source_identity=lambda: self.candidate,
                time=clock,
            )
        )
        self.target = self.root / "target"
        for binary in self.controller.RELEASE_BINARIES:
            path = self.target / "release" / binary
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("#!/bin/sh\nexit 99\n", encoding="utf-8")
            path.chmod(0o700)
        self.receipt = self.target / self.controller.BUILD_RECEIPT
        self.enterContext(
            patch.dict(os.environ, {"CARGO_TARGET_DIR": str(self.target)})
        )
        self.write_build_receipt()
        self.addCleanup(os.umask, os.umask(0o077))
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            self.addCleanup(signal.signal, sig, signal.getsignal(sig))

    def advance(self, seconds):
        self.now += seconds

    def cli(self, *arguments):
        with patch.object(sys, "argv", ["hdfs_lab.py", *arguments]):
            return self.controller.main()

    def reconcile(self, *options):
        return self.cli("reconcile", RUN_ID, "--output", str(self.output), *options)

    def record(self):
        return read_json(self.attempt / "state.json")

    def write_build_receipt(self):
        artifacts = [
            self.cargo_artifact(self.target / "release" / binary)
            for binary in self.controller.RELEASE_BINARIES
        ]
        with patch.object(
            self.controller.subprocess, "run", side_effect=artifacts
        ) as cargo:
            self.assertEqual(self.cli("build"), 0)
        self.assertEqual(cargo.call_count, 2)

    @staticmethod
    def cargo_artifact(path):
        return subprocess.CompletedProcess(
            "cargo",
            0,
            json.dumps({"reason": "compiler-artifact", "executable": str(path)}),
        )

    def worker_state(self, *, populated, active="active", **changes):
        record = self.record()
        record.update(invocation="invocation-1", cgroup=self.group, **changes)
        write_json(self.attempt / "state.json", record)
        self.manager.state.update(
            ActiveState=active,
            ControlGroup=self.group,
            InvocationID=record["invocation"],
        )
        self.set_population(populated)

    def set_population(self, populated):
        self.events.parent.mkdir(parents=True, exist_ok=True)
        self.events.write_text(
            f"populated {int(populated)}\nfrozen 0\n", encoding="utf-8"
        )

    def write_hdfs_cleanup(self, status):
        write_json(
            self.work / "hdfs-cleanup.json",
            {
                "schema_version": 1,
                "run_id": RUN_ID,
                "status": status,
                "scope": HDFS_SCOPE,
                "target": HDFS_TARGET,
            },
        )

    def finish_worker(self, *, test="passed", hdfs="passed"):
        self.worker_state(
            populated=False,
            active="inactive",
            execution_started=self.record().get("execution_started", self.now),
            test=test,
            stage="hdfs_gate",
            service_exit={
                "service_result": "success",
                "exit_code": "exited",
                "exit_status": "0",
            },
        )
        record = self.record()
        self.write_hdfs_cleanup(hdfs)
        matrix = read_json(LAB / "evidence-matrix.json")
        gate = {
            "schema_version": 1,
            "run_id": RUN_ID,
            "deepsync_candidate": record["deepsync_candidate"],
            "data_mover_candidate": record["data_mover_candidate"],
            "gates": dict.fromkeys(matrix["required_gates"], "pass"),
            "remote_role_isolation": matrix["required_role_isolation"],
            "cleanup": {"hdfs": "passed"},
            "payload_sha256": hashlib.sha256(
                f"deepsync-hdfs-{RUN_ID}\n".encode()
            ).hexdigest(),
        }
        write_json(self.work / "gate-report.json", gate)
        return gate

    def assert_withheld(self):
        diagnostic = read_json(self.diagnostics)
        self.assertEqual(diagnostic["local_cleanup"], "passed")
        self.assertEqual(diagnostic["certification"], "withheld")
        self.assertFalse(self.certification.exists())
        return diagnostic

    def service_commands(self, run_id, check_cancelled=lambda: None):
        check_cancelled()
        return [
            [
                [
                    "/usr/bin/python3",
                    [
                        "/usr/bin/python3",
                        "-E",
                        "-s",
                        "-B",
                        str(LAB / "hdfs_lab.py"),
                        operation,
                        run_id,
                    ],
                    False,
                ]
            ]
            for operation in ("worker", "worker-exit")
        ]

    def test_run_rejects_additional_service_command_before_staging(self):
        commands = self.service_commands(RUN_ID)
        commands[1].insert(0, ["/usr/bin/true", ["/usr/bin/true"], False])
        with (
            patch.object(self.controller, "service_commands", return_value=commands),
            self.assertRaisesRegex(RuntimeError, "incompatible"),
        ):
            self.controller.run(RUN_ID, self.output)
        self.assertFalse(self.attempt.exists())
        diagnostic = read_json(self.diagnostics)
        self.assertEqual(diagnostic["stage"], "admission_preflight")
        self.assertEqual(diagnostic["reason"], "incompatible_service_commands")
        self.assertEqual(diagnostic["test"], "failed")
        self.assertEqual(diagnostic["hdfs_cleanup"], "not_attempted")
        self.assertEqual(diagnostic["certification"], "withheld")
        self.assertFalse(self.certification.exists())

    def test_cancel_during_preflight_keeps_diagnostic_without_admission(self):
        def interrupt(_run_id):
            signal.raise_signal(signal.SIGTERM)
            return self.manager.state

        with (
            patch.object(self.controller, "unit_state", side_effect=interrupt),
            patch.object(self.controller, "service_commands") as commands,
        ):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 143)
            commands.assert_not_called()
        self.assertFalse(self.attempt.exists())
        self.assertEqual(self.manager.commands, [])
        diagnostic = read_json(self.diagnostics)
        self.assertEqual(diagnostic["stage"], "admission_preflight")
        self.assertEqual(diagnostic["test"], "cancelled")
        self.assertEqual(diagnostic["hdfs_cleanup"], "not_attempted")

    def test_reconcile_reports_cancelled_launcher_without_attempt_record(self):
        self.assertEqual(self.reconcile("--cancel"), 1)
        self.assertEqual(read_json(self.diagnostics)["test"], "cancelled")
        self.assertEqual(read_json(self.diagnostics)["hdfs_cleanup"], "not_attempted")
        self.assertFalse(self.attempt.exists())

    def test_running_attempt_is_only_observed_by_a_same_id_caller(self):
        self.controller.claim(RUN_ID)
        self.worker_state(populated=True, test="running")
        original = self.record()
        self.advance(10)

        def cancel_observer(seconds):
            self.advance(seconds)
            signal.raise_signal(signal.SIGTERM)

        with patch.object(self.controller.time, "sleep", side_effect=cancel_observer):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.record(), original)
        self.assertEqual(read_json(self.diagnostics), original)
        self.assertEqual(self.manager.commands, [])
        self.assertFalse(self.certification.exists())

    def test_run_requires_build_receipt_before_staging(self):
        self.receipt.unlink()
        self.manager.on_start = self.finish_worker
        with self.assertRaisesRegex(RuntimeError, "build receipt"):
            self.controller.run(RUN_ID, self.output)
        self.assertFalse(self.attempt.exists())
        self.assertEqual(self.manager.commands, [])
        self.assertEqual(read_json(self.diagnostics)["stage"], "staging")

    def test_run_rejects_receipt_from_another_checkout(self):
        self.candidate["deepsync_candidate"] = "c" * 40
        with self.assertRaisesRegex(RuntimeError, "another checkout"):
            self.controller.run(RUN_ID, self.output)
        self.assertFalse(self.attempt.exists())
        self.assertEqual(self.manager.commands, [])

    def test_run_rejects_changed_binary_and_removes_staged_files(self):
        (self.target / "release/deepsync").write_bytes(b"other compilation")
        with self.assertRaisesRegex(RuntimeError, "staged deepsync"):
            self.controller.run(RUN_ID, self.output)
        self.assertFalse(self.attempt.exists())
        self.assertEqual(self.manager.commands, [])

    def test_build_does_not_leave_receipt_after_failed_rebuild(self):
        with (
            patch.object(
                self.controller.subprocess,
                "run",
                side_effect=subprocess.CalledProcessError(1, "cargo"),
            ),
            self.assertRaises(subprocess.CalledProcessError),
        ):
            self.cli("build")
        self.assertFalse(self.receipt.exists())

    def test_build_rejects_cargo_output_in_another_target_layout(self):
        artifact = self.cargo_artifact(
            self.target / "x86_64-unknown-linux-gnu/release/deepsync"
        )
        with (
            patch.object(self.controller.subprocess, "run", return_value=artifact),
            self.assertRaisesRegex(RuntimeError, "expected host executable"),
        ):
            self.cli("build")
        self.assertTrue((self.target / "release/deepsync").exists())
        self.assertFalse(self.receipt.exists())

    def test_observer_does_not_reexport_a_certification_without_build_proof(self):
        self.manager.on_start = self.finish_worker
        self.assertEqual(self.controller.run(RUN_ID, self.output), 0)
        record = self.record()
        record.pop("binary_sha256")
        write_json(self.attempt / "state.json", record)

        self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertFalse(self.certification.exists())
        self.assertEqual(self.record(), record)
        diagnostic = self.assert_withheld()
        self.assertEqual(
            diagnostic["certification_reason"], "build_provenance_unavailable"
        )

    def test_same_run_invokes_once_after_start_response_is_lost(self):
        def start():
            self.worker_state(populated=True, test="running")
            raise subprocess.TimeoutExpired("systemctl start", 8)

        def finish_after_observation(seconds):
            self.advance(seconds)
            self.finish_worker()

        self.manager.on_start = start
        with patch.object(
            self.controller.time, "sleep", side_effect=finish_after_observation
        ) as wait:
            self.assertEqual(self.controller.run(RUN_ID, self.output), 0)
            wait.assert_called_once()
        published = read_json(self.certification)
        self.certification.unlink()
        self.assertEqual(self.controller.run(RUN_ID, self.output), 0)
        self.assertEqual(self.manager.commands, ["start"])
        self.assertEqual(read_json(self.certification), published)
        self.assertEqual(self.record()["invocation"], "invocation-1")
        self.assertFalse(self.work.exists())

    def prepare_worker(self):
        self.controller.claim(RUN_ID)
        read_text = Path.read_text

        def read_cgroup(path, *args, **kwargs):
            if path == Path("/proc/self/cgroup"):
                return f"0::{self.group}\n"
            return read_text(path, *args, **kwargs)

        self.enterContext(patch.object(Path, "read_text", read_cgroup))
        self.enterContext(patch.dict(sys.modules, {"hdfs_lab_clickhouse": SimpleNamespace(start=None)}))
        self.enterContext(patch.dict(os.environ, {"INVOCATION_ID": "invocation-1"}))

    def test_worker_refuses_second_invocation_for_claimed_run(self):
        self.prepare_worker()
        with patch.object(self.controller, "receive_lab_lock", return_value=False) as acquire:
            self.assertEqual(self.cli("worker", RUN_ID), 143)
            with patch.dict(os.environ, {"INVOCATION_ID": "invocation-2"}):
                self.assertEqual(self.cli("worker", RUN_ID), 1)
            acquire.assert_called_once()
        self.assertEqual(self.record()["invocation"], "invocation-1")

    def during_next_state_read(self, action):
        read_text = Path.read_text
        pending = True

        def read(path, *args, **kwargs):
            nonlocal pending
            if not pending or path != self.attempt / "state.json":
                return read_text(path, *args, **kwargs)
            pending = False
            # 先打开旧文件，再让启动器原子替换路径，保留真实的旧描述符。
            with path.open("r", *args, **kwargs) as stream:
                action()
                return stream.read()

        self.enterContext(patch.object(Path, "read_text", read))

    def test_queued_worker_survives_heartbeats_during_a_stalled_read(self):
        self.prepare_worker()
        self.manager.state.update(ActiveState="activating", Job="1")
        owner = self.enterContext(self.lab_lock.open("a+"))
        fcntl.flock(owner, fcntl.LOCK_EX)
        origin = self.now

        def heartbeats():
            with ThreadPoolExecutor(max_workers=1) as launcher:
                for _ in range(19):
                    self.advance(5)
                    launcher.submit(self.controller.reconcile, RUN_ID, launcher=True).result(timeout=3)

        def abandon():
            # 停止续租，下一次慢读跨过真实过期点，恰好有锁可取。
            self.assertEqual(self.now, origin + 95)
            self.assertEqual(self.record()["lease"], self.now)
            self.advance(91)
            fcntl.flock(owner, fcntl.LOCK_UN)

        reads = iter((heartbeats, abandon))

        def wait(seconds):
            self.during_next_state_read(next(reads))

        with (
            patch.object(self.controller.time, "sleep", side_effect=wait),
            patch.object(self.controller.ctypes, "CDLL") as notify,
        ):
            self.assertEqual(self.cli("worker", RUN_ID), 143)
            notify.assert_not_called()
        self.assertEqual(self.now, origin + 186)
        self.assertEqual(self.record()["test"], "cancelled")

    def test_signal_during_worker_read_stops_before_lock_handoff(self):
        self.prepare_worker()
        owner = self.enterContext(self.lab_lock.open("a+"))
        fcntl.flock(owner, fcntl.LOCK_EX)

        def interrupt():
            signal.raise_signal(signal.SIGTERM)
            fcntl.flock(owner, fcntl.LOCK_UN)

        def wait(seconds):
            self.during_next_state_read(interrupt)
            self.advance(seconds)

        with (
            patch.object(self.controller.time, "sleep", side_effect=wait),
            patch.object(self.controller.ctypes, "CDLL") as notify,
        ):
            self.assertEqual(self.cli("worker", RUN_ID), 143)
            notify.assert_not_called()
        self.assertEqual(self.record()["test"], "cancelled")

    def test_ready_uses_the_admitted_snapshot_without_a_second_slow_read(self):
        self.prepare_worker()
        self.manager.state["NFileDescriptorStore"] = "1"
        origin = self.now
        read = self.controller.read_json

        def slow_read(path):
            if lib.sd_notify_barrier.called and not lib.sd_notify.called:
                self.advance(46)
            return read(path)

        def ready(*args):
            self.assertLessEqual(self.now - origin, 90)
            signal.raise_signal(signal.SIGTERM)
            return 1

        with (
            patch.object(self.controller.ctypes, "CDLL") as library,
            patch.object(self.controller, "read_json", side_effect=slow_read),
        ):
            lib = library.return_value
            lib.sd_pid_notify_with_fds.return_value = lib.sd_notify_barrier.return_value = 1
            lib.sd_notify.side_effect = ready
            self.assertEqual(self.cli("worker", RUN_ID), 143)
            lib.sd_notify.assert_called_once_with(0, b"READY=1")
        self.assertEqual(self.record()["execution_started"], origin + 46)

    def check_ready_handoff_timeout(self, barrier_delay):
        with patch.object(self.controller, "STARTUP_LIMIT", 5):
            self.prepare_worker()
        self.manager.state["NFileDescriptorStore"] = "1"

        def barrier(*args):
            self.advance(barrier_delay)
            return 1

        def notify(*args):
            self.advance(1)
            return 1

        with patch.object(self.controller.ctypes, "CDLL") as library:
            lib = library.return_value
            lib.sd_pid_notify_with_fds.return_value = 1
            lib.sd_notify_barrier.side_effect = barrier
            lib.sd_notify.side_effect = notify
            result = self.cli("worker", RUN_ID)
            self.assertEqual(lib.sd_notify.call_count, int(barrier_delay < 5))
        self.assertIsNone(self.record().get("execution_started"))
        self.assertEqual(result, 143)
        self.assertFalse(self.scratch.exists())

    def test_fdstore_confirmation_at_startup_deadline_prevents_ready(self):
        self.check_ready_handoff_timeout(5)

    def test_ready_send_crossing_startup_deadline_prevents_execution(self):
        self.check_ready_handoff_timeout(4)

    def prepare_gate(self):
        self.prepare_worker()
        self.manager.state.update(ActiveState="active")
        self.scratch_root.mkdir(mode=0o700)
        (self.root / "clickhouse.sha256").write_text("approved")
        (self.root / "evidence-matrix.json").write_bytes((LAB / "evidence-matrix.json").read_bytes())
        binary = Mock()
        binary.stat.return_value = SimpleNamespace(st_uid=0, st_mode=0o755)
        server = Mock()
        server.poll.return_value = None
        self.enterContext(patch.object(self.controller, "receive_lab_lock", return_value=True))
        self.enterContext(patch.object(Path, "is_mount", return_value=True))
        self.enterContext(patch.multiple(
            self.controller, HERE=self.root, CLICKHOUSE=binary, sha256=lambda _: "approved"
        ))
        self.enterContext(patch.object(
            sys.modules["hdfs_lab_clickhouse"], "start", return_value=(server, {})
        ))
        return self.enterContext(patch.object(self.controller.subprocess, "Popen"))

    def use_clickhouse_fixture(self):
        spec = importlib.util.spec_from_file_location(
            "fixture", LAB / "hdfs_lab_clickhouse.py"
        )
        fixture = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(fixture)
        self.controller.CLICKHOUSE.resolve.return_value = self.root / "clickhouse"
        sys.modules["hdfs_lab_clickhouse"].start = fixture.start
        return fixture

    def check_queued_heartbeat_during_spawn(self, *, clickhouse):
        other = "nightly-hdfs-queued"
        origin = self.now
        self.controller.claim(other)
        self.controller.note(other, invocation="queued", stage="lab_lock", test="running")
        manager = FakeManager(self.controller.unit(other), self.lab_lock)
        manager.state.update(ActiveState="activating", Job="1")
        popen = self.prepare_gate()
        if clickhouse:
            fixture = self.use_clickhouse_fixture()
            fixture.time = self.controller.time
            fixture._bootstrap = Mock()
        child = popen.return_value
        child.poll.return_value = child.returncode = 0
        heartbeat = None

        def spawn(*args, **kwargs):
            nonlocal heartbeat
            self.advance(5)
            heartbeat = pool.submit(self.controller.reconcile, other, launcher=True)
            try:
                heartbeat.result(timeout=3)
            finally:
                # 创建子进程共耗时 91 秒。另一轮只要能在第 5 秒续租，就仍在有效期内。
                self.advance(86)
            return child

        popen.side_effect = spawn
        with (
            ThreadPoolExecutor(max_workers=1) as pool,
            patch.object(self.controller, "systemctl", manager),
        ):
            self.assertEqual(self.cli("worker", RUN_ID), 143)
            popen.assert_called_once()
            self.assertEqual(heartbeat.result(timeout=3)["lease"], origin + 5)
            record = self.controller.reconcile(other, launcher=True)
        self.assertEqual(record["admission"], "open")
        self.assertEqual(record["lease"], origin + 91)
        self.assertEqual(manager.commands, [])

    def test_queued_heartbeat_during_gate_spawn(self):
        self.check_queued_heartbeat_during_spawn(clickhouse=False)

    def test_queued_heartbeat_during_clickhouse_spawn(self):
        self.check_queued_heartbeat_during_spawn(clickhouse=True)

    def check_launch_race(self, *, clickhouse, point):
        popen = self.prepare_gate()
        child = popen.return_value
        order = []
        pool = self.enterContext(ThreadPoolExecutor(max_workers=1))
        contended = threading.Event()

        def cancel():
            # 旧实现没有持锁，取消能在旧状态文件打开后、读取前提交。
            with (self.state / f".attempt-{RUN_ID}.lock").open("a+") as other:
                try:
                    fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    contended.set()
            self.controller.reconcile(RUN_ID, cancelled=lambda: True)
            order.append("closed")
            contended.set()

        def compete():
            nonlocal future
            future = pool.submit(cancel)
            self.assertTrue(contended.wait(timeout=3))

        future = None

        def arm():
            if point == "before_read":
                compete()
            elif point == "during_read":
                self.during_next_state_read(compete)

        def spawn(*args, **kwargs):
            if point == "during_spawn":
                compete()
            order.append("spawn-" + self.record()["admission"])
            return child

        popen.side_effect = spawn
        if clickhouse:
            fixture = self.use_clickhouse_fixture()
            configure = fixture._configure
            bootstrap = fixture._bootstrap

            def prepare(*args):
                config = configure(*args)
                arm()
                return config

            def after_spawn(*args):
                future.result(timeout=3)
                return bootstrap(*args)

            self.enterContext(patch.object(fixture, "_configure", prepare))
            self.enterContext(patch.object(fixture, "_bootstrap", after_spawn))
        else:
            original = Path.open

            def open_log(path, *args, **kwargs):
                stream = original(path, *args, **kwargs)
                if path.name == "gate.log":
                    arm()
                return stream

            def poll():
                future.result(timeout=3)
                child.returncode = -15 if child.terminate.called else None
                return child.returncode

            child.poll.side_effect = poll
            self.enterContext(patch.object(Path, "open", open_log))

        self.assertEqual(self.cli("worker", RUN_ID), 143)
        future.result(timeout=3)
        cancel_first = point == "before_read"
        self.assertEqual(order, ["closed"] if cancel_first else ["spawn-open", "closed"])
        self.assertEqual(child.terminate.call_count, int(not cancel_first))
        self.assertTrue(self.record()["cancel_requested"])
        self.assertEqual(self.record()["test"], "cancelled")
        self.worker_state(populated=False, active="failed")
        self.assertEqual(self.cli("sweep"), 0)
        self.assertEqual(self.reconcile("--cancel"), 0)
        self.assert_withheld()
        self.assertEqual(popen.call_count, int(not cancel_first))

    def test_gate_cancel_during_final_read_serializes_with_spawn(self):
        self.check_launch_race(clickhouse=False, point="during_read")

    def test_clickhouse_cancel_during_final_read_serializes_with_spawn(self):
        self.check_launch_race(clickhouse=True, point="during_read")

    def test_gate_cancel_before_final_read_prevents_spawn(self):
        self.check_launch_race(clickhouse=False, point="before_read")

    def test_clickhouse_cancel_before_final_read_prevents_spawn(self):
        self.check_launch_race(clickhouse=True, point="before_read")

    def test_gate_cancel_during_spawn_waits_for_dispatch(self):
        self.check_launch_race(clickhouse=False, point="during_spawn")

    def test_clickhouse_cancel_during_spawn_waits_for_dispatch(self):
        self.check_launch_race(clickhouse=True, point="during_spawn")

    def check_spawn_failure(self, *, clickhouse):
        popen = self.prepare_gate()
        if clickhouse:
            self.use_clickhouse_fixture()
        popen.side_effect = PermissionError("fixture")
        self.assertEqual(self.cli("worker", RUN_ID), 1)
        self.assertEqual(self.record()["reason"], "PermissionError")
        self.worker_state(populated=False, active="failed")
        self.assertEqual(self.reconcile(), 0)
        self.assertEqual(self.assert_withheld()["test"], "failed")
        popen.assert_called_once()

    def test_gate_spawn_failure_releases_attempt_lock(self):
        self.check_spawn_failure(clickhouse=False)

    def test_clickhouse_spawn_failure_releases_attempt_lock(self):
        self.check_spawn_failure(clickhouse=True)

    def test_clickhouse_lock_wait_counts_towards_setup_timeout(self):
        popen = self.prepare_gate()
        fixture = self.use_clickhouse_fixture()
        flock = fcntl.flock

        def delay_after_config(fd, operation):
            if (self.scratch / "clickhouse/config/config.xml").exists():
                self.advance(21)
            return flock(fd, operation)

        with (
            patch.object(fixture, "time", self.controller.time),
            patch.object(fcntl, "flock", side_effect=delay_after_config),
        ):
            self.assertEqual(self.cli("worker", RUN_ID), 1)
        self.assertEqual(self.record()["reason"], "StartupTimeout")
        popen.assert_not_called()

    def check_contended_clickhouse(self, *, cancel):
        popen = self.prepare_gate()
        fixture = self.use_clickhouse_fixture()
        clock = self.controller.time
        waited = threading.Event()

        def tick(seconds):
            self.advance(seconds)
            waited.set()

        def cancelled():
            return cancel and waited.is_set()

        with (
            patch.object(fixture, "time", clock),
            patch.object(clock, "sleep", side_effect=tick),
            ThreadPoolExecutor(max_workers=1) as pool,
            self.controller.locked(RUN_ID),
        ):
            # 竞争者一直持锁。初始化必须在释放本轮锁之前返回。
            future = pool.submit(
                fixture.start, self.root / "db", Path(sys.executable), cancelled,
                spawn_lock=lambda on_busy: self.controller.locked(RUN_ID, on_busy),
            )
            with self.assertRaises(fixture.StartupCancelled if cancel else fixture.StartupTimeout):
                future.result(timeout=3)
        popen.assert_not_called()
        self.assertAlmostEqual(self.now, 1000.1 if cancel else 1020)

    def test_clickhouse_times_out_while_attempt_is_still_locked(self):
        self.check_contended_clickhouse(cancel=False)

    def test_clickhouse_cancels_while_attempt_is_still_locked(self):
        self.check_contended_clickhouse(cancel=True)

    def test_expiry_during_gate_stage_commit_prevents_spawn(self):
        popen = self.prepare_gate()
        popen.return_value.poll.return_value = popen.return_value.returncode = 0
        self.advance(89)
        with self.delay_state_commit(lambda data: data.get("stage") == "hdfs_gate"):
            self.assertEqual(self.cli("worker", RUN_ID), 143)
        popen.assert_not_called()
        self.assertEqual(self.record()["test"], "cancelled")

    def test_gate_survives_renewal_while_reading_at_lease_boundary(self):
        gate = self.prepare_gate().return_value
        gate.poll.return_value = None
        origin = self.now

        def renew():
            self.controller.reconcile(RUN_ID, launcher=True)
            self.advance(0.02)

        def tick(seconds):
            if self.now == origin:
                self.advance(89.99)
                self.during_next_state_read(renew)
            else:
                gate.returncode = -15 if gate.terminate.called else 0
                gate.poll.return_value = gate.returncode

        with patch.object(self.controller.time, "sleep", side_effect=tick):
            self.assertEqual(self.cli("worker", RUN_ID), 0)
            gate.terminate.assert_not_called()
        self.assertAlmostEqual(self.now - self.record()["lease"], 0.02)
        self.assertEqual(self.record()["test"], "passed")

    def test_expired_lease_while_queued_stops_worker_before_next_sweep(self):
        self.prepare_worker()
        owner = self.enterContext(self.lab_lock.open("a+"))
        fcntl.flock(owner, fcntl.LOCK_EX)

        def abandon_launcher(seconds):
            # 先正常续租超过原等待上限，然后停止续租。清理器尚未运行。
            self.advance(60)
            if self.now <= 1180:
                self.controller.note(RUN_ID, lease=self.now)
            else:
                self.advance(35)
                fcntl.flock(owner, fcntl.LOCK_UN)

        with (
            patch.object(self.controller.time, "sleep", side_effect=abandon_launcher),
            patch.object(self.controller.ctypes, "CDLL") as notify,
        ):
            self.assertEqual(self.cli("worker", RUN_ID), 143)
            notify.assert_not_called()
        self.assertEqual(self.now, 1275)
        self.assertEqual(self.record()["test"], "cancelled")
        self.assertEqual(self.record()["stage"], "lab_lock")
        self.assertFalse(self.scratch.exists())

    def test_sweep_defers_only_busy_attempt_and_retries_it_after_unlock(self):
        self.controller.claim(RUN_ID)
        self.finish_worker()
        abandoned = self.state / "zzz-unpublished"
        abandoned.mkdir()
        with ThreadPoolExecutor(max_workers=1) as pool, self.controller.locked(RUN_ID):
            self.assertEqual(pool.submit(self.cli, "sweep").result(timeout=3), 0)
            self.assertFalse(abandoned.exists())
            self.assertTrue(self.work.exists())
        self.assertEqual(self.cli("sweep"), 0)
        self.assertFalse(self.work.exists())
        self.assertEqual(self.record()["certification"], "ready")

    def test_registry_named_attempt_is_independent_of_other_ids_and_files(self):
        self.state.mkdir(mode=0o700)
        with (self.state / "registry.lock").open("a+") as unrelated:
            fcntl.flock(unrelated, fcntl.LOCK_EX)
            with self.controller.locked("registry", self.fail):
                with self.controller.locked(RUN_ID, self.fail):
                    pass

    def test_sweep_recovers_abandoned_caller_after_lease_expires(self):
        self.controller.claim(RUN_ID)
        self.worker_state(populated=True, test="running")

        self.assertEqual(self.cli("sweep"), 0)
        self.assertEqual(self.record()["admission"], "open")
        self.assertEqual(self.manager.commands, [])

        self.advance(self.controller.LEASE + 1)
        self.assertEqual(self.cli("sweep"), 0)
        self.assertEqual(self.record()["admission"], "closed")
        self.assertTrue(self.record()["cancel_requested"])
        self.assertEqual(self.manager.commands, ["stop"])
        self.assertTrue(self.work.is_dir())

        self.manager.state["ActiveState"] = "inactive"
        self.set_population(False)
        self.assertEqual(self.cli("sweep"), 0)
        self.assertEqual(self.reconcile(), 0)
        self.assertEqual(self.assert_withheld()["test"], "cancelled")
        self.assertFalse(self.work.exists())

    def test_sweep_recovers_previous_boot_without_waiting_for_current_lease(self):
        with patch.object(self.controller, "BOOT", "previous-boot"):
            self.controller.claim(RUN_ID)
            self.worker_state(populated=True, test="running")
        self.events.unlink()
        self.manager.state.update(
            ActiveState="inactive", ControlGroup="", InvocationID=""
        )
        self.scratch.mkdir(parents=True)
        unrelated = self.scratch_root / "another-attempt"
        unrelated.mkdir()

        self.assertEqual(self.cli("sweep"), 0)
        self.assertEqual(self.reconcile(), 0)
        diagnostic = self.assert_withheld()
        self.assertEqual(diagnostic["boot_id"], "previous-boot")
        self.assertEqual(diagnostic["test"], "cancelled")
        self.assertEqual(self.manager.commands, [])
        self.assertFalse(self.work.exists())
        self.assertFalse(self.scratch.exists())
        self.assertTrue(unrelated.is_dir())

    def test_worker_queues_once_and_retains_lock_until_manager_cleanup(self):
        # 等过原 120 秒窗口，再让第二个等待者在 worker 仍持锁时加入。
        self.controller.claim(RUN_ID)
        owner = self.enterContext(self.lab_lock.open("a+"))
        contender = self.enterContext(self.lab_lock.open("a+"))
        fcntl.flock(owner, fcntl.LOCK_EX)
        started = self.now

        def release_after_wait(seconds):
            self.advance(seconds)
            if self.now - started >= 183:
                fcntl.flock(owner, fcntl.LOCK_UN)

        def assert_busy():
            with self.assertRaises(BlockingIOError):
                fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)

        # 临时通知套接字模拟管理器，用真实 libsystemd 和内核传递同一把锁。
        notify = self.enterContext(socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM))
        notify.bind(str(self.root / "notify"))
        notify.settimeout(4)

        def retain_lock():
            message, fds, _, _ = socket.recv_fds(notify, 1024, 1)
            self.manager.lock_stream = os.fdopen(fds[0])
            self.assertIn(b"FDSTORE=1", message)
            self.manager.state["NFileDescriptorStore"] = "1"
            assert_busy()
            message, fds, _, _ = socket.recv_fds(notify, 1024, 1)
            os.close(fds[0])
            self.assertIn(b"BARRIER=1", message)
            self.assertEqual(notify.recv(1024), b"READY=1")

        with (
            patch.object(self.controller.time, "sleep", side_effect=release_after_wait),
            patch.dict(os.environ, {"NOTIFY_SOCKET": notify.getsockname()}),
            ThreadPoolExecutor(max_workers=1) as executor,
        ):
            retained = executor.submit(retain_lock)
            self.assertTrue(self.controller.receive_lab_lock(RUN_ID, self.record))
            retained.result()
        self.assertEqual(self.now - started, 183)
        self.assertEqual(self.record()["execution_started"], self.now)
        self.assertEqual(self.record()["stage"], "clickhouse_setup")
        assert_busy()
        self.manager.close()
        fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def test_worker_queue_observes_cancel_and_three_hour_deadline(self):
        with self.lab_lock.open("a+") as owner:
            fcntl.flock(owner, fcntl.LOCK_EX)
            start = self.now
            self.assertFalse(self.controller.receive_lab_lock(
                RUN_ID, lambda: {} if self.now == start else None
            ))
            self.assertLessEqual(self.now - start, 1)
            start = self.now
            with self.assertRaisesRegex(RuntimeError, "lab lock wait"):
                self.controller.receive_lab_lock(RUN_ID, dict)
            self.assertEqual(self.now - start, 10800)

    def test_queue_does_not_consume_execution_budget(self):
        def start():
            self.worker_state(populated=True, active="activating", test="running", stage="lab_lock")

        def advance_attempt(seconds):
            self.advance(seconds)
            if self.now == start_time + 3000:
                self.worker_state(populated=True, test="running", stage="clickhouse_setup",
                                  execution_started=self.now)
            if self.now == start_time + 3000 + 2390:
                self.finish_worker()

        self.manager.on_start = start
        start_time = self.now
        with patch.object(self.controller.time, "sleep", side_effect=advance_attempt):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 0)
        self.assertEqual(self.manager.commands, ["start"])

    def test_ready_during_last_queue_heartbeat_switches_to_execution_budget(self):
        origin = self.now

        def start():
            self.manager.state.update(ActiveState="activating", Job="1")

        def advance_attempt(seconds):
            end = self.now + seconds
            if "stop" in self.manager.commands:
                self.manager.state["Job"] = ""
                self.worker_state(populated=False, active="failed", test="cancelled")
            elif end == origin + 30:
                self.now = origin + 28
                self.worker_state(populated=True, active="activating", test="running", stage="lab_lock")
            elif end == origin + 70:
                # 等待 39 秒获锁，托管确认跨过一次心跳，启动时限前 3 秒就绪。
                self.now = origin + 67
                self.manager.hold_lock()
            elif end == origin + 75:
                self.now = origin + 72
                self.manager.state["Job"] = ""
                self.worker_state(populated=True, stage="clickhouse_setup", execution_started=self.now)
            elif end == origin + 80:
                self.finish_worker()
            self.now = end

        self.manager.on_start = start
        with (
            patch.object(self.controller, "LOCK_LIMIT", 40),
            patch.object(self.controller, "STARTUP_LIMIT", 75),
            patch.object(self.controller.time, "sleep", side_effect=advance_attempt),
        ):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 0)
        self.assertEqual(self.manager.commands, ["start", "clean"])
        self.assertEqual(self.record()["certification"], "published")
        self.assertEqual(self.controller.run(RUN_ID, self.output), 0)
        self.assertEqual(self.manager.commands, ["start", "clean"])

    def test_late_ready_during_last_queue_heartbeat_cannot_start_execution(self):
        origin = self.now

        def start():
            self.manager.state.update(ActiveState="inactive", Job="1")
            # 丢失的启动响应也要占用原启动预算。
            self.advance(3)
            raise subprocess.TimeoutExpired("systemctl start", 3)

        def tick(seconds):
            self.advance(seconds)
            if "stop" in self.manager.commands:
                self.worker_state(populated=False, active="failed", test="cancelled")
            elif self.now == origin + 38:
                self.worker_state(populated=True, active="activating", stage="lab_lock")
            elif self.now == origin + 73:
                self.advance(3)
                self.manager.hold_lock()
                self.manager.state["Job"] = ""
                self.worker_state(populated=True, execution_started=self.now, test="running")
                self.advance(1)
            elif self.now > origin + 77:
                self.finish_worker()

        self.manager.on_start = start
        with (
            patch.object(self.controller, "STARTUP_LIMIT", 75),
            patch.object(self.controller.time, "sleep", side_effect=tick),
        ):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.manager.commands, ["start", "stop", "reset-failed", "clean"])
        self.assertEqual(self.assert_withheld()["test"], "cancelled")

    def test_sweep_cannot_certify_late_ready_even_after_successful_exit(self):
        with patch.object(self.controller, "STARTUP_LIMIT", 10):
            self.controller.claim(RUN_ID)
        self.manager.hold_lock()
        self.advance(10)
        self.finish_worker()
        self.assertEqual(self.cli("sweep"), 0)
        self.assertEqual(self.reconcile(), 0)
        self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.assert_withheld()["test"], "cancelled")
        self.assertEqual(self.manager.commands, ["clean"])

    def test_startup_heartbeat_cannot_commit_across_the_deadline(self):
        origin = self.now

        def start():
            self.worker_state(populated=True, active="activating", test="running")

        def tick(seconds):
            self.advance(seconds)
            if "stop" in self.manager.commands:
                self.worker_state(populated=False, active="failed", test="cancelled")

        self.manager.on_start = start
        with (
            patch.object(self.controller, "STARTUP_LIMIT", 6),
            patch.object(self.controller.time, "sleep", side_effect=tick),
            self.delay_state_commit(lambda data: data["lease"] > origin and data["admission"] == "open"),
        ):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.assert_withheld()["lease"], origin)
        self.assertEqual(self.now - origin, 8)

    def check_unproven_startup(self, missing):
        self.controller.claim(RUN_ID)
        self.finish_worker()
        record = self.record()
        record.pop(missing, None)
        write_json(self.attempt / "state.json", record)
        self.assertEqual(self.reconcile(), 0)
        self.assert_withheld()
        self.assertFalse(self.work.exists())

    def test_legacy_startup_allows_cleanup_without_certification(self):
        self.check_unproven_startup("startup_deadline")

    def test_missing_ready_allows_cleanup_without_certification(self):
        self.check_unproven_startup("execution_started")

    def test_successful_service_exit_before_last_runtime_poll_is_not_cancelled(self):
        origin = self.now

        def start():
            self.worker_state(populated=True, test="running", stage="hdfs_gate", execution_started=origin)

        def advance_attempt(seconds):
            end = self.now + seconds
            if end == origin + 10:
                self.now = origin + 9
                self.finish_worker()
            self.now = end

        self.manager.on_start = start
        with (
            patch.object(self.controller, "ATTEMPT_LIMIT", 10),
            patch.object(self.controller.time, "sleep", side_effect=advance_attempt),
        ):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 0)
        self.assertEqual(self.manager.commands, ["start"])
        self.assertEqual(self.record()["certification"], "published")

    def check_runtime_query_crossing_deadline(self, *, exits):
        origin = self.now

        def start():
            self.worker_state(populated=True, test="running", execution_started=origin)

        def tick(seconds):
            self.advance(seconds)
            if self.now == origin + 5 and exits:
                self.controller.note(RUN_ID, test="passed")
            elif self.now > origin + 5:
                if not exits:
                    self.assertIn("stop", self.manager.commands)
                self.finish_worker()

        def manager(command, *args, **kwargs):
            result = self.manager(command, *args, **kwargs)
            if command == "show" and self.now == origin + 5:
                # 快照仍为 active。主进程可在响应到达前退出，ExecStopPost 等待写入结果。
                self.advance(0.5)
                if exits:
                    self.manager.state["ActiveState"] = "deactivating"
                self.advance(1)
            return result

        self.manager.on_start = start
        with (
            patch.object(self.controller, "ATTEMPT_LIMIT", 6),
            patch.object(self.controller, "systemctl", manager),
            patch.object(self.controller.time, "sleep", side_effect=tick),
        ):
            result = self.controller.run(RUN_ID, self.output)
        self.assertEqual(self.manager.commands, ["start"] if exits else ["start", "stop"])
        self.assertEqual(result, 0 if exits else 1)
        self.assertEqual(self.certification.exists(), exits)
        self.assertEqual(read_json(self.diagnostics)["test"], "passed" if exits else "cancelled")

    def test_timely_exit_during_last_runtime_query_is_certified(self):
        self.check_runtime_query_crossing_deadline(exits=True)

    def test_still_active_after_last_runtime_query_is_stopped_without_another_heartbeat(self):
        self.check_runtime_query_crossing_deadline(exits=False)

    def test_timely_exit_during_last_execution_heartbeat_is_not_cancelled(self):
        origin = self.now

        def start():
            self.worker_state(populated=True, test="running", execution_started=origin)

        def tick(seconds):
            self.advance(seconds)
            if self.now == origin + 5:
                self.controller.note(RUN_ID, test="passed")
            else:
                self.finish_worker()

        def exit_during_flush(data):
            if self.now == origin + 5 and data["lease"] == self.now:
                # 主进程已退出，ExecStopPost 尚在等本轮锁。
                self.advance(0.5)
                self.manager.state["ActiveState"] = "deactivating"
                return True
            return False

        self.manager.on_start = start
        with (
            patch.object(self.controller, "ATTEMPT_LIMIT", 6),
            patch.object(self.controller.time, "sleep", side_effect=tick),
            self.delay_state_commit(exit_during_flush),
        ):
            result = self.controller.run(RUN_ID, self.output)
        self.assertEqual(self.manager.commands, ["start"])
        self.assertEqual(result, 0)
        self.assertTrue(self.certification.exists())

    def test_deactivating_service_drains_after_runtime_without_losing_success(self):
        origin = self.now

        def start():
            self.manager.hold_lock()
            self.worker_state(populated=True, test="running", stage="hdfs_gate", execution_started=origin)

        def advance_attempt(seconds):
            self.advance(seconds)
            if self.now == origin + 10:
                self.finish_worker()
                self.worker_state(populated=True, active="deactivating")
            elif self.now > origin + 10:
                self.assertFalse(self.certification.exists())
                self.assertNotIn("clean", self.manager.commands)
                self.worker_state(populated=False, active="inactive")

        self.manager.on_start = start
        with (
            patch.object(self.controller, "ATTEMPT_LIMIT", 10),
            patch.object(self.controller.time, "sleep", side_effect=advance_attempt),
        ):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 0)
        self.assertEqual(self.manager.commands, ["start", "clean"])
        self.assertEqual(self.record()["certification"], "published")

    def test_only_original_launcher_renews_during_long_drain(self):
        origin = self.now

        def start():
            self.manager.hold_lock()
            self.worker_state(populated=True, test="running", execution_started=origin)

        def tick(seconds):
            if self.now == origin:
                self.advance(20)
                self.worker_state(populated=True, active="deactivating", test="passed")
                return
            self.advance(seconds)
            if self.now == origin + 65:
                # 后台、手工恢复和重复启动都只能观察，不能代替原启动器续租。
                before = self.record()
                self.assertEqual(before["admission"], "closed")
                self.assertEqual(self.cli("sweep"), 0)
                self.assertEqual(self.reconcile(), 1)
                self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
                self.assertEqual(self.record(), before)
                self.assertFalse(self.certification.exists())
            if self.now == origin + 92:
                self.finish_worker()
            self.assertLessEqual(self.now - origin, 92)

        self.manager.on_start = start
        with patch.object(self.controller.time, "sleep", side_effect=tick):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 0)
        self.assertGreater(self.record()["lease"], origin + 20)
        self.assertEqual(self.record()["certification"], "published")
        self.assertEqual(self.manager.commands, ["start", "clean"])

    def run_with_background_cleanup(self, clean_seconds):
        origin = self.now

        def start():
            self.manager.hold_lock()
            self.worker_state(populated=True, test="running", execution_started=origin)

        def resume_after_sweep(seconds):
            self.advance(89)
            self.finish_worker()
            self.assertEqual(self.cli("sweep"), 0)
            self.assertEqual(self.record()["lease"], origin)
            self.assertFalse(self.certification.exists())
            self.advance(1)

        self.manager.on_start = start
        self.manager.before_clean = lambda: self.advance(clean_seconds)
        with patch.object(self.controller.time, "sleep", side_effect=resume_after_sweep):
            return self.controller.run(RUN_ID, self.output)

    def test_sweep_crossing_lease_expiry_cleans_but_cannot_certify(self):
        self.assertEqual(self.run_with_background_cleanup(3), 1)
        self.assertEqual(self.cli("sweep"), 0)
        self.assertEqual(self.reconcile(), 0)
        self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        diagnostic = self.assert_withheld()
        self.assertTrue(diagnostic["cancel_requested"])
        self.assertEqual(diagnostic["test"], "cancelled")
        self.assertEqual(diagnostic["hdfs_cleanup"], "passed")
        self.assertEqual(self.manager.commands, ["start", "clean"])

    def test_cleanup_committed_at_lease_boundary_remains_publishable(self):
        self.assertEqual(self.run_with_background_cleanup(1), 0)
        self.assertEqual(self.record()["certification"], "published")
        self.assertTrue(self.certification.exists())

    def delay_state_commit(self, matches):
        # 保留真实的临时文件写入和替换，只在 fsync 与提交检查之间推进时钟。
        write = self.controller.atomic_json

        def slow_write(path, data, *, can_commit=lambda: True):
            def after_flush():
                if path == self.attempt / "state.json" and matches(data):
                    self.advance(2)
                return can_commit()

            return write(path, data, can_commit=after_flush)

        return patch.object(self.controller, "atomic_json", side_effect=slow_write)

    def test_manual_cleanup_losing_lease_during_state_write_cannot_grant_certification(self):
        self.controller.claim(RUN_ID)
        self.finish_worker()
        self.advance(89)
        with self.delay_state_commit(lambda data: data.get("certification") == "ready"):
            self.assertEqual(self.reconcile(), 0)
        self.assertEqual(self.now - self.record()["lease"], 91)
        self.assertEqual(self.assert_withheld()["test"], "cancelled")
        self.assertEqual(self.controller.run(RUN_ID, self.output), 1)

    def test_delayed_drain_heartbeat_cannot_replace_an_expired_lease(self):
        origin = self.now

        def start():
            self.worker_state(populated=True, test="running", execution_started=origin)

        def tick(seconds):
            if self.now == origin:
                self.advance(89)
                self.worker_state(populated=True, active="deactivating", test="passed")
            else:
                self.advance(seconds)
                self.finish_worker()

        self.manager.on_start = start
        with (
            self.delay_state_commit(lambda data: data.get("lease") == origin + 89),
            patch.object(self.controller.time, "sleep", side_effect=tick),
        ):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.now - origin, 92)
        self.assertEqual(self.record()["lease"], origin)
        self.assertEqual(self.assert_withheld()["test"], "cancelled")

    def test_explicit_cancel_during_drain_overrides_successful_service_exit(self):
        self.controller.claim(RUN_ID)
        self.finish_worker()
        self.worker_state(populated=True, active="deactivating")
        self.assertEqual(self.cli("sweep"), 0)
        self.assertEqual(self.record()["admission"], "closed")
        self.assertTrue(self.work.exists())

        def drain(seconds):
            self.advance(seconds)
            self.worker_state(populated=False, active="inactive")

        with patch.object(self.controller.time, "sleep", side_effect=drain):
            self.assertEqual(self.reconcile("--cancel"), 0)
        self.assertEqual(self.assert_withheld()["test"], "cancelled")
        self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.manager.commands, [])

    def test_launcher_signal_during_unfinished_cleanup_survives_later_sweep(self):
        origin = self.now

        def start():
            self.finish_worker()
            self.worker_state(populated=True, active="deactivating")

        def advance_attempt(seconds):
            self.advance(seconds)
            if self.now == origin + 1:
                signal.raise_signal(signal.SIGTERM)
            if self.now == origin + 2:
                self.assertTrue(self.record().get("cancel_requested"))
            self.assertLessEqual(self.now - origin, 80)

        self.manager.on_start = start
        with patch.object(self.controller.time, "sleep", side_effect=advance_attempt):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 143)
        self.assertTrue(read_json(self.diagnostics).get("cancel_requested"))
        self.assertEqual(self.record()["lease"], origin)
        self.assertFalse(self.certification.exists())
        self.worker_state(populated=False, active="inactive")
        self.assertEqual(self.cli("sweep"), 0)
        self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.assert_withheld()["test"], "cancelled")

    def test_sweep_during_drain_cannot_certify_after_launcher_lease_expires(self):
        def start():
            self.finish_worker()
            self.worker_state(populated=True, active="deactivating")

        def resume_after_sweep(seconds):
            self.advance(93)
            self.worker_state(populated=False, active="inactive")
            self.assertEqual(self.cli("sweep"), 0)

        self.manager.on_start = start
        with patch.object(self.controller.time, "sleep", side_effect=resume_after_sweep):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.assert_withheld()["test"], "cancelled")

    def check_slow_manager(self, delay):
        closed = []
        calls = []

        def start():
            self.worker_state(populated=True, test="running", execution_started=self.now)
            signal.raise_signal(signal.SIGTERM)

        def slow(command, *, timeout, **kwargs):
            operation = command[2]
            if not closed and (self.attempt / "state.json").exists() and self.record()["admission"] == "closed":
                closed.append(self.now)
            if closed:
                calls.append((operation, self.now - closed[0], timeout))
            if operation in ("show", "stop"):
                self.advance(min(timeout, delay))
                if timeout < delay:
                    raise subprocess.TimeoutExpired(command, timeout)
            return self.manager(*command[2:])

        self.manager.on_start = start
        with (
            patch.object(self.controller, "systemctl", self.systemctl),
            patch.object(self.controller.subprocess, "run", side_effect=slow),
        ):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 143)
        self.assertEqual(self.now - closed[0], 80)
        self.assertTrue(all(offset + timeout <= 80 for _, offset, timeout in calls), calls)
        self.assertEqual(read_json(self.diagnostics)["local_cleanup"], "pending")
        self.assertTrue(self.record()["cancel_requested"])
        self.assertFalse(self.certification.exists())

    def test_cancel_stops_polling_at_the_recovery_deadline(self):
        self.check_slow_manager(3)

    def test_slow_manager_uses_only_remaining_recovery_time(self):
        self.check_slow_manager(7)

    def test_sweep_closure_is_shared_with_delayed_launcher_and_later_cleanup(self):
        origin = self.now

        def start():
            self.manager.hold_lock()
            self.worker_state(populated=True, test="running", execution_started=origin)

        def tick(seconds):
            if self.now == origin:
                self.advance(1)
                self.finish_worker()
                self.worker_state(populated=True, active="deactivating")
                self.assertEqual(self.cli("sweep"), 0)
                self.assertEqual(self.record()["admission"], "closed")
                self.advance(74)
            else:
                self.advance(seconds)
                if self.now >= origin + 140:
                    self.worker_state(populated=False, active="inactive")

        self.manager.on_start = start
        with patch.object(self.controller.time, "sleep", side_effect=tick):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.now, origin + 81)
        self.assertEqual(read_json(self.diagnostics)["local_cleanup"], "pending")
        self.assertNotIn("clean", self.manager.commands)
        heartbeat = self.record()["lease"]
        self.worker_state(populated=False, active="inactive")
        self.advance(1)
        self.assertEqual(self.cli("sweep"), 0)
        self.assertEqual(self.reconcile(), 0)
        self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.assert_withheld()["lease"], heartbeat)
        self.assertEqual(self.manager.commands, ["start", "clean"])

    def test_timeout_during_fdstore_cleanup_is_recoverable_without_certification(self):
        self.controller.claim(RUN_ID)
        self.manager.hold_lock()
        self.finish_worker()
        self.worker_state(populated=True, active="deactivating")
        self.assertEqual(self.cli("sweep"), 0)
        self.advance(79.75)
        self.worker_state(populated=False, active="inactive")

        def manager(command, *, timeout, **kwargs):
            self.assertEqual(timeout, 0.25)
            if command[2] == "clean":
                self.advance(timeout)
                raise subprocess.TimeoutExpired(command, timeout)
            return self.manager(*command[2:])

        with (
            patch.object(self.controller, "systemctl", self.systemctl),
            patch.object(self.controller.subprocess, "run", side_effect=manager),
        ):
            pending = self.controller.wait_for_attempt(
                RUN_ID, cancelled=lambda: False, launcher=True
            )
        self.assertEqual(pending["local_cleanup"], "pending")
        self.assertEqual(pending["hdfs_cleanup"], "passed")
        self.assertIsNotNone(self.manager.lock_stream)
        self.assertFalse(self.work.exists())
        # 超时后取消重试不能重新发起清理。无等待的独立恢复仍能接手。
        with patch.object(self.controller, "unit_state") as observe:
            self.assertEqual(self.reconcile("--cancel"), 1)
            observe.assert_not_called()
        self.assertEqual(self.reconcile(), 0)
        self.assertEqual(self.cli("sweep"), 0)
        self.assertEqual(self.manager.commands, ["clean"])
        self.assertEqual(self.assert_withheld()["hdfs_cleanup"], "passed")

    def test_cancel_waiting_for_spawn_gets_recovery_budget_from_first_close(self):
        self.controller.claim(RUN_ID)
        self.worker_state(populated=True, test="running", execution_started=self.now)
        origin = self.now
        waiting = threading.Event()
        flock = fcntl.flock

        def contend(fd, operation):
            waiting.set()
            return flock(fd, operation)

        def stopped(seconds):
            self.assertEqual(self.manager.commands, ["stop"])
            self.advance(seconds)
            self.finish_worker()

        with (
            ThreadPoolExecutor(max_workers=1) as pool,
            patch.object(self.controller.time, "sleep", side_effect=stopped),
        ):
            with self.controller.locked(RUN_ID), patch.object(fcntl, "flock", side_effect=contend):
                cancel = pool.submit(self.reconcile, "--cancel")
                self.assertTrue(waiting.wait(timeout=3))
                self.advance(81)
            self.assertEqual(cancel.result(timeout=3), 0)
        self.assertEqual(self.manager.commands, ["stop"])
        self.assertEqual(self.now - origin, 82)
        self.assertEqual(self.assert_withheld()["recovery_deadline"], origin + 161)
        self.assertEqual(self.reconcile("--cancel"), 0)
        self.assertEqual(self.manager.commands, ["stop"])

    def test_cancel_and_retries_cannot_restart_a_closed_recovery_window(self):
        self.controller.claim(RUN_ID)
        self.finish_worker()
        self.worker_state(populated=True, active="deactivating")
        origin = self.now
        self.assertEqual(self.cli("sweep"), 0)
        self.advance(79.75)
        self.assertEqual(self.reconcile("--cancel"), 1)
        self.assertEqual(self.now - origin, 80)
        self.assertTrue(self.record()["cancel_requested"])
        with patch.object(self.controller, "unit_state") as observe:
            self.assertEqual(self.reconcile("--cancel"), 1)
            observe.assert_not_called()
        self.assertEqual(self.now - origin, 80)
        self.worker_state(populated=False, active="inactive")
        self.assertEqual(self.reconcile(), 0)
        self.assert_withheld()

    def test_cancel_is_durable_before_the_last_manager_query_times_out(self):
        self.controller.claim(RUN_ID)
        self.finish_worker()
        self.worker_state(populated=True, active="deactivating")
        self.assertEqual(self.cli("sweep"), 0)
        self.advance(79.75)

        def timeout_show(command, *, timeout, **kwargs):
            self.assertEqual((command[2], timeout), ("show", 0.25))
            self.advance(timeout)
            raise subprocess.TimeoutExpired(command, timeout)

        with (
            patch.object(self.controller, "systemctl", self.systemctl),
            patch.object(self.controller.subprocess, "run", side_effect=timeout_show) as query,
        ):
            self.assertEqual(self.reconcile("--cancel"), 1)
            query.assert_called_once()
        self.assertTrue(self.record().get("cancel_requested"))
        self.assertTrue(read_json(self.diagnostics).get("cancel_requested"))

    def test_legacy_closed_record_can_be_cleaned_but_cannot_gain_eligibility(self):
        self.controller.claim(RUN_ID)
        self.finish_worker()
        self.controller.note(RUN_ID, admission="closed")
        self.assertEqual(self.reconcile(), 0)
        self.assertEqual(self.assert_withheld()["hdfs_cleanup"], "passed")

    def test_cancel_of_an_open_attempt_from_a_previous_boot_never_waits(self):
        with patch.object(self.controller, "BOOT", "previous-boot"):
            self.controller.claim(RUN_ID)
        with patch.object(self.controller.time, "sleep", side_effect=AssertionError("stale wait")):
            self.assertEqual(self.reconcile("--cancel"), 0)
        self.assertEqual(self.assert_withheld()["test"], "cancelled")

    def test_cleanup_commit_cannot_outlive_recovery_even_with_a_valid_lease(self):
        self.controller.claim(RUN_ID)
        self.finish_worker()
        self.worker_state(populated=True, active="deactivating")
        self.assertEqual(self.cli("sweep"), 0)
        self.advance(79)
        self.worker_state(populated=False, active="inactive")
        with self.delay_state_commit(lambda data: data.get("certification") == "ready"):
            self.assertEqual(self.reconcile(), 0)
        self.assertEqual(self.now - self.record()["lease"], 81)
        self.assertEqual(self.assert_withheld()["hdfs_cleanup"], "passed")

    def test_late_service_after_admission_closes_has_bounded_recovery(self):
        origin = self.now
        observe = self.controller.unit_state

        def late_start(run_id, **kwargs):
            if (self.attempt / "state.json").is_file() and self.record()["admission"] == "closed":
                # 首次确认静止后才出现启动任务，第二次确认不能通过。
                self.manager.state.update(ActiveState="activating", Job="1")
            return observe(run_id, **kwargs)

        def advance_attempt(seconds):
            self.advance(seconds)
            self.assertLessEqual(self.now - origin, 30 + 80)

        self.manager.hold_lock()
        with (
            patch.object(self.controller, "unit_state", side_effect=late_start),
            patch.object(self.controller.time, "sleep", side_effect=advance_attempt),
        ):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertIn("stop", self.manager.commands)
        self.assertNotIn("clean", self.manager.commands)
        self.assertEqual(read_json(self.diagnostics)["local_cleanup"], "pending")
        self.assertFalse(self.certification.exists())
        self.manager.state.update(ActiveState="inactive", Job="")
        self.assertEqual(self.reconcile(), 0)
        self.assertEqual(self.manager.commands.count("clean"), 1)
        self.assert_withheld()

    def test_queue_timeout_without_ready_stops_worker_and_keeps_cleanup_bounded(self):
        origin = self.now

        def start():
            self.worker_state(populated=True, active="activating", test="running", stage="lab_lock")

        def advance_attempt(seconds):
            self.advance(seconds)
            self.assertLessEqual(self.now - origin, 71)
            if "stop" in self.manager.commands:
                self.worker_state(populated=False, active="failed", test="cancelled")

        self.manager.on_start = start
        with (
            patch.object(self.controller, "STARTUP_LIMIT", 70),
            patch.object(self.controller.time, "sleep", side_effect=advance_attempt),
        ):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.now - origin, 71)
        self.assertEqual(self.manager.commands, ["start", "stop", "reset-failed"])
        self.assertEqual(self.assert_withheld()["test"], "cancelled")

    def test_queued_launcher_cannot_renew_after_lease_expiry_before_sweep(self):
        origin = self.now

        def start():
            self.worker_state(populated=True, active="activating", test="running", stage="lab_lock")

        def advance_attempt(seconds):
            if self.now == origin:
                # 启动器恢复时，worker 和清理器都还没观察到过期。
                self.advance(90.1)
            elif "stop" in self.manager.commands:
                self.advance(seconds)
                self.worker_state(populated=False, active="failed", test="cancelled")
            else:
                self.fail("launcher renewed an expired lease")

        self.manager.on_start = start
        with patch.object(self.controller.time, "sleep", side_effect=advance_attempt):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.assert_withheld()["test"], "cancelled")
        self.assertEqual(self.record()["lease"], origin)

    def test_heartbeat_does_not_extend_execution_deadline(self):
        def start():
            self.worker_state(populated=True, test="running", stage="hdfs_gate",
                              execution_started=self.now)

        def advance_attempt(seconds):
            self.advance(seconds)
            if "stop" in self.manager.commands:
                self.worker_state(populated=False, active="failed", test="cancelled")

        self.manager.on_start = start
        start_time = self.now
        with patch.object(self.controller.time, "sleep", side_effect=advance_attempt):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.manager.commands, ["start", "stop", "reset-failed"])
        self.assertEqual(self.now - start_time, 2401)
        self.assertEqual(self.assert_withheld()["test"], "cancelled")

    def test_nightly_uses_managed_queue_and_separate_runtime_budget(self):
        workflow = (LAB.parents[1] / ".github/workflows/nightly.yml").read_text()
        self.assertNotIn("hdfs_queue", workflow)
        step = workflow.split("id: hdfs\n", 1)[1].split("      - name:", 1)[0]
        self.assertIn("steps.build.outcome == 'success'", step)
        self.assertIn("timeout-minutes: 225", step)
        self.assertIn("exec python3 tests/lab/hdfs_lab.py run", step)
        self.assertNotIn("flock", step)
        unit = (LAB / "hdfs-runner/systemd/terrasync-hdfs-attempt@.service").read_text().splitlines()
        self.assertIn("Type=notify", unit)
        self.assertIn("TimeoutStartSec=181min", unit)
        self.assertEqual(self.controller.STARTUP_LIMIT, 181 * 60)
        self.assertIn("RuntimeMaxSec=40min", unit)
        self.manager.state["Type"] = "exec"
        with self.assertRaisesRegex(RuntimeError, "incompatible"):
            self.controller.run(RUN_ID, self.output)
        self.assertFalse(self.attempt.exists())

    def check_terminal_drain(self, state, *, ready):
        origin = self.now

        def start():
            self.manager.hold_lock()
            started = {"execution_started": origin} if ready else {}
            self.worker_state(populated=True, active=state, test="running", **started)
            self.manager.state["ControlGroup"] = ""

        def tick(seconds):
            self.advance(seconds)
            self.assertLessEqual(self.now - origin, 80)
            if self.now == origin + 30:
                self.assertEqual(self.cli("sweep"), 0)
                self.assertEqual(self.reconcile(), 1)
                self.assertEqual(self.controller.run(RUN_ID, self.output), 1)

        self.manager.on_start = start
        with patch.object(self.controller.time, "sleep", side_effect=tick):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.now - origin, 80)
        self.assertEqual(self.manager.commands, ["start"])
        self.assertEqual(read_json(self.diagnostics)["local_cleanup"], "pending")
        self.assertTrue(self.work.exists())
        with self.lab_lock.open("a+") as contender:
            with self.assertRaises(BlockingIOError):
                fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.set_population(False)
            self.assertEqual(self.cli("sweep"), 0)
            self.assertEqual(self.reconcile(), 0)
            fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.assertEqual(self.manager.commands.count("clean"), 1)
        self.assertFalse(self.work.exists())
        self.assert_withheld()

    def test_failed_before_ready_starts_recovery_even_with_live_cgroup(self):
        self.check_terminal_drain("failed", ready=False)

    def test_inactive_after_ready_starts_recovery_even_with_live_cgroup(self):
        self.check_terminal_drain("inactive", ready=True)

    def test_reconcile_preserves_files_and_lock_until_cgroup_drains(self):
        self.controller.claim(RUN_ID)
        self.worker_state(populated=True, active="failed", test="running")
        self.manager.state["ControlGroup"] = ""
        self.manager.hold_lock()
        self.scratch.mkdir(parents=True)
        files = (self.work / "worker-state", self.scratch / "clickhouse-data")
        for path in files:
            path.write_bytes(b"owned by the running cgroup")

        self.assertEqual(self.reconcile(), 1)
        self.assertEqual(read_json(self.diagnostics)["local_cleanup"], "pending")
        self.assertEqual(self.manager.commands, [])
        self.events.unlink()
        self.assertEqual(self.reconcile(), 1)
        self.assertEqual(self.manager.commands, [])
        for path in files:
            self.assertEqual(path.read_bytes(), b"owned by the running cgroup")
        with self.lab_lock.open("a+") as contender:
            with self.assertRaises(BlockingIOError):
                fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)

            def cleaned_before_unlock():
                self.assertFalse(self.work.exists())
                self.assertFalse(self.scratch.exists())
                with self.assertRaises(BlockingIOError):
                    fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)

            self.manager.before_clean = cleaned_before_unlock
            self.set_population(False)
            self.assertEqual(self.reconcile(), 0)
            self.assertEqual(self.manager.commands, ["reset-failed", "clean"])
            fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.assertEqual(self.assert_withheld()["test"], "unknown")

    def test_cancelled_run_with_passing_gate_never_publishes_success(self):
        def start():
            self.finish_worker()
            signal.raise_signal(signal.SIGTERM)

        self.manager.on_start = start
        self.output.mkdir()
        write_json(self.certification, {"stale": True})
        self.assertEqual(self.controller.run(RUN_ID, self.output), 143)
        diagnostic = self.assert_withheld()
        self.assertEqual(diagnostic["test"], "cancelled")
        self.assertEqual(diagnostic["hdfs_cleanup"], "passed")

    def test_signal_during_final_cleanup_never_publishes_success(self):
        self.manager.on_start = self.finish_worker
        self.manager.hold_lock()
        self.manager.before_clean = lambda: signal.raise_signal(signal.SIGTERM)

        status = self.controller.run(RUN_ID, self.output)
        self.assertEqual((status, self.certification.exists()), (143, False))
        self.assertEqual(self.assert_withheld()["test"], "cancelled")

    def test_signal_during_certification_commit_withholds_result(self):
        self.manager.on_start = self.finish_worker
        write_record = self.controller.atomic_json

        def interrupt(path, record, **options):
            if (
                path == self.attempt / "state.json"
                and record["certification"] == "published"
            ):
                signal.raise_signal(signal.SIGTERM)
            return write_record(path, record, **options)

        with patch.object(self.controller, "atomic_json", side_effect=interrupt):
            self.assertEqual(self.controller.run(RUN_ID, self.output), 143)
        self.assertEqual(self.record()["certification"], "withheld")
        self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.assert_withheld()["test"], "cancelled")

    def test_unknown_hdfs_cleanup_survives_recovery_without_retry_or_delete(self):
        self.controller.claim(RUN_ID)
        self.worker_state(
            populated=False,
            active="failed",
            test="running",
            stage="hdfs_gate",
            hdfs_cleanup="unknown",
        )
        self.write_hdfs_cleanup("unknown")

        # 恢复阶段不能再次启动 gate，也不能为未知结果执行远端删除。
        with patch.object(
            subprocess, "Popen", side_effect=AssertionError("unexpected subprocess")
        ):
            self.assertEqual(self.reconcile(), 1)
            self.assertEqual(self.cli("sweep"), 0)
            self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertEqual(self.manager.commands, ["reset-failed"])
        diagnostic = self.assert_withheld()
        self.assertEqual(diagnostic["test"], "unknown")
        self.assertEqual(diagnostic["hdfs_cleanup"], "unknown")
        self.assertEqual(diagnostic["hdfs_scope"], HDFS_SCOPE)
        self.assertEqual(diagnostic["hdfs_target"], HDFS_TARGET)
        self.assertFalse(self.work.exists())

    def test_certification_publishes_matching_gate_with_both_cleanups(self):
        def complete():
            self.finish_worker()
            self.scratch.mkdir(parents=True)

        self.manager.on_start = complete

        self.assertEqual(self.controller.run(RUN_ID, self.output), 0)
        gate = read_json(self.attempt / "gate.json")
        self.assertFalse(self.work.exists())
        self.assertFalse(self.scratch.exists())
        self.assertEqual(read_json(self.attempt / "gate.json"), gate)
        self.assertEqual(
            read_json(self.certification),
            {
                **gate,
                "cleanup": {"hdfs": "passed", "clickhouse": "passed"},
            },
        )
        diagnostic = read_json(self.diagnostics)
        self.assertEqual(diagnostic["local_cleanup"], "passed")
        self.assertEqual(diagnostic["hdfs_cleanup"], "passed")
        self.assertEqual(diagnostic["certification"], "published")

    def assert_rejects_evidence(self, filename, changes):
        def finish_with_bad_evidence():
            self.finish_worker()
            path = self.work / filename
            if changes is None:
                path.unlink()
            else:
                report = read_json(path)
                report.update(changes)
                write_json(path, report)

        self.manager.on_start = finish_with_bad_evidence
        status = self.controller.run(RUN_ID, self.output)
        self.assertEqual((status, self.certification.exists()), (1, False))
        self.assert_withheld()

    def test_diagnostics_cannot_finalize_a_lost_caller(self):
        self.controller.claim(RUN_ID)
        self.finish_worker()
        self.assertEqual(self.reconcile(), 0)
        self.assertFalse(self.certification.exists())
        self.assertEqual(self.controller.run(RUN_ID, self.output), 1)
        self.assertFalse(self.certification.exists())

    def test_worker_pass_report_cannot_override_failed_service(self):
        self.controller.claim(RUN_ID)
        self.finish_worker()
        self.manager.state.update(ActiveState="failed")
        self.assertEqual(self.reconcile(), 0)
        self.assertEqual(self.assert_withheld()["test"], "unknown")

    def test_cancel_after_local_recovery_withholds_pending_certification(self):
        self.controller.claim(RUN_ID)
        self.finish_worker()
        self.assertEqual(self.cli("sweep"), 0)
        self.assertEqual(self.reconcile("--cancel"), 0)
        self.assertEqual(self.assert_withheld()["test"], "cancelled")

    def test_reaper_removes_unpublished_staging(self):
        self.work.mkdir(parents=True)
        (self.work / "deepsync").write_bytes(b"staged only")
        self.assertEqual(self.cli("sweep"), 0)
        self.assertFalse(self.attempt.exists())
        self.assertFalse(self.manager.commands)

    def test_interrupted_work_removal_preserves_hdfs_uncertainty(self):
        self.controller.claim(RUN_ID)
        self.finish_worker(test="failed", hdfs="unknown")
        original = self.controller.shutil.rmtree

        def interrupt(path):
            if path == self.work:
                (self.work / "hdfs-cleanup.json").unlink()
                raise OSError("interrupted removing workspace")
            return original(path)

        with (
            patch.object(self.controller.shutil, "rmtree", side_effect=interrupt),
            self.assertRaises(OSError),
        ):
            self.reconcile()
        self.assertEqual(self.reconcile(), 1)
        self.assertEqual(self.assert_withheld()["hdfs_cleanup"], "unknown")

    def test_certification_requires_gate_report(self):
        self.assert_rejects_evidence("gate-report.json", None)

    def test_certification_requires_matching_gate_run(self):
        self.assert_rejects_evidence("gate-report.json", {"run_id": "other-run"})

    def test_certification_requires_matching_deepsync_revision(self):
        self.assert_rejects_evidence(
            "gate-report.json", {"deepsync_candidate": "0" * 40}
        )

    def test_certification_requires_matching_data_mover_revision(self):
        self.assert_rejects_evidence(
            "gate-report.json", {"data_mover_candidate": "0" * 40}
        )

    def test_certification_requires_passed_hdfs_cleanup(self):
        self.assert_rejects_evidence("hdfs-cleanup.json", {"status": "failed"})

    def test_certification_requires_matching_hdfs_cleanup_run(self):
        self.assert_rejects_evidence("hdfs-cleanup.json", {"run_id": "other-run"})

    def test_certification_requires_all_required_gates_to_pass(self):
        matrix = read_json(LAB / "evidence-matrix.json")
        gates = dict.fromkeys(matrix["required_gates"], "pass")
        gates["single_process_hdfs_to_hdfs"] = "failed"
        self.assert_rejects_evidence("gate-report.json", {"gates": gates})


class HdfsGateTest(unittest.TestCase):
    negative_checks = """#!/bin/sh
echo "$3" >> "$LAB_PROBE_LOG"
if [ "$3" = scan ]; then
  case "$2" in
    */missing.toml)
      echo 'Error: Configuration error: HDFS Source role configuration is required' >&2 ;;
    */invalid.toml)
      echo 'Error: failed to connect Hdfs backend: backend session Connect failed (Authentication, Permanent): HDFS get storage root failed (Authentication): authentication failed' >&2 ;;
  esac
  exit 1
fi
"""

    def run_gate(self, cli_script, matrix_script=None, *, cancel_at_cleanup=False, record_shell_signals=False):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            attempt = root / "attempt"
            attempt.mkdir(mode=0o700)
            state = root / "state"
            state.mkdir(mode=0o700)
            config = root / "config"
            config.mkdir()
            for name in ("core-site.xml", "hdfs-site.xml"):
                (config / name).touch()
            keytab = root / "fixture.keytab"
            keytab.touch()
            log = root / "calls"
            cli = root / "deepsync"
            cli.write_text(cli_script, encoding="utf-8")
            cli.chmod(0o700)
            matrix = root / "matrix"
            matrix.write_text(matrix_script or cli_script, encoding="utf-8")
            matrix.chmod(0o700)
            candidate = "a" * 40
            command = [str(LAB / "run-hdfs-e2e.sh"), "nightly-negative-timeout"]
            env = os.environ.copy()
            if record_shell_signals:
                bash_env = root / "record-shell-signals"
                bash_env.write_text(
                    "kill() {\n"
                    '    if [[ "$1" == -TERM || "$1" == -KILL ]]; then\n'
                    '        echo raw-receiver-signal >> "$LAB_PROBE_LOG"\n'
                    "    fi\n"
                    '    builtin kill "$@"\n'
                    "}\n",
                    encoding="utf-8",
                )
                env["BASH_ENV"] = str(bash_env)
            if cancel_at_cleanup:
                python = root / "python3"
                python.write_text(
                    f"#!{sys.executable}\n"
                    "import os, signal, subprocess, sys\n"
                    "from pathlib import Path\n"
                    "args = [sys.executable, *sys.argv[1:]]\n"
                    'if sys.argv[-2:] == ["gate-phase", "hdfs_cleanup"]:\n'
                    "    subprocess.run(args, check=True)\n"
                    '    os.kill(int(Path(os.environ["LAB_PROBE_PID"]).read_text()), signal.SIGTERM)\n'
                    "else:\n"
                    "    os.execv(sys.executable, args)\n",
                    encoding="utf-8",
                )
                python.chmod(0o700)
                env["PATH"] = f"{root}:{env['PATH']}"
                env["LAB_PROBE_PID"] = str(root / "gate-pid")
                command = [
                    "bash",
                    "-c",
                    'echo "$$" > "$LAB_PROBE_PID"; exec "$@"',
                    "bash",
                    *command,
                ]
            result = subprocess.run(
                command,
                env=env
                | {
                    "LAB_HDFS_MANAGED_DIR": str(attempt),
                    "LAB_HDFS_STATE_DIR": str(state),
                    "LAB_HDFS_CONFIG_DIR": str(config),
                    "LAB_HDFS_KEYTAB": str(keytab),
                    "LAB_HDFS_LOCATION": "hdfs://lab@hdfs-fixture/",
                    "LAB_HDFS_ADMIN_USER": "lab",
                    "LAB_HDFS_BASE_PATH": "/tmp/lab-fixture",
                    "LAB_HDFS_FINGERPRINT": "fixture",
                    "LAB_CLICKHOUSE_DSN": "http://127.0.0.1:18123",
                    "LAB_CLICKHOUSE_USER": "fixture",
                    "LAB_CLICKHOUSE_PASSWORD": "test-password",
                    "LAB_PROBE_LOG": str(log),
                    "DEEPSYNC_BINARY": str(cli),
                    "DEEPSYNC_SINGLE_MATRIX_BINARY": str(matrix),
                    "DEEPSYNC_CANDIDATE": candidate,
                    "DATA_MOVER_CANDIDATE": candidate,
                },
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            return (
                result,
                log.read_text().splitlines(),
                read_json(state / "hdfs-cleanup.json"),
                (state / "gate-report.json").exists(),
            )

    def test_unexpected_negative_check_exit_stops_before_hdfs_writes(self):
        result, calls, cleanup, certified = self.run_gate(
            "#!/bin/sh\n"
            'echo "$3" >> "$LAB_PROBE_LOG"\n'
            "echo 'Error: Configuration error: HDFS Source role configuration is required' >&2\n"
            "exit 124\n"
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            "did not produce the expected rejection (exit 124)", result.stderr
        )
        self.assertEqual(calls, ["scan"])
        self.assertEqual(cleanup["status"], "not_attempted")
        self.assertFalse(certified)

    def test_invalid_credentials_require_permanent_authentication_failure(self):
        for wrong in ("Connectivity, Transient", "Authentication, Transient"):
            with self.subTest(wrong=wrong):
                result, calls, cleanup, certified = self.run_gate(
                    self.negative_checks.replace("Authentication, Permanent", wrong)
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("did not produce the expected rejection (exit 1)", result.stderr)
                self.assertEqual(calls, ["scan", "scan"])
                self.assertEqual(cleanup["status"], "not_attempted")
                self.assertFalse(certified)

    def test_invalid_credentials_reject_details_even_with_expected_error(self):
        result, calls, cleanup, certified = self.run_gate(
            self.negative_checks.replace("*/invalid.toml)", '*/invalid.toml) echo "$LAB_HDFS_ADMIN_USER" >&2')
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("leaked credential details", result.stderr)
        self.assertEqual(calls, ["scan", "scan"])
        self.assertEqual(cleanup["status"], "not_attempted")
        self.assertFalse(certified)

    def test_integrity_report_requires_one_checked_and_passed_payload(self):
        passed = "   ├─ Checked:       1\n   └─ Passed:        1\n"
        for report, status, expected in (
            (passed, 0, 0),
            (passed, 7, 7),
            (passed.replace("Passed:        1", "Passed:        0"), 0, 1),
            (passed.replace("Checked:       1", "Checked:       2"), 0, 1),
            (passed + "  └─ Issues: 1 (50%)\n", 0, 1),
            ("   ├─ Skipped: 1\n" + passed, 0, 1),
            ("Checked: 1\n", 0, 1),
        ):
            with self.subTest(report=report, status=status):
                command = 'source "$1"; sample() { echo "$2"; return "$3"; }; verify_integrity_report sample "$@"'
                result = subprocess.run(
                    ["bash", "-c", command, "_", str(LAB / "common.sh"), report, str(status)],
                    check=False, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, expected, result.stderr)

    def test_killed_receiver_leaves_hdfs_cleanup_unknown(self):
        result, calls, cleanup, certified = self.run_gate(
            self.negative_checks
            + """case "$3" in
  sync)
    case " $* " in *" --remote "*) exit 1 ;; esac ;;
  integrity-check) printf 'Checked: 1\\nPassed: 1\\n' ;;
  serve)
    trap '' TERM
    printf ready > "$7"
    while :; do sleep 0.1; done ;;
esac
""",
            """#!/bin/sh
if [ "$1" = --delete-hdfs-run ]; then
  echo delete >> "$LAB_PROBE_LOG"
else
  printf 'deepsync-hdfs-nightly-negative-timeout\\n' > "$6/payload.bin"
fi
""",
            record_shell_signals=True,
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(calls.count("sync"), 3, calls)
        self.assertIn("serve", calls)
        self.assertNotIn("raw-receiver-signal", calls)
        self.assertNotIn("delete", calls)
        self.assertEqual(cleanup["status"], "unknown")
        self.assertEqual(cleanup["reason"], "receiver_terminated")
        self.assertFalse(certified)

    def test_cancel_while_entering_hdfs_cleanup_never_dispatches_delete(self):
        result, calls, cleanup, certified = self.run_gate(
            self.negative_checks + "exit 1\n",
            '#!/bin/sh\necho delete >> "$LAB_PROBE_LOG"\n',
            cancel_at_cleanup=True,
        )
        self.assertEqual(result.returncode, 143, result.stderr)
        self.assertEqual(calls, ["scan", "scan", "sync"])
        self.assertEqual(cleanup["status"], "unknown")
        self.assertEqual(cleanup["reason"], "gate_interrupted")
        self.assertFalse(certified)


if __name__ == "__main__":
    unittest.main()
