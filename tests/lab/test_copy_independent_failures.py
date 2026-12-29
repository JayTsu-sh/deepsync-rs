"""不连接实验室，检查独立故障场景实际交给 CLI 和回调驱动的参数。"""

import shutil
import tempfile
import tomllib
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from copy_generation_result import Scenario
from copy_independent_failures import interrupted_command, verify


class IndependentFailureCommandTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        relay = SimpleNamespace(server_port=8123, exercise=False)
        self.case = Scenario("cli", Path(work.name), "fixture", False, relay, None, None)

    def assert_mirror_command(self, command):
        self.assertEqual(command.count("--delete-target"), 1)
        self.assertEqual(command.count("--exclusive-target"), 1)
        self.assertEqual(command[-2:], [self.case.source_uri, str(self.case.target)])

    @patch("rust_cases.subprocess.check_output", return_value="copy_independent_failures_callback_entrypoint: test\n")
    def test_only_compare_uses_a_single_row_batch(self, _listing):
        case = self.case
        normal = case.configs[True].read_bytes()
        for driver in (None, "callback"):
            case.callback_driver = driver
            for exercise, expected in (("compare", 1), (False, 20), ("exclude", 20)):
                with self.subTest(driver=driver, exercise=exercise):
                    case.relay.exercise = exercise
                    command, env = interrupted_command(case)
                    if driver:
                        config = Path(env["LAB_COPY_RESULT_CONFIG"])
                    else:
                        self.assert_mirror_command(command)
                        config = Path(command[command.index("-c") + 1])
                    with config.open("rb") as stream:
                        self.assertEqual(tomllib.load(stream)["database"]["batch_size"], expected)
                    self.assertEqual(case.configs[True].read_bytes(), normal)

    def test_recovery_cli_requests_cleanup_of_the_same_exclusive_target(self):
        case = self.case
        case.relay.comparisons = 2
        case.relay.shutdown_drops = 1
        failed = {
            "report": {"task_error_count": 2, "detail": {"error_count": 0},
                       "diagnostics_complete": False, "migration": {"execution_id": "failed"}},
            "events": [
                {"origin": "incremental_compare", "code": "clickhouse_server_47",
                 "event_id": "first", "message": "owned_unknown_column"},
                {"origin": "incremental_compare", "code": "clickhouse_server_62",
                 "event_id": "second", "message": "owned_malformed_projection"},
            ],
        }
        # 模拟基线和故障结果，让恢复轮走真实 Scenario.sync，截获启动前的命令。
        sync = case.sync

        def run_round(name, **kwargs):
            if name == "baseline":
                shutil.copytree(case.source, case.target, dirs_exist_ok=True)
                return
            self.assertEqual(name, "retry")
            return sync(name, **kwargs)

        with (
            patch.object(case, "sync", side_effect=run_round),
            patch("copy_independent_failures.interrupted", return_value=failed),
            patch("copy_generation_result.subprocess.run", side_effect=StopIteration) as cli,
            self.assertRaises(StopIteration),
        ):
            verify(case)
        cli.assert_called_once()
        command = cli.call_args.args[0]
        self.assert_mirror_command(command)
        self.assertEqual(Path(command[command.index("-c") + 1]), case.configs[True])

    def test_callback_uses_the_unique_ignored_test_path(self):
        self.case.callback_driver = "callback"
        name = "copy_independent_failures_callback_entrypoint"
        with patch("rust_cases.subprocess.check_output") as listing:
            listing.return_value = f"moved::{name}: test\n"
            command, _ = interrupted_command(self.case)
            self.assertEqual(command, ["callback", "--ignored", "--exact", f"moved::{name}", "--nocapture"])
            for invalid in ("", f"a::{name}: test\nb::{name}: test\n"):
                listing.return_value = invalid
                with self.assertRaisesRegex(ValueError, name):
                    interrupted_command(self.case)
