"""不连接实验室，检查独立故障场景实际交给 CLI 和回调驱动的参数。"""

import tempfile
import tomllib
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from copy_generation_result import Scenario
from copy_independent_failures import interrupted_command


class IndependentFailureCommandTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        relay = SimpleNamespace(server_port=8123, exercise=False)
        self.case = Scenario("cli", Path(work.name), "fixture", False, relay, None, None)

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
                        config = Path(command[command.index("-c") + 1])
                    with config.open("rb") as stream:
                        self.assertEqual(tomllib.load(stream)["database"]["batch_size"], expected)
                    self.assertEqual(case.configs[True].read_bytes(), normal)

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
