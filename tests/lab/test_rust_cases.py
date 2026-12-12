import unittest
from unittest.mock import patch

from rust_cases import resolve_cases, run_cases


class RustCaseTests(unittest.TestCase):
    def test_moved_test_and_similar_names(self):
        listing = "moved::cleanup: test\nold::other_cleanup: test\nold::cleanup: benchmark\n"
        self.assertEqual(resolve_cases(listing, ("cleanup",)), ["moved::cleanup"])

    def test_missing_feature_or_ambiguous_name_stops_before_execution(self):
        for listing in ("", "other: test\n", "a::cleanup: test\nb::cleanup: test\n"):
            with self.subTest(listing=listing), patch("rust_cases.subprocess") as process:
                process.check_output.return_value = listing
                with self.assertRaisesRegex(ValueError, "cleanup"):
                    run_cases("cleanup", cwd=".", env={})
                process.run.assert_not_called()

    def test_group_uses_exact_paths_and_same_package(self):
        with patch("rust_cases.subprocess") as process:
            process.check_output.return_value = "a::one: test\nb::two: test\n"
            run_cases("one", "two", cwd=".", env={}, package="db")
            discovery = process.check_output.call_args.args[0]
            command = process.run.call_args.args[0]
            self.assertIn("db", discovery)
            self.assertIn("--ignored", discovery)
            self.assertEqual(command[:len(discovery) - 1], discovery[:-1])
            self.assertIn("--exact", command)
            self.assertEqual(command[-2:], ["a::one", "b::two"])
