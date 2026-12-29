import io
import unittest
from unittest.mock import patch

import guest_copy


class MigrationRestart(unittest.TestCase):
    def test_committed_or_foreign_attempt_is_rejected(self):
        point = dict(execution="actual", generation=2, checkpoint=10)
        for phase, execution in (("completed", "actual"), ("prepared", "other")):
            with self.assertRaises(ValueError):
                guest_copy.restored({"point": point},
                    lambda _: [dict(phase=phase, execution_id=execution)], "db", 100)

    @patch("guest_copy.migration_progress", return_value={"checkpoint": 9})
    def test_regression_is_rejected(self, _):
        with self.assertRaisesRegex(ValueError, "lost migration progress"):
            guest_copy.restored({"point": dict(execution="actual", generation=2, checkpoint=10)},
                lambda _: [dict(phase="prepared", execution_id="actual")], "db", 100)

    @patch("guest_copy.migration_progress", return_value={"checkpoint": 11})
    def test_resume_needs_operator(self, _):
        with patch("sys.stdin", io.StringIO("")), patch("sys.stdout", io.StringIO()):
            with self.assertRaisesRegex(ValueError, "restart not authorized"):
                guest_copy.restored({"point": dict(execution="actual", generation=2, checkpoint=10)},
                    lambda _: [dict(phase="prepared", execution_id="actual")], "db", 100)
