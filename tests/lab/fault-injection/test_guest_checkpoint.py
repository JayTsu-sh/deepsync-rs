from unittest.mock import Mock, patch
from io import StringIO
import unittest

import guest_checkpoint as checkpoint


class Checkpoints(unittest.TestCase):
    def source(self, *, rows=200, count=200, token="a"*32, state=None):
        return Mock(side_effect=[[{"result": 1}],
            [dict(phase=0, generation=2, saved=1, observed_entries=str(count), event_time="7", checkpoint_snapshot=token)],
            [dict(name="sealed_base_local")], [dict(n=str(rows))], state or []])

    def test_prefix_validated_against_physical_snapshot(self):
        sql = self.source()
        point = checkpoint.snapshot(sql, "db", 1000)
        self.assertEqual(point["progress"], .2)
        self.assertIsNone(point["generation"])
        self.assertIn("current_state=2", sql.call_args_list[3].args[0])
        self.assertIn("cluster('clickhouse'", sql.call_args_list[3].args[0])
        for count in (0, 1000):
            self.assertIsNone(checkpoint.snapshot(self.source(count=count), "db", 1000))
        for change in (dict(rows=201), dict(token="bad"), dict(state=[{}, {}])):
            with self.assertRaises(ValueError):
                checkpoint.snapshot(self.source(**change), "db", 1000)

    def test_restart_refuses_changed_generation_or_token(self):
        state = dict(point=checkpoint.snapshot(self.source(), "db", 1000))
        for change in (dict(token="b"*32), dict(state=[dict(generation=3)])):
            with self.assertRaisesRegex(ValueError, "changed"):
                checkpoint.check_restored(state, self.source(**change), "db", 1000)
        with patch("sys.stdin", StringIO("no\n")), patch("sys.stdout", StringIO()):
            with self.assertRaisesRegex(ValueError, "authorized"):
                checkpoint.check_restored(state, self.source(), "db", 1000)
