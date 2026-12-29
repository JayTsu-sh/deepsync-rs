from unittest.mock import Mock, patch
from io import BytesIO, StringIO
import unittest

import guest_checkpoint as checkpoint


class Checkpoints(unittest.TestCase):
    def source(self, *, rows=200, count=200, token="a"*32, state=None):
        return Mock(side_effect=[[{"result": 1}],
            [dict(phase=0, generation=2, incremental=0, saved=1, observed_entries=str(count), event_time="7", checkpoint_snapshot=token)],
            [dict(name="sealed_base_local")], [dict(n=str(rows))], state or [], [dict(n=0)]])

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
        state = dict(previous=None, interrupted=True, point=checkpoint.snapshot(self.source(), "db", 1000))
        for change in (dict(token="b"*32), dict(state=[dict(generation=3)])):
            with self.assertRaisesRegex(ValueError, "changed"):
                checkpoint.check_restored(state, self.source(**change), "db", 1000)
        with patch("sys.stdin", StringIO("no\n")), patch("sys.stdout", StringIO()):
            with self.assertRaisesRegex(ValueError, "authorized"):
                checkpoint.check_restored(state, self.source(), "db", 1000)


class ObservationRetry(unittest.TestCase):
    @patch("guest_checkpoint.time.sleep")
    @patch("guest_checkpoint.snapshot")
    def test_only_transient_observer_errors_retry(self, snapshot, sleep):
        from urllib.error import HTTPError
        snapshot.side_effect = [HTTPError("", 500, "", {"X-ClickHouse-Exception-Code": "279"}, StringIO()),
                                {"checkpoint": 227}]
        with patch("sys.stderr", StringIO()):
            self.assertEqual(checkpoint.restored_snapshot(None, "db", 1000), {"checkpoint": 227})
        sleep.assert_called_once_with(1)
        snapshot.side_effect = HTTPError("", 403, "", {}, StringIO())
        with self.assertRaises(HTTPError):
            checkpoint.restored_snapshot(None, "db", 1000)
        sleep.assert_called_once()


class ObserverReadTests(unittest.TestCase):
    @patch("guest_checkpoint.time.sleep")
    @patch("guest_checkpoint.snapshot")
    def test_only_transient_unknown_table_is_retried(self, snapshot, sleep):
        from urllib.error import HTTPError
        def error(code):
            return HTTPError("fixture", 404, "fixture", {"X-ClickHouse-Exception-Code": code}, BytesIO())
        snapshot.side_effect = [error("60"), {"checkpoint": 15}]
        self.assertEqual(checkpoint.active_snapshot(None, "db", 20), {"checkpoint": 15})
        sleep.assert_called_once_with(0.1)
        for code, expected in [("60", 5), ("516", 1)]:
            snapshot.reset_mock()
            snapshot.side_effect = [error(code) for _ in range(expected)]
            with self.assertRaises(HTTPError):
                checkpoint.active_snapshot(None, "db", 20)
            self.assertEqual(snapshot.call_count, expected)


class ScanMode(unittest.TestCase):
    def test_full_and_incremental_keep_unordered_traversal(self):
        import guest_network
        with patch.object(guest_network, "ping", return_value=True), patch.object(guest_network.sp, "Popen") as start:
            task = start.return_value.__enter__.return_value
            task.poll.return_value = 0
            task.stdout = BytesIO()
            with self.assertRaisesRegex(ValueError, "missing active scan"):
                guest_network.run(["fixture"], {}, ".", None, "db", 100, "business-loss", None)
            env = start.call_args.kwargs["env"]
            self.assertNotIn("LAB_SCAN_CALLBACK_RESUME", env)
            self.assertIn("DEEPSYNC_LAB_SCAN_PAUSE_AFTER_BATCH_MS", env)

    def test_unordered_requires_live_epoch_and_no_early_publication(self):
        previous = dict(scan_state=0, scan_epoch="5")
        def observe(count=256, deleted=0, tombstones=0, state=None, saved=0):
            cursor = dict(phase=0, generation=1, observed_entries="0", saved=saved, event_time="7",
                          checkpoint_snapshot="baseline", incremental=1)
            sql = Mock(side_effect=[[{"result":1}], [cursor], [dict(n=count, tombstones=tombstones)],
                                    [state or dict(generation=0, epoch="5")], [dict(n=deleted)]])
            point = checkpoint.snapshot(sql, "db", 1000, resume=False, previous=previous)
            if point:
                self.assertIn("epoch=7", sql.call_args_list[2].args[0])
            return point
        point = observe()
        self.assertEqual((point["checkpoint"], point["durable_rows"], point["progress"]), (0, 256, .256))
        for count in (0, 1000):
            self.assertIsNone(observe(count))
        for wrong in (dict(deleted=1), dict(tombstones=1), dict(state=dict(generation=0, epoch="6")),
                      dict(state=dict(generation=1, epoch="7")), dict(saved=1)):
            with self.subTest(wrong=wrong), self.assertRaises(ValueError):
                observe(**wrong)
