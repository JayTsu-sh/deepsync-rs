from io import BytesIO
from queue import Queue
import unittest
from unittest.mock import patch

import guest_network as network


class TransportEvents(unittest.TestCase):
    def test_recovery_uses_product_duration(self):
        events = Queue()
        network.recovery_events(BytesIO(
            b"ignore misleading private message\n"
            b"WARN ClickHouse connection recovery started operation=1\n"
            b"INFO ClickHouse connection recovery finished \x1b[3mrecovery_ms\x1b[0m\x1b[2m=\x1b[0m843\n"), events)
        self.assertEqual(events.get_nowait()[0], "detected")
        outcome, _, elapsed = events.get_nowait()
        self.assertEqual((outcome, elapsed), ("finished", 843))
        self.assertTrue(events.empty())

    def test_no_missing_duration_or_exhaustion_counted_as_success(self):
        events = Queue()
        network.recovery_events(BytesIO(
            b"ClickHouse connection recovery window exhausted recovery_ms=3001\n"
            b"ClickHouse connection recovery finished\n"), events)
        self.assertEqual(events.get_nowait()[0], "exhausted")
        self.assertIsNone(events.get_nowait()[2])

    def test_migration_requires_current_execution_and_partial_confirmations(self):
        for n in (0, 23, 100):
            replies = iter([[{"result": 1}], [{"result": 1}], [{"execution_id": "current"}], [{"n": n}]])
            queries = []
            def sql(statement):
                queries.append(statement)
                return next(replies)
            point = network.migration_progress(sql, "test_db", 100, 2)
            self.assertIn("copy_sequence=2", queries[-1])
            self.assertIn("copy_execution_id='current'", queries[-1])
            self.assertEqual(point and point["progress"], 0.23 if n == 23 else None)

    def test_probe_rechecks_both_links_without_changing_product_elapsed_time(self):
        from unittest.mock import patch
        with patch.object(network, "ping", side_effect=[False, True, True]) as ping, patch("time.sleep"):
            network.wait_for_links("target", "other")
            self.assertEqual([call.args[0] for call in ping.call_args_list], ["target", "target", "other"])
        with self.assertRaisesRegex(ValueError, "missing transport event"):
            network.next_event(Queue(), 0)

    def test_isolation_requires_opposite_link_and_allows_propagation(self):
        from unittest.mock import patch
        with patch.object(network, "link_up", side_effect=[True,False,False,False,True]), patch("time.sleep"):
            network.wait_isolated("target", "other")
        with patch.object(network, "link_up", return_value=True), patch("time.monotonic", side_effect=[0,1,3]), patch("time.sleep"):
            with self.assertRaisesRegex(ValueError, "network isolation"):
                network.wait_isolated("target", "other")

    def test_resume_includes_only_known_interrupted_execution_with_active_successor(self):
        queries = []
        replies = iter([[{"result": 1}], [{"result": 1}], [{"execution_id": "next"}], [{"n": 4}]])
        def sql(statement):
            queries.append(statement)
            return next(replies)
        self.assertEqual(network.migration_progress(sql, "db", 8, 2, "prior")["checkpoint"], 4)
        self.assertIn("sequence=2", queries[2])
        self.assertIn("copy_sequence=1 AND copy_execution_id='prior'", queries[-1])
        self.assertIn("copy_sequence=2 AND copy_execution_id='next'", queries[-1])
        replies = iter([[{"result": 1}], [{"result": 1}], []])
        self.assertIsNone(network.migration_progress(sql, "db", 8, 2, "prior"))
        replies = iter([[{"result": 1}], [{"result": 1}], [{"execution_id": "prior"}]])
        with self.assertRaisesRegex(ValueError, "invalid interrupted execution"):
            network.migration_progress(sql, "db", 8, 2, "prior")

    def test_resume_observes_partial_bytes_only_during_prepared_successor(self):
        for size in (0, 64 * 1024**2, 96 * 1024**2):
            replies = iter([[{"result": 1}], [{"result": 1}], [{"execution_id": "second"}]])
            point = network.migration_progress(lambda _: next(replies), "db", 8, 2, "first", lambda: size)
            if size == 64 * 1024**2:
                self.assertEqual(point, dict(unit="bytes", progress=2/3, checkpoint=size))
            else:
                self.assertIsNone(point)

    @patch("guest_network.ping", return_value=True)
    @patch("guest_network.sp.Popen")
    def test_pre_window_exit_preserves_failure_but_never_accepts_success(self, popen, ping):
        child = popen.return_value.__enter__.return_value
        for code in (101, 0):
            child.poll.return_value = child.returncode = code
            child.stdout = BytesIO()
            args = (["fixture"], {}, ".", None, "db", 100, "business-loss", None)
            if code:
                with patch("sys.stderr"):
                    result = network.run(*args)
                self.assertEqual(result.returncode, code)
            else:
                with self.assertRaisesRegex(ValueError, "missing active scan"):
                    network.run(*args)
