import unittest
from unittest.mock import patch

import scan_generation_result as lab


def report(attempt, seq):
    return {"callback_identity": {"attempt_id": attempt, "sequence": seq}}


class ReportDeadlineTests(unittest.TestCase):
    def test_matching_reports_must_arrive_before_deadline(self):
        a, b, old = report("new", 1), report("new", 2), report("old", 1)
        for elapsed, received, expected in (
            (1.99, [a, b], [b, b, a]),
            (2, [a, b], []),
            (3, [], []),
            (3, [a, b], []),
        ):
            with self.subTest(elapsed=elapsed, received=received):
                now = [0]

                def read(*args, now=now, elapsed=elapsed, **kwargs):
                    now[0] = elapsed
                    return [old, b, b, a]

                with (
                    patch.object(lab.time, "monotonic", lambda now=now: now[0]),
                    patch.object(lab, "archived_reports", read),
                ):
                    self.assertEqual(
                        lab.wait_for_reports("d", "j", {"old"}, received), expected
                    )

    def test_incomplete_or_stale_attempt_cannot_extend_wait(self):
        a, b = report("new", 1), report("new", 2)
        now = [0]

        def sleep(seconds):
            now[0] += seconds

        def read(*args, **kwargs):
            self.assertLess(now[0], 2)
            now[0] = 1.99
            return [report("old", 1), dict(a, changed=True), b]

        with (
            patch.object(lab.time, "monotonic", lambda: now[0]),
            patch.object(lab.time, "sleep", sleep),
            patch.object(lab, "archived_reports", read),
        ):
            self.assertEqual(lab.wait_for_reports("d", "j", {"old"}, [a, b]), [])
            self.assertEqual(now[0], 2)

    def test_existence_check_and_query_share_the_same_deadline(self):
        with (
            patch.object(lab, "sql", return_value="1") as exists,
            patch.object(lab, "rows", return_value=[]) as rows,
        ):
            self.assertEqual(lab.archived_reports("d", "j", 2), [])
            self.assertEqual(exists.call_args.kwargs["deadline"], 2)
            self.assertEqual(rows.call_args.kwargs["deadline"], 2)

    def test_reports_from_separate_polls_do_not_combine(self):
        a, b = report("new", 1), report("new", 2)
        with (
            patch.object(
                lab, "archived_reports", side_effect=[[a], [b], [b, a]]
            ) as read,
            patch.object(lab.time, "sleep"),
        ):
            self.assertEqual(lab.wait_for_reports("d", "j", set(), [a, b]), [b, a])
            self.assertEqual(read.call_count, 3)

    def test_expired_read_never_connects_and_failed_read_reaps_timer(self):
        with (
            patch("copy_takeover.http.client.HTTPConnection") as connect,
            patch("copy_takeover.threading.Timer") as timer,
            patch.object(lab.time, "monotonic", return_value=1.75),
        ):
            with self.assertRaises(TimeoutError):
                lab.sql("SELECT 1", deadline=1.75)
            connect.assert_not_called()
            connection = connect.return_value
            connection.getresponse.side_effect = ConnectionResetError
            with self.assertRaises(ConnectionResetError):
                lab.sql("SELECT 1", deadline=2)
            self.assertEqual(connect.call_args.kwargs["timeout"], 0.25)
            self.assertEqual(timer.call_args.args[0], 0.25)
            timer.return_value.cancel.assert_called_once()
            timer.return_value.join.assert_called_once()
            connection.close.assert_called_once()


class SnapshotCollectionTests(unittest.TestCase):
    def test_counts_only_scan_snapshot_enumeration(self):
        predicate = " WHERE DATABASE='D' AND STARTSWITH(NAME,'SCAN_CUT_0123_')"
        for table in ("SYSTEM.TABLES", "CLUSTERALLREPLICAS(`CH`, SYSTEM.TABLES)"):
            query = f"SELECT DISTINCT NAME FROM {table}" + predicate
            with self.subTest(table=table):
                self.assertTrue(lab.is_snapshot_collection(query))
                for other in (
                    query.replace("SCAN_CUT_", "SCAN_RESUME_"),
                    query.replace("DISTINCT NAME", "COUNT()"),
                    query.replace("DISTINCT NAME", "NAME"),
                    "SELECT 1 WHERE EXISTS (" + query + ")",
                    query.replace("SYSTEM.TABLES", "SYSTEM.PROCESSES"),
                    query.replace(predicate, " WHERE DATABASE='D' AND NAME='SCAN_CUT_0123_'"),
                ):
                    self.assertFalse(lab.is_snapshot_collection(other), other)
