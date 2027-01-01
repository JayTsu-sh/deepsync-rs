import json
import unittest
from unittest.mock import patch

import scan_generation_result as lab


def report(attempt, seq):
    return {"callback_identity": {"round_id": "round", "attempt_id": attempt, "sequence": seq}}


def scan_detail(seq, **changes):
    event = {
        "event_id": f"event-{seq}",
        "sequence": seq,
        "origin": "operation",
        "code": "Scan",
        "attempt_id": "current",
        "round_id": "round",
    }
    return dict(report("current", seq), diagnostics_complete=False, diagnostics={"events": [{**event, **changes}]})


def row(value, revision):
    identity = value["callback_identity"]
    envelope = {"job_id": "j", "identity": identity, "payload_json": json.dumps(value)}
    return dict(identity, kind=2, delivery_revision=str(revision), payload_json=json.dumps(envelope))


def diagnostic(value, revision, **changes):
    event, = value["diagnostics"]["events"]
    event = {**event, **changes}
    key = {k: event[k] for k in ("round_id", "attempt_id", "sequence")}
    return dict(key, kind=1, delivery_revision=str(revision), payload_json=json.dumps(event))


class ReportDeadlineTests(unittest.TestCase):
    def test_late_attempt_does_not_replace_current_or_complete_a_missing_batch(self):
        current = report("current", 2)
        late = report("late", 9)
        for received in ([current], []):
            with (
                self.subTest(received=received),
                patch.object(
                    lab, "archived_reports", side_effect=[[late], [late, current]]
                ) as read,
                patch.object(lab.time, "sleep"),
            ):
                self.assertEqual(
                    lab.wait_for_reports("d", "j", "current", received), [current]
                )
                self.assertEqual(read.call_count, 2)

    def test_conflicting_attempt_or_sequence_cannot_pass(self):
        current = report("current", 2)
        changed = dict(current, modified=True)
        for received, saved in (
            ([report("late", 9)], [report("late", 9)]),
            ([current, report("late", 9)], [current, report("late", 9)]),
            ([current, changed], [current, changed]),
            ([current], [current, changed]),
        ):
            with (
                self.subTest(received=received, saved=saved),
                patch.object(lab, "archived_reports", return_value=saved),
                self.assertRaises(AssertionError),
            ):
                lab.wait_for_reports("d", "j", "current", received)

    def test_driver_requires_one_process_identity_even_when_only_a_late_report_exists(
        self,
    ):
        attempt = "00000000-0000-4000-8000-000000000003"
        line = f"Lab final report identity attempt_id={attempt} first=4 last=6\n"
        self.assertEqual(lab.process_final_range(line), (attempt, 4, 6))
        for invalid in (
            "",
            line + line,
            line.replace("first=4", "first=0"),
            line.replace("last=6", "last=3"),
        ):
            with self.assertRaises(AssertionError):
                lab.process_final_range(invalid)
        with (
            patch.object(lab, "archived_reports", return_value=[report("late", 9)]),
            patch.object(lab.time, "monotonic", side_effect=[0, 0, 2]),
        ):
            self.assertEqual(lab.wait_for_reports("d", "j", attempt, []), [])

    def test_archive_waits_for_the_current_delivery_and_round_diagnostics(self):
        detail = dict(scan_detail(1), job_id="j")
        summary = dict(report("current", 2), job_id="j", diagnostics_complete=True)
        accepted = [row(summary, 1), row(detail, 1), diagnostic(detail, 1)]
        pending = diagnostic(detail, 0, attempt_id="old")
        other = diagnostic(detail, 0, attempt_id="old", round_id="unrelated")
        for snapshot in (
            [row(summary, 0), row(detail, 1)],
            [row(summary, 1), row(detail, 0)],
            [pending, *accepted],
            [*accepted, pending],
        ):
            with (
                self.subTest(snapshot=snapshot),
                patch.object(lab, "sql", return_value="1"),
                patch.object(lab, "rows", side_effect=[snapshot, [other, *accepted]]) as read,
                patch.object(lab.time, "sleep"),
            ):
                saved = lab.wait_for_reports("d", "j", "current", [detail, summary, detail])
                self.assertEqual(saved, [summary, detail])
                self.assertEqual(read.call_count, 2)

        # CLI 无接收端。暂存阶段失败后同轮重试，旧执行可以保留未确认诊断。
        cli = row(summary, 0)
        current = diagnostic(detail, 0)
        for received, snapshot, expected in (
            ([], [pending, cli], [summary]),
            ([], [cli, pending], [summary]),
            ([], [current, row(detail, 0)], [detail]),
            ([], [cli, current], []),
            ([], [row(summary, 1)], []),
            ([], [row(detail, 0), dict(current, delivery_revision="1")], []),
            ([summary], [row(summary, 0)], []),
            ([summary], [row(summary, 1), pending], []),
        ):
            with (
                self.subTest(received=received, snapshot=snapshot),
                patch.object(lab, "sql", return_value="1"),
                patch.object(lab, "rows", return_value=snapshot),
                patch.object(lab.time, "monotonic", side_effect=[0, 0, 1, 2]),
                patch.object(lab.time, "sleep"),
            ):
                self.assertEqual(lab.wait_for_reports("d", "j", "current", received), expected)

    def test_diagnostic_payload_and_delivery_are_proven_in_one_snapshot(self):
        detail = dict(scan_detail(1), job_id="j")
        summary = dict(report("current", 2), job_id="j", diagnostics_complete=True)
        for callback, periodic in ((False, False), (True, False), (True, True)):
            revision = int(callback)
            archive = [row(detail, revision)] if not periodic else []
            if callback:
                archive.append(row(summary, revision))
            original = diagnostic(detail, revision)

            def read(records, archive=archive, callback=callback, periodic=periodic):
                with patch.object(lab, "sql", return_value="1"), patch.object(lab, "rows", return_value=records):
                    return lab.archived_reports("d", "j", attempt="current", callback=callback,
                                                periodic=[detail] if periodic else [])

            self.assertTrue(read([original, *archive]))
            for records in ([], [dict(original, delivery_revision=str(1 - revision))],
                            [diagnostic(detail, revision, event_id="other")],
                            [diagnostic(detail, revision, code="other")],
                            [diagnostic(detail, revision, sequence=2)],
                            [diagnostic(detail, revision, attempt_id="old")],
                            [original, diagnostic(detail, revision, sequence=2, event_id="lost")]):
                with self.subTest(callback=callback, periodic=periodic, records=records):
                    self.assertFalse(read([*archive, *records]))
            for records in ([original, original], [dict(original, sequence=2)],
                            [diagnostic(detail, revision, sequence=True)]):
                with self.assertRaises(AssertionError):
                    read([*archive, *records])

    def test_partial_reads_cannot_combine_a_periodic_ack_and_final_ack(self):
        detail = dict(scan_detail(1), job_id="j")
        summary = dict(report("current", 2), job_id="j", diagnostics_complete=True)
        snapshots = [[row(summary, 1), diagnostic(detail, 0)], [diagnostic(detail, 1), row(summary, 0)]]
        with (patch.object(lab, "sql", return_value="1"),
              patch.object(lab, "rows", side_effect=snapshots) as read,
              patch.object(lab.time, "monotonic", side_effect=[0, 0, 0, 1, 1, 2]),
              patch.object(lab.time, "sleep")):
            self.assertEqual(lab.wait_for_reports("d", "j", "current", [summary], [detail, detail]), [])
            self.assertEqual(read.call_count, 2)

    def test_current_detail_cannot_borrow_an_older_journal_failure(self):
        detail = dict(scan_detail(1), job_id="j")
        old = dict(scan_detail(2, origin="diagnostics", code="journal_unavailable", attempt_id="old"), job_id="j")
        summary = dict(report("current", 3), job_id="j", diagnostics_complete=False, task_error_count=2)
        snapshot = [diagnostic(old, 1), row(detail, 1), row(old, 1), row(summary, 1)]
        with patch.object(lab, "sql", return_value="1"), patch.object(lab, "rows", return_value=snapshot):
            self.assertFalse(lab.archived_reports("d", "j", attempt="current", callback=True))

    def test_only_a_current_journal_failure_can_explain_memory_only_events(self):
        detail = dict(scan_detail(1), job_id="j")
        journal = dict(scan_detail(2, origin="diagnostics", code="journal_unavailable"), job_id="j")
        summary = dict(report("current", 3), job_id="j", diagnostics_complete=False, task_error_count=2)
        for final, include in ((summary, True), (dict(summary, diagnostics_complete=True), False),
                               (dict(summary, task_error_count=1), False)):
            snapshot = [row(item, 1) for item in [detail, journal, final]]
            with patch.object(lab, "sql", return_value="1"), patch.object(lab, "rows", return_value=snapshot):
                self.assertEqual(bool(lab.archived_reports("d", "j", attempt="current", callback=True)), include)
                snapshot.append(diagnostic(detail, 1, code="wrong"))
                self.assertFalse(lab.archived_reports("d", "j", attempt="current", callback=True))

    def test_json_types_survive_callback_retries_and_archive_comparison(self):
        summary = dict(report("current", 1), diagnostics_complete=True, task_error_count=1)
        for change in ({"diagnostics_complete": 1}, {"task_error_count": True}, {"task_error_count": 1.0}):
            altered = {**summary, **change}
            with self.assertRaises(AssertionError):
                lab.check_report_identities([summary, altered], "current")
            with (patch.object(lab, "archived_reports", return_value=[summary]),
                  patch.object(lab.time, "monotonic", side_effect=[0, 0, 1, 2]),
                  patch.object(lab.time, "sleep")):
                self.assertFalse(lab.wait_for_reports("d", "j", "current", [altered]))
        lab.check_report_identities([summary, dict(reversed(list(summary.items())))], "current")

    def test_detail_and_periodic_omissions_cannot_be_declared_complete(self):
        summary = dict(report("current", 2), diagnostics_complete=True)
        detail = scan_detail(1)
        for invalid in (dict(detail, diagnostics_complete=True),
                        dict(detail, diagnostics={**detail["diagnostics"], "omitted_count": 1})):
            with self.assertRaises(AssertionError):
                lab.check_final_delivery([summary], 2, 2, periodic=[invalid])
            with self.assertRaises(AssertionError):
                lab.check_final_delivery([invalid, summary], 1, 2)

    def test_normal_callback_requires_complete_summary_even_when_reports_agree(self):
        for details in ([], [scan_detail(1)]):
            last = len(details) + 1
            summary = dict(report("current", last), diagnostics_complete=False)
            with self.assertRaises(AssertionError):
                lab.check_final_delivery([*details, summary], 1, last)

    def test_only_current_journal_failure_explains_an_incomplete_summary(self):
        summary = dict(report("current", 3), task_error_count=2, diagnostics_complete=False)
        detail = scan_detail(1)
        journal = scan_detail(2, origin="diagnostics", code="journal_unavailable")

        def check(event, final):
            lab.check_final_delivery([final], 3, 3, failed=True, periodic=[event, detail])

        check(journal, summary)
        for changes in ({"round_id": "old"}, {"attempt_id": "old"}):
            stale = scan_detail(2, origin="diagnostics", code="journal_unavailable", **changes)
            with self.assertRaises(AssertionError):
                check(stale, summary)
            if "round_id" in changes:
                with self.assertRaises(AssertionError):
                    check(stale, dict(summary, diagnostics_complete=True))
            else:
                check(stale, dict(summary, diagnostics_complete=True))
        for bad in (dict(summary, task_error_count=1), dict(summary, diagnostics_complete=True)):
            with self.assertRaises(AssertionError):
                check(journal, bad)

    def test_archive_identity_matches_storage_key_envelope_and_callback(self):
        value = dict(report("current", 2), job_id="j")
        identity = value["callback_identity"]
        envelope = {
            "identity": identity,
            "job_id": "j",
            "payload_json": json.dumps(value),
        }
        key = {**identity, "sequence": "2", "kind": 2, "delivery_revision": "0"}
        invalid = [
            (key, {**envelope, "job_id": "other"}),
            (
                key,
                {**envelope, "payload_json": json.dumps(dict(value, job_id="other"))},
            ),
        ]
        for field, other in (
            ("attempt_id", "old"),
            ("round_id", "old"),
            ("sequence", 9),
        ):
            invalid.append(({**key, field: other}, envelope))
            invalid.append((key, {**envelope, "identity": {**identity, field: other}}))
        for bad_key, bad_envelope in invalid:
            row = {**bad_key, "payload_json": json.dumps(bad_envelope)}
            with (
                self.subTest(row=row),
                patch.object(lab, "sql", return_value="1"),
                patch.object(lab, "rows", return_value=[row]),
                self.assertRaises(AssertionError),
            ):
                lab.archived_reports("d", "j")
        with (
            patch.object(lab, "sql", return_value="1"),
            patch.object(
                lab,
                "rows",
                return_value=[{**key, "payload_json": json.dumps(envelope)}],
            ),
        ):
            self.assertEqual(lab.archived_reports("d", "j"), [value])

    def test_callback_must_receive_every_archived_batch_and_the_summary(self):
        detail, summary = report("current", 1), report("current", 2)
        for received in ([detail], [summary], [summary, summary, detail]):
            with (
                self.subTest(received=received),
                patch.object(lab, "archived_reports", return_value=[detail, summary]),
                patch.object(lab.time, "monotonic", side_effect=[0, 0, 1, 2]),
                patch.object(lab.time, "sleep"),
            ):
                result = lab.wait_for_reports("d", "j", "current", received)
                self.assertEqual(
                    result, [detail, summary] if len(received) == 3 else []
                )

    def test_matching_detail_only_is_not_a_final_callback_summary(self):
        detail = dict(report("current", 1), diagnostics={"events": ["error"]})
        summary = dict(report("current", 2), diagnostics_complete=False)
        with (
            patch.object(lab, "archived_reports", return_value=[detail]),
            self.assertRaises(AssertionError),
        ):
            lab.wait_for_reports("d", "j", "current", [detail])
        with patch.object(lab, "archived_reports", return_value=[detail, summary]):
            self.assertEqual(
                lab.wait_for_reports("d", "j", "current", [summary, detail]),
                [detail, summary],
            )

    def test_preflight_needs_the_current_scan_error_even_when_both_summaries_match(
        self,
    ):
        summary = dict(
            report("current", 2), task_error_count=1, diagnostics_complete=True
        )
        detail = scan_detail(1)

        def verify(values, resume=False):
            lab.check_final_delivery(
                values, 1, 2, failed=True, preflight=True, resume=resume
            )

        verify([summary, detail, detail])
        for changed in (
            {"attempt_id": "old"},
            {"round_id": "old"},
            {"code": "journal_unavailable"},
        ):
            with self.subTest(changed=changed), self.assertRaises(AssertionError):
                verify([scan_detail(1, **changed), summary])
        incomplete = dict(summary, diagnostics_complete=False, task_error_count=2)
        with self.assertRaises(AssertionError):
            verify([detail, incomplete])
        with self.assertRaises(AssertionError):
            verify([detail, incomplete], resume=True)
        combined = scan_detail(1)
        combined["diagnostics"]["events"].append(
            scan_detail(2, origin="diagnostics", code="journal_unavailable")["diagnostics"]["events"][0]
        )
        verify([combined, incomplete], resume=True)
        with self.assertRaises(AssertionError):
            lab.check_final_delivery([summary], 2, 2, preflight=True, resume=True)

    def test_final_range_catches_joint_loss_before_between_or_after_details(self):
        for start in (1, 4):
            first = scan_detail(start)
            second = scan_detail(
                start + 1, origin="diagnostics", code="journal_unavailable"
            )
            summary = dict(
                report("current", start + 2),
                task_error_count=2,
                diagnostics_complete=False,
            )

            def verify(values, start=start):
                lab.check_final_delivery(
                    values,
                    start,
                    start + 2,
                    failed=True,
                    preflight=start == 1,
                    resume=True,
                )

            verify([second, summary, first, first])
            for received in (
                [first, summary],
                [first, first, summary],
                [summary],
                [second, summary],
                [first, second],
                [first, report("current", start + 1), summary],
                [first, second, report("current", start + 3)],
            ):
                with self.subTest(received=received), self.assertRaises(AssertionError):
                    verify(received)

    def test_scan_error_may_be_delivered_periodically_before_final_summary(self):
        summary = dict(report("current", 4), diagnostics_complete=True)
        lab.check_final_delivery(
            [summary], 4, 4, failed=True, periodic=[scan_detail(3)]
        )
        wrong_round = scan_detail(3)
        wrong_round["callback_identity"]["round_id"] = "old"
        for periodic in (
            [wrong_round],
            [],
            [scan_detail(3, attempt_id="old")],
            [dict(scan_detail(3), callback_identity=report("old", 3)["callback_identity"])],
            [scan_detail(4)],
        ):
            with self.assertRaises(AssertionError):
                lab.check_final_delivery(
                    [summary], 4, 4, failed=True, periodic=periodic
                )
        with self.assertRaises(AssertionError):
            lab.check_final_delivery(
                [summary], 4, 4, failed=True, preflight=True, periodic=[scan_detail(3)]
            )

    def test_diagnostic_uniqueness_is_independent_of_callback_retries(self):
        detail = dict(scan_detail(1), job_id="j")
        event, = detail["diagnostics"]["events"]
        summary = dict(report("current", 3), job_id="j", diagnostics_complete=True, task_error_count=1)
        for changes in ({}, {"code": "changed"}, {"event_id": "other"}, {"sequence": 2}):
            other = dict(event, **changes)
            combined = dict(detail, diagnostics={"events": [event, other]})
            second = dict(detail, **report("current", 2), diagnostics={"events": [other]})
            stored = [diagnostic(detail, 1)]
            if other["sequence"] != event["sequence"]:
                stored.append(diagnostic(second, 1))
            for batches, periodic in (
                ([dict(combined, **report("current", 2)), summary], []),
                ([detail, second, summary], []),
                ([second, summary], [detail]),
                ([summary], [detail, second]),
            ):
                snapshot = [*stored, *(row(item, 1) for item in batches)]
                with self.subTest(changes=changes, periodic=len(periodic), batches=len(batches)):
                    with self.assertRaisesRegex(AssertionError, "duplicate diagnostic"):
                        lab.check_final_delivery(batches, 4 - len(batches), 3, failed=True, periodic=periodic)
                    with (patch.object(lab, "sql", return_value="1"),
                          patch.object(lab, "rows", return_value=snapshot),
                          self.assertRaisesRegex(AssertionError, "duplicate diagnostic")):
                        lab.wait_for_reports("d", "j", "current", batches, periodic)
            with self.assertRaisesRegex(AssertionError, "duplicate diagnostic"):
                lab.check_final_delivery([combined], 1, 1, failed=True, callback=False)

    def test_recovered_event_can_share_sequence_but_not_identity_with_current_event(self):
        current = dict(scan_detail(1), job_id="j")
        old = dict(scan_detail(2, attempt_id="old", sequence=1, event_id="old-1"), job_id="j")
        summary = dict(report("current", 3), job_id="j", diagnostics_complete=True, task_error_count=1)
        for first in (1, 2, 3):
            progress = [current, old][:first - 1] * 2
            batches = [summary, *[old, current][:3 - first]]
            received = batches * 2
            snapshot = [diagnostic(old, 1), diagnostic(current, 1), *(row(item, 1) for item in batches)]
            with (self.subTest(first=first), patch.object(lab, "sql", return_value="1"),
                  patch.object(lab, "rows", return_value=snapshot)):
                lab.check_final_delivery(received, first, 3, failed=True, periodic=progress, resume=True)
                self.assertEqual(lab.wait_for_reports("d", "j", "current", received, progress), batches)

    def test_duplicate_final_rows_are_not_http_redeliveries(self):
        detail = scan_detail(1)
        summary = report("current", 2)
        for rows in ([summary], [detail, summary]):
            for repeated in rows:
                for received in ([], rows + rows):
                    with (
                        self.subTest(rows=rows, repeated=repeated, http=bool(received)),
                        patch.object(lab, "archived_reports", return_value=[repeated, *rows]),
                        self.assertRaisesRegex(AssertionError, "duplicate archive"),
                    ):
                        lab.wait_for_reports("d", "j", "current", received)

    def test_cli_preflight_requires_current_unacknowledged_scan_detail(self):
        def verify(value, resume=False):
            lab.check_final_delivery(
                [value], 1, 1, failed=True, preflight=True, resume=resume, callback=False
            )

        def final(**changes):
            return dict(scan_detail(1, **changes), task_error_count=1, diagnostics_complete=False)

        verify(final())
        incomplete = dict(final(), task_error_count=2)
        with self.assertRaises(AssertionError):
            verify(incomplete, resume=True)
        incomplete["diagnostics"]["events"].append(
            scan_detail(2, origin="diagnostics", code="journal_unavailable")["diagnostics"]["events"][0]
        )
        verify(incomplete, resume=True)
        with self.assertRaises(AssertionError):
            lab.check_final_delivery(
                [dict(report("current", 1), task_error_count=1, diagnostics_complete=False)],
                1, 1, callback=False, preflight=True
            )
        for bad in (
            dict(report("current", 1), task_error_count=1, diagnostics_complete=True),
            dict(final(), diagnostics_complete=True),
            final(attempt_id="old"),
            final(round_id="old"),
            final(origin="diagnostics"),
            final(code="journal_unavailable"),
        ):
            for resume in (True, False):
                with self.subTest(bad=bad, resume=resume), self.assertRaises(AssertionError):
                    verify(bad, resume=resume)

    def test_preflight_cannot_mix_stale_and_current_details(self):
        for changes in ({"round_id": "old"}, {"attempt_id": "old"}):
            detail = scan_detail(1)
            detail["diagnostics"]["events"].extend(scan_detail(1, event_id="older", **changes)["diagnostics"]["events"])
            summary = dict(report("current", 2), task_error_count=1, diagnostics_complete=True)
            cli = dict(detail, task_error_count=1, diagnostics_complete=False)
            for callback, values in ((False, [cli]), (True, [detail, summary])):
                with self.subTest(changes=changes, callback=callback):
                    if "round_id" in changes:
                        with self.assertRaises(AssertionError):
                            lab.check_final_delivery(values, 1, len(values), callback=callback, failed=True, resume=True)
                    else:
                        lab.check_final_delivery(values, 1, len(values), callback=callback, failed=True, resume=True)
                    with self.assertRaises(AssertionError):
                        lab.check_final_delivery(
                            values, 1, len(values), callback=callback, failed=True, resume=True, preflight=True
                        )

    def test_matching_reports_must_arrive_before_deadline(self):
        a, b, old = report("new", 1), report("new", 2), report("old", 1)
        for elapsed, received, expected in (
            (1.99, [a, b, a], [b, a]),
            (2, [a, b], []),
            (3, [], []),
            (3, [a, b], []),
        ):
            with self.subTest(elapsed=elapsed, received=received):
                now = [0]

                def read(*args, now=now, elapsed=elapsed, **kwargs):
                    now[0] = elapsed
                    return [old, old, b, a]

                with (
                    patch.object(lab.time, "monotonic", lambda now=now: now[0]),
                    patch.object(lab, "archived_reports", read),
                ):
                    self.assertEqual(
                        lab.wait_for_reports("d", "j", "new", received), expected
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
            self.assertEqual(lab.wait_for_reports("d", "j", "new", [a, b]), [])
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
            self.assertEqual(lab.wait_for_reports("d", "j", "new", [a, b]), [b, a])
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
