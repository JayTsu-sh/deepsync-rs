"""Capture actual remote sender POSTs on a per-run loopback port."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import re
from pathlib import Path
import sys
import time
from threading import Thread

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from copy_takeover import request_body


# Connection loss may reach the mux or an in-flight stream first.
QUIC_DISCONNECT = re.compile(
    r"\bQUIC (?:connection closed|transport failed: QUIC (?:read|write) error: connection lost)\b"
)


@contextmanager
def capture(directory, combined=None):
    class Receiver(BaseHTTPRequestHandler):
        timeout = 3

        def log_message(self, *_):
            pass

        def do_POST(self):
            if self.path != "/callback":
                self.send_error(404)
                return
            report = json.loads(request_body(self))
            if report.get("task_error_count") or (report.get("detail") or {}).get("error_count") or report.get("diagnostics"):
                with (directory / "error-times.jsonl").open("a") as observations:
                    print(json.dumps([report["callback_identity"]["attempt_id"], time.monotonic_ns() // 1000000]),
                          file=observations)
            line = json.dumps(report) + "\n"
            for path in (directory/"callback.jsonl", combined):
                if path is not None:
                    with path.open("a") as output:
                        output.write(line)
            self.send_response(204)
            self.end_headers()

    with HTTPServer(("127.0.0.1", 0), Receiver) as server:
        thread = Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        try:
            yield str(server.server_port)
        finally:
            server.shutdown()
            thread.join()


def index_deliveries(reports, jobs):
    identities = {}
    batches = {}
    for report in reports:
        job = report["job_id"]
        if job not in jobs:
            raise ValueError("unexpected callback job")
        identity = report["callback_identity"]
        attempt = (identity["round_id"], identity["attempt_id"])
        if not all(isinstance(v, str) and v.strip() for v in attempt) or identities.setdefault(job, attempt) != attempt:
            raise ValueError("missing or changed callback identity")
        sequence = identity["sequence"]
        if type(sequence) is not int or sequence < 0:
            raise ValueError("invalid callback sequence")
        key = (job, sequence)
        if key in batches:
            if batches[key] != report:
                raise ValueError("conflicting delivery")
            continue
        if type(report["is_final"]) is not bool:
            raise ValueError("invalid final flag")
        batch = report.get("diagnostics")
        if not report["is_final"] and report.get("diagnostics_complete"):
            raise ValueError("progress marked complete")
        for event in (batch or {}).get("events", []):
            if (event.get("round_id"), event.get("attempt_id")) != attempt:
                raise ValueError("foreign diagnostic identity")
        batches[key] = report
    return identities, batches


def verify_counts(batches, job):
    # Transport order is irrelevant. A snapshot may grow until the first terminal batch.
    previous = (0, 0, 0)
    terminal = False
    for key in sorted(k for k in batches if k[0] == job):
        row = batches[key]
        counts = row["task_error_count"], row["detail"]["error_count"], row.get("target_preserved_count", 0)
        if (any(type(v) is not int or v < prior for v, prior in zip(counts, previous))
                or (terminal and (not row["is_final"] or counts != previous))):
            raise ValueError("inconsistent cumulative callback counts")
        previous, terminal = counts, row["is_final"]
    return previous[:2]


def verify_commit(finals, failed):
    # The planned faults interrupt the work before publication. A generic
    # process failure alone would not establish this outcome.
    expected = "not_committed" if failed else "committed"
    require(all(row.get("generation_commit_result") == expected for row in finals.values()),
            "unexpected generation commit")
    return expected


def require(ok, field):
    if not ok:
        raise ValueError(field)


def error_events(row, events):
    # Mirror consumer/stats/consumer.rs. The journal also stores informational
    # retention and skip events, which are not task or entry failures.
    errors = {}
    retained = skipped = 0
    for key, event in events.items():
        kind = (event.get("origin"), event.get("code"))
        if kind == ("target", "target_preserved"):
            scope = event["retention"]["scope"]
            require(scope in ("entry", "source_range"), "retention scope")
            retained += int(scope == "entry")
        elif kind == ("copy", "copy_skipped"):
            skipped += 1
        else:
            errors[key] = event
    # Integrity skips can also increment skipped_count without a copy diagnostic.
    preserved, total_skips = row.get("target_preserved_count", 0), row.get("skipped_count", 0)
    require(type(preserved) is int and preserved == retained
            and type(total_skips) is int and total_skips >= skipped, "diagnostic counters")
    return errors


def attempt_diagnostics(deliveries, attempt):
    events, batches = {}, {}
    for row in deliveries:
        if row["callback_identity"]["attempt_id"] != attempt:
            continue
        batch = row.get("diagnostics")
        if not batch:
            continue
        require(type(batch["omitted_count"]) is int and batch["omitted_count"] >= 0, "omitted count")
        require(batches.setdefault(batch["batch_id"], batch) == batch, "conflicting diagnostic batch")
        for event in batch["events"]:
            require(isinstance(event["event_id"], str) and event["event_id"].strip(), "missing diagnostic ID")
            require(event["attempt_id"] == attempt, "foreign diagnostic event")
            require(events.setdefault(event["event_id"], event) == event, "conflicting diagnostic event")
    return events, sum(b["omitted_count"] for b in batches.values())


def complete_summary(finals):
    # 交付可以乱序或重投。只有序号最大的无明细终报才代表交付完成。
    if not finals:
        raise ValueError("missing terminal callback")
    last = max(finals)
    for seq, row in finals.items():
        if row.get("diagnostics_complete") is not (seq == last):
            raise ValueError("incomplete or conflicting terminal callback")
    if finals[last].get("diagnostics") is not None:
        raise ValueError("missing summary after diagnostic batch")
    return finals[last]


def verify(reports, first, second, partition):
    identities, batches = index_deliveries(reports, {first, second})
    finals = {}
    errors = {}
    for (job, sequence), report in batches.items():
        if report["is_final"]:
            expected = int(partition and job == first)
            if report["task_error_count"] != expected or report["detail"]["error_count"] != 0:
                raise ValueError("wrong terminal counts")
            finals.setdefault(job, []).append(sequence)
        batch = report.get("diagnostics") or {}
        if batch.get("omitted_count", 0) != 0:
            raise ValueError("omitted diagnostics")
        for event in batch.get("events", []):
            if (job != first or not partition or event["code"] != "Copy"
                    or not QUIC_DISCONNECT.search(event["message"])
                    or not event["event_id"] or errors.setdefault(event["event_id"], event) != event):
                raise ValueError("unexpected callback diagnostic")

    for job in ([first, second] if partition else [second]):
        verify_counts(batches, job)
        sequences = finals[job]
        last = max(sequences)
        if last != max(seq for owner, seq in batches if owner == job):
            raise ValueError("progress after terminal callback")
        complete_summary({seq: batches[job, seq] for seq in sequences})
    if partition:
        if len(errors) != 1 or identities[first] == identities[second]:
            raise ValueError("expected one QUIC diagnostic and distinct attempts")
    elif first in finals:
        raise ValueError("unexpected terminal callback before SIGKILL")
