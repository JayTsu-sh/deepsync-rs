"""Unprivileged guest side of the trusted before-start scan harness."""
import ipaddress
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import time
import urllib.request
import urllib.error

from fixtures.smb_tree import prepare
import guest_storage
import fixture_cleanup
from nfs_scan_driver import attempt_diagnostics, diagnostic_markers, require, run, terminal_reports


class Guest:
    def __init__(self, db, mode, pod):
        require(ipaddress.ip_address(pod) in ipaddress.ip_network("10.42.0.0/16"), "probe host")
        self.url = f"http://{pod}:8123"
        self.db = db
        self.mode = mode
        self.restart = None

    def watchdog(self):
        return subprocess.run(["systemctl", "is-active", "--quiet", f"cleanup-{self.db}.timer"]).returncode == 0

    def before_start(self, sql, db):
        print(json.dumps(dict(ready=db, hostname=socket.gethostname())), flush=True)
        require(sys.stdin.readline().strip() == self.mode, "controller did not authorize start")
        password = Path(os.environ["FI_CH_SESSION"]).read_text().splitlines()[1]
        req = urllib.request.Request(self.url,
            data=f"INSERT INTO {db}.fi_probe VALUES (1)".encode(),
            headers={"X-ClickHouse-User": db, "X-ClickHouse-Key": password})
        try:
            with urllib.request.urlopen(req, timeout=25) as response:
                require(response.status == 200, "probe write")
        except TimeoutError:
            # A Keeper election may delay the reply after commit. This table was
            # empty at lease creation. Never replay the insert or accept duplicates.
            print("probe write timed out, checking isolated table", file=sys.stderr)
        read = urllib.request.Request(self.url, data=f"SELECT count() FROM {db}.fi_probe".encode(),
                                      headers=req.headers)
        for attempt in range(4):
            with urllib.request.urlopen(read, timeout=3) as response:
                count = response.read().strip()
            if count == b"1":
                break
            require(count == b"0" and attempt < 3, "probe read")
            time.sleep(1)
        print(json.dumps(dict(probe=True)), flush=True)
        require(sys.stdin.readline().strip() == "start", "start barrier")


def main():
    info = json.loads(sys.stdin.readline())
    db = info["db"]
    require(re.fullmatch("fi8_[0-9a-f]{12}", db) and os.getuid() != 0, "guest identity")
    work = Path.cwd()
    require(work == Path("/var/tmp") / db / "work", "guest directory")
    session = work / "session"
    restarting = info["mode"] in ("restart", "cleanup")
    if info["mode"] != "watchdog":
        session.touch(mode=0o600, exist_ok=restarting)
    try:
        if info["mode"] != "watchdog":
            session.write_text(db + "\n" + info["password"] + "\n")
        response = execute(work, session, db, info, restarting)
    finally:
        fixture_cleanup.remove_private_files(work, "session")
    print(json.dumps(response), flush=True)


def execute(work, session, db, info, restarting):
    os.environ.update(FI_CH_SESSION=str(session), LAB_SCAN_CALLBACK_DRIVER=str(work.parent/"scan.sh"),
                      FI_NFS_ROOT="/mnt/fi8-nfs41", NO_PROXY="*", no_proxy="*")
    spec = info["manifest"]
    guest_storage.configure(spec["scenario"])
    source, destination = spec["scenario"]["path"].split("->")
    if "smb-rs" in (source, destination) and info["mode"] != "watchdog":
        password = info.pop("smb_password")
        require(re.fullmatch("[A-Za-z0-9_-]{30,50}", password), "invalid share profile")
        os.environ["FI_SMB_TEST_PASSWORD"] = password
    if source == "smb-rs":
        os.environ["FI_NFS_ROOT"] = "/mnt/fi8-nfs3/smb-target"
    if spec["scenario"]["phase"].startswith("migrate."):
        os.environ.update(LAB_COPY_RESULT_CALLBACK_DRIVER=str(work.parent/"copy.sh"),
                          FI_NFS_TARGET=("/mnt/fi8-nfs3/smb-target" if destination == "smb-rs" else "/mnt/fi8-" + destination),
                          PATH=str(work.parent) + os.pathsep + os.environ["PATH"])
    if source in ("nfs3", "nfs40", "nfs41"):
        os.environ["FI_NFS_ROOT"] = "/mnt/fi8-" + source
    if info["mode"] in ("cleanup", "watchdog"):
        require(run("restore", work, info, guest=Guest(db, info["mode"], info["pod"]))["healthy"],
                "storage cleanup")
        return {"clean": True}
    require(prepare(work/"dataset", spec["keywords"]["dataset"]) == info["dataset_sha256"], "fixture")
    guest = Guest(db, info["mode"], info["pod"])
    guest.restart = json.loads((work/"restart.json").read_text()) if restarting else None
    if not restarting:
        run("prepare", work, info, guest=guest)
    try:
        result = run("run", work, info, guest=guest)
        return dict(result=result)
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        # Preserve the failure across SSH without copying paths, messages, config or credentials.
        stage = "restarted" if restarting else ("after" if (work/"after").exists() else "baseline")
        path = work / stage / "callback.jsonl"
        job = "mig_result" if spec["scenario"]["phase"].startswith("migrate.") else "scan_result"
        failure = {"error": type(error).__name__}
        try:
            deliveries = list(map(json.loads, path.read_text().splitlines())) if path.exists() else []
            rows = terminal_reports(deliveries, job)
        except (ValueError, KeyError, TypeError, AttributeError):
            rows = {}
            failure["invalid_delivery"] = True
        failure["terminal_count"] = len(rows)
        if isinstance(error, urllib.error.HTTPError):
            failure["http_status"] = error.code
            code = error.headers.get("X-ClickHouse-Exception-Code", "")
            if re.fullmatch("[0-9]{1,6}", code):
                failure["ch_code"] = int(code)
        reasons = ("missing transport event", "ambiguous recovery events", "missing active scan",
                   "missing network baseline", "failure before injection", "missing migration progress",
                   "network still down", "recovery not observed", "network isolation", "inconsistent checkpoint rows", "premature commit", "task did not persist a partial scan",
                   "invalid snapshot token", "checkpoint or published generation changed during outage",
                   "partial cursor after interruption", "no durable partial checkpoint", "CH paths",
                   "advance", "restarted instead of resuming", "round kind", "scan not completed")
        if str(error) in reasons + ("no SMB injection window", "server window not armed",
                "unobserved SMB fault", "wrong fault reason or path", "no new SMB connection",
                "fault path outside manifest", "unexpected fault count", "permanent failure not reported",
                "wrong server errno", "fault archive mismatch", "unexpected publish", "incomplete diagnostics"):
            failure["reason"] = str(error)
        if rows:
            last = rows[max(rows)]
            events, omitted = attempt_diagnostics(deliveries, last["callback_identity"]["attempt_id"])
            failure["omitted_count"] = omitted
            known = {"Scan", "journal_unavailable"}
            failure["markers"] = diagnostic_markers(json.dumps(events).encode() + str(error).encode())
            failure["event_count"] = len(events)
            failure.update(task_errors=last["task_error_count"], entry_errors=last["detail"]["error_count"],
                           committed=last.get("generation_commit_result") == "committed",
                           diagnostics=sorted({e["code"] if e["code"] in known else "other" for e in events.values()}),
                           drain_timeout=any("Timed out checking previous scan database operations" in e["message"]
                                             for e in events.values()))
        print(json.dumps(dict(failure=failure)), flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
