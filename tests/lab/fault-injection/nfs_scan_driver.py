#!/usr/bin/env python3
"""Normal NFS scan adapter. Requires an isolated, empty database per invocation."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess as sp
import sys
import time
import urllib.request

from remote_callback import capture


def require(ok, field):
    if not ok:
        raise ValueError(field)


def inventory(root, expected):
    paths = []
    for path in root.rglob("*"):
        name = path.relative_to(root).as_posix()
        require(not path.is_symlink(), "symlink")
        if path.is_file():
            require(hashlib.sha256(path.read_bytes()).hexdigest() == expected["files"][name]["sha256"], "hash")
        else:
            require(name in expected["dirs"], "directory")
        paths.append(name)
    require(sorted(paths) == sorted(expected["dirs"] + list(expected["files"])), "paths")
    return paths


def run(action, work, request):
    manifest = request["manifest"]
    case = manifest["scenario"]
    require(case["fault"] == "normal" and case["phase"] in ("scan.full", "scan.incremental"), "unsupported scenario")
    profile = case["path"].split("->")[0]
    version = {"nfs3": "3", "nfs40": "4.0", "nfs41": "4.1"}[profile]
    mount = Path(os.environ["FI_NFS_ROOT"])
    device, options = sp.check_output(["findmnt", "-n", "-o", "SOURCE,OPTIONS", "--mountpoint", mount], text=True).split()
    require("vers=" + version in options.split(","), "NFS version")
    host, export = device.split(":", 1)
    require(re.fullmatch(r"[0-9.]+", host) and re.fullmatch(r"/[a-zA-Z0-9_/-]+", export), "mount")
    session = Path(os.environ["FI_CH_SESSION"])
    require(session.is_file() and not session.is_symlink() and not session.stat().st_mode & 0o077,
            "private session file")
    db, password = session.read_text().splitlines()
    require(re.fullmatch("fi8_[0-9a-f]{12}", db) and re.fullmatch("[0-9a-f]{48}", password), "session")
    url = "http://127.0.0.1:29123"
    def sql(statement):
        req = urllib.request.Request(url, data=(statement + " FORMAT JSONEachRow").encode(),
                                     headers={"X-ClickHouse-User": db, "X-ClickHouse-Key": password})
        with urllib.request.urlopen(req, timeout=45) as reply:
            return [json.loads(line) for line in reply]
    root = mount / db
    marker = work / "owned-nfs-path"
    timer = "cleanup-" + db
    if action == "prepare":
        require(os.access(os.environ["LAB_SCAN_CALLBACK_DRIVER"], os.X_OK), "callback binary")
        require(not root.exists() and not sql(f"SHOW TABLES FROM {db}"), "dirty session")
        root.mkdir(mode=0o755)
        marker.write_text(str(root))
        try:
            sp.run(["systemd-run", "--user", "--quiet", "--unit", timer, "--on-active=45min",
                    "/usr/bin/rm", "-rf", "--", root], check=True)
            armed = sp.run(["systemctl", "--user", "is-active", "--quiet", timer + ".timer"]).returncode == 0
            require(armed, "watchdog")
        except Exception:
            root.rmdir()
            raise
        return dict(isolated=True, watchdog_armed=armed)
    require(marker.read_text() == str(root) and not root.is_symlink(), "unowned path")
    if action == "restore":
        if root.exists():
            with ThreadPoolExecutor(16) as pool:
                list(pool.map(Path.unlink, [p for p in root.rglob("*") if p.is_file()]))
            shutil.rmtree(root)
        sp.run(["systemctl", "--user", "stop", timer + ".timer"], check=True)
        return dict(healthy=not root.exists() and sql("SELECT 1 AS alive") == [{"alive": 1}])
    require(action == "run", "action")
    data = work / "dataset"
    payload = (data / "manifest.json").read_bytes()
    fixture = json.loads(payload)
    require(("after" in fixture) == case["phase"].endswith("incremental"), "fixture phase")
    config = work / "config.toml"
    config.touch(mode=0o600, exist_ok=False)
    config.write_text(f'''[scan]
concurrency = 4
[database]
enabled = true
batch_size = 100
[database.clickhouse]
mode = "cluster"
cluster = "clickhouse"
dsn = "{url}"
database = "{db}"
username = "{db}"
password = "{password}"
dial_timeout = 5
read_timeout = 30
''')
    job = work / "jobs" / "scan_result"
    job.mkdir(parents=True)
    previous = None
    rounds = []
    for stage in ("baseline", "after") if "after" in fixture else ("baseline",):
        if stage == "baseline":
            require(root.is_dir(), "missing isolated root")
            for directory in fixture["baseline"]["dirs"]:
                (root / directory).mkdir(parents=True, exist_ok=True)
            with ThreadPoolExecutor(16) as pool:
                list(pool.map(lambda f: shutil.copyfile(data / stage / f, root / f), fixture["baseline"]["files"]))
        else:
            for change in fixture["changes"]:
                path = root / change["path"]
                if change["operation"] == "delete":
                    path.unlink()
                elif change["operation"] == "rename":
                    path.rename(root / change["to"])
                else:
                    shutil.copyfile(data / stage / change["path"], path)
        expected = fixture[stage]
        inventory(root, expected)
        out = work / stage
        out.mkdir()
        with capture(out) as port:
            env = dict(os.environ, CARGO_MANIFEST_DIR=str(out/"fixture"), LAB_SCAN_CALLBACK_CONFIG=str(config), LAB_SCAN_CALLBACK_JOB_DIR=str(job),
                       LAB_SCAN_CALLBACK_SOURCE=f"nfs://{host}{export}:/{db}?version={version}&noresvport=true",
                       LAB_SCAN_CALLBACK_URL=f"http://127.0.0.1:{port}/callback", RUST_MIN_STACK="8388608")
            result = sp.run([env["LAB_SCAN_CALLBACK_DRIVER"], "--ignored", "--exact",
                             "scan_generation_callback_entrypoint", "--nocapture"], env=env, cwd=work,
                            stdout=sp.PIPE, stderr=sp.STDOUT, timeout=900)
            if result.returncode:
                log = result.stdout.decode(errors="replace").replace(password, "***")
                print(next((line[:450] for line in log.splitlines() if line.startswith("Error:")), "scan error"), file=sys.stderr)
                raise ValueError("scan failed")
        final, = [r for r in map(json.loads, (out/"callback.jsonl").read_text().splitlines()) if r["is_final"]]
        attempt = final["callback_identity"]["attempt_id"]
        require(re.fullmatch("[a-zA-Z0-9_-]+", attempt), "attempt")
        for retry in range(6):
            records = sql(f"SELECT payload_json FROM {db}.notifications_scan_result FINAL WHERE kind=2 AND attempt_id='{attempt}' ORDER BY sequence DESC LIMIT 1")
            if records:
                break
            if retry < 5:
                time.sleep(1)
        if not records:
            print("HTTP final", final["generation_commit_result"], "task errors", final["task_error_count"],
                  "entry errors", final["detail"]["error_count"], "attempt", attempt, file=sys.stderr)
            raise ValueError("CH final report missing for this callback attempt")
        archived = json.loads(json.loads(records[0]["payload_json"])["payload_json"])
        require(final == archived and final["generation_commit_result"] == "committed", "archive")
        state, = sql(f"SELECT generation AS scan_state,epoch AS scan_epoch FROM {db}.state FINAL WHERE job_id='scan_result'")
        require(int(state["scan_epoch"]) > 0, "epoch")
        if previous:
            require(int(state["scan_epoch"]) > int(previous["scan_epoch"]) and state["scan_state"] != previous["scan_state"], "advance")
        rows = sql(f"SELECT relative_path,size,is_regular_file,current_state FROM {db}.base FINAL WHERE job_id='scan_result' AND is_deleted=0")
        require(all(r["current_state"] == state["scan_state"] for r in rows), "generation")
        files = {r["relative_path"]: int(r["size"]) for r in rows if r["is_regular_file"]}
        require(files == {p: f["size"] for p, f in expected["files"].items()}, "CH files")
        require(not final["task_error_count"] and not final["detail"]["error_count"], "unexpected errors")
        cursor, = sql(f"SELECT phase,observed_entries,incremental,event_time FROM {db}.scan_resume FINAL WHERE job_id='scan_result'")
        require(cursor["phase"] == 2, "scan not completed")
        require(int(cursor["event_time"]) == int(state["scan_epoch"]), "publication epoch")
        require(bool(cursor["incremental"]) == (stage == "after"), "round kind")
        paths = [r["relative_path"] for r in rows]
        require(sorted(paths) == sorted(expected["dirs"] + list(expected["files"])), "CH paths")
        require(int(cursor["observed_entries"]) == len(paths), "cursor count")
        rounds.append(dict(stage=stage, attempt=attempt, epoch=state["scan_epoch"], generation=state["scan_state"],
                           paths=len(paths), files=len(files), observed=int(cursor["observed_entries"]),
                           archive_equal=archived == final, task_errors=final["task_error_count"],
                           entry_errors=final["detail"]["error_count"]))
        previous = state
    def report(r):
        return dict(execution=r["callback_identity"]["attempt_id"], task_error_count=r["task_error_count"],
                    error_count=r["detail"]["error_count"], errors=[])
    return dict(id=manifest["id"], rounds=rounds, case=case, execution=attempt, exit_code=result.returncode,
                dataset_sha256=hashlib.sha256(payload).hexdigest(), observed_profiles={"source": profile},
                observed_paths=inventory(root, expected), baseline_committed=bool(previous), delta_applied=stage=="after",
                callback=report(final), ch_report=report(archived), expected_errors=[],
                expected_rows=expected["dirs"] + list(expected["files"]), ch_rows=[r["relative_path"] for r in rows],
                committed=bool(state), premature_commit=int(cursor["observed_entries"]) < len(rows),
                premature_delete=not set(expected["files"]).issubset(paths),
                checkpoint=int(cursor["observed_entries"]))


if __name__ == "__main__":
    print(json.dumps(run(sys.argv[1], Path(sys.argv[2]), json.load(sys.stdin))))
