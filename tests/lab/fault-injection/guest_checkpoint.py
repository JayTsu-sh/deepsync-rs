"""Capture a real scan checkpoint on both sides of a guest restart."""
import json
import os
from pathlib import Path
import re
import subprocess as sp
import sys
import time
import urllib.error


def require(condition, message):
    if not condition:
        raise ValueError(message)


def observation_env(env, milliseconds):
    if "LAB_SCAN_CALLBACK_RESUME" in env:
        return dict(env, DEEPSYNC_LAB_SCAN_CHECKPOINT_EVERY_MS="1",
                    DEEPSYNC_LAB_SCAN_PAUSE_AFTER_CHECKPOINT_MS=str(milliseconds))
    return dict(env, DEEPSYNC_LAB_SCAN_PAUSE_AFTER_BATCH_MS=str(milliseconds))


def active_snapshot(sql, db, total, **mode):
    # A distributed table may still be appearing while the task creates its
    # schema. Retry the read only. Never inject without a validated snapshot.
    for attempt in range(5):
        try:
            return snapshot(sql, db, total, **mode)
        except urllib.error.HTTPError as error:
            error.close()
            if (error.code != 404 or error.headers.get("X-ClickHouse-Exception-Code") != "60"
                    or attempt == 4):
                raise
            time.sleep(0.1)


def snapshot(sql, db, total, *, resume=True, previous=None):
    if not sql(f"EXISTS TABLE {db}.scan_resume")[0]["result"]:
        return None
    cursors = sql(f"SELECT phase,generation,incremental,observed_entries,event_time,checkpoint_snapshot,notEmpty(checkpoint) AS saved "
                  f"FROM {db}.scan_resume FINAL WHERE job_id='scan_result'")
    if not cursors:
        return None
    cursor, = cursors
    count = int(cursor["observed_entries"])
    if cursor["phase"] != 0:
        return None
    epoch = int(cursor["event_time"])
    generation = cursor["generation"]
    require(type(generation) is int and 0 <= generation <= 255 and epoch > 0, "invalid generation")
    require(bool(cursor["incremental"]) == bool(previous), "wrong scan baseline")
    if resume:
        if not cursor["saved"] or not 0 < count < total:
            return None
        token = cursor["checkpoint_snapshot"]
        require(re.fullmatch("[0-9a-f]{32}", token), "invalid snapshot token")
        table, = sql(f"SELECT name FROM system.tables WHERE database='{db}' "
                     f"AND endsWith(name,'_{token}_base_local')")
        name = table["name"]
        require(re.fullmatch("[a-zA-Z0-9_]+", name), "snapshot table")
        rows, = sql(f"SELECT count() AS n FROM cluster('clickhouse','{db}','{name}') FINAL "
                    f"WHERE current_state={generation} AND is_deleted=0")
        require(int(rows["n"]) == count, "inconsistent checkpoint rows")
        durable = count
    else:
        require(not cursor["saved"] and count == 0, "unexpected resumable cursor")
        token = None
        rows, = sql(f"SELECT countIf(is_deleted=0) AS n,countIf(is_deleted!=0) AS tombstones "
                    f"FROM {db}.base FINAL WHERE job_id='scan_result' AND epoch={epoch}")
        require(int(rows["tombstones"]) == 0, "premature delete")
        durable = int(rows["n"])
        if not 0 < durable < total:
            return None
    state = sql(f"SELECT generation,epoch FROM {db}.state FINAL WHERE job_id='scan_result'")
    before = (previous or {}).get("scan_state")
    expected = [dict(generation=before, epoch=previous["scan_epoch"])] if previous else []
    require(state == expected, "premature commit or changed baseline")
    deleted, = sql(f"SELECT count() AS n FROM {db}.incremental FINAL WHERE job_id='scan_result' "
                   f"AND epoch={epoch} AND operation_type='deleted'")
    require(int(deleted["n"]) == 0, "premature delete")
    return dict(checkpoint=count, durable_rows=durable, token=token, epoch=cursor["event_time"],
                generation=before, generation_before=before, generation_at_snapshot=state[0]["generation"] if state else None,
                confirmed_absent_before=previous is None, confirmed_absent_at_snapshot=not state,
                delete_detection_started=bool(int(deleted["n"])), progress=durable/total)


def barrier(command, env, work, sql, db, total, out, previous, rounds, interrupted):
    env = observation_env(env, 15000)
    deadline = time.monotonic() + 150
    with sp.Popen(command, cwd=work, env=env, stdout=sp.DEVNULL, stderr=sp.DEVNULL) as task:
        try:
            while task.poll() is None and time.monotonic() < deadline:
                point = active_snapshot(sql, db, total, resume=bool(interrupted), previous=previous)
                if point and (not interrupted or point["checkpoint"] > int(interrupted["observed_entries"])):
                    info = dict(previous=previous, rounds=rounds, interrupted=interrupted,
                                stage=out.name, point=point, boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                                pid=task.pid)
                    with (work/"restart.json").open("x") as f:
                        json.dump(info, f)
                        f.flush()
                        os.fsync(f.fileno())
                    os.sync()
                    require(task.poll() is None, "task exited before injection")
                    print(json.dumps(dict(checkpoint=point, boot=info["boot"], pid=task.pid)), flush=True)
                    action = sys.stdin.readline().strip()
                    require(action == "rehearse-stop", "unexpected checkpoint command")
                    task.kill()
                    require(task.wait(timeout=10) == -9, "stop failed")
                    print(json.dumps(dict(stopped=True)), flush=True)
                    raise SystemExit(0)
                time.sleep(0.15)
            raise ValueError("task did not persist a partial scan")
        finally:
            if task.poll() is None:
                task.kill()
                task.wait()


def restored_snapshot(sql, db, total, **mode):
    # Retry only observation, before authorizing a new product attempt.
    for attempt in range(4):
        try:
            return snapshot(sql, db, total, **mode)
        except urllib.error.HTTPError as error:
            code = error.headers.get("X-ClickHouse-Exception-Code", "")
            error.close()
            if attempt == 3 or (error.code not in (502, 503, 504)
                                and code not in ("60", "209", "210", "242", "279", "319", "999")):
                raise
            print(f"snapshot observer retry {attempt+1}, HTTP {error.code}", file=sys.stderr)
            time.sleep(2 ** attempt)


def check_restored(state, sql, db, total):
    current = restored_snapshot(sql, db, total, resume=bool(state["interrupted"]), previous=state["previous"])
    require(current and current == state["point"], "checkpoint or published generation changed during outage")
    print(json.dumps(dict(snapshot=current, boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip())),
          flush=True)
    require(sys.stdin.readline().strip() == "resume", "resume not authorized")


def peer_scan(command, env, work, sql, db, total, interrupted, previous):
    env = observation_env(env, 3000)
    import tempfile
    with tempfile.TemporaryFile() as output, sp.Popen(command, cwd=work, env=env,
                                                     stdout=output, stderr=sp.STDOUT) as task:
        try:
            deadline = time.monotonic() + 180
            while task.poll() is None and time.monotonic() < deadline:
                point = active_snapshot(sql, db, total, resume=bool(interrupted), previous=previous)
                if point and (not interrupted or point["checkpoint"] > int(interrupted["observed_entries"])):
                    break
                time.sleep(0.15)
            else:
                raise ValueError("missing active peer scan")
            require(task.poll() is None, "task exited before injection")
            print(json.dumps(dict(progress=point["progress"], hostname=os.uname().nodename)), flush=True)
            require(sys.stdin.readline().strip() == "peer-window", "unexpected peer window")
            require(task.poll() is None, "task exited before peer outage")
            task.wait(timeout=110)
            output.seek(0)
            return sp.CompletedProcess(command, task.returncode, stdout=output.read())
        finally:
            if task.poll() is None:
                task.kill()
                task.wait()
