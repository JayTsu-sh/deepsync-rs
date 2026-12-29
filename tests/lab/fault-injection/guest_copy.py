"""Observe an unfinished migration before shutting down a LiSA executor."""
import json
import os
from pathlib import Path
import signal
import subprocess as sp
import sys
import time
import tempfile

from guest_checkpoint import require
from guest_network import migration_progress


def prepared(sql, db, sequence):
    row, = sql(f"SELECT execution_id, JSONExtractString(descriptor,'phase') AS phase "
               f"FROM {db}.generations_mig_result FINAL WHERE sequence={sequence}")
    require(row["phase"] == "prepared" and row["execution_id"], "premature migration publication")
    return row["execution_id"]


def power(command, env, work, sql, db, total, out, rounds, peer, read_prefix=None):
    sequence = len(rounds) + 1
    prior = rounds[0]["execution"] if rounds and rounds[0]["stage"] == "interrupted" else None
    deadline = time.monotonic() + 220
    with tempfile.TemporaryFile() as trace, sp.Popen(
            command, cwd=work, env=env, stdout=trace, stderr=sp.STDOUT) as task:
        try:
            while task.poll() is None and time.monotonic() < deadline:
                if migration_progress(sql, db, total, sequence, prior, read_prefix):
                    break
                time.sleep(0.1)
            else:
                if task.poll() not in (None, 0):
                    from nfs_scan_driver import task_failure
                    trace.seek(0)
                    raise task_failure(trace.read(), task.returncode)
                raise ValueError("missing migration progress")
            task.send_signal(signal.SIGSTOP)
            status = os.waitpid(task.pid, os.WUNTRACED)[1]
            require(os.WIFSTOPPED(status) and os.WSTOPSIG(status) == signal.SIGSTOP, "copy exited")
            point = migration_progress(sql, db, total, sequence, prior, read_prefix)
            require(point, "migration finished before interruption")
            if peer:
                print(json.dumps(dict(progress=point["progress"], hostname=os.uname().nodename)), flush=True)
                require(sys.stdin.readline().strip() == "peer-window", "unexpected peer window")
                task.send_signal(signal.SIGCONT)
                return sp.CompletedProcess(command, task.wait(timeout=110), stdout=b"")
            execution = prepared(sql, db, sequence)
            point.update(job_id="mig_result", generation=sequence, execution=execution)
            point["durable_bytes" if point.get("unit") == "bytes" else "durable_rows"] = point["checkpoint"]
            boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            info = dict(stage=out.name, point=point, rounds=rounds + [dict(stage="interrupted", job_id="mig_result",
                        execution=execution, generation=sequence)], previous=None, interrupted=None)
            with (work/"restart.json").open("x") as saved:
                json.dump(info, saved)
                saved.flush()
                os.fsync(saved.fileno())
            os.sync()
            print(json.dumps(dict(checkpoint=point, boot=boot, pid=task.pid)), flush=True)
            require(sys.stdin.readline().strip() == "rehearse-stop", "unexpected migration command")
            task.kill()
            require(task.wait(timeout=10) == -9, "copy stop failed")
            print(json.dumps(dict(stopped=True)), flush=True)
            raise SystemExit(0)
        finally:
            if task.poll() is None:
                task.kill()
                task.wait()


def restored(state, sql, db, total, read_prefix=None):
    point = state["point"]
    seq = point["generation"]
    require(prepared(sql, db, seq) == point["execution"], "wrong migration after restart")
    rounds = state.get("rounds", [])
    prior = rounds[0]["execution"] if seq == 2 and rounds and rounds[0]["stage"] == "interrupted" else None
    observed = migration_progress(sql, db, total, seq, prior, read_prefix)
    require(observed and observed["checkpoint"] >= point["checkpoint"], "lost migration progress")
    print(json.dumps(dict(snapshot=point, boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                          durable_after=observed["checkpoint"])), flush=True)
    require(sys.stdin.readline().strip() == "resume", "restart not authorized")
