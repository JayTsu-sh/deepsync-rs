"""本机故障只操作本轮持有的子进程和私有网络命名空间。"""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

from lab_session import RestoreFailed


def live_group(pgid):
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    for stat in Path("/proc").glob("[0-9]*/stat"):
        try:
            state, _, group, *_ = stat.read_bytes().rsplit(b") ", 1)[1].split()
        except (ProcessLookupError, FileNotFoundError):
            continue
        if int(group) == pgid and state not in (b"Z", b"X"):
            return True
    return False


def terminate_group(process):
    """A reaped leader can still have running children in its session."""
    try:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait(timeout=10)
        deadline = time.monotonic() + 10
        while live_group(process.pid):
            if time.monotonic() >= deadline:
                raise RestoreFailed("group exit unconfirmed")
            time.sleep(.05)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RestoreFailed(f"reap failed pid={process.pid}: {exc}") from exc


def interrupt(processes, args, evidence, deadline):
    started = time.monotonic()
    stop = min(deadline, started + args["timeout_s"])
    root = Path(args["watch_dir"])
    while time.monotonic() < stop:
        if any(p.poll() is not None for p in processes):
            return "child already exited"
        snapshot = []
        for path in root.rglob("*"):
            try:
                if path.is_file():
                    snapshot.append(dict(path=str(path.relative_to(root)), size=path.stat().st_size))
            except FileNotFoundError:
                continue
        largest = max(snapshot, key=lambda entry: entry["size"], default=None)
        if largest and largest["size"] >= args["watch_min_bytes"]:
            existed = {name: (root/name).exists() for name in args["final_names"]}
            if any(existed.values()):
                return "already published"
            injected = time.monotonic()
            for child in processes:
                child.kill()
            codes = [p.wait(timeout=10) for p in processes]
            if any(code != -signal.SIGKILL for code in codes):
                return "unexpected child exit"
            record = dict(killed_pids=[p.pid for p in processes], exit_codes=codes,
                          trigger_file=largest["path"], trigger_size=largest["size"],
                          watch_snapshot=snapshot, final_existed_at_kill=existed,
                          trigger_wait_ms=round((injected-started)*1000, 3),
                          detection_ms=round((time.monotonic()-injected)*1000, 3))
            (evidence/"measurements.json").write_text(json.dumps(record))
            return None
        time.sleep(min(args.get("poll_ms", 200)/1000, max(0, stop-time.monotonic())))
    return "no partial transfer"


def dispatch(engine, case, overrides):
    if "private-netns" not in case.preconditions:
        return engine.run_case(case, overrides)
    # 私有 PID 空间随入口退出回收全部进程，网络、tc 规则随之消失。
    command = ["unshare", "--user", "--map-root-user", "--net", "--pid", "--fork",
               "--kill-child", "--mount-proc", sys.executable, str(Path(__file__).resolve())]
    request = dict(case=case.id, overrides=overrides, parent=os.readlink("/proc/self/ns/net"))
    status = subprocess.run(command, input=json.dumps(request), text=True).returncode
    if status not in (0, 1, 2):
        raise RestoreFailed("private namespace did not confirm cleanup")
    return status


if __name__ == "__main__":
    import nightly
    request = json.load(sys.stdin)
    current = os.readlink("/proc/self/ns/net")
    if current == request["parent"] or os.getpid() != 1:
        sys.exit("private namespace required")
    subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
    os.environ["FI_PRIVATE_NETNS"] = current
    case, = nightly.engine.select(nightly.engine.load_cases(), request["case"])
    try:
        sys.exit(nightly.engine.run_case(case, request["overrides"]))
    except RestoreFailed:
        sys.exit(3)
