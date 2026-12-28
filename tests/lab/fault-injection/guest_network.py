"""Observe scan transport recovery on the surviving executor without logging raw requests."""
import http.client
import json
import queue
import socket
import re
import subprocess as sp
import sys
import threading
import time

from guest_checkpoint import active_snapshot, require


HOSTS = {"business-loss": "10.20.2.20", "management-loss": "10.131.5.2"}


def ping(host):
    connection = http.client.HTTPConnection(host, 29137, timeout=0.4)
    try:
        connection.request("GET", "/ping")
        reply = connection.getresponse()
        return reply.status == 200 and reply.read().strip() == b"Ok."
    except (OSError, http.client.HTTPException):
        return False
    finally:
        connection.close()


def link_up(host):
    # Check the selected NIC independently of the relay's upstream ClickHouse route.
    try:
        with socket.create_connection((host, 29137), timeout=0.35):
            return True
    except OSError:
        return False


def wait_isolated(target, other):
    # libvirt can acknowledge the link change before the guest loses connectivity.
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        if not link_up(target) and link_up(other):
            return
        time.sleep(0.05)
    raise ValueError("network isolation")


def wait_for_links(target, other):
    # This observer runs after a product recovery event. It cannot extend the product budget.
    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        if ping(target) and ping(other):
            return
        time.sleep(0.2)
    raise ValueError("network still down")


def next_event(events, timeout):
    try:
        return events.get(timeout=timeout)
    except queue.Empty as exc:
        raise ValueError("missing transport event") from exc


def recovery_events(stream, events):
    for line in stream:
        if b"ClickHouse connection recovery started" in line:
            events.put(("detected", time.monotonic_ns()))
        elif b"ClickHouse connection recovery finished" in line:
            numbers = re.search(rb"recovery_ms=(\d+)", re.sub(rb"\x1b\[[0-9;]*m", b"", line))
            events.put(("finished", time.monotonic_ns(), int(numbers[1]) if numbers else None))
        elif b"ClickHouse connection recovery window exhausted" in line:
            events.put(("exhausted", time.monotonic_ns()))


def migration_progress(sql, db, total, sequence, prior=None, read_prefix=None):
    for table in ("base_mig_result", "generations_mig_result"):
        if not sql(f"EXISTS TABLE {db}.{table}")[0]["result"]:
            return None
    active = sql(f"SELECT execution_id FROM {db}.generations_mig_result FINAL "
                 f"WHERE sequence={sequence} AND JSONExtractString(descriptor,'phase')='prepared'")
    if not active:
        return None
    item, = active
    execution = item["execution_id"]
    require(re.fullmatch("[a-zA-Z0-9_-]+", execution), "execution id")
    scope = f"(copy_sequence={sequence} AND copy_execution_id='{execution}')"
    if prior is not None:
        # Resume reuses confirmed paths from the interrupted execution. An incremental
        # baseline must never count as progress in the new generation.
        require(sequence == 2 and prior != execution and re.fullmatch("[a-zA-Z0-9_-]+", prior),
                "invalid interrupted execution")
        if read_prefix:
            size = read_prefix()
            if 0 < size < 96 * 1024**2:
                return dict(progress=size / (96 * 1024**2), checkpoint=size, unit="bytes")
            return None
        scope += f" OR (copy_sequence=1 AND copy_execution_id='{prior}')"
    rows, = sql(f"SELECT count() AS n FROM {db}.base_mig_result FINAL WHERE ({scope}) "
                "AND copy_data_confirmed AND copy_path_confirmed")
    count = int(rows["n"])
    if 0 < count < total:
        return dict(progress=count/total, checkpoint=count)


def run(command, env, work, sql, db, total, fault, interrupted, sequence=None, window=None, prior=None, read_prefix=None):
    def exchange(event):
        if window is not None:
            window.send(event)
            return window.read()["permit"]
        print(json.dumps(event), flush=True)
        return sys.stdin.readline().strip()

    target = HOSTS[fault]
    other, = [host for host in HOSTS.values() if host != target]
    require(ping(target) and ping(other), "missing network baseline")
    events = queue.Queue()
    env = dict(env, DEEPSYNC_LAB_SCAN_CHECKPOINT_EVERY_MS="1", LAB_SCAN_CALLBACK_RESUME="1",
               DEEPSYNC_LAB_SCAN_PAUSE_AFTER_CHECKPOINT_MS="1800",
               DEEPSYNC_LAB_TRACE_RECOVERY="1", RUST_LOG="db::execution::recovery=info")
    with sp.Popen(command, cwd=work, env=env, stdout=sp.PIPE, stderr=sp.STDOUT) as task:
        thread = threading.Thread(target=recovery_events, args=(task.stdout, events), daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 180
            while task.poll() is None and time.monotonic() < deadline:
                point = (migration_progress(sql, db, total, sequence, prior, read_prefix) if sequence
                         else active_snapshot(sql, db, total))
                if point and (not interrupted or point["checkpoint"] > int(interrupted["observed_entries"])):
                    break
                time.sleep(0.15)
            else:
                # A task that failed before the window can already have a terminal
                # callback. Route it through the same archive check as later exits.
                if task.poll() not in (None, 0):
                    print("task failed before injection", file=sys.stderr)
                    return sp.CompletedProcess(command, task.returncode, stdout=b"")
                raise ValueError("missing active scan")
            require(events.empty() and task.poll() is None, "failure before injection")
            signal = exchange(dict(network_ready=target, progress=point["progress"]))
            require(signal in ("disconnected", "rehearse"), "missing network permit")
            if signal == "disconnected":
                wait_isolated(target, other)
                if window:
                    window.send(dict(link_down=True, other_network_up=True))
                else:
                    print(json.dumps(dict(link_down=True, other_network_up=True)), flush=True)
                event = next_event(events, 30)
                require(event[0] == "detected", "missing transport detection")
                require(exchange(dict(detected=True, other_network_up=True)) == "reconnected", "missing recovery permit")
                end = next_event(events, 8)
                print(f"transport status={end[0]} elapsed_ms={(end[1]-event[1])//1000000}", file=sys.stderr)
                require(end[0] in ("finished", "exhausted"), "ambiguous recovery events")
                if end[0] == "exhausted":
                    # The exhausted attempt must finish reporting before cleanup.
                    task.wait(timeout=90)
                    require(not window, "network recovery exhausted")
                    print(json.dumps(dict(exhausted=True, exit_code=task.returncode)), flush=True)
                else:
                    require(end[2] is not None, "recovery not observed")
                    wait_for_links(target, other)
                    if window:
                        window.send(dict(recovery_ms=end[2]))
                        window.evidence = window.read()["evidence"]
                    else:
                        print(json.dumps(dict(recovery_ms=end[2])), flush=True)
            task.wait(timeout=180)
            return sp.CompletedProcess(command, task.returncode, stdout=b"")
        finally:
            if task.poll() is None:
                task.kill()
                task.wait()
            thread.join(timeout=3)
