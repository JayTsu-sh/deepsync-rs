"""Lease-scoped fixture receipts shared by normal teardown and the independent runner guard."""
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import time


def record(work, name, value):
    pending = work / (name + ".new")
    with pending.open("x") as out:
        json.dump(value, out)
        out.flush()
        os.fsync(out.fileno())
    pending.replace(work / name)


def identity(path):
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError("unowned path")
    return [info.st_ino, info.st_uid]


def claim_local(work, roots, binding):
    # Record each successful exclusive mkdir, never the list of intended paths.
    owned = {}
    for root in roots:
        root.mkdir(mode=0o755)
        owned[str(root)] = identity(root)
        record(work, "local-claims", dict(binding=binding, paths=owned))


def remove_local(work, roots, binding):
    receipt = work / "local-claims"
    if not receipt.exists():
        return
    data = json.loads(receipt.read_text())
    if data["binding"] != binding or not set(data["paths"]) <= set(map(str, roots)):
        raise ValueError("unowned path")
    for key, expected in data["paths"].items():
        root = Path(key)
        try:
            current = identity(root)
        except FileNotFoundError:
            continue
        if current != expected:
            raise ValueError("replaced fixture")
        shutil.rmtree(root)
        try:
            root.lstat()
        except FileNotFoundError:
            continue
        raise RuntimeError("fixture still present")
    receipt.unlink()


def arm(work, db, roots, binding, objects, hdfs):
    # Hand off the minimum config over stdin. No credential in argv, logs or receipts.
    prefixes = {"s3_standard":"LAB_S3_", "s3_dxn":"LAB_DXN_S3_"}
    keys = {prefixes[o.profile]+suffix for o in objects
            for suffix in ("ENDPOINT", "BUCKET", "ACCESS_KEY", "SECRET_KEY")}
    if hdfs:
        keys.update(("LAB_HDFS_LOCATION", "LAB_HDFS_BASE_PATH", "LAB_HDFS_ADMIN_USER",
                     "LAB_HDFS_CONFIG_DIR", "LAB_HDFS_KEYTAB", "FI_HDFS_HELPER", "KRB5_CONFIG"))
    payload = dict(db=db, roots=list(map(str, roots)), binding=binding, work=str(work),
                   objects=[[o.profile, o.prefix.rstrip("/").split("/")[-1]] for o in objects],
                   hdfs=hdfs.side if hdfs else None, env={k:os.environ[k] for k in keys if k in os.environ})
    # The transient unit owns the guard even when the runner's process group disappears.
    child = subprocess.Popen(["systemd-run", "--user", "--quiet", "--collect", "--pipe",
                              "--unit", "cleanup-"+db, "-p", "RuntimeMaxSec=3900",
                              sys.executable, "-B", str(Path(__file__).resolve())],
                             stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                             start_new_session=True)
    with child.stdin:
        child.stdin.write(json.dumps(payload).encode())
    for _ in range(100):
        if child.poll() is not None:
            break
        if (work/"guard-ready").exists():
            return
        time.sleep(0.1)
    raise RuntimeError("runner watchdog unavailable")


def cleanup(work, roots, binding, objects, hdfs):
    marker = work / "owned-nfs-path"
    claimed = marker.exists()
    if claimed and marker.read_text() != binding:
        raise ValueError("unowned path")
    errors = []
    actions = []
    if hdfs and (work/"hdfs-receipt").is_file():
        def remove_hdfs():
            hdfs.run("remove" if claimed else "rollback")
            (work/"hdfs-receipt").unlink(missing_ok=True)
        actions.append(remove_hdfs)
    if claimed:
        actions.extend(o.cleanup for o in objects)
    actions.append(lambda: remove_local(work, roots, binding))
    for action in actions:
        try:
            action()
        except Exception as exc:
            errors.append(exc)
    if errors:
        raise RuntimeError("fixture cleanup unconfirmed") from errors[0]
    marker.unlink(missing_ok=True)


def supervise(payload):
    from hdfs_fixture import HdfsTree
    from object_fixture import Objects
    work = Path(payload["work"])
    os.environ.update(payload["env"])
    db = payload["db"]
    objects = [Objects(profile, db, side) for profile, side in payload["objects"]]
    hdfs = HdfsTree(db, work, payload["hdfs"]) if payload["hdfs"] else None
    (work/"guard-ready").touch(exist_ok=False)
    time.sleep(45*60)
    cleanup(work, list(map(Path, payload["roots"])), payload["binding"], objects, hdfs)


if __name__ == "__main__":
    supervise(json.load(sys.stdin))
