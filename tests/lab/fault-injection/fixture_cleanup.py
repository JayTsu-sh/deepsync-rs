"""Lease-scoped fixture receipts shared by normal teardown and the independent runner guard."""
import json
import os
from pathlib import Path
import secrets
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
    # Persist intent first. A planned path never authorizes recursive removal.
    paths = {}
    for root in roots:
        token = secrets.token_hex(16)
        paths[str(root)] = {"token": token}
        record(work, "local-claims", dict(binding=binding, paths=paths))
        try:
            root.mkdir(mode=0o755)
        except FileExistsError:
            del paths[str(root)]
            record(work, "local-claims", dict(binding=binding, paths=paths))
            raise
        (root / (".owner-" + token)).mkdir(mode=0o700)
        paths[str(root)]["identity"] = identity(root)
        record(work, "local-claims", dict(binding=binding, paths=paths))
        (root / "data").mkdir(mode=0o755)


def remove_local(work, roots, binding):
    receipt = work / "local-claims"
    if not receipt.exists():
        return
    data = json.loads(receipt.read_text())
    if data["binding"] != binding or not set(data["paths"]) <= set(map(str, roots)):
        raise ValueError("unowned path")
    for key, claim in data["paths"].items():
        root = Path(key)
        try:
            current = identity(root)
        except FileNotFoundError:
            continue
        proof = root / (".owner-" + claim["token"])
        if current != claim.get("identity", current) or not proof.is_dir() or proof.is_symlink():
            raise ValueError("replaced or unconfirmed fixture")
        # Never recurse into the lease itself. Unknown siblings prevent rmdir.
        tree = root / "data"
        if tree.exists():
            shutil.rmtree(tree)
        proof.rmdir()
        root.rmdir()
        if root.exists():
            raise RuntimeError("fixture still present")
    receipt.unlink()


def arm(work, db, roots, binding, objects, hdfs):
    # Hand off the minimum config over stdin. No credential in argv, logs or receipts.
    prefixes = {"s3_standard":"LAB_S3_", "s3_dxn":"LAB_DXN_S3_"}
    keys = {prefixes[o.profile]+suffix for o in objects
            for suffix in ("ENDPOINT", "BUCKET", "ACCESS_KEY", "SECRET_KEY")}
    if hdfs:
        keys.update(("LAB_HDFS_LOCATION", "LAB_HDFS_BASE_PATH", "LAB_HDFS_ADMIN_USER",
                     "LAB_HDFS_CI_DIR", "FI_HDFS_HELPER"))
    payload = dict(db=db, roots=list(map(str, roots)), binding=binding, work=str(work),
                   objects=[[o.profile, o.prefix.rstrip("/").split("/")[-1]] for o in objects],
                   hdfs=hdfs.side if hdfs else None, env={k:os.environ[k] for k in keys if k in os.environ})
    # The transient unit owns the guard even when the runner's process group disappears.
    child = subprocess.Popen(["systemd-run", "--user", "--quiet", "--collect", "--pipe",
                              "--unit", "cleanup-"+db, "-p", "RuntimeMaxSec=3900",
                              "-p", "RuntimeDirectory=fi-guard-"+db, "-p", "RuntimeDirectoryMode=0700",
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


def independent_hdfs(hdfs, runtime):
    # The job owns its tunnel, generated XML and checkout. Snapshot only the
    # executables here. The wrapper rebuilds all temporary configuration and
    # reopens the approved tunnel under the same cross-job lock after cancellation.
    wrapper = Path(__file__).resolve().parents[1] / "with-hdfs-tunnel.sh"
    tunnel = shutil.copy2(wrapper, runtime / "tunnel.sh")
    hdfs.binary = str(shutil.copy2(hdfs.binary, runtime / "helper"))
    hdfs.prefix = ["flock", "--wait", "300", "/tmp/terrasync-lab-tests.lock", "bash", str(tunnel)]
    hdfs.env["FI_HDFS_CACHE"] = "FILE:" + str(runtime / "observer.ccache")
    for key in ("KRB5_CONFIG", "LAB_HDFS_CONFIG_DIR", "LD_PRELOAD", "NSS_WRAPPER_HOSTS",
                "LAB_HDFS_MANAGED_DIR", "RUNNER_TEMP"):
        hdfs.env.pop(key, None)


def supervise(payload):
    from hdfs_fixture import HdfsTree
    from object_fixture import Objects
    work = Path(payload["work"])
    os.environ.update(payload["env"])
    db = payload["db"]
    objects = [Objects(profile, db, side) for profile, side in payload["objects"]]
    hdfs = HdfsTree(db, work, payload["hdfs"]) if payload["hdfs"] else None
    if hdfs:
        independent_hdfs(hdfs, Path(os.environ["RUNTIME_DIRECTORY"]))
    (work/"guard-ready").touch(exist_ok=False)
    time.sleep(45*60)
    cleanup(work, list(map(Path, payload["roots"])), payload["binding"], objects, hdfs)


if __name__ == "__main__":
    supervise(json.load(sys.stdin))
