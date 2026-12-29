"""Lease-scoped fixture receipts shared by normal teardown and the independent runner guard."""
import ctypes
import fcntl
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import stat
import subprocess
import sys
import time


def record(work, name, value):
    pending = work / (name + "." + secrets.token_hex(8) + ".new")
    with pending.open("x") as out:
        json.dump(value, out)
        out.flush()
        os.fsync(out.fileno())
    pending.replace(work / name)
    directory = os.open(work, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def identity(path):
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError("unowned path")
    return [info.st_ino, info.st_uid]


def tree_identity(path):
    # Linux NFS handles include the generation. Local filesystems that do not
    # export handles must provide a stable creation time, never just inode/uid.
    inode = identity(path)
    handle = (ctypes.c_uint * 34)()
    handle[0] = ctypes.sizeof(handle) - 8
    mount = ctypes.c_int()
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.name_to_handle_at(-100, os.fsencode(path), handle, ctypes.byref(mount), 0) == 0:
        return [*inode, "handle", bytes(handle)[4:8+handle[0]].hex()]
    birth = subprocess.check_output(["stat", "-c", "%w", "--", path], text=True,
                                    env=dict(os.environ, TZ="UTC", LC_ALL="C"), timeout=10).strip()
    if not birth or birth == "-":
        raise RuntimeError("no stable fixture identity")
    return [*inode, "birth", birth]


def claim_local(work, roots, binding):
    # Persist intent first. A planned path never authorizes recursive removal.
    paths = {}
    for root in roots:
        # Check filesystem support before creating anything requiring cleanup.
        tree_identity(root.parent)
        token = secrets.token_hex(16)
        paths[str(root)] = {"token": token}
        record(work, "local-claims", dict(binding=binding, paths=paths))
        try:
            root.mkdir(mode=0o755)
        except FileExistsError:
            del paths[str(root)]
            record(work, "local-claims", dict(binding=binding, paths=paths))
            raise
        paths[str(root)]["identity"] = tree_identity(root)
        record(work, "local-claims", dict(binding=binding, paths=paths))
        (root / (".owner-" + token)).mkdir(mode=0o700)
        tree = root / "data"
        tree.mkdir(mode=0o755)
        paths[str(root)]["tree"] = tree_identity(tree)
        record(work, "local-claims", dict(binding=binding, paths=paths))


def verify_local(work, roots, binding):
    data = json.loads((work / "local-claims").read_text())
    if data["binding"] != binding or set(data["paths"]) != set(map(str, roots)):
        raise ValueError("unowned path")
    for root in roots:
        claim = data["paths"][str(root)]
        proof = root / (".owner-" + claim["token"])
        if (claim.get("drained") or tree_identity(root) != claim.get("identity")
                or not proof.is_dir() or proof.is_symlink()
                or tree_identity(root/"data") != claim.get("tree")):
            raise ValueError("unconfirmed fixture")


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
            root.lstat()
        except FileNotFoundError:
            continue
        current = tree_identity(root)
        proof = root / (".owner-" + claim["token"])
        # An intent alone never authorizes cleanup. In particular a drained
        # receipt cannot fall back to the inode after the proof is gone.
        if current != claim.get("identity"):
            raise ValueError("replaced fixture")
        if not claim.get("drained"):
            if not proof.is_dir() or proof.is_symlink():
                raise ValueError("replaced or unconfirmed fixture")
            tree = root / "data"
            retired = root / (".retired-" + claim["token"])
            if any(entry not in (tree, retired, proof) for entry in root.iterdir()):
                raise ValueError("unowned fixture entry")
            if tree.exists() or tree.is_symlink():
                if retired.exists() or tree_identity(tree) != claim.get("tree"):
                    raise ValueError("replaced or unclaimed data")
                tree.rename(retired)
            if retired.exists() or retired.is_symlink():
                if tree_identity(retired) != claim.get("tree"):
                    raise ValueError("replaced retired data")
                shutil.rmtree(retired)
            # After this durable transition a retry may only remove empty dirs.
            claim["drained"] = True
            record(work, "local-claims", data)
        if proof.exists():
            proof.rmdir()
        if tree_identity(root) != claim["identity"]:
            raise ValueError("replaced fixture")
        root.rmdir()
        if root.exists():
            raise RuntimeError("fixture still present")
    receipt.unlink()


LAB_LOCK = "/tmp/terrasync-lab-tests.lock"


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
                              "--unit", "cleanup-"+db, "-p", "RuntimeMaxSec=infinity" if hdfs else "RuntimeMaxSec=3900",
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


def remove_private_files(work, marker):
    failure = None
    for name in ("config.toml", "observer.ccache", "task.ccache", marker):
        try:
            (work/name).unlink(missing_ok=True)
        except OSError as exc:
            failure = exc
    if failure:
        raise failure


def cleanup(work, roots, binding, objects, hdfs):
    # The driver and watchdog can arrive together. Read and advance all
    # receipts under one lock, released by the kernel even on process exit.
    fd = os.open(work, os.O_DIRECTORY | os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        _cleanup_locked(work, roots, binding, objects, hdfs)
    finally:
        os.close(fd)


def _cleanup_locked(work, roots, binding, objects, hdfs):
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
    hdfs.prefix = ["bash", str(tunnel)]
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
    roots = list(map(Path, payload["roots"]))
    if not hdfs:
        cleanup(work, roots, payload["binding"], objects, None)
        return
    # The next shard can own the lab for hours. Queue behind it without
    # starting the tunnel/cleanup timeout until the lock has actually passed.
    with open(LAB_LOCK, "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        signal.alarm(1200)
        try:
            cleanup(work, roots, payload["binding"], objects, hdfs)
        finally:
            signal.alarm(0)


if __name__ == "__main__":
    supervise(json.load(sys.stdin))
