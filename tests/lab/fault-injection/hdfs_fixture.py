"""Use the lab Kerberos tunnel and an independent native client for lease-scoped trees."""
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess as sp
import tempfile


class HdfsTree:
    def __init__(self, db, work, side):
        if not re.fullmatch("fi8_[0-9a-f]{12}", db):
            raise ValueError("invalid HDFS lease")
        self.db = db
        self.work = work
        self.side = side
        self.base = os.environ["LAB_HDFS_BASE_PATH"]
        self.url = os.environ["LAB_HDFS_LOCATION"].rstrip("/") + self.base + "/" + db + "/hdfs"
        self.prefix = []
        self.binary = os.environ["FI_HDFS_HELPER"]
        self.env = dict(os.environ, FI_HDFS_CACHE="FILE:" + str(work/"observer.ccache"))

    def run(self, operation, cwd=None, changes=None):
        receipt = self.work / "hdfs-receipt"
        if operation == "init":
            with receipt.open("x") as out:
                out.write(secrets.token_hex(16))
        token = receipt.read_text()
        if not re.fullmatch("[0-9a-f]{32}", token):
            raise RuntimeError("invalid HDFS receipt")
        self.env["FI_HDFS_RECEIPT"] = token
        mode = {"init":"claim-v2", "remove":"remove-owned", "rollback":"rollback-v2"}.get(operation, operation)
        result = sp.run([*self.prefix, self.binary, mode, self.db], cwd=cwd or self.work, env=self.env,
                        input=json.dumps(changes), text=True, capture_output=True, timeout=850 if self.prefix else 450)
        if result.returncode:
            raise RuntimeError("HDFS fixture " + operation + " failed")
        return result.stdout

    def modified_seconds(self, name):
        return int(self.run("mtime", changes=name))

    def config(self):
        role = "source" if self.side == "src" else "destination"
        return (f"\n[storage.{role}.hdfs]\nconfig_dir = " + json.dumps(os.environ["LAB_HDFS_CONFIG_DIR"])
                + f"\n[storage.{role}.hdfs.kerberos]\nprincipal = " + json.dumps(os.environ["LAB_HDFS_ADMIN_USER"])
                + "\nkeytab = " + json.dumps(os.environ["LAB_HDFS_KEYTAB"])
                + "\ncache = " + json.dumps("FILE:" + str(self.work/"task.ccache")) + "\n")

    def stage(self, root, fixture, stage):
        files = fixture[stage]["files"]
        old = fixture["baseline"]["files"] if stage == "after" else {}
        self.run("stage", root, [[k for k in files if old.get(k) != files[k]], sorted(old.keys()-files.keys())])

    def read_tree(self, expected, destination=None):
        with tempfile.TemporaryDirectory(dir=self.work) as temp:
            root = Path(temp)
            self.run("read", root)
            paths = sorted(p.relative_to(root).as_posix() for p in root.rglob("*"))
            if paths != sorted(expected["dirs"] + list(expected["files"])):
                raise ValueError("HDFS inventory")
            for key, item in expected["files"].items():
                data = (root/key).read_bytes()
                if hashlib.sha256(data).hexdigest() != item["sha256"]:
                    raise ValueError("HDFS digest")
                if destination:
                    (destination/key).parent.mkdir(parents=True, exist_ok=True)
                    (destination/key).write_bytes(data)
            return paths

    def pointer(self, path):
        if not re.fullmatch(r"\.data-mover-[a-f0-9]{32}\.pointer", path.name):
            raise ValueError("pointer name")
        path.parent.mkdir(exist_ok=True)
        path.unlink(missing_ok=True)
        self.run("pointer", path.parent, path.name)
