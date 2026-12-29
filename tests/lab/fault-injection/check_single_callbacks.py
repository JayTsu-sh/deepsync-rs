"""对本次 lab 二进制执行无库扫描和迁移，直接接收并检查 HTTP。"""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from remote_callback import capture


def check(binary, command):
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        (root/"config.toml").write_text("[database]\nenabled = false\n")
        (root/"src").mkdir()
        (root/"src/file").write_bytes(b"fixture")
        job = "lab_" + command
        args = [binary, "-c", "config.toml", command, "--id", job, str(root/"src")]
        if command == "sync":
            (root/"dst").mkdir()
            args.append(str(root/"dst"))
        with capture(root) as port:
            env = dict(os.environ, LAB_SINGLE_CALLBACK_PORT=port, HOME=folder)
            subprocess.run(args, env=env, cwd=root, check=True, timeout=60)
        rows = [json.loads(line) for line in (root/"callback.jsonl").read_text().splitlines()]
        if not rows or any(row["job_id"] != job for row in rows) or not rows[-1]["diagnostics_complete"]:
            raise ValueError(f"incomplete {command} callback")
        print(command, "HTTP OK")


if __name__ == "__main__":
    for operation in ("scan", "sync"):
        check(Path(sys.argv[1]).resolve(), operation)
