"""One-use ClickHouse leases for the dedicated lab runner."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import socket
import tempfile


class RestoreFailed(RuntimeError):
    """A runner cleanup step could not confirm recovery. Stop the suite."""


def request(action, **fields):
    with socket.socket(socket.AF_UNIX) as channel:
        channel.settimeout(150)
        channel.connect(os.environ["FI_LEASE_SOCKET"])
        channel.sendall(json.dumps(dict(action=action, **fields)).encode() + b"\n")
        with channel.makefile("rb") as response:
            result = json.loads(response.readline(2048))
        if "error" in result:
            raise OSError("lab session unavailable")
        return result


def nfs_case(case):
    scenario = case.raw.get("scenario", {})
    if scenario.get("fault") != "normal":
        return False
    if scenario["phase"].startswith("scan."):
        return scenario["path"].split("->")[0] in ("nfs3", "nfs40", "nfs41")
    return scenario["path"] == "nfs3->nfs41"


def object_case(case):
    scenario = case.raw.get("scenario", {})
    return scenario.get("fault") == "normal" and scenario["path"] in (
        "s3_standard->local", "s3_dxn->local", "nfs40->s3_standard", "nfs41->s3_dxn", "s3_dxn->nfs3")


def hdfs_case(case):
    scenario = case.raw.get("scenario", {})
    return scenario.get("fault") == "normal" and "hdfs" in scenario["path"].split("->")


@contextmanager
def _private_session():
    folder = tempfile.TemporaryDirectory()
    try:
        yield Path(folder.name)/"session"
    finally:
        try:
            folder.cleanup()
        except OSError as exc:
            raise RestoreFailed("session file cleanup failed") from exc


@contextmanager
def lease(case):
    source, target = case.raw["scenario"]["path"].split("->")
    config = {}
    if source.startswith("nfs"):
        config["FI_NFS_ROOT"] = os.environ["FI_MOUNT_" + source.upper()]
    if target.startswith("nfs"):
        config["FI_NFS_TARGET"] = os.environ["FI_MOUNT_" + target.upper()]
    with _private_session() as session:
        config["FI_CH_SESSION"] = str(session)
        saved = {key: os.getenv(key) for key in config}
        # 回执丢失时服务端可能已建库。没有有效租约标识，不能猜测释放或重试开租。
        try:
            info = request("open")
            if not isinstance(info, dict) or not isinstance(info.get("key"), str) or not info["key"].strip():
                raise ValueError("missing lease identity")
        except (OSError, ValueError, TypeError) as exc:
            raise RestoreFailed("lease acquisition unconfirmed, stopping suite") from exc
        try:
            session.touch(mode=0o600, exist_ok=False)
            session.write_text(info["name"] + "\n" + info["password"] + "\n")
            os.environ.update(config)
            yield str(Path(__file__).with_name("nfs_scan_driver.py").resolve())
        finally:
            for key, value in saved.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
            try:
                if request("close", key=info["key"]).get("released") is not True:
                    raise OSError("unconfirmed release")
            except Exception as exc:
                raise RestoreFailed("lab session cleanup failed, stopping suite") from exc
