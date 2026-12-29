"""Submit a manifest ID to a trusted operator. No guest commands or credentials cross the API."""
import json
import guest_storage
from lab_session import RestoreFailed
import os
import socket
import re
import time
import urllib.parse
import urllib.request


class MissingStorage(Exception):
    pass


SMB_RPC = {"access-denied", "share-unavailable", "disk-full", "rename-denied",
           "sharing-violation", "session-reset"}


def smb_window(spec):
    return ("protocol_code" not in spec
            and spec.get("path") in ("smb-rs->local", "local->smb-rs", "smb-rs->smb-rs")
            and spec.get("fault") in SMB_RPC | {"normal", "node-power", "cluster-power", "management-loss", "business-loss"})


def supports(case):
    spec = case.raw.get("scenario") or {}
    if smb_window(spec) or guest_storage.services(spec):
        return True
    if spec.get("phase", "").startswith("migrate.") and "protocol_code" in spec:
        return ((spec["path"] in ("local->nfs41", "nfs3->smb-rs") and spec["fault"] == "node-power"
                 and spec.get("role") in ("before-start", "peer", "executor"))
                or (spec["path"] == "nfs41->nfs3" and spec["fault"] == "cluster-power")
                or (spec["path"] in ("nfs3->nfs40", "nfs40->nfs41")
                    and spec["fault"] == "business-loss"))
    return ("protocol_code" in spec and spec["phase"].startswith("scan.")
            and spec["fault"] in ("cluster-power", "node-power", "management-loss", "business-loss")
            and spec["path"] in ("local->local", "nfs3->local", "nfs40->local", "nfs41->local"))


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def ticket(case_id):
    url = os.environ["ACTIONS_ID_TOKEN_REQUEST_URL"]
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme != "https" or not (parsed.hostname or "").endswith(".actions.githubusercontent.com"):
        raise ValueError("unexpected Actions identity issuer")
    audience = urllib.parse.urlencode({"audience": "deepsync-fi/" + case_id})
    req = urllib.request.Request(url + ("&" if parsed.query else "?") + audience,
        headers={"Authorization": "Bearer " + os.environ["ACTIONS_ID_TOKEN_REQUEST_TOKEN"]})
    with urllib.request.build_opener(NoRedirect).open(req, timeout=15) as reply:
        return json.load(reply)["value"]


def verify_replicas(result):
    nodes = result.get("healthy_replica_nodes")
    if (not isinstance(nodes, list) or not all(type(i) is int for i in nodes)
            or sorted(nodes) != [0, 1, 2]):
        raise ValueError("replica health")


def verify_step(spec, name, response):
    if (not isinstance(response, dict) or response.get("case_id") != spec["id"]
            or response.get("action") != name):
        raise ValueError("foreign step evidence")


def verify_restore(case, result, *, stepped=False):
    spec = case.get("manifest", {})
    scenario = spec.get("scenario", case)
    if stepped or "case_id" in result or "action" in result:
        verify_step(spec, "restore", result)
    if result.get("healthy") is not True:
        raise ValueError("health")
    cluster_power = (scenario.get("fault") in ("node-power", "cluster-power")
                     or spec.get("id") == "FI_PWR-FSYNC_NFS3_LOC-0001")
    power = cluster_power or spec.get("keywords", {}).get("fault_layer") == "host-power"
    if "id" in spec and (power or "case" in result) and result.get("case") != spec["id"]:
        raise ValueError("wrong restoration case")
    if cluster_power:
        verify_replicas(result)


def check_dacl(spec, proof):
    if "protected-checkpoint-dacl" not in spec.get("preconditions", []):
        return
    if not (isinstance(proof, dict) and proof.get("case") == spec["id"]
            and proof.get("endpoint") == "target"
            and all(proof.get(k) is True for k in ("read_control", "write_dac", "protected"))
            and isinstance(proof.get("written_sha256"), str)
            and re.fullmatch("[0-9a-f]{64}", proof["written_sha256"])
            and proof.get("read_sha256") == proof["written_sha256"]):
        raise ValueError("missing protected checkpoint DACL readback")


RESTORE_SECONDS = 1200


def receive(channel, case_id, deadline):
    # One read1 does at most one socket read. A slow writer cannot renew the deadline.
    limit = 4 * 1024 * 1024
    pending = bytearray()
    restoring = False
    with channel.makefile("rb") as stream:
        while True:
            # Scan each fragment only once. Older controllers close the stream
            # immediately after their final JSON object, without a newline.
            complete = b"\n" in pending
            while not complete:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("guest deadline")
                channel.settimeout(remaining)
                part = stream.read1(min(65536, limit + 1 - len(pending)))
                if not part:
                    if not pending:
                        raise ValueError("truncated guest response")
                    break
                pending.extend(part)
                complete = b"\n" in part
                if len(pending) > limit and not complete:
                    raise ValueError("oversized guest response")
            line, _, pending = pending.partition(b"\n")
            now = time.monotonic()
            data = json.loads(line)
            if not isinstance(data, dict):
                raise ValueError("invalid guest response")
            if "work_done" not in data:
                if pending or (restoring and now > deadline):
                    raise ValueError("invalid or late restore")
                return data, now > deadline
            if (restoring or data.get("work_done") is not True or data.get("case") != case_id
                    or len(data) != 2 or now > deadline):
                raise ValueError("invalid work completion")
            restoring = True
            deadline = now + RESTORE_SECONDS


def execute(case, evidence=None, *, total):
    if not supports(case):
        raise ValueError("unsupported guest test")
    with socket.socket(socket.AF_UNIX) as channel:
        channel.settimeout(min(15, total))
        channel.connect(os.environ["FI_GUEST_SOCKET"])
        payload = json.dumps(dict(case=case.id, token=ticket(case.id), work_seconds=total,
                                  restore_seconds=RESTORE_SECONDS)).encode()+b"\n"
        # From sendall onwards a controller may already have applied the fault.
        try:
            deadline = time.monotonic() + total
            channel.sendall(payload)
            data, late = receive(channel, case.id, deadline)
            # 原始结果只留在私有目录。控制器拒绝、恢复失败和后续验收失败都要保留观测值。
            if evidence is not None:
                if isinstance(data.get("restoration"), dict):
                    (evidence/"restore.json").write_text(json.dumps(data["restoration"]))
                if data.get("failed") is True:
                    (evidence/"controller.json").write_text(json.dumps(data))
                if isinstance(data.get("result"), dict):
                    result = dict(data["result"], restoration=data.get("restoration"))
                    pending = evidence/"run.tmp"
                    pending.write_text(json.dumps(result))
                    pending.replace(evidence/"run.json")
            if data.get("restored") is not True:
                raise ValueError("missing restoration acknowledgement")
            if not (data.get("missing_storage") is True and data.get("not_started") is True):
                if data["restoration"].get("case") != case.id:
                    raise ValueError("wrong restoration case")
                verify_restore({"manifest": case.raw}, data["restoration"])
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
            raise RestoreFailed("guest controller did not confirm restore") from exc
    if late:
        raise TimeoutError("guest work deadline exceeded")
    if data.get("missing_storage") is True:
        raise MissingStorage()
    if data.get("failed") is True:
        raise ValueError("guest task failed")
    return dict(data["result"], restoration=data["restoration"])


def runner_network(spec):
    return ("protocol_code" in spec and spec.get("fault") in ("business-loss", "management-loss")
            and any(p in ("s3_standard", "s3_dxn", "hdfs") for p in spec["path"].split("->")))


class NetworkWindow:
    """Keep storage credentials on the runner. Exchange only lab events with the operator."""
    def __init__(self, case_id, db):
        self.case_id = case_id
        self.db = db
        self.restored = False

    def send(self, event):
        self.channel.sendall(json.dumps(event).encode() + b"\n")

    def read(self):
        data = json.loads(self.stream.readline(4096))
        if data.get("restored") is False:
            raise RuntimeError("unconfirmed network restoration")
        return data

    def __enter__(self):
        self.channel = socket.socket(socket.AF_UNIX)
        self.channel.settimeout(120)
        try:
            self.channel.connect(os.environ["FI_GUEST_SOCKET"])
            self.stream = self.channel.makefile("rb")
            self.send(dict(case=self.case_id, token=ticket(self.case_id), database=self.db))
            if self.read() != {"ready": True}:
                raise ValueError("relay startup")
            return self
        except BaseException as exc:
            if hasattr(self, "stream"):
                self.stream.close()
                self.channel.close()
                raise RuntimeError("network window not confirmed") from exc
            self.channel.close()
            raise

    def __exit__(self, kind, *_):
        try:
            self.send({"done": kind is None})
            if self.read() != {"restored": True}:
                raise RuntimeError("relay cleanup")
            self.restored = True
        except (OSError, ValueError, TypeError, AttributeError) as exc:
            raise RuntimeError("network restoration not confirmed") from exc
        finally:
            self.stream.close()
            self.channel.close()
