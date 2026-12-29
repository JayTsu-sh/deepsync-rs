"""Submit a manifest ID to a trusted operator. No guest commands or credentials cross the API."""
import json
import guest_storage
import os
import socket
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


def execute(case):
    if not supports(case):
        raise ValueError("unsupported guest test")
    with socket.socket(socket.AF_UNIX) as channel:
        channel.settimeout(2400)
        channel.connect(os.environ["FI_GUEST_SOCKET"])
        channel.sendall(json.dumps(dict(case=case.id, token=ticket(case.id))).encode()+b"\n")
        with channel.makefile("rb") as stream:
            data = json.loads(stream.readline(4*1024*1024))
    if data.get("restored") is not True:
        raise RuntimeError("guest controller did not confirm restore")
    if data.get("missing_storage") is True:
        raise MissingStorage()
    if data.get("failed") is True:
        raise ValueError("guest task failed")
    return data["result"]


def runner_network(spec):
    return ("protocol_code" in spec and spec.get("fault") in ("business-loss", "management-loss")
            and any(p in ("s3_standard", "s3_dxn", "hdfs") for p in spec["path"].split("->")))


class NetworkWindow:
    """Keep storage credentials on the runner. Exchange only lab events with the operator."""
    def __init__(self, case_id, db):
        self.case_id = case_id
        self.db = db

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
        except BaseException:
            if hasattr(self, "stream"):
                self.stream.close()
            self.channel.close()
            raise

    def __exit__(self, kind, *_):
        try:
            self.send({"done": kind is None})
            if self.read() != {"restored": True}:
                raise RuntimeError("relay cleanup")
        finally:
            self.stream.close()
            self.channel.close()
