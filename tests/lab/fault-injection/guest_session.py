"""Submit a manifest ID to a trusted operator. No guest commands or credentials cross the API."""
import json
import os
import socket
import urllib.parse
import urllib.request


def supports(case):
    spec = case.raw.get("scenario", {})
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
    if data.get("failed") is True:
        raise ValueError("guest task failed")
    return data["result"]
