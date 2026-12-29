"""Load only the approved per-service test profile for a physical power window."""
import json
import os
from pathlib import Path

SERVICES = {"s3_standard", "s3_dxn", "hdfs"}


def services(spec):
    if spec.get("fault") not in ("node-power", "cluster-power") or "protocol_code" not in spec:
        return []
    return sorted(SERVICES.intersection(spec["path"].split("->")))


def settings(name, data, root):
    if name in ("s3_standard", "s3_dxn"):
        prefix = "LAB_S3_" if name == "s3_standard" else "LAB_DXN_S3_"
        keys = {"ENDPOINT", "BUCKET", "ACCESS_KEY", "SECRET_KEY"}
    elif name == "hdfs":
        prefix = "LAB_HDFS_"
        keys = {"LOCATION", "BASE_PATH", "ADMIN_USER"}
    else:
        raise ValueError("unsupported service")
    if set(data) != keys or any(not isinstance(v, str) or not v or "\x00" in v for v in data.values()):
        raise ValueError("invalid storage profile")
    config = {prefix+k:v for k,v in data.items()}
    if name == "hdfs":
        if (data["BASE_PATH"] != "/tmp/terrasync-nightly/deepsync-fi-lisa"
                or data["ADMIN_USER"] != "deepsync-fi-lisa@HDFS.INTERNAL"
                or data["LOCATION"].rstrip("/") != "hdfs://hdfscluster"):
            raise ValueError("unexpected HDFS namespace")
        # The native observer receives its identity separately. The product also
        # requires the percent-encoded Kerberos principal in the HDFS URI.
        config["LAB_HDFS_LOCATION"] = "hdfs://deepsync-fi-lisa%40HDFS.INTERNAL@hdfscluster/"
        config.update(FI_HDFS_HELPER="/usr/local/libexec/deepsync-fi/lab_hdfs_tree",
                      KRB5_CONFIG="/etc/deepsync-fi/hdfs/krb5.conf",
                      LAB_HDFS_CONFIG_DIR="/etc/deepsync-fi/hdfs",
                      LAB_HDFS_KEYTAB=str(root/"fi-keytab"))
    return config


def configure(spec):
    for name in services(spec):
        root = Path(os.environ["CREDENTIALS_DIRECTORY"])
        data = json.loads((root/("fi-"+name)).read_text())
        os.environ.update(settings(name, data, root))
