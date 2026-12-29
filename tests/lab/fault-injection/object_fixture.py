"""Independent S3 observer and fixture writer, limited to the current lease."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import os
from pathlib import PurePosixPath
import re
from urllib.parse import quote, urlsplit


class Objects:
    def __init__(self, profile, db, side):
        if not re.fullmatch("fi8_[0-9a-f]{12}", db) or side not in {"src", "dst"}:
            raise ValueError("invalid object lease")
        prefix = {"s3_standard": "LAB_S3_", "s3_dxn": "LAB_DXN_S3_"}[profile]
        endpoint = urlsplit(os.environ[prefix + "ENDPOINT"])
        if (endpoint.scheme != "http" or not endpoint.hostname or endpoint.username or endpoint.password
                or endpoint.path not in ("", "/") or endpoint.query or endpoint.fragment):
            raise ValueError("invalid lab endpoint")
        self.bucket = os.environ[prefix + "BUCKET"]
        if not re.fullmatch("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", self.bucket):
            raise ValueError("invalid bucket")
        self.prefix = f"deepsync-fi/{db}/{side}/"
        self.host = endpoint.netloc
        self.profile = profile
        key = os.environ[prefix + "ACCESS_KEY"]
        secret = os.environ[prefix + "SECRET_KEY"]
        if not key or not secret:
            raise ValueError("missing object credentials")
        self.url = (f"s3://{quote(key, safe='')}:{quote(secret, safe='')}@{self.bucket}.{self.host}/{self.prefix}"
                    + ("?compat=dxn" if profile == "s3_dxn" else ""))
        import boto3
        from botocore.config import Config
        self.client = boto3.client("s3", endpoint_url="http://" + self.host, region_name="us-east-1",
                                   aws_access_key_id=key, aws_secret_access_key=secret,
                                   config=Config(s3={"addressing_style": "path"}, proxies={},
                                                 max_pool_connections=16, connect_timeout=5, read_timeout=30))

    def pages(self, operation):
        return self.client.get_paginator(operation).paginate(Bucket=self.bucket, Prefix=self.prefix)

    def objects(self):
        return [item["Key"] for page in self.pages("list_objects_v2") for item in page.get("Contents", [])]

    def uploads(self):
        return [item for page in self.pages("list_multipart_uploads") for item in page.get("Uploads", [])]

    def check_versioning(self):
        if self.profile == "s3_dxn":
            reply = self.client.get_bucket_versioning(Bucket=self.bucket)
            if (reply.get("ResponseMetadata", {}).get("HTTPStatusCode") != 200
                    or "Status" in reply or "MFADelete" in reply):
                raise RuntimeError("DXN bucket must be confirmed unversioned")

    def modified_seconds(self, name):
        head = self.client.head_object(Bucket=self.bucket, Key=self.prefix + name)
        return int(head["LastModified"].timestamp())

    def stage(self, root, fixture, stage):
        self.check_versioning()
        files = fixture[stage]["files"]
        baseline = fixture["baseline"]["files"] if stage == "after" else {}
        for old in baseline.keys() - files.keys():
            self.client.delete_object(Bucket=self.bucket, Key=self.prefix + old)

        def put(name):
            self.client.put_object(Bucket=self.bucket, Key=self.prefix + name, Body=(root/name).read_bytes())
        with ThreadPoolExecutor(12) as pool:
            list(pool.map(put, (name for name in files if baseline.get(name) != files[name])))

    def read_tree(self, expected, destination=None):
        keys = self.objects()
        names = [key[len(self.prefix):] for key in keys if not key.endswith("/")]
        dirs = {p.as_posix() for name in names for p in PurePosixPath(name).parents if str(p) != "."}
        dirs.update(key[len(self.prefix):-1] for key in keys if key.endswith("/") and key != self.prefix)
        if (any(not k.startswith(self.prefix) for k in keys) or sorted(names) != sorted(expected["files"])
                or sorted(dirs) != sorted(expected["dirs"])):
            raise ValueError("object inventory mismatch")

        def read(name):
            response = self.client.get_object(Bucket=self.bucket, Key=self.prefix + name)
            with response["Body"] as body:
                content = body.read()
            if hashlib.sha256(content).hexdigest() != expected["files"][name]["sha256"]:
                raise ValueError("object digest mismatch")
            if destination is not None:
                path = destination/name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
        with ThreadPoolExecutor(12) as pool:
            list(pool.map(read, names))
        return sorted(dirs.union(names))

    def cleanup(self):
        self.check_versioning()
        for upload in self.uploads():
            if not upload["Key"].startswith(self.prefix):
                raise ValueError("wrong multipart prefix")
            self.client.abort_multipart_upload(Bucket=self.bucket, Key=upload["Key"], UploadId=upload["UploadId"])
        keys = self.objects()
        if any(not k.startswith(self.prefix) for k in keys):
            raise ValueError("wrong cleanup prefix")
        # RustFS returned partial errors on 500-key batches. Verify every individual DELETE.
        def remove(key):
            self.client.delete_object(Bucket=self.bucket, Key=key)
        with ThreadPoolExecutor(12) as pool:
            list(pool.map(remove, keys))
        if self.objects() or self.uploads():
            raise RuntimeError("object prefix not empty")

    def checkpoint(self):
        key = self.prefix + "transfer/large.bin"
        uploads = [u for u in self.uploads() if u["Key"] == key]
        if not uploads:
            return None
        upload, = uploads
        parts = self.client.list_parts(Bucket=self.bucket, Key=key, UploadId=upload["UploadId"]).get("Parts", [])
        if [p["PartNumber"] for p in parts] != list(range(1, len(parts)+1)):
            return None
        return upload["UploadId"], sum(p["Size"] for p in parts)
