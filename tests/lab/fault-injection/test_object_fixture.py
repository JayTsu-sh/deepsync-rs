import hashlib
import io
from unittest.mock import Mock
import unittest

import nightly
from object_fixture import Objects


class ObjectFixtureTests(unittest.TestCase):
    def setUp(self):
        self.o = object.__new__(Objects)
        self.o.profile = "s3_standard"
        self.o.bucket = "lab"
        self.o.prefix = "deepsync-fi/fi8_abcdef012345/src/"
        self.o.client = Mock()
        self.o.client.get_bucket_versioning.return_value = {"ResponseMetadata":{"HTTPStatusCode":200}}
        self.o.objects = Mock(return_value=[self.o.prefix+"dir/key"])
        self.o.uploads = Mock(return_value=[])

    def test_objects_are_independently_read(self):
        tree = dict(dirs=["dir"], files={"dir/key": dict(sha256=hashlib.sha256(b"ok").hexdigest())})
        self.o.client.get_object.return_value = {"Body": io.BytesIO(b"ok")}
        self.assertEqual(self.o.read_tree(tree), ["dir", "dir/key"])
        self.o.client.get_object.return_value = {"Body": io.BytesIO(b"broken")}
        with self.assertRaisesRegex(ValueError, "digest"):
            self.o.read_tree(tree)

    def test_cleanup_refuses_foreign_keys(self):
        self.o.objects.return_value = ["other/key"]
        with self.assertRaises(ValueError):
            self.o.cleanup()
        self.o.client.delete_object.assert_not_called()

    def test_cleanup_verifies_empty_prefix_after_individual_deletes(self):
        key = self.o.prefix + "dir/key"
        self.o.objects.side_effect = [[key], []]
        self.o.cleanup()
        self.o.client.delete_object.assert_called_once_with(Bucket="lab", Key=key)
        self.o.objects.side_effect = [[key], [key]]
        with self.assertRaisesRegex(RuntimeError, "not empty"):
            self.o.cleanup()

    def test_refuse_unknown_or_versioned_buckets_before_any_mutation(self):
        for profile in ("s3_standard", "s3_dxn"):
            with self.subTest(profile=profile):
                self.o.profile = profile
                self.check_bucket()

    def check_bucket(self):
        self.o.uploads.return_value = [{"Key":self.o.prefix+"item", "UploadId":"id"}]
        ok = {"ResponseMetadata":{"HTTPStatusCode":200}}
        for response in ({}, dict(ok,Status="Enabled"), dict(ok,Status="Suspended")):
            self.o.client.get_bucket_versioning.return_value = response
            with self.assertRaisesRegex(RuntimeError,"unversioned"):
                self.o.cleanup()
            with self.assertRaisesRegex(RuntimeError,"unversioned"):
                self.o.stage(None, {}, "baseline")
        self.o.client.abort_multipart_upload.assert_not_called()
        self.o.client.delete_object.assert_not_called()
        self.o.client.get_bucket_versioning.return_value = ok
        self.o.check_versioning()

    def test_partition(self):
        cases = nightly.object_inventory()
        self.assertEqual(15, len(cases))
        self.assertTrue(all(c.raw["scenario"]["fault"] == "normal" for c in cases))
        self.assertTrue(set(c.id for c in cases).isdisjoint(c.id for c in nightly.nfs_inventory()))

    def test_only_contiguous_parts_count(self):
        self.o.uploads.return_value = [{"Key": self.o.prefix+"transfer/large.bin", "UploadId": "id"}]
        part = {"PartNumber": 2, "Size": 8388608}
        self.o.client.list_parts.return_value = {"Parts": [part]}
        self.assertIsNone(self.o.checkpoint())
        part["PartNumber"] = 1
        self.assertEqual(self.o.checkpoint(), ("id", 8388608))

    def test_cleanup_rechecks_versioning_after_last_delete(self):
        never = {"ResponseMetadata":{"HTTPStatusCode":200}}
        self.o.client.get_bucket_versioning.side_effect = [never, dict(never, Status="Enabled")]
        self.o.objects.side_effect = [[self.o.prefix+"dir/key"], []]
        with self.assertRaisesRegex(RuntimeError, "unversioned"):
            self.o.cleanup()
        self.o.client.delete_object.assert_called_once()
