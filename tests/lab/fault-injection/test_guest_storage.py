from pathlib import Path
import unittest
import guest_storage as storage
import nightly


class StoragePower(unittest.TestCase):
    def test_only_protocol_power_cases_request_profiles(self):
        cases = [c for c in nightly.protocol_inventory() if storage.services(c.raw["scenario"])]
        self.assertEqual(len(cases), 48)
        self.assertEqual(sum("hdfs" in storage.services(c.raw["scenario"]) for c in cases), 18)
        self.assertTrue(all(c.id.startswith("FI_PWR") for c in cases))
        self.assertFalse(storage.services({}))

    def test_profiles_cannot_override_execution_environment(self):
        sample = dict(ENDPOINT="http://example.invalid", BUCKET="test", ACCESS_KEY="key", SECRET_KEY="fixture")
        for name in ("s3_standard", "s3_dxn"):
            with self.assertRaises(ValueError):
                storage.settings(name, dict(sample, PATH="/tmp"), Path("/test"))
        self.assertIn("LAB_DXN_S3_BUCKET", storage.settings("s3_dxn", sample, Path("/test")))
        self.assertIn("LAB_S3_BUCKET", storage.settings("s3_standard", sample, Path("/test")))

    def test_kerberos_observer_only_uses_its_ci_namespace(self):
        data = dict(ADMIN_USER="deepsync-fi-lisa@HDFS.INTERNAL", LOCATION="hdfs://hdfscluster/", BASE_PATH="/")
        with self.assertRaisesRegex(ValueError, "namespace"):
            storage.settings("hdfs", data, Path("/test"))
        data["BASE_PATH"] = "/tmp/terrasync-nightly/terrasync-lab-ci"
        with self.assertRaisesRegex(ValueError, "namespace"):
            storage.settings("hdfs", data, Path("/test"))
        data["BASE_PATH"] = "/tmp/terrasync-nightly/deepsync-fi-lisa"
        for override in (dict(ADMIN_USER="wrong"), dict(LOCATION="hdfs://other")):
            with self.assertRaisesRegex(ValueError, "namespace"):
                storage.settings("hdfs", dict(data, **override), Path("/test"))
        env = storage.settings("hdfs", data, Path("/test"))
        self.assertEqual(env["LAB_HDFS_LOCATION"], "hdfs://deepsync-fi-lisa%40HDFS.INTERNAL@hdfscluster/")
        self.assertNotIn("LAB_HDFS_NAMESPACE_ANCHOR", env)
        self.assertNotIn("LAB_HDFS_BLOCK_POOL_ID", env)
