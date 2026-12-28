import os
from pathlib import Path
import unittest
from unittest.mock import patch

import lab_session
import nightly


class Sessions(unittest.TestCase):
    def test_inventory(self):
        cases = nightly.nfs_inventory()
        self.assertEqual(len(cases), 12)
        self.assertEqual({c.raw["scenario"]["phase"] for c in cases}, set(nightly.PHASES))
        self.assertTrue(all(c.raw["scenario"]["fault"] == "normal" for c in cases))

    @patch.dict(os.environ, {"FI_MOUNT_NFS3": "/src", "FI_MOUNT_NFS41": "/dst"})
    def test_release_on_failure(self):
        c = next(c for c in nightly.nfs_inventory() if c.raw["scenario"]["phase"] == "migrate.full")
        with patch.object(lab_session, "request", side_effect=[
                dict(name="test", password="dummy", key="lease"), dict(released=True)]) as request:
            with self.assertRaisesRegex(ValueError, "injected"):
                with lab_session.lease(c) as driver:
                    self.assertTrue(os.access(driver, os.X_OK))
                    path = Path(os.environ["FI_CH_SESSION"])
                    self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                    self.assertEqual(os.environ["FI_NFS_TARGET"], "/dst")
                    raise ValueError("injected")
            self.assertFalse(path.exists())
            request.assert_called_with("close", key="lease")

    def test_normal_suites_cover_each_case_once(self):
        normal = [c.id for c in nightly.protocol_inventory() if c.raw["scenario"]["fault"] == "normal"]
        merged = nightly.nfs_inventory() + nightly.object_inventory() + nightly.hdfs_inventory()
        self.assertCountEqual(normal, [c.id for c in merged])
        self.assertEqual(len(normal), 36)
