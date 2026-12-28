import hashlib
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import nfs_scan_driver as driver


class ScanAdapter(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.scenario = dict(fault="normal", phase="scan.full", path="nfs3->local")
        self.request = {"manifest": {"scenario": self.scenario}}

    def test_inventory_checks_bytes_and_unexpected_entries(self):
        expected = dict(dirs=[], files={"a": {"sha256": hashlib.sha256(b"x").hexdigest()}})
        (self.root/"a").write_bytes(b"x")
        self.assertEqual(driver.inventory(self.root, expected), ["a"])
        (self.root/"a").write_bytes(b"y")
        with self.assertRaisesRegex(ValueError, "hash"):
            driver.inventory(self.root, expected)
        (self.root/"a").write_bytes(b"x")
        (self.root/"link").symlink_to("a")
        with self.assertRaisesRegex(ValueError, "symlink"):
            driver.inventory(self.root, expected)

    def test_no_fallback_to_normal(self):
        for phase, fault in [("scan.resume", "normal"), ("scan.full", "node-power"), ("migrate.full", "normal")]:
            self.scenario.update(phase=phase, fault=fault)
            with self.assertRaisesRegex(ValueError, "unsupported"):
                driver.run("prepare", self.root, self.request)

    def test_refuse_wrong_protocol_and_unowned_restore(self):
        session = self.root/"session"
        db = "fi8_123456789abc"
        session.write_text(db + "\n" + "0"*48)
        session.chmod(0o600)
        (self.root/db).mkdir()
        with patch.dict(os.environ, FI_NFS_ROOT=str(self.root), FI_CH_SESSION=str(session)), \
             patch.object(driver.sp, "check_output", return_value="127.0.0.1:/lab rw,vers=4.0") as info:
            with self.assertRaisesRegex(ValueError, "version"):
                driver.run("prepare", self.root, self.request)
            info.return_value = "127.0.0.1:/lab rw,vers=3"
            (self.root/"owned-nfs-path").write_text("other")
            with self.assertRaisesRegex(ValueError, "unowned"):
                driver.run("restore", self.root, self.request)
            self.assertTrue((self.root/db).exists())
