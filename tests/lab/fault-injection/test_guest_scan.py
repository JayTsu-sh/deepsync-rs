from io import StringIO
import unittest
from unittest.mock import patch

from guest_scan import Guest
import nfs_scan_driver


class GuestTest(unittest.TestCase):
    def test_gate_requires_explicit_command_before_write(self):
        guest = Guest("fi8_0123456789ab", "inject", "10.42.1.3")
        with patch("sys.stdin", StringIO("rehearse\n")), patch("sys.stdout", StringIO()), \
             patch("guest_scan.urllib.request.urlopen") as send:
            with self.assertRaisesRegex(ValueError, "authorize"):
                guest.before_start(None, guest.db)
            send.assert_not_called()

    def test_probe_must_target_cluster(self):
        with self.assertRaisesRegex(ValueError, "probe host"):
            Guest("fi8_0123456789ab", "inject", "127.0.0.1")

    def test_guest_only_supports_selected_roles(self):
        case = dict(phase="scan.full", path="local->local", fault="node-power", role="executor")
        with self.assertRaisesRegex(ValueError, "unsupported scenario"):
            nfs_scan_driver.run("prepare", None, dict(manifest=dict(scenario=case)), guest=object())
        case["role"] = "before-start"
        with self.assertRaisesRegex(ValueError, "unsupported scenario"):
            nfs_scan_driver.run("prepare", None, dict(manifest=dict(scenario=case)))
