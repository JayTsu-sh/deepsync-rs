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
        case = dict(phase="scan.full", path="local->local", fault="node-power", role="unknown")
        with self.assertRaisesRegex(ValueError, "unsupported scenario"):
            nfs_scan_driver.run("prepare", None, dict(manifest=dict(scenario=case)), guest=object())
        case["role"] = "before-start"
        with self.assertRaisesRegex(ValueError, "unsupported scenario"):
            nfs_scan_driver.run("prepare", None, dict(manifest=dict(scenario=case)))

    def test_diagnostics_span_progress_and_final_with_deduplicated_omissions(self):
        from guest_scan import attempt_diagnostics
        event = dict(event_id="e", attempt_id="a")
        batch = dict(batch_id="b", omitted_count=4, events=[event])
        row = dict(callback_identity={"attempt_id":"a"}, diagnostics=batch)
        self.assertEqual(attempt_diagnostics([row, row, dict(row, is_final=True)], "a"), ({"e": event}, 4))
        self.assertEqual(attempt_diagnostics([row], "other"), ({}, 0))
        with self.assertRaisesRegex(ValueError, "conflicting"):
            attempt_diagnostics([row, dict(row, diagnostics=dict(batch, omitted_count=3))], "a")

    def test_cleanup_has_no_restart_context(self):
        guest = Guest("fi8_0123456789ab", "cleanup", "10.42.1.3")
        self.assertIsNone(guest.restart)

    def test_probe_reconciles_write_timeout_only_with_one_confirmed_row(self):
        import os
        from unittest.mock import MagicMock
        guest = Guest("fi8_0123456789ab", "inject", "10.42.1.3")
        for count in (b"1", b"0", b"2"):
            reply = MagicMock()
            reply.__enter__.return_value.read.return_value = count
            with patch("sys.stdin", StringIO("inject\nstart\n")), patch("sys.stdout", StringIO()), \
                    patch.dict(os.environ, FI_CH_SESSION="fixture"), \
                    patch("guest_scan.Path.read_text", return_value="db\nfixture\n"), \
                    patch("time.sleep"), patch("guest_scan.urllib.request.urlopen", side_effect=[TimeoutError()] + [reply] * 4) as send:
                if count == b"1":
                    guest.before_start(None, guest.db)
                else:
                    with self.assertRaisesRegex(ValueError, "probe read"):
                        guest.before_start(None, guest.db)
                self.assertEqual(send.call_count, 5 if count == b"0" else 2)

    def test_delayed_insert_does_not_replay_after_zero_count(self):
        import os
        from unittest.mock import MagicMock
        guest = Guest("fi8_0123456789ab", "inject", "10.42.1.3")
        pending, committed = MagicMock(), MagicMock()
        pending.__enter__.return_value.read.return_value = b"0"
        committed.__enter__.return_value.read.return_value = b"1"
        with patch("sys.stdin", StringIO("inject\nstart\n")), patch("sys.stdout", StringIO()), \
                patch.dict(os.environ, FI_CH_SESSION="fixture"), patch("time.sleep"), \
                patch("guest_scan.Path.read_text", return_value="db\nfixture\n"), \
                patch("guest_scan.urllib.request.urlopen", side_effect=[TimeoutError(), pending, committed]) as send:
            guest.before_start(None, guest.db)
        self.assertEqual([c.args[0].data.split()[0] for c in send.call_args_list], [b"INSERT", b"SELECT", b"SELECT"])

    def test_guest_removes_private_files_even_when_prepare_or_restore_fails(self):
        import json
        import os
        from pathlib import Path
        import tempfile
        import guest_scan
        db = "fi8_0123456789ab"
        spec = dict(scenario=dict(path="local->local", phase="scan.full"), keywords=dict(dataset=["D1"]))
        for mode in ("inject", "cleanup", "watchdog"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                work = root/db/"work"
                work.mkdir(parents=True)
                for name in ("config.toml", "observer.ccache", "task.ccache", "local-claims"):
                    (work/name).touch()
                if mode == "watchdog":
                    (work/"session").touch()
                data = dict(db=db, mode=mode, pod="10.42.1.3", password="dummy", manifest=spec, dataset_sha256="d")
                with patch.dict(os.environ), patch("guest_scan.os.getuid", return_value=1000), \
                        patch("sys.stdin", StringIO(json.dumps(data))), patch("guest_scan.Path", return_value=root) as path, \
                        patch("guest_scan.guest_storage.configure"), patch("guest_scan.prepare", return_value="d"), \
                        patch("guest_scan.run", side_effect=TimeoutError("driver")):
                    path.cwd.return_value = work
                    with self.assertRaises(TimeoutError):
                        guest_scan.main()
                self.assertEqual(list(work.iterdir()), [work/"local-claims"])
