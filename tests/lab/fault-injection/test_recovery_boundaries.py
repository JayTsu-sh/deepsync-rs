"""Negative controls at driver boundaries, without a live lab or credentials."""
import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, call, patch

import fixture_cleanup as fixtures
import guest_session
import guest_smb
import nfs_scan_driver as driver
import nightly


class RecoveryBoundaries(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)

    def test_unknown_outcome_stops_before_second_power_case(self):
        cases = [c for c in nightly.smb_inventory() if c.raw["scenario"]["fault"] == "node-power"][:2]
        for reply in (b"", b'{"restored":', TimeoutError(), b'{"restored":true,"result":{}}',
                      b'{"restored":true,"restoration":{"healthy":true,"healthy_replica_nodes":[0,1]}}'):
            with self.subTest(reply=reply), patch.object(nightly.engine, "EVIDENCE_ROOT", self.work), \
                    patch.object(nightly.engine, "acquire_lock", contextlib.nullcontext), \
                    patch.object(nightly, "configured", return_value=True), \
                    patch.dict(os.environ, FI_GUEST_SOCKET="unused"), \
                    patch.object(guest_session, "ticket", return_value="stub"), \
                    patch.object(guest_session.socket, "socket") as socket, \
                    patch.object(nightly, "prepare", side_effect=self.prepare), \
                    contextlib.redirect_stdout(io.StringIO()):
                channel = socket.return_value.__enter__.return_value
                channel.makefile.return_value.__enter__.return_value.readline.side_effect = [reply]
                with self.assertRaisesRegex(RuntimeError, "restore"):
                    nightly.run_selected(cases, {})
                channel.sendall.assert_called_once()

    @staticmethod
    def prepare(root, _):
        root.mkdir()
        (root/"manifest.json").write_text(json.dumps({"baseline":{"dirs":[],"files":{"real":{}}}}))
        return "digest"

    def test_guest_cannot_supply_both_sides_of_ch_comparison(self):
        case = next(c for c in nightly.smb_inventory() if c.id == "FT_STD-FSCAN_CIFS-0001")
        report = dict(execution="x", errors=[], task_error_count=0, error_count=0)
        data = dict(restoration={"healthy":True}, dataset_sha256="digest", observed_paths=["real"],
                    id=case.id, case=case.raw["scenario"], exit_code=0, execution="x",
                    client="smb-rs", smb_sessions={"source":dict(signed=True,signing_required=True,dialect="3.1.1")},
                    callback=report, ch_report=report, expected_errors=[], committed=True, premature_commit=False,
                    checkpoint=1, premature_delete=False, expected_rows=["foreign"], ch_rows=["foreign"])
        with patch.object(nightly, "prepare", side_effect=self.prepare), \
                patch.object(guest_session, "execute", return_value=data):
            with self.assertRaisesRegex(ValueError, "fixture rows"):
                nightly.verified_guest(case, self.work/"bad")
            data.update(expected_rows=["real"], ch_rows=["real"])
            nightly.verified_guest(case, self.work/"good")

    def test_prepare_timeout_also_calls_restore(self):
        with patch.object(nightly.subprocess, "run") as run:
            run.side_effect = [subprocess.TimeoutExpired("prepare", 540),
                               subprocess.CompletedProcess([], 0, '{"healthy":true}')]
            with self.assertRaises(subprocess.TimeoutExpired):
                nightly.isolated("driver", {}, self.work/"evidence")
            self.assertEqual([c.args[0][1] for c in run.call_args_list], ["prepare","restore"])

    def test_hdfs_refusal_never_authorizes_recursive_delete(self):
        case = next(c for c in nightly.storage_inventory() if c.id == "FI_PWR-FSCAN_HDFS-0101")
        session = self.work/"session"
        session.touch(mode=0o600)
        session.write_text("fi8_123456789abc\n"+"0"*48)
        client = Mock(base="/test", side="src", url="hdfs://fixture")
        def refuse(action):
            if action == "init":
                (self.work/"hdfs-receipt").write_text("stub")
                raise RuntimeError("prefix already exists")
        client.run.side_effect = refuse
        guest = Mock(mode="inject", restart=None)
        with patch.dict(os.environ, FI_CH_SESSION=str(session), LAB_SCAN_CALLBACK_DRIVER=sys.executable), \
                patch.object(driver, "HdfsTree", return_value=client), \
                patch.object(driver.urllib.request, "urlopen", return_value=io.BytesIO(b'{"name":"fi_probe"}\n')):
            with self.assertRaisesRegex(RuntimeError, "prefix already exists"):
                driver.run("prepare",self.work,{"manifest":case.raw},guest=guest)
        self.assertEqual(client.run.call_args_list, [call("init"),call("rollback")])
        self.assertFalse((self.work/"owned-nfs-path").exists())
        self.assertFalse((self.work/"local-claims").exists())

    def test_partial_claim_cleans_only_owned_paths_and_rejects_replacement(self):
        first, second = self.work/"a", self.work/"b"
        second.mkdir()
        with self.assertRaises(FileExistsError):
            fixtures.claim_local(self.work,[first,second],"lease")
        first.rename(self.work/"prior")
        first.mkdir()
        with self.assertRaisesRegex(ValueError,"replaced"):
            fixtures.remove_local(self.work,[first,second],"lease")
        first.rmdir()
        (self.work/"prior").rename(first)
        fixtures.remove_local(self.work,[first,second],"lease")
        self.assertTrue(second.exists())
        self.assertFalse(first.exists())

    def test_smb_all_sequences_and_independent_journal(self):
        event = dict(attempt_id="a", event_id="e1", path="file", code="STATUS_DISK_FULL", message="")
        first = dict(is_final=True, callback_identity=dict(attempt_id="a",sequence=1),
                     diagnostics_complete=False, diagnostics=dict(batch_id="b",omitted_count=0,events=[event]),
                     generation_commit_result="not_committed",task_error_count=0,detail={"error_count":1})
        last = dict(first,callback_identity=dict(attempt_id="a",sequence=2),diagnostics=None,diagnostics_complete=True)
        def evaluate(saved, journal, received=None):
            rows = received or [first, last, first]
            (self.work/"callback.jsonl").write_text("".join(json.dumps(r)+"\n" for r in rows))
            def sql(query):
                if "kind=1" in query:
                    return [dict(payload_json=json.dumps(e)) for e in journal]
                return [dict(payload_json=json.dumps(dict(payload_json=json.dumps(r)))) for r in saved]
            return guest_smb.failure({"fault":"disk-full"}, {"path":"file","errno":28},
                                     {"file"}, self.work,sql,"db","job",1)
        with patch.object(driver.time,"sleep"):
            evaluate([last, first],[event])
            for saved, journal in (([last],[event]),([first,last],[]),
                                   ([first,last],[dict(event,path="other")]),([first,last],[event,event])):
                with self.assertRaises(ValueError):
                    evaluate(saved,journal)
            for extra in (dict(event,event_id="e2"),dict(event,event_id="e2",code="Timeout")):
                changed = dict(first, diagnostics=dict(first["diagnostics"],events=[event,extra]))
                with self.assertRaises(ValueError):
                    evaluate([changed,last],[event,extra],[changed,last])

    def test_network_eof_survives_driver_exit(self):
        window = guest_session.NetworkWindow("case", "db")
        with patch.dict(os.environ, FI_GUEST_SOCKET="unused"), \
                patch.object(guest_session, "ticket", return_value="stub"), \
                patch.object(guest_session.socket, "socket") as channel:
            channel.return_value.makefile.return_value = io.BytesIO(b'{"ready":true}\n')
            window.evidence = {}
            with self.assertRaisesRegex(RuntimeError, "restoration"):
                driver.network_workload(self.work, window, lambda _: {})
            self.assertTrue((self.work/"network-unconfirmed").exists())

    def test_guard_retains_only_receipts_after_failed_restore(self):
        with patch.object(nightly.tempfile, "mkdtemp", return_value=str(self.work)):
            with nightly.driver_work():
                for name in ("guard-ready", "config.toml", "observer.ccache", "hdfs-receipt"):
                    (self.work/name).touch()
            self.assertEqual(list(self.work.iterdir()), [self.work/"hdfs-receipt"])

    def test_retry_does_not_repeat_successful_hdfs_cleanup(self):
        (self.work/"owned-nfs-path").write_text("lease")
        (self.work/"hdfs-receipt").touch()
        obj, hdfs = Mock(), Mock()
        obj.cleanup.side_effect = [TimeoutError(), None]
        with self.assertRaises(RuntimeError):
            fixtures.cleanup(self.work, [], "lease", [obj], hdfs)
        fixtures.cleanup(self.work, [], "lease", [obj], hdfs)
        hdfs.run.assert_called_once_with("remove")
        self.assertEqual(obj.cleanup.call_count, 2)

    def test_guest_guard_cleans_without_live_session_or_smb_password(self):
        case = next(c for c in nightly.smb_inventory() if c.id == "FT_STD-FSCAN_CIFS-0001")
        db = "fi8_111122223333"
        guest = Mock(db=db, mode="watchdog", restart=None)
        work = Path("/var/tmp") / db / "work"
        with patch.dict(os.environ, {"FI_NFS_ROOT":"/mnt/fi8-nfs3/smb-target"}, clear=True), \
                patch.object(Path, "exists", return_value=False), \
                patch.object(fixtures, "cleanup") as cleanup, \
                patch.object(driver.urllib.request, "urlopen") as query:
            self.assertTrue(driver.run("restore", work, {"manifest":case.raw}, guest=guest)["healthy"])
            cleanup.assert_called_once()
            query.assert_not_called()

    def test_inode_reuse_does_not_authorize_recursive_delete(self):
        root = self.work/"lease"
        fixtures.claim_local(self.work, [root], "binding")
        old = fixtures.identity(root)
        root.rename(self.work/"retired")
        (root/"data").mkdir(parents=True)
        file = root/"data"/"foreign"
        file.touch()
        with patch.object(fixtures, "identity", return_value=old):
            with self.assertRaisesRegex(ValueError, "replaced"):
                fixtures.remove_local(self.work, [root], "binding")
        self.assertTrue(file.exists())

    def test_interruption_between_mkdir_and_proof_never_reports_clean(self):
        root = self.work/"lease"
        mkdir = Path.mkdir
        def interrupt(path, *args, **kwargs):
            mkdir(path, *args, **kwargs)
            if path == root:
                raise InterruptedError()
        with patch.object(Path, "mkdir", interrupt), self.assertRaises(InterruptedError):
            fixtures.claim_local(self.work, [root], "binding")
        with self.assertRaisesRegex(RuntimeError, "unconfirmed"):
            fixtures.cleanup(self.work, [root], "binding", [], None)
        self.assertTrue(root.is_dir())
        self.assertTrue((self.work/"local-claims").exists())

    def test_guard_reopens_tunnel_after_job_files_disappear(self):
        from shutil import rmtree
        job, runtime = self.work/"job", self.work/"runtime"
        job.mkdir()
        runtime.mkdir()
        wrapper = job/"with-hdfs-tunnel.sh"
        wrapper.write_text('set -eu\ntest -z "${KRB5_CONFIG:-}"\nexport KRB5_CONFIG=fresh\nexec "$@"\n')
        helper = job/"helper"
        helper.write_text('#!/bin/sh\nset -eu\ntest "$KRB5_CONFIG" = fresh\ntest "$1" = remove-owned\ntouch cleaned\n')
        helper.chmod(0o700)
        (self.work/"hdfs-receipt").write_text("a"*32)
        (self.work/"owned-nfs-path").write_text("binding")
        env = dict(FI_HDFS_HELPER=str(helper), LAB_HDFS_BASE_PATH="/test",
                   LAB_HDFS_LOCATION="hdfs://cluster", KRB5_CONFIG=str(job/"krb5.conf"),
                   RUNTIME_DIRECTORY=str(runtime))
        payload = dict(work=str(self.work), db="fi8_123456789abc", binding="binding",
                       env=env, hdfs="src", objects=[], roots=[])
        original = fixtures.independent_hdfs
        with patch.dict(os.environ, env), patch.object(fixtures, "__file__", str(job/"fi"/"guard.py")), \
                patch.object(fixtures.time, "sleep", side_effect=lambda _: rmtree(job)), \
                patch.object(fixtures, "independent_hdfs") as snapshot:
            def isolated_lock(hdfs, folder):
                original(hdfs, folder)
                hdfs.prefix[3] = str(self.work/"lock")
            snapshot.side_effect = isolated_lock
            fixtures.supervise(payload)
        self.assertTrue((self.work/"cleaned").exists())
        self.assertFalse((self.work/"hdfs-receipt").exists())
