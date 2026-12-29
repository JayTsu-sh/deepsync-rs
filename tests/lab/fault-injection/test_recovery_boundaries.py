"""Negative controls at driver boundaries, without a live lab or credentials."""
import contextlib
import io
import itertools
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
                    patch.dict(os.environ, FI_GUEST_SOCKET="unused", FI_SUITE_REPORT=str(self.work/"suite.json")), \
                    patch.object(guest_session, "ticket", return_value="stub"), \
                    patch.object(guest_session.socket, "socket") as socket, \
                    patch.object(nightly, "prepare", side_effect=self.prepare), \
                    contextlib.redirect_stdout(io.StringIO()):
                channel = socket.return_value.__enter__.return_value
                channel.makefile.return_value.__enter__.return_value.read1.side_effect = [reply + b"\n" if isinstance(reply, bytes) and reply else reply]
                with self.assertRaisesRegex(RuntimeError, "restore"):
                    nightly.run_selected(cases, {})
                channel.sendall.assert_called_once()
                summary = json.loads((self.work/"suite.json").read_text())
                self.assertEqual(summary[cases[0].id]["reason"], "restore_unconfirmed")
                self.assertEqual(summary[cases[1].id]["status"], "not_run")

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
        with patch.object(nightly, "run_driver") as run:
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
        event = dict(round_id="r", attempt_id="a", event_id="e1", path="file", code="STATUS_DISK_FULL", message="")
        first = dict(job_id="job", is_final=True, callback_identity=dict(round_id="r", attempt_id="a",sequence=1),
                     diagnostics_complete=False, diagnostics=dict(batch_id="b",omitted_count=0,events=[event]),
                     generation_commit_result="not_committed",task_error_count=0,detail={"error_count":1})
        last = dict(first,callback_identity=dict(round_id="r", attempt_id="a",sequence=2),diagnostics=None,diagnostics_complete=True)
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
            evaluate([last, first],[event], [last, first, first])
            for counts in ((999,777), (1,0), (0,0), (0,True)):
                bad = dict(first,task_error_count=counts[0],detail=dict(error_count=counts[1]))
                with self.assertRaises(ValueError):
                    evaluate([bad,last],[event],[last,bad,bad])
            progress = dict(first, is_final=False, task_error_count=1,
                            callback_identity=dict(first["callback_identity"],sequence=0))
            with self.assertRaises(ValueError):
                evaluate([first,last],[event],[last,first,progress])
            for bad in ([dict(first, diagnostics_complete=True)],
                        [dict(first, diagnostics=None, diagnostics_complete=True),last]):
                with self.assertRaises(ValueError):
                    evaluate(bad, [event], bad)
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
        import fcntl
        import threading
        lock = self.work/"lock"
        with lock.open("a") as owner, patch.dict(os.environ, env), \
                patch.object(fixtures, "__file__", str(job/"fi"/"guard.py")), \
                patch.object(fixtures, "time", Mock(sleep=lambda _: rmtree(job))), \
                patch.object(fixtures, "LAB_LOCK", lock):
            fcntl.flock(owner, fcntl.LOCK_EX)
            blocked = []
            def release():
                blocked.append(not (self.work/"cleaned").exists())
                fcntl.flock(owner, fcntl.LOCK_UN)
            timer = threading.Timer(0.15, release)
            timer.start()
            try:
                fixtures.supervise(payload)
            finally:
                timer.join()
            self.assertEqual(blocked, [True])
        self.assertTrue((self.work/"cleaned").exists())
        self.assertFalse((self.work/"hdfs-receipt").exists())

    def test_retry_every_local_cleanup_boundary_with_two_roots(self):
        for step in ("retire", "tree", "proof", "parent"):
            for index in (0, 1):
                with self.subTest(step=step, index=index), tempfile.TemporaryDirectory() as d:
                    work = Path(d)
                    roots = [work/"src", work/"dst"]
                    fixtures.claim_local(work, roots, "binding")
                    for root in roots:
                        (root/"data"/"content").touch()
                    victim = roots[index]
                    rename, rmdir, remove = Path.rename, Path.rmdir, fixtures.shutil.rmtree
                    def after(operation, path, *args, **kwargs):
                        result = operation(path, *args, **kwargs)
                        if ((step == "retire" and path == victim/"data") or
                            (step == "tree" and path.parent == victim and path.name.startswith(".retired-")) or
                            (step == "proof" and path.parent == victim and path.name.startswith(".owner-")) or
                            (step == "parent" and path == victim)):
                            raise InterruptedError(step)
                        return result
                    with patch.object(Path, "rename", lambda p,t: after(rename,p,t)), \
                            patch.object(Path, "rmdir", lambda p: after(rmdir,p)), \
                            patch.object(fixtures.shutil, "rmtree", lambda p: after(remove,p)), \
                            self.assertRaises(InterruptedError):
                        fixtures.remove_local(work, roots, "binding")
                    with self.assertRaises((ValueError, FileNotFoundError)):
                        fixtures.verify_local(work, roots, "binding")
                    for _ in range(2):
                        fixtures.remove_local(work, roots, "binding")
                    self.assertEqual(list(work.iterdir()), [])

    def test_collision_and_replacement_survive_all_cleanup_layers(self):
        for mode in ("collision", "replace", "sibling", "symlink"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as d:
                work = Path(d)
                root = work/"lease"
                tree = root/"data"
                mkdir = Path.mkdir
                def collide(path, *args, **kwargs):
                    if path == tree:
                        mkdir(tree)
                        (tree/"foreign").touch()
                    return mkdir(path, *args, **kwargs)
                with patch.object(nightly.tempfile, "mkdtemp", return_value=d), nightly.driver_work():
                    (work/"guard-ready").touch()
                    if mode == "collision":
                        with patch.object(Path, "mkdir", collide), self.assertRaises(FileExistsError):
                            fixtures.claim_local(work, [root], "binding")
                    else:
                        fixtures.claim_local(work, [root], "binding")
                        fixtures.verify_local(work, [root], "binding")
                        if mode == "sibling":
                            tree = root
                        else:
                            tree.rename(work/"previous")
                            if mode == "symlink":
                                tree.symlink_to(work/"previous", target_is_directory=True)
                            else:
                                tree.mkdir()
                        (tree/"foreign").touch()
                    if mode != "sibling":
                        with self.assertRaises(ValueError):
                            fixtures.verify_local(work, [root], "binding")
                    for _ in range(2):
                        with self.assertRaisesRegex(RuntimeError, "unconfirmed"):
                            fixtures.cleanup(work, [root], "binding", [], None)
                self.assertTrue((tree/"foreign").exists())
                self.assertTrue((work/"local-claims").exists())

    def test_driver_verification_restore_and_public_report_matrix(self):
        cases = [c for c in nightly.protocol_inventory()
                 if c.id in ("FT_STD-FSCAN_NFS3-0101", "FT_STD-FSCAN_NFS40-0101")]
        self.assertEqual(len(cases), 2)
        for defect in ("none", "ch", "callback"):
            for interrupted, release in itertools.product((False, True), ("ok", "refused", "timeout", "invalid")):
                with self.subTest(defect=defect, interrupted=interrupted, release=release), tempfile.TemporaryDirectory() as d:
                    base = Path(d)
                    db = "fi8_123456789abc"
                    public = base/"summary.json"
                    env = dict(FI_MOUNT_NFS3=d, FI_MOUNT_NFS40=d, FI_SUITE_REPORT=str(public),
                               LAB_SCAN_CALLBACK_DRIVER=sys.executable)
                    stopped = interrupted or release != "ok"
                    calls, sessions = [], []
                    def lease_request(action, **fields):
                        calls.append(action)
                        if action == "open":
                            return dict(name=db, password="0"*48, key="stub")
                        self.assertEqual(fields, {"key":"stub"})
                        if release == "timeout":
                            raise TimeoutError("private lease detail")
                        return dict(released={"ok":True, "refused":False, "invalid":1}[release])
                    def sql(req, **kwargs):
                        return io.BytesIO(b'{"alive":1}\n' if req.data.startswith(b"SELECT") else b"")
                    original = subprocess.run
                    def invoke(cmd, **kwargs):
                        if Path(cmd[0]).name != "nfs_scan_driver.py":
                            return original(cmd, **kwargs)
                        _, action, folder = cmd
                        sessions.append(Path(os.environ["FI_CH_SESSION"]))
                        self.assertTrue(sessions[-1].is_file())
                        request = json.loads(kwargs["input"])
                        spec = request["manifest"]
                        if action != "run":
                            result = driver.run(action, Path(folder), request)
                        else:
                            first = spec["id"] == cases[0].id
                            if first and interrupted:
                                (base/db/"unknown").touch()
                            report = dict(execution="x", errors=[], task_error_count=0, error_count=0)
                            result = dict(id=spec["id"], case=spec["scenario"], execution="x", exit_code=0,
                                dataset_sha256="digest", observed_profiles=nightly.profiles(spec["scenario"]),
                                observed_paths=["real"], expected_rows=["real"], checkpoint=1,
                                ch_rows=["wrong"] if first and defect=="ch" else ["real"],
                                callback=dict(report, error_count=int(first and defect=="callback")),
                                ch_report=report, expected_errors=[], committed=True, premature_commit=False,
                                premature_delete=False)
                        return subprocess.CompletedProcess(cmd, 0, json.dumps(result))
                    with patch.dict(os.environ, env), patch.object(nightly.engine, "EVIDENCE_ROOT", base), \
                            patch.object(nightly.engine, "acquire_lock", contextlib.nullcontext), \
                            patch.object(nightly.lab_session, "request", side_effect=lease_request), \
                            patch.object(nightly, "configured", return_value=True), \
                            patch.object(nightly, "prepare", side_effect=self.prepare), \
                            patch.object(driver, "nfs_endpoint", return_value="mock/{name}"), \
                            patch.object(driver.urllib.request, "urlopen", side_effect=sql), \
                            patch.object(fixtures, "arm"), patch.object(nightly, "run_driver", side_effect=invoke), \
                            patch.object(tempfile, "tempdir", d), \
                            contextlib.redirect_stdout(io.StringIO()):
                        if stopped:
                            with self.assertRaises(nightly.RestoreFailed):
                                nightly.run_selected(cases, {})
                        else:
                            self.assertEqual(nightly.run_selected(cases, {}), int(defect != "none"))
                    self.assertEqual(calls, ["open", "close"] * (1 if stopped else 2))
                    self.assertTrue(sessions)
                    self.assertFalse(any(path.exists() for path in sessions))
                    rows = json.loads(public.read_text())
                    first, second = [rows[c.id] for c in cases]
                    verdict, = base.glob("*/"+cases[0].id+"/verdict.json")
                    self.assertEqual(first["status"], json.loads(verdict.read_text())["status"])
                    self.assertEqual(first["status"], "failed" if stopped or defect != "none" else "passed")
                    self.assertEqual(first["callback"]["error_count"], int(defect=="callback"))
                    self.assertEqual(second["status"], "not_run" if stopped else "passed")
                    self.assertEqual((base/db/"unknown").exists(), interrupted)
                    if stopped:
                        self.assertEqual(first["reason"], "restore_unconfirmed")
                        self.assertEqual(json.loads(verdict.read_text())["reason"], first["reason"])
                    self.assertEqual(bool(list(base.glob("fi-driver-*/local-claims"))), interrupted)
                    self.assertNotIn("private lease detail", public.read_text())
                    self.assertNotIn(str(base), public.read_text())

    def test_private_cleanup_failure_cannot_downgrade_stop_to_case_failure(self):
        with patch.object(nightly.tempfile, "mkdtemp", return_value=str(self.work)):
            with self.assertRaises(nightly.RestoreFailed):
                with nightly.driver_work():
                    (self.work/"config.toml").mkdir()
                    (self.work/"task.ccache").touch()
                    raise nightly.RestoreFailed("unconfirmed")
        self.assertTrue((self.work/"config.toml").is_dir())
        self.assertFalse((self.work/"task.ccache").exists())

    def test_mount_without_stable_identity_never_populates_data(self):
        root = self.work/"lease"
        with patch.object(fixtures.ctypes, "CDLL") as libc, \
                patch.object(fixtures.subprocess, "check_output", return_value="-"):
            libc.return_value.name_to_handle_at.return_value = -1
            with self.assertRaisesRegex(RuntimeError, "stable fixture identity"):
                fixtures.claim_local(self.work, [root], "binding")
        self.assertFalse((root/"data").exists())
        fixtures.cleanup(self.work, [root], "binding", [], None)
        self.assertFalse(root.exists())

    def test_drained_retry_checks_root_generation_even_with_reused_inode(self):
        for step, index in itertools.product(("proof", "parent"), (0, 1)):
            with self.subTest(step=step, index=index), tempfile.TemporaryDirectory() as d:
                work = Path(d)
                roots = [work/"src", work/"dst"]
                fixtures.claim_local(work, roots, "binding")
                root = roots[index]
                old = fixtures.identity(root)
                rmdir = Path.rmdir
                def interrupt(path):
                    rmdir(path)
                    if ((step == "parent" and path == root)
                            or (step == "proof" and path.parent == root and path.name.startswith(".owner-"))):
                        raise InterruptedError(step)
                with patch.object(Path, "rmdir", interrupt), self.assertRaises(RuntimeError):
                    fixtures.cleanup(work, roots, "binding", [], None)
                if root.exists():
                    root.rename(work/"original")
                root.mkdir()
                identity = fixtures.identity
                def reused(path):
                    return old if path == root else identity(path)
                with patch.object(fixtures, "identity", reused):
                    for _ in range(2):
                        with self.assertRaisesRegex(RuntimeError, "unconfirmed"):
                            fixtures.cleanup(work, roots[::-1], "binding", [], None)
                        self.assertTrue(root.is_dir())
                        self.assertTrue((work/"local-claims").exists())
                root.rename(work/"replacement")
                if (work/"original").exists():
                    (work/"original").rename(root)
                fixtures.cleanup(work, roots, "binding", [], None)
                self.assertTrue((work/"replacement").exists())
                self.assertFalse(any(p.exists() for p in roots))

    def test_overlapping_cleanup_serializes_remote_and_local_receipts(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Event
        for fail_first in (False, True):
            with self.subTest(fail_first=fail_first), tempfile.TemporaryDirectory() as d:
                work = Path(d)
                roots = [work/"src", work/"dst"]
                fixtures.claim_local(work, roots, "binding")
                (work/"owned-nfs-path").write_text("binding")
                (work/"hdfs-receipt").touch()
                entered, waiting, resume = Event(), Event(), Event()
                hdfs, obj = Mock(), Mock()
                def remote(action):
                    self.assertEqual(action, "remove")
                    entered.set()
                    self.assertTrue(resume.wait(5))
                hdfs.run.side_effect = remote
                if fail_first:
                    obj.cleanup.side_effect = [TimeoutError(), None]
                flock = fixtures.fcntl.flock
                def lock(fd, op):
                    if entered.is_set():
                        waiting.set()
                    return flock(fd, op)
                with patch.object(fixtures.fcntl, "flock", lock), ThreadPoolExecutor(2) as pool:
                    first = pool.submit(fixtures.cleanup, work, roots, "binding", [obj], hdfs)
                    self.assertTrue(entered.wait(5))
                    second = pool.submit(fixtures.cleanup, work, roots[::-1], "binding", [obj], hdfs)
                    try:
                        self.assertTrue(waiting.wait(5))
                        self.assertFalse(second.done())
                    finally:
                        resume.set()
                    if fail_first:
                        with self.assertRaises(RuntimeError):
                            first.result(timeout=5)
                    else:
                        first.result(timeout=5)
                    second.result(timeout=5)
                fixtures.cleanup(work, roots, "binding", [obj], hdfs)
                hdfs.run.assert_called_once_with("remove")
                self.assertEqual(obj.cleanup.call_count, 2 if fail_first else 1)
                self.assertEqual(list(work.iterdir()), [])

    def test_session_teardown_preserves_driver_and_release_failure_chain(self):
        case = next(c for c in nightly.nfs_inventory() if c.raw["scenario"]["phase"] == "scan.full")
        original = tempfile.TemporaryDirectory.cleanup
        def fail_after_cleanup(folder):
            original(folder)
            raise OSError("session cleanup")
        lease = nightly.lab_session
        with patch.dict(os.environ, FI_MOUNT_NFS3="/stub", FI_MOUNT_NFS40="/stub", FI_MOUNT_NFS41="/stub"), \
                patch.object(lease, "request", side_effect=[dict(name="stub", password="stub", key="stub"),
                                                           TimeoutError("release timeout")]), \
                patch.object(tempfile.TemporaryDirectory, "cleanup", fail_after_cleanup):
            with self.assertRaises(nightly.RestoreFailed) as failure:
                with lease.lease(case):
                    raise nightly.RestoreFailed("driver restore")
        chain = []
        error = failure.exception
        while error:
            chain.append(str(error))
            error = error.__cause__ or error.__context__
        for message in ("driver restore", "release timeout", "session cleanup"):
            self.assertIn(message, chain)

    def test_missing_identity_probe_is_not_a_missing_root(self):
        root = self.work/"lease"
        fixtures.claim_local(self.work, [root], "binding")
        with patch.object(fixtures, "tree_identity", side_effect=FileNotFoundError("stat")):
            with self.assertRaisesRegex(RuntimeError, "unconfirmed"):
                fixtures.cleanup(self.work, [root], "binding", [], None)
        self.assertTrue((self.work/"local-claims").exists())
        fixtures.cleanup(self.work, [root], "binding", [], None)
        self.assertFalse(root.exists())

    def test_guest_failure_keeps_observations_before_acceptance(self):
        case = next(c for c in nightly.smb_inventory() if c.id == "FI_NET-FSCAN_CIFS-0001")
        result = dict(id=case.id, case=case.raw["scenario"], dataset_sha256="digest", observed_paths=["real"],
                      injected="business-loss", hits=1, progress=.5, injected_ms=0, detected_ms=5,
                      recovered_or_stopped_ms=3006, dependency="source", other_network_up=True,
                      exit_code=0, client="smb-rs")
        for failed in (True, False):
            receipt = dict(restored=True, restoration=dict(case=case.id, healthy=True), failed=failed,
                           result=result, reason="private detail")
            with self.subTest(failed=failed), tempfile.TemporaryDirectory() as d, \
                    patch.object(nightly.engine, "EVIDENCE_ROOT", Path(d)), \
                    patch.object(nightly, "configured", return_value=True), \
                    patch.dict(os.environ, FI_GUEST_SOCKET="unused", FI_LOCK_FILE=d+"/lock", FI_SUITE_REPORT=d+"/report"), \
                    patch.object(guest_session, "ticket", return_value="stub"), \
                    patch.object(guest_session.socket, "socket") as socket, \
                    patch.object(nightly, "prepare", side_effect=self.prepare), patch("builtins.print"):
                channel = socket.return_value.__enter__.return_value
                channel.makefile.return_value.__enter__.return_value.read1.return_value = json.dumps(receipt).encode()+b"\n"
                self.assertEqual(nightly.run_selected([case], {}), 1)
                report = Path(d,"report").read_text()
                row = json.loads(report)[case.id]
                self.assertEqual(row["status"], "failed")
                self.assertEqual((row["hits"],row["recovered_or_stopped_ms"]), (1,3006))
                self.assertNotIn("private detail",report)
                self.assertEqual(json.loads(next(Path(d).rglob("restore.json")).read_text()),receipt["restoration"])
