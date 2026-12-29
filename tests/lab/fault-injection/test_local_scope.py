import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import nightly

engine = nightly.engine
spec = importlib.util.spec_from_file_location("netem", engine.HOOK_DIR / "netns-netem.py")
netem = importlib.util.module_from_spec(spec)
spec.loader.exec_module(netem)


class LocalScope(unittest.TestCase):
    def test_unowned_htb_never_removed(self):
        with tempfile.TemporaryDirectory() as d, patch.dict(os.environ, FI_EVIDENCE_DIR=d), \
                patch.object(netem, "lo_root_state", return_value="qdisc htb 1: root refcnt 2"), \
                patch.object(netem, "run_tc", return_value=(0, "")) as tc:
            self.assertNotEqual(netem.do_clear(49323), 0)
            tc.assert_not_called()

    def test_both_owned_children_must_exit_by_signal(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root/"payload").write_bytes(b"partial")
            steps = [dict(kind="spawn", name=name, command=[sys.executable, "-c", "import time;time.sleep(10)"])
                     for name in ("sender", "receiver")]
            steps.append(dict(kind="interrupt", targets=["sender","receiver"], args=dict(
                watch_dir=d, watch_min_bytes=2, final_names=["final"], timeout_s=2)))
            variables = {"WORK_DIR":d}
            results = engine.execute_steps(SimpleNamespace(steps=steps), variables, root, time.monotonic()+4)
            self.assertEqual(results[2]["status"], "passed")
            evidence = json.loads((root/"measurements.json").read_text())
            self.assertCountEqual(evidence["killed_pids"], [r["pid"] for r in results[:2]])
            self.assertEqual(evidence["exit_codes"], [-9, -9])
            steps[0]["command"] = [sys.executable, "-c", "raise SystemExit(1)"]
            steps.insert(1,dict(kind="expect-exit",spawn="sender",expect={"nonzero":True}))
            results = engine.execute_steps(SimpleNamespace(steps=steps), variables, root, time.monotonic()+4)
            self.assertEqual(results[3]["status"], "failed")

    def test_repeated_namespace_pid_one_cannot_reuse_evidence(self):
        import contextlib
        import io
        case, = engine.select(engine.load_cases(), "FI_NET-FSYNC_LOC_LOC-0001")
        with tempfile.TemporaryDirectory() as d, patch.object(engine, "EVIDENCE_ROOT", Path(d)), \
                patch.object(engine.os, "getpid", return_value=1), \
                patch.dict(os.environ, FI_NET_002_PORT_R1="49323", FI_NET_002_PORT_R2="49324"), \
                patch.object(engine.time, "strftime", return_value="same-second"), \
                patch.object(engine, "preflight", return_value=([], ["missing"])), \
                contextlib.redirect_stderr(io.StringIO()):
            for _ in range(2):
                self.assertEqual(engine.run_case(case, {}), 2)
            self.assertEqual(len(list(Path(d).rglob("verdict.json"))), 2)

    def test_exit_budget_starts_with_signal_and_is_checked_independently(self):
        from unittest.mock import Mock
        import local_scope
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root/"partial").write_bytes(b"abc")
            children = [Mock(pid=pid) for pid in (123,124)]
            for child in children:
                child.poll.return_value = None
                child.wait.return_value = -9
            args = dict(watch_dir=d, watch_min_bytes=2, timeout_s=300, final_names=["final"])
            with patch.object(local_scope, "time") as clock:
                clock.monotonic.side_effect = [0, 32, 32, 32.125]
                self.assertIsNone(local_scope.interrupt(children, args, root, 900))
            file = root/"measurements.json"
            data = json.loads(file.read_text())
            self.assertEqual(data["detection_ms"], 125)
            self.assertEqual(data["trigger_wait_ms"], 32000)
            for delay, expected in ((30000, "passed"), (30001, "failed"), (-1,"failed"), (None,"failed")):
                file.write_text(json.dumps(dict(data, detection_ms=delay)))
                result = engine.run_hook("verify-partial-kill", dict(total_bytes=4, final_name="final",
                                         budget_detect_s=30), root, {}, 5, "out.log")
                self.assertEqual(result["status"], expected)

    def test_unconfirmed_child_stops_suite_after_cleanup(self):
        import contextlib
        import io
        from unittest.mock import Mock
        cases = [next(c for c in engine.load_cases() if c.id == name)
                 for name in ("FI_PRC-CSYNC_LOC_LOC-0001", "MT_DSET-ANY-0001")]
        for error in (PermissionError(), subprocess.TimeoutExpired("child", 10)):
            child = Mock(pid=12345)
            child.wait.side_effect = subprocess.TimeoutExpired("child", 10)
            child.poll.return_value = None
            with self.subTest(error=error), tempfile.TemporaryDirectory() as d, \
                    patch.dict(os.environ, FI_LOCK_FILE=d+"/lock", FI_SUITE_REPORT=d+"/report",
                               FI_PROC_005_PORT_R1="49321", FI_PROC_005_PORT_R2="49322"), \
                    patch.object(engine, "EVIDENCE_ROOT", Path(d)), patch.object(engine, "preflight", return_value=([], [])), \
                    patch.object(engine, "execute_checks", return_value=[]), \
                    patch.object(engine, "run_cleanup", wraps=engine.run_cleanup) as cleanup, \
                    patch.object(subprocess, "Popen", return_value=child), \
                    patch.object(os, "killpg", side_effect=error if isinstance(error, PermissionError) else None), \
                    contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaises(nightly.RestoreFailed):
                    nightly.run_selected(cases, {})
                cleanup.assert_called_once()
                rows = json.loads(Path(d, "report").read_text())
                self.assertEqual(rows[cases[0].id]["reason"], "restore_unconfirmed")
                self.assertEqual(rows[cases[1].id]["status"], "not_run")
                verdict = json.loads(next(Path(d).rglob("verdict.json")).read_text())
                self.assertEqual(verdict["reason"], "restore_unconfirmed")
