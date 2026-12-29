"""从调度入口验证隔离、回执与裁决。"""
import contextlib
import io
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import nightly as n


class DispatchContract(unittest.TestCase):
    def test_timeout_cannot_write_after_restore(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            driver = root / "driver"
            driver.write_text("""#!/usr/bin/env python3
import json, subprocess, sys, time
from pathlib import Path
root = Path(__file__).parent
if sys.argv[1] == 'prepare':
    print(json.dumps(dict(isolated=True, watchdog_armed=True)))
elif sys.argv[1] == 'run':
    child = '''import sys,time
from pathlib import Path
base = Path(sys.argv[1])
(base/'ready').touch()
for _ in range(300):
    if (base/'restored').exists():
        (base/'late-write').touch()
        break
    time.sleep(.01)'''
    subprocess.Popen([sys.executable, '-c', child, str(root)], stdout=subprocess.DEVNULL)
    time.sleep(5)
else:
    (root/'restored').touch()
    time.sleep(.1)
    print(json.dumps(dict(healthy=True)))
""")
            driver.chmod(0o700)
            with self.assertRaises(subprocess.TimeoutExpired):
                n.isolated(str(driver), {"manifest":{"id":"test", "budget":{"total":"1s"}}}, root/"evidence")
            self.assertTrue((root/"ready").exists())
            self.assertTrue((root/"restored").exists())
            self.assertFalse((root/"late-write").exists())

    def test_power_restore_must_be_bound_to_case(self):
        spec = next(c.raw for c in n.protocol_inventory() if c.id == "FI_PWR-FSCAN_LOC-0101")
        receipt = dict(healthy=True, healthy_replica_nodes=[2, 0, 1])
        n.verify_restore({"manifest":spec}, dict(receipt, case=spec["id"]))
        for invalid in (receipt, dict(receipt, case="wrong")):
            with self.assertRaises(ValueError):
                n.verify_restore({"manifest":spec}, invalid)

        single, = n.engine.select(n.engine.load_cases(), "FI_PWR-FSCAN_NFS3-0001")
        n.verify_restore({"manifest":single.raw}, dict(healthy=True, case=single.id))
        with self.assertRaises(ValueError):
            n.verify_restore({"manifest":single.raw}, dict(healthy=True))

    def test_ready_socket_does_not_require_external_driver(self):
        cases = [n.smb_inventory()[0], n.nfs_inventory()[0], n.network_inventory()[0]]
        with tempfile.TemporaryDirectory() as d, socket.socket(socket.AF_UNIX) as channel:
            path = d + "/socket"
            channel.bind(path)
            with patch.dict(os.environ, FI_GUEST_SOCKET=path, FI_LEASE_SOCKET=path, LISA_FI_DRIVER=""):
                for case in cases:
                    with contextlib.redirect_stdout(io.StringIO()) as output:
                        n.engine.dry_run(case, {})
                    self.assertNotIn("[BLOCKER]", output.getvalue())

    def test_external_evidence_requires_hits_and_both_exits(self):
        cases = [c for c in n.engine.load_cases() if c.id not in n.LOCAL and "scenario" not in c.raw]
        self.assertEqual(len(cases), 6)
        for c in cases:
            exits = {s["spawn"]: int(bool(s["expect"].get("nonzero"))) for s in c.steps
                     if s["kind"] == "expect-exit"}
            data = dict(id=c.id, checks=dict.fromkeys(c.keywords["verify"], True),
                        injected_ms=1, detected_ms=2, recovered_or_stopped_ms=3,
                        exit_code=0, hits=1, exits=exits)
            invalid = [dict(hits=0), dict(hits=True), dict(exit_code=1), dict(exit_code=False)]
            if exits:
                invalid.extend([dict(exits={}), dict(exits={k:1-v for k,v in exits.items()})])
            for delta in invalid:
                with self.subTest(case=c.id, delta=delta), self.assertRaisesRegex(ValueError,"hit|exit"):
                    n.verify({"manifest":c.raw}, dict(data, **delta))

    def test_verify_label_cannot_substitute_for_a_workload_assertion(self):
        from copy import deepcopy
        case, = n.engine.select(n.engine.load_cases(), "FI_NET-FSYNC_LOC_LOC-0001")
        wrong = deepcopy(case)
        check = next(x for x in wrong.checks if x["verify"] == "callback-payload")
        check.update(hook="verify-target-bytes", args=wrong.checks[0]["args"])
        self.assertTrue(n.engine.validate_structure(wrong))
        for wait in [s for s in case.steps if s["kind"] == "expect-exit"]:
            for invalid in (None, {}, {"zero":True, "nonzero":True}, {"nonzero":1}):
                wrong = deepcopy(case)
                if invalid is None:
                    wrong.steps.remove(wait)
                else:
                    wrong.steps[case.steps.index(wait)]["expect"] = invalid
                self.assertTrue(n.engine.validate_structure(wrong))
        meta, = n.engine.select(n.engine.load_cases(), "MT_DSET-ANY-0001")
        meta.checks[0]["command"] = ["true"]
        self.assertTrue(n.engine.validate_structure(meta))
