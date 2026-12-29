"""Cross-check every protocol/phase against the product matrix and existing IDs."""
import csv
import io
import itertools
import inventory
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import nightly as n
from fixtures.smb_tree import prepare

ROOT = Path(__file__).resolve().parent


class ProtocolMatrix(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.extra = n.protocol_inventory()
        cls.original = n.smb_inventory()

    def test_existing_and_supplemental_endpoint_coverage(self):
        shell = (ROOT.parent / "run-single-process-matrix.sh").read_text()
        storage = shell.split("profiles=(", 1)[1].split(")", 1)[0].split()
        self.assertEqual(len(storage), 8)
        keys = set()
        for case in self.original + self.extra:
            s = case.raw["scenario"]
            if s["fault"] not in {"normal", "business-loss", "management-loss", "node-power", "cluster-power"}:
                continue
            key = (s["phase"], case.keywords["protocol_path"][0], s["fault"], s.get("node"), s.get("role"))
            self.assertNotIn(key, keys)
            keys.add(key)
        extensions = (ROOT.parent / "scan_generation_result.py").read_text()
        for label in ("extension-full", "extension-incremental", "extension-recovered"):
            self.assertIn(label, extensions)
        for phase in n.PHASES:
            for fault in ("normal", "business-loss", "management-loss", "cluster-power", "node-power"):
                rows = [(path.split("->"), node, role) for p, path, f, node, role in keys
                        if p == phase and f == fault]
                sources = {pair[0] for pair, _, _ in rows}
                if phase.startswith("scan.") and fault == "normal":
                    self.assertNotIn("local", sources)
                    sources.add("local")  # Existing scan-extensions Nightly job.
                self.assertEqual(set(storage), sources)
                if phase.startswith("migrate."):
                    self.assertEqual(set(storage), {pair[1] for pair, _, _ in rows})
                if fault == "node-power":
                    self.assertEqual(set(itertools.product(range(3), ("before-start", "executor", "peer"))),
                                     {(node, role) for _, node, role in rows})
                # Removing any extension must leave a source or destination uncovered.
                for case in self.extra:
                    scenario = case.raw["scenario"]
                    if (scenario["phase"], scenario["fault"]) != (phase, fault):
                        continue
                    src, dst = case.keywords["protocol_path"][0].split("->")
                    self.assertTrue(sum(a == src for (a, b), _, _ in rows) == 1 or
                                    (phase.startswith("migrate.") and
                                     sum(b == dst for (a, b), _, _ in rows) == 1), case.id)

    def test_integrated_inventory(self):
        out = io.StringIO()
        inventory.write(out)
        rows = list(csv.reader(io.StringIO(out.getvalue())))[1:]
        self.assertTrue(all((ROOT.parent / r[1]).is_file() for r in rows if r[0].startswith("已有")))
        self.assertEqual(64, len({r[2] for r in rows if r[1] == "run-single-process-matrix.sh"}))
        self.assertEqual(23, sum(r[1] == "run-e2e.sh" for r in rows))
        self.assertCountEqual([r[2] for r in rows if r[0] in ("保留", "本次补缺")],
                              [c.id for c in n.engine.load_cases()])

    def test_real_profiles_and_dataset_contract(self):
        for c in self.extra:
            phase = c.keywords["phase"]
            stages = {step["name"]: step for step in c.steps}
            endpoints = stages["stage"]["profiles"]
            self.assertEqual("smb-rs" in c.preconditions, "cifs_fas2750" in endpoints.values())
            self.assertEqual("target" in endpoints, phase.startswith("migrate."))
            self.assertEqual(c.keywords["dataset"], ["D3", "D7"] if phase == "migrate.resume"
                             else ["D1", "D2"] if phase.endswith("incremental") else ["D1"])
            if phase.endswith("incremental"):
                self.assertEqual(stages["apply-delta"]["dataset"], "D2")
            if phase.endswith("resume"):
                self.assertIn("interrupt-after-checkpoint", stages)
            if endpoints.get("target") in ("nfs3", "nfs40", "nfs41", "hdfs", "cifs_fas2750"):
                self.assertEqual(stages["start"]["transfer_mode"], "checkpoint")
            self.assertTrue({"ch-rows", "callback-error-count", "callback-payload"} <= set(c.keywords["verify"]))

    def test_s3_resume_requires_multipart_evidence_and_correct_endpoint(self):
        c, = n.engine.select(self.extra, "FT_STD-CSYNC_NFS41_S3DXN-0101")
        case = c.raw["scenario"]
        report = dict(execution="new", errors=[], task_error_count=0, error_count=0)
        data = dict(case=case, execution="new", observed_profiles=dict(source="nfs41", target="s3_dxn"),
                    checkpoint_file="transfer/large.bin", checkpoint_before=8388608,
                    job_id="job", checkpoint_execution="old",
                    rounds=[dict(job_id="job", generation=1, stage="interrupted", execution="old", checkpoint_before=8388608),
                            dict(job_id="job", generation=2, stage="baseline", execution="new")],
                    resume_started=True, transferred_after_resume=96*1024**2, multipart_checkpoint_persisted=True, remaining_uploads=[],
                    callback=report, ch_report=report, expected_errors=[], committed=True,
                    premature_commit=False, expected_rows=["a"], ch_rows=["a"],
                    source_hashes={"a":"x"}, target_hashes={"a":"x"}, partial_files=[])
        n.verify(case, data)
        for change in (dict(job_id="other"), dict(checkpoint_execution="new"), dict(rounds=[]), dict(remaining_uploads=["leftover"]), dict(multipart_checkpoint_persisted=False),
                       dict(observed_profiles=dict(source="nfs41", target="s3_standard")),
                       dict(checkpoint_before=96*1024**2), dict(smb_sessions={"source":{}})):
            with self.assertRaises(ValueError):
                n.verify(case, dict(data, **change))

    def test_d7(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)/"fixture"
            digest = prepare(root, ["D3", "D7"])
            self.assertEqual(digest, prepare(root, ["D3", "D7"], verify=True))
            spec = json.loads((root/"manifest.json").read_text())
            self.assertEqual(spec["baseline"]["files"]["transfer/large.bin"]["size"], 96*1024**2)

    def test_shards_cover_each_case_once(self):
        for cases in (self.extra, n.engine.load_cases()):
            shards = [n.partition(cases, f"{i}/6") for i in range(6)]
            self.assertCountEqual([c.id for shard in shards for c in shard], [c.id for c in cases])
            self.assertLessEqual(max(map(len, shards)), 60)
            for bad in ("1/1", "-1/6", "0/0"):
                with self.assertRaises(ValueError):
                    n.partition(cases, bad)

    def test_dispatch_is_disjoint(self):
        with patch.object(sys, "argv", ["nightly.py", "--suite", "protocol-lisa"]), \
             patch.object(n, "run_selected", return_value=0) as dispatch:
            self.assertEqual(n.main(), 0)
        cases, _ = dispatch.call_args.args
        self.assertEqual({c.id for c in cases}, {c.id for c in self.extra})
        self.assertTrue({c.id for c in cases}.isdisjoint(c.id for c in self.original))
