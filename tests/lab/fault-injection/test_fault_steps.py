import unittest
import json
from unittest.mock import patch
import tempfile

import fault_steps
import nightly


class Steps(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.specs = [c.raw for c in nightly.protocol_inventory() if c.raw["scenario"]["fault"] != "normal"]

    def drive(self, spec, changes=None):
        self.actions = []
        case = spec["scenario"]
        fault, role = case["fault"], case.get("role")
        node = case.get("node", 0)
        executor = node if role == "executor" else (node + 1) % 3
        cluster = fault == "cluster-power"
        nodes = [0, 1, 2] if cluster else [node]
        stopped = cluster or role == "executor"
        baseline = 3 if case["phase"] == "scan.incremental" else None
        result = dict(job_id="job", execution="new" if stopped else "old")
        replies = {
            "placement": dict(executor_node=executor),
            "network-baseline": dict(business_up=True, management_up=True, dependency="source",
                                     active_network=fault.removesuffix("-loss")),
            "baseline": dict(committed=True), "delta": dict(verified=True),
            "checkpoint": dict(exit_observed=True, durable=2, snapshot=dict(epoch=1, checkpoint=2, durable_rows=2,
                               generation_before=None, generation_at_snapshot=None, confirmed_absent_before=True,
                               confirmed_absent_at_snapshot=True, delete_detection_started=False)),
            "start": dict(executor_node=executor, execution="old", job_id="job", task_started_ms=11),
            "progress": dict(execution="old", progress=0.2),
            "inject": dict(injected=fault, hits=1, offline=nodes, injected_ms=10),
            "detect": dict(dependency="source", execution="old", other_network_up=True, detected_ms=12),
            "degraded-write": dict(degraded_write_ok=True, probe_ms=13),
            "degraded-finish": dict(execution="old", exit_code=0),
            "exit": dict(execution="old", exit_observed=True, exit_ms=14),
            "recover": dict(restored=True, power_windows=[dict(node=n, off_ms=10, on_ms=20) for n in nodes]),
            "replicas": dict(healthy_replica_nodes=[0, 1, 2]),
            "snapshot": dict(job_id="job", execution="old", snapshot_ms=22, generation_before=baseline,
                             confirmed_absent_before=baseline is None, confirmed_absent_at_snapshot=baseline is None,
                             generation_at_snapshot=baseline, delete_detection_started=False, epoch=1,
                             checkpoint=5 if case["phase"] == "scan.resume" else 0, durable_rows=5),
            "restart": dict(job_id="job", execution="new", resume_ms=23),
            "collect": dict(result=result),
        }
        def call(action, timeout):
            self.assertGreater(timeout, 0)
            self.actions.append(action)
            reply = dict(case_id=spec["id"], action=action, **replies[action])
            reply.update((changes or {}).get(action, {}))
            return reply
        return fault_steps.execute(spec, call, 60)

    def test_all_fault_plans(self):
        self.assertEqual(len(self.specs), 159)
        for spec in self.specs:
            with self.subTest(case=spec["id"]):
                data = self.drive(spec)
                case = spec["scenario"]
                pos = self.actions.index
                self.assertEqual(pos("inject") < pos("start"), case.get("role") == "before-start")
                self.assertEqual("checkpoint" in self.actions, case["phase"].endswith(".resume"))
                self.assertEqual("delta" in self.actions, case["phase"].endswith(".incremental"))
                if case["fault"].endswith("power"):
                    nightly.verify_power(case, data)
                    if "restart" in self.actions:
                        self.assertLess(pos("replicas"), pos("snapshot"))
                        self.assertLess(pos("snapshot"), pos("restart"))
                        nightly.verify_interruption(data, case["phase"].startswith("scan"))
                else:
                    self.assertLess(pos("detect"), pos("recover"))
                    nightly.verify_timing(data, 30000, None)

    def test_invalid_resume_checkpoint_cannot_authorize_fault(self):
        spec = next(s for s in self.specs if s["scenario"]["phase"] == "scan.resume")
        with self.assertRaisesRegex(ValueError, "foreign checkpoint"):
            self.drive(spec, {"checkpoint": {"durable": 1}})
        self.assertNotIn("start", self.actions)

    def test_refuse_inactive_network_and_foreign_steps(self):
        spec = next(s for s in self.specs if s["scenario"]["fault"] == "business-loss")
        for change in ({"network-baseline": {"active_network": "management"}},
                       {"placement": {"case_id": "other"}}, {"start": {"executor_node": 2}},
                       {"progress": {"progress": 1}}):
            with self.assertRaises(ValueError):
                self.drive(spec, change)
            self.assertNotIn("inject", self.actions)

    def test_no_restart_without_recovery(self):
        spec = next(s for s in self.specs if s["scenario"]["fault"] == "cluster-power")
        for change in ({"exit": {"exit_observed": False}}, {"recover": {"restored": False}},
                       {"replicas": {"healthy_replica_nodes": [0, 2]}}, {"snapshot": {"job_id": "other"}},
                       {"snapshot": {"generation_at_snapshot": 4}},
                       {"snapshot": {"delete_detection_started": True}}):
            with self.assertRaises(ValueError):
                self.drive(spec, change)
            self.assertNotIn("restart", self.actions)

    def test_failed_step_still_restores(self):
        spec = next(s for s in self.specs if s["scenario"]["fault"] == "cluster-power")
        with tempfile.TemporaryDirectory() as d, patch("nightly.run_driver") as run:
            run.side_effect = [nightly.subprocess.CompletedProcess([], 0,
                '{"isolated":true,"watchdog_armed":true,"protocol":"lisa-steps-v1"}'),
                nightly.subprocess.TimeoutExpired([], 1),
                nightly.subprocess.CompletedProcess([], 0, json.dumps(dict(case=spec["id"], healthy=True, healthy_replica_nodes=[0,1,2])))]
            with self.assertRaises(nightly.subprocess.TimeoutExpired):
                nightly.isolated("driver", {"manifest": spec}, nightly.Path(d)/"evidence")
            self.assertEqual([c.args[0][1] for c in run.call_args_list], ["prepare", "placement", "restore"])
