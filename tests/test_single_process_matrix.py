import importlib.util
import json
import pathlib
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
VALIDATOR_PATH = ROOT / "tests" / "lab" / "validate-single-process-matrix.py"


def load_validator():
    spec = importlib.util.spec_from_file_location("single_matrix_validator", VALIDATOR_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class SingleProcessMatrixTest(unittest.TestCase):
    def setUp(self):
        self.validator = load_validator()
        self.profiles = list(self.validator.PROFILES)

    def report(self):
        cells = []
        for source in self.profiles:
            for destination in self.profiles:
                cells.append({
                    "gate_id": f"TS-SINGLE/{source}__{destination}",
                    "source_profile": source,
                    "destination_profile": destination,
                    "outcome": "passed",
                    "fixture_set": "single-process-functional-v1",
                    "started_at": "2026-08-31T00:00:00Z",
                    "completed_at": "2026-08-31T00:00:01Z",
                    "environment_fingerprint": f"lab/{source}/{destination}",
                    "artifact_links": [f"cell:{source}__{destination}"],
                })
        return {
            "schema_version": 2,
            "repository": "JayTsu-sh/terrasync-rs",
            "exact_commit": "a" * 40,
            "dependency_commits": {"data-mover-rs": "b" * 40},
            "run_id": "release-matrix-test",
            "mode": "terrasync_single_process",
            "phases": {"execution": 0, "cleanup": 0},
            "cleanup": {"hdfs": "passed", "s3_dxn": "passed"},
            "cells": cells,
        }

    def validate(self, report):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "report.json"
            path.write_text(json.dumps(report), encoding="utf-8")
            return self.validator.validate(path)

    def test_cleanup_diagnostics_only_use_typed_marker(self):
        with tempfile.TemporaryDirectory() as directory:
            log = pathlib.Path(directory) / "cleanup.log"
            log.write_text("Authentication in path\nHDFS_CLEANUP_FAILURE=Capacity\nsecret-value\n")
            command = 'source tests/lab/common.sh; report_hdfs_cleanup_failure 1 "$1"'
            result = subprocess.run(["bash", "-c", command, "_", str(log)], cwd=ROOT, capture_output=True, text=True, check=False)
            self.assertIn("Capacity", result.stderr)
            self.assertNotIn("Authentication", result.stderr)
            self.assertNotIn("secret-value", result.stderr)

    def test_complete_64_cell_report_passes(self):
        self.validator.validate_report(self.report())

    def test_failed_cleanup_rejects_an_otherwise_passing_matrix(self):
        report = self.report()
        report["cleanup"]["hdfs"] = "failed"
        with self.assertRaisesRegex(ValueError, "cleanup must pass"):
            self.validator.validate_report(report)

    def test_duplicate_pair_is_rejected(self):
        report = self.report()
        report["cells"][-1] = dict(report["cells"][0])
        with self.assertRaisesRegex(ValueError, "complete ordered profile product"):
            self.validator.validate_report(report)

    def test_missing_exact_dependency_commit_is_rejected(self):
        report = self.report()
        report["dependency_commits"]["data-mover-rs"] = "moving-main"
        with self.assertRaisesRegex(ValueError, "exact commit"):
            self.validator.validate_report(report)

    def test_explicit_cifs_deferral_allows_only_the_non_cifs_product(self):
        report = self.report()
        active_profiles = [profile for profile in self.profiles if profile != "cifs_fas2750"]
        report["profiles"] = active_profiles
        report["deferred_profiles"] = ["cifs_fas2750"]
        report["cells"] = [
            cell
            for cell in report["cells"]
            if cell["source_profile"] in active_profiles and cell["destination_profile"] in active_profiles
        ]
        self.validator.validate_report(report)

    def test_subset_without_explicit_cifs_deferral_is_rejected(self):
        report = self.report()
        active_profiles = [profile for profile in self.profiles if profile != "cifs_fas2750"]
        report["profiles"] = active_profiles
        report["cells"] = [
            cell
            for cell in report["cells"]
            if cell["source_profile"] in active_profiles and cell["destination_profile"] in active_profiles
        ]
        with self.assertRaisesRegex(ValueError, "explicit deferred profile"):
            self.validator.validate_report(report)

    def test_validator_cli_reports_explicit_cifs_deferral(self):
        report = self.report()
        active_profiles = [profile for profile in self.profiles if profile != "cifs_fas2750"]
        report["profiles"] = active_profiles
        report["deferred_profiles"] = ["cifs_fas2750"]
        report["cells"] = [
            cell
            for cell in report["cells"]
            if cell["source_profile"] in active_profiles and cell["destination_profile"] in active_profiles
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "report.json"
            path.write_text(json.dumps(report), encoding="utf-8")
            result = subprocess.run(
                [sys.executable, str(VALIDATOR_PATH), str(path)],
                check=True,
                capture_output=True,
                text=True,
            )
        self.assertIn("7 profiles, 49 independent cells, deferred=cifs_fas2750", result.stdout)

    def test_each_cell_requires_independent_artifact_identity(self):
        report = self.report()
        report["cells"][1]["artifact_links"] = report["cells"][0]["artifact_links"]
        with self.assertRaisesRegex(ValueError, "artifact identity"):
            self.validator.validate_report(report)

    def test_runner_and_nightly_own_the_eight_profile_gate(self):
        runner = (ROOT / "tests" / "lab" / "run-single-process-matrix.sh").read_text(encoding="utf-8")
        workflow = (ROOT / ".github" / "workflows" / "nightly.yml").read_text(encoding="utf-8")
        release = (ROOT / ".github" / "workflows" / "release-validation.yml").read_text(encoding="utf-8")
        self.assertIn("profiles=(local nfs3 nfs40 nfs41 cifs_fas2750 s3_standard s3_dxn hdfs)", runner)
        self.assertIn("run-single-process-matrix.sh", workflow)
        self.assertIn("run-single-process-matrix.sh", release)
        self.assertNotIn("continue-on-error", workflow)
        self.assertNotIn("run_terrasync sync", runner)
        self.assertNotIn("run_terrasync integrity-check", runner)
        self.assertIn("single_process_matrix", runner)
        self.assertNotIn("terrasync rm", runner)
        self.assertIn('if [[ "$source" == "local" ]]; then', runner)
        self.assertIn('mkdir -p "$source_root"', runner)
        self.assertIn('if [[ "$destination" == "local" ]]; then', runner)
        self.assertIn('mkdir -p "$destination_root"', runner)
        self.assertIn('nfs3|nfs40|nfs41)', runner)
        self.assertIn("path=\"${root%%\\?*}\"", runner)
        self.assertIn("printf '%s/%s/%s?%s'", runner)
        self.assertIn("TS_SINGLE_DEFER_CIFS", runner)
        self.assertIn("deferred_profiles", runner)
        self.assertIn("TS-SINGLE 49-cell matrix (CIFS deferred)", workflow)
        self.assertTrue(VALIDATOR_PATH.stat().st_mode & 0o111)
        self.assertTrue((ROOT / "tests" / "lab" / "run-single-process-matrix.sh").stat().st_mode & 0o111)

    def test_dxn_defaults_target_the_private_matrix_resources(self):
        result = subprocess.run(
            ["bash", "-ec", 'source tests/lab/common.sh; echo "$LAB_NFS40_EXPORT $LAB_DXN_S3_BUCKET"'],
            cwd=ROOT, env={"PATH": "/usr/bin:/bin"}, capture_output=True, text=True, check=True,
        )
        self.assertEqual(result.stdout.strip(), "/deepsync_nightly deepsync-rs-nightly-dxn")

    def test_hdfs_run_root_preserves_nameservice_case(self):
        command = (
            'source tests/lab/common.sh; '
            'LAB_HDFS_LOCATION="hdfs://HdfsCluster/"; '
            'LAB_HDFS_ADMIN_USER="ci@EXAMPLE"; hdfs_run_root nightly-case'
        )
        result = subprocess.run(["bash", "-c", command], cwd=ROOT, capture_output=True, text=True, check=True)
        self.assertIn("@HdfsCluster/", result.stdout)

    def test_hdfs_defaults_use_the_kerberos_ha_nameservice(self):
        result = subprocess.run(
            ["bash", "-ec", "source tests/lab/common.sh; hdfs_run_root release-defaults"],
            cwd=ROOT, env={"PATH": "/usr/bin:/bin"}, capture_output=True, text=True, check=True,
        )
        self.assertEqual(
            result.stdout.strip(),
            "hdfs://terrasync-lab-ci%40HDFS.INTERNAL@hdfscluster/"
            "tmp/terrasync-nightly/terrasync-lab-ci/release-defaults/hdfs",
        )

    def test_release_and_nightly_use_the_same_locked_hdfs_tunnel(self):
        workflows = ROOT / ".github/workflows"
        for name in ("nightly", "release-validation"):
            workflow = (workflows / f"{name}.yml").read_text()
            self.assertIn(
                'flock --no-fork --wait 10800 /tmp/terrasync-lab-tests.lock '
                'tests/lab/with-hdfs-tunnel.sh tests/lab/run-single-process-matrix.sh "$RUN_ID"',
                workflow,
            )
            self.assertNotIn("LAB_HDFS_LOCATION:", workflow)
            self.assertNotIn("LAB_HDFS_KEYTAB:", workflow)

    def test_release_preflight_rejects_an_incomplete_checkout_before_lab_setup(self):
        workflow = (ROOT / ".github/workflows/release-validation.yml").read_text()
        preflight = workflow.split("Check HDFS matrix prerequisites", 1)[1].split("run: |", 1)[1].split("      - ", 1)[0]
        self.assertLess(workflow.index("Check HDFS matrix prerequisites"), workflow.index("tests/lab/health-check.sh"))
        with tempfile.TemporaryDirectory() as root:
            lab = pathlib.Path(root) / "tests/lab"
            lab.mkdir(parents=True)
            for name in ("with-hdfs-tunnel.sh", "run-single-process-matrix.sh"):
                result = subprocess.run(["bash", "-ec", preflight], cwd=root, capture_output=True, text=True, check=False)
                self.assertNotEqual(result.returncode, 0)
                (lab / name).touch(mode=0o700)
            obsolete = subprocess.run(["bash", "-ec", preflight], cwd=root, capture_output=True, check=False)
            self.assertNotEqual(obsolete.returncode, 0)
            tunnel = lab / "with-hdfs-tunnel.sh"
            tunnel.write_bytes((ROOT / "tests/lab" / tunnel.name).read_bytes())
            runner = lab / "run-single-process-matrix.sh"
            validator = lab / "validate-single-process-matrix.py"
            for script in (validator, runner):
                script.write_bytes((ROOT / "tests/lab" / script.name).read_bytes())
                other = runner if script == validator else validator
                other.write_text("# obsolete matrix v1")
                rejected = subprocess.run(["bash", "-ec", preflight], cwd=root, capture_output=True, check=False)
                self.assertNotEqual(rejected.returncode, 0, other.name)
            validator.unlink()
            missing = subprocess.run(["bash", "-ec", preflight], cwd=root, capture_output=True, check=False)
            self.assertNotEqual(missing.returncode, 0)
            subprocess.run(["bash", "-ec", preflight], cwd=ROOT, check=True)


class MatrixRunnerTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = pathlib.Path(temporary.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.run_id = f"nightly-{self.root.name}"
        self.aggregate = self.root / "terrasync-harness-results" / f"{self.run_id}-single-process" / "matrix.json"
        for name in ("core-site.xml", "hdfs-site.xml", "client.keytab"):
            (self.root / name).touch()
        self.install("cargo", """#!/bin/sh
if [ "$1" = metadata ]; then
    printf '{"target_directory":"/mock-target"}'
fi
""")
        self.install("timeout", """#!/bin/sh
case "$*" in
    *assert-unversioned*) exit "${SETUP_EXIT:-0}" ;;
    *verify-clean-prefix*)
        if [ "${PAUSE_CLEANUP:-0}" = 1 ]; then
            touch "$RUNNER_TEMP/cleanup-started"
            while [ ! -e "$RUNNER_TEMP/release-cleanup" ]; do sleep 0.05; done
        fi
        exit "${CLEANUP_EXIT:-0}"
        ;;
    *) exit 0 ;;
esac
""")
        self.install("driver", """#!/bin/sh
case "$7" in
    matrix-preload-*) cp "$3/payload.bin" "$RUNNER_TEMP/${7#matrix-preload-}.bin" ;;
    matrix-copy-local__local) exit "${CELL_EXIT:-0}" ;;
    matrix-copy-*) exit 0 ;;
    matrix-readback-*) cp "$RUNNER_TEMP/${7#matrix-readback-}.bin" "$6/payload.bin" ;;
    *) exit 42 ;;
esac
""")
        self.env = {
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "RUNNER_TEMP": str(self.root),
            "LAB_HDFS_CONFIG_DIR": str(self.root),
            "LAB_HDFS_KEYTAB": str(self.root / "client.keytab"),
            "LAB_S3_ACCESS_KEY": "fixture",
            "LAB_S3_SECRET_KEY": "fixture",
            "LAB_DXN_S3_ENDPOINT": "http://127.0.0.1:1",
            "LAB_DXN_S3_ACCESS_KEY": "fixture",
            "LAB_DXN_S3_SECRET_KEY": "fixture",
            "TERRASYNC_SINGLE_MATRIX_BINARY": str(self.bin / "driver"),
            "TS_SINGLE_DEFER_CIFS": "true",
        }

    def install(self, name, source):
        path = self.bin / name
        path.write_text(source)
        path.chmod(0o700)

    def command(self):
        return [str(ROOT / "tests" / "lab" / "run-single-process-matrix.sh"), self.run_id]

    def invoke(self, **overrides):
        return subprocess.run(
            self.command(),
            cwd=ROOT, env=dict(self.env, **overrides), capture_output=True, text=True,
            check=False, timeout=30,
        )

    def test_setup_failure_publishes_execution_result_without_claiming_cleanup(self):
        result = self.invoke(SETUP_EXIT="23")
        self.assertEqual(result.returncode, 23, result.stderr)
        self.assertTrue(self.aggregate.exists(), result.stderr)
        report = json.loads(self.aggregate.read_text())
        self.assertEqual(report["phases"], {"execution": 23, "cleanup": 0})
        self.assertEqual(report["cleanup"], {"hdfs": "not_attempted", "s3_dxn": "not_attempted"})
        self.assertEqual(report["cells"], [])


    def test_passing_matrix_publishes_both_successful_phases(self):
        result = self.invoke()
        self.assertEqual(result.returncode, 0, result.stderr)
        report = load_validator().validate(self.aggregate)
        self.assertEqual(report["phases"], {"execution": 0, "cleanup": 0})
        self.assertEqual(len(report["cells"]), 49)

    def test_execution_failure_survives_successful_cleanup(self):
        result = self.invoke(CELL_EXIT="23")
        self.assertEqual(result.returncode, 1, result.stderr)
        report = json.loads(self.aggregate.read_text())
        self.assertEqual(report["phases"], {"execution": 1, "cleanup": 0})
        self.assertEqual(report["cleanup"], {"hdfs": "passed", "s3_dxn": "passed"})
        self.assertEqual(len(report["cells"]), 49)
        with self.assertRaisesRegex(ValueError, "phases must both finish successfully"):
            load_validator().validate_report(report)

    def test_initial_cleanup_failure_survives_reusing_the_run_id(self):
        result = self.invoke(CLEANUP_EXIT="23")
        self.assertEqual(result.returncode, 1, result.stderr)
        original = self.aggregate.read_bytes()
        report = json.loads(original)
        self.assertEqual(report["phases"], {"execution": 0, "cleanup": 1})
        self.assertEqual(report["cleanup"], {"hdfs": "passed", "s3_dxn": "failed"})
        self.assertNotEqual(self.invoke().returncode, 0)
        self.assertEqual(self.aggregate.read_bytes(), original)

    def test_cancellation_keeps_execution_result_and_writes_cleanup_status(self):
        release = self.root / "release-cleanup"
        with subprocess.Popen(
            self.command(),
            cwd=ROOT, env=dict(self.env, PAUSE_CLEANUP="1"),
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
        ) as process:
            try:
                cutoff = time.monotonic() + 30
                while not (self.root / "cleanup-started").exists():
                    self.assertIsNone(process.poll(), "runner exited before reaching cleanup")
                    self.assertLess(time.monotonic(), cutoff, "cleanup did not start")
                    time.sleep(0.05)
                report = json.loads(self.aggregate.read_text())
                self.assertEqual(report["phases"], {"execution": 0, "cleanup": None})
                process.terminate()
            finally:
                release.touch()
            _, stderr = process.communicate(timeout=10)
        self.assertEqual(process.returncode, 143, stderr)
        report = json.loads(self.aggregate.read_text())
        self.assertEqual(report["phases"], {"execution": 0, "cleanup": 143})
        self.assertEqual(report["cleanup"], {"hdfs": "passed", "s3_dxn": "passed"})


if __name__ == "__main__":
    unittest.main()
