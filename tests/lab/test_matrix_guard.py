"""Exercise matrix admission without allowing a lab connection."""
import subprocess
import tempfile
import unittest
from pathlib import Path


class MatrixGuardTest(unittest.TestCase):
    def test_guard_rejected_before_startup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            script = root / "run-single-process-matrix.sh"
            script.write_bytes(Path(__file__).with_name(script.name).read_bytes())
            (root / "single-process-matrix-common.sh").write_text(
                'matrix_paths() { repo_root="$PWD"; lab_root="$PWD"; }\n'
                'watch_matrix_cancellation() { exit 88; }\n'
                'evidence() { exit 89; }\n'
            )
            anchor = "LAB_HDFS_NAMESPACE_ANCHOR"
            pool = "LAB_HDFS_BLOCK_POOL_ID"
            for keys in [(anchor,), (pool,), (anchor, pool)]:
                with self.subTest(keys=keys):
                    result = subprocess.run(
                        ["bash", str(script), "nightly-guard"], cwd=root,
                        env={key: "guard-canary" for key in keys},
                        capture_output=True, text=True, timeout=5, check=False,
                    )
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertIn("cannot verify HDFS namespace identity", result.stderr)
                    self.assertNotIn("guard-canary", result.stderr)
