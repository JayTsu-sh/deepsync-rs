"""通过真实构建入口验证重复构建和非本轮文件保护。"""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


class Ownership(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def build(self, name, *flags):
        script = Path(__file__).parent / "fixtures" / name / "build.py"
        return subprocess.run([sys.executable, script, "build", "--out", self.root/name, *flags],
                              capture_output=True, timeout=30).returncode

    def test_unowned_and_linked_trees_are_untouched(self):
        for name in ("d1_tree", "d3_window"):
            source = self.root/name/"source"
            source.mkdir(parents=True)
            sentinel = source/"original"
            sentinel.write_text("keep")
            for flags in ([], ["--force"]):
                with self.subTest(name=name, flags=flags):
                    self.assertNotEqual(self.build(name, *flags), 0)
                    self.assertEqual(sentinel.read_text(), "keep")
            source.rename(self.root/(name+"-other"))
            source.symlink_to(self.root/(name+"-other"))
            self.assertNotEqual(self.build(name, "--force"), 0)
            self.assertEqual(sentinel.read_text(), "keep")

    def test_concurrent_build_repair_and_foreign_file(self):
        for name in ("d1_tree", "d3_window"):
            with ThreadPoolExecutor(2) as workers:
                self.assertEqual(list(workers.map(self.build, [name, name])), [0, 0])
            source = self.root/name/"source"
            sample = next(p for p in source.iterdir() if p.is_file())
            original = sample.read_bytes()
            sample.write_text("damaged")
            self.assertNotEqual(self.build(name), 0)
            self.assertEqual(self.build(name, "--force"), 0)
            self.assertEqual(sample.read_bytes(), original)
            (source/"foreign").touch()
            self.assertNotEqual(self.build(name, "--force"), 0)
            self.assertTrue((source/"foreign").exists())
