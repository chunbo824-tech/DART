from pathlib import Path
import json
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "runtime"))
from temporal_schema import migrate, versions


class MigrationTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        self.versions = ["1.0", "1.2", "1.10"]
        for ver in self.versions:
            folder = self.path / ("v" + ver)
            folder.mkdir()
            (folder / "manifest.json").write_text(json.dumps({"CurrVersion": ver}))
        self.rows = [("0", "0.0")]
        self.current = "0.0"
        self.delays = []
        self.invocations = []

    def step(self, target):
        self.invocations.append(target)
        self.rows.append((self.current, target))
        self.current = target

    def run_steps(self, fn=None):
        return migrate(self.path, lambda: (self.current, self.rows.copy()), fn or self.step, self.delays.append)

    def test_numeric_order_and_no_replay(self):
        self.assertEqual(versions(self.path), self.versions)
        self.assertEqual(self.run_steps()["entries"], 4)
        self.assertEqual(self.run_steps()["applied"], 0)
        self.assertEqual(self.invocations, self.versions)
        self.assertEqual(self.delays, [.025]*3)

    def test_partial_commit_records_old_gap(self):
        self.current = "1.0"
        self.assertEqual(self.run_steps()["preexistingGaps"], ["1.0"])
        self.assertEqual(self.invocations, ["1.2", "1.10"])
        self.assertNotIn(("0.0", "1.0"), self.rows)

    def test_new_gap_never_acknowledged(self):
        def broken(ver):
            self.current = ver
        with self.assertRaisesRegex(RuntimeError, "SCHEMA_VERIFY"):
            self.run_steps(broken)
        self.assertEqual(len(self.delays), 1)

    def test_unknown_or_newer_schema(self):
        self.current = "2.0"
        with self.assertRaisesRegex(RuntimeError, "SCHEMA_VERSION"):
            self.run_steps()
        self.assertEqual(self.invocations, [])

    def test_inconsistent_history(self):
        for row in [("0", "0.0"), ("1.2", "1.0"), ("1.0", "1.2")]:
            with self.subTest(row=row):
                self.rows = [("0", "0.0"), row]
                with self.assertRaisesRegex(RuntimeError, "SCHEMA_HISTORY"):
                    self.run_steps()
        self.assertEqual(self.invocations, [])

    def test_mismatched_manifest(self):
        (self.path / "v1.2" / "manifest.json").write_text('{"CurrVersion":"1.3"}')
        with self.assertRaisesRegex(RuntimeError, "SCHEMA_MANIFEST"):
            self.run_steps()

    def test_interruption_propagates_then_resumes(self):
        def interrupted(target):
            self.step(target)
            raise OSError("lost process")
        with self.assertRaisesRegex(OSError, "lost process"):
            self.run_steps(interrupted)
        self.assertEqual(self.run_steps()["applied"], 2)
        self.assertEqual(self.invocations, self.versions)


if __name__ == "__main__":
    unittest.main()
