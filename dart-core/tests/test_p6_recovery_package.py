import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from dart_core.recovery_package import recovery_package
from dart_core.resume import resume_context
from dart_core.runtime import LocalRuntime
from dart_core.store import Store, StoreCorruption
from test_p4_resume import make_plan


class RecoveryPackageTests(unittest.TestCase):
    def test_read_only_connection_observes_live_commits_without_mutating_state(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "p6 # recovery.sqlite"
            with LocalRuntime(database, directory) as runtime:
                runtime.load_plan("load", make_plan())
                cursor = runtime.store.cursor()
                with Store(database, read_only=True) as reader:
                    package = recovery_package(reader, "p4-project", task_id="work")
                    self.assertEqual(package["context"], resume_context(runtime, "p4-project", task_id="work"))
                    self.assertIn("SAFE NEXT STEPS", package["context"])
                    with self.assertRaises(sqlite3.OperationalError):
                        reader._conn.execute("DELETE FROM events")
                self.assertEqual(runtime.store.cursor(), cursor)

    def test_missing_database_is_not_created_and_corrupt_ledger_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "missing" / "dart.sqlite"
            with self.assertRaises(FileNotFoundError):
                Store(database, read_only=True)
            self.assertFalse(database.parent.exists())

            database = Path(directory) / "dart.sqlite"
            with LocalRuntime(database, directory) as runtime:
                runtime.load_plan("load", make_plan())
            with closing(sqlite3.connect(database)) as connection, connection:
                connection.execute("DROP TRIGGER events_append_only_update")
                connection.execute("UPDATE events SET digest = ? WHERE seq = 1", ("0" * 64,))
            with Store(database, read_only=True) as reader:
                with self.assertRaises(StoreCorruption):
                    recovery_package(reader, "p4-project")
