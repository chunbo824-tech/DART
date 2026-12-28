"""Fault injection only in throwaway ledgers from the migration suite."""
import unittest
import sqlite3

import test_e_migration as fixture
from dart_core import e_migration as M


class CutoverChecks(unittest.TestCase):
    def setUp(self):
        self.helper = fixture.EMigrationTests()
        self.helper.setUp()
        self.addCleanup(self.helper.doCleanups)
        self.addCleanup(self.helper.tearDown)
        self.fx = self.helper._prepare_clone()
        self.db = self.fx["clone"]

    def reject(self, reason, *rows):
        def decide(tx):
            changes = [dict(table=table, id=row["id"], value=row) for table, row in rows]
            return [dict(type="test.cutover", subject={}, data={}, changes=changes)], {}
        self.db.store.transact("fault", {"op":"inject"}, decide)
        cursor = self.db.store.cursor()
        confirmation = M.migration_confirmation("clone-instance", fixture.PROJECT_ID, cursor)
        with self.assertRaises(M.EMigrationError) as caught:
            self.helper._migrate(self.fx, expected_cursor=cursor, confirmation=confirmation)
        self.assertIn(reason, [b["reason"] for b in caught.exception.details["blockers"]])
        self.assertEqual(self.db.store.cursor(), cursor)
        self.assertIsNone(M.read_e_migration(self.db, fixture.PROJECT_ID))

    def test_unsettled_old_deadline(self):
        self.reject("open_attempts",
                    ("activity_attempts", dict(id="late",kind="worker",status="started",deadline=1)),
                    ("timers", dict(id="old",status="pending",attempt_id="late")))

    def test_unresolved_queue_even_if_revoked(self):
        self.reject("pending_handoffs", ("runtime_meta", dict(
            id="old-delivery", kind="dart.d.handoff.v1", status="outcome_unknown",
            auto_revoked_at=5, pending_external={"step":"creation"})))

    def test_production_label(self):
        instance = self.db.get("runtime_meta","ledger_instance")
        instance["environment"] = "production"
        self.reject("environment_not_isolated", ("runtime_meta", instance))

    def test_armed(self):
        self.reject("auto_mode_enabled", ("runtime_meta", dict(
            id="armed", kind="dart.d.auto_mode.v1", enabled=True)))

    def test_cache_changed_after_recovery(self):
        # Corrupt a disposable projection without advancing the event cursor.
        conn = sqlite3.connect(self.db.db_path)
        try:
            conn.execute("DELETE FROM tasks WHERE id='paused'")
            conn.commit()
        finally:
            conn.close()
        self.assertFalse(self.db.store.read_consistent_state()["cache_matches_ledger"])
        with self.assertRaises(M.EMigrationError) as caught:
            self.helper._migrate(self.fx)
        self.assertEqual(caught.exception.reason, "ledger_cache_mismatch")
        self.assertIsNone(M.read_e_migration(self.db, fixture.PROJECT_ID))
