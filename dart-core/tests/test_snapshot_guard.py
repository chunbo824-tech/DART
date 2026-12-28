"""Independent guard tests for controlled SQLite snapshots.

All external effects use a local in-memory fake sender.  The tests exercise
only the public ``LocalRuntime`` API and SQLite file metadata.
"""

from __future__ import annotations

import shutil
import sqlite3
import tempfile
import unittest
from pathlib import Path

from dart_core.base import DISPATCH_GATE_ID
from dart_core.runtime import LocalRuntime
from dart_core.store import SNAPSHOT_APPLICATION_ID


OPERATION_KEY = "snapshot-charge"
PARAMS = {"amount": 50}


def make_plan() -> dict:
    return {
        "schema_version": "1.0.0",
        "project_id": "snapshot-guard",
        "plan_version": 1,
        "project": {
            "name": "Snapshot guard tests",
            "goal": "Check snapshot holds without real external systems.",
            "constraints": ["Local fakes only."],
        },
        "tasks": [
            {
                "id": "work",
                "title": "Run a local fake task",
                "type": "script",
                "worker": "fake-worker",
                "depends_on": [],
                "inputs": [],
                "outputs": ["out/result.txt"],
                "acceptance": [
                    {"id": "exists", "type": "file_exists", "path": "out/result.txt"}
                ],
                "timeout_seconds": 30,
                "max_attempts": 2,
            }
        ],
    }


def sqlite_application_id(path: Path) -> int:
    conn = sqlite3.connect(path)
    try:
        return int(conn.execute("PRAGMA application_id").fetchone()[0])
    finally:
        conn.close()


def clear_application_id(path: Path) -> None:
    conn = sqlite3.connect(path, isolation_level=None)
    try:
        conn.execute("PRAGMA application_id = 0")
    finally:
        conn.close()


class SnapshotGuardTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.db_path = self.root / "runtime.sqlite3"
        self.sent: list[str] = []
        self.runtimes: list[LocalRuntime] = []

    def tearDown(self) -> None:
        for runtime in reversed(self.runtimes):
            runtime.close()

    def open_default(self, db_path: Path) -> LocalRuntime:
        runtime = LocalRuntime(db_path, self.workspace)
        self.runtimes.append(runtime)
        return runtime

    def open_legacy_snapshot(self, db_path: Path) -> LocalRuntime:
        runtime = LocalRuntime(
            db_path,
            self.workspace,
            snapshot_restore=True,
        )
        self.runtimes.append(runtime)
        return runtime

    def sender(self) -> dict:
        self.sent.append(OPERATION_KEY)
        return {"committed": True, "reference": "fake-ext-1"}

    def operator_release(
        self, runtime: LocalRuntime, key: str, recovery_key: str
    ) -> dict:
        return runtime.release_dispatch(
            key,
            recovery_key=recovery_key,
            authority="operator",
            evidence={
                "kind": "operator_release",
                "operator_id": "test-operator",
                "recovery_key": recovery_key,
            },
        )

    def external_evidence(
        self, cursor: tuple[int, str], effect_ids: list[str] | None = None
    ) -> dict:
        evidence = {
            "kind": "external_reconciliation",
            "adapter": "test-ledger-adapter",
            "credential": "local-test-credential",
            "cursor": [cursor[0], cursor[1]],
        }
        if effect_ids is not None:
            evidence["effects"] = list(effect_ids)
        return evidence

    def dispatch_effect(self, runtime: LocalRuntime, worker: dict) -> dict:
        effect = runtime.prepare_effect(
            "prepare-1", worker["attempt_id"], OPERATION_KEY, PARAMS
        )
        auth = runtime.authorize_effect(
            "authorize-1", effect["id"], worker["attempt_id"]
        )
        dispatched = runtime.dispatch_once(
            "send-1", auth["authorization_id"], self.sender
        )
        self.assertTrue(dispatched["dispatched"])
        runtime.record_effect_receipt(
            "receipt-1",
            effect["id"],
            "effective",
            worker["attempt_id"],
            evidence={"external_ref": "fake-ext-1"},
        )
        return effect

    def test_marked_snapshot_default_open_requires_external_reconciliation(self) -> None:
        live = self.open_default(self.db_path)
        live.load_plan("load-plan", make_plan())
        worker = live.start_worker("worker-1", "work")
        source_application_id = sqlite_application_id(self.db_path)
        source_cursor_before = live.store.cursor()
        snapshot_path = self.root / "snapshot.sqlite3"
        restore_path = self.root / "restore.sqlite3"

        snapshot_cursor = live.snapshot(snapshot_path)
        self.assertEqual(snapshot_cursor, source_cursor_before)
        self.assertEqual(live.store.cursor(), source_cursor_before)
        self.assertEqual(
            sqlite_application_id(snapshot_path), SNAPSHOT_APPLICATION_ID
        )
        self.assertEqual(sqlite_application_id(self.db_path), source_application_id)

        self.dispatch_effect(live, worker)
        self.assertEqual(self.sent, [OPERATION_KEY])
        self.assertGreater(live.store.cursor()[0], snapshot_cursor[0])
        self.assertEqual(sqlite_application_id(self.db_path), source_application_id)
        live.close()

        shutil.copyfile(snapshot_path, restore_path)
        restored = self.open_default(restore_path)
        self.assertEqual(restored.items("effects"), [])
        report = restored.recover("recover-1")
        self.assertTrue(report["snapshot_restore"])
        self.assertFalse(report["snapshot_evidence_valid"])
        self.assertFalse(report["releasable"])
        self.assertEqual(report["pending_effects"], [])
        self.assertEqual(report["pending_exposures"], [])
        gate = restored.get("runtime_meta", DISPATCH_GATE_ID)
        self.assertTrue(gate["snapshot_restore"])
        self.assertEqual(
            gate["restored_cursor"], [snapshot_cursor[0], snapshot_cursor[1]]
        )

        with self.assertRaises(ValueError):
            self.operator_release(restored, "release-1", "recover-1")
        self.assertEqual(
            restored.get("runtime_meta", DISPATCH_GATE_ID)["status"], "closed"
        )
        with self.assertRaises(ValueError):
            restored.recover(
                "recover-catch-up",
                snapshot_evidence={
                    "kind": "catch_up",
                    "adapter": "test-ledger-adapter",
                    "credential": "local-test-credential",
                    "cursor": [snapshot_cursor[0], snapshot_cursor[1]],
                },
            )
        self.assertEqual(len(self.sent), 1)
        self.assertNotEqual(restored.store.cursor(), snapshot_cursor)
        restored.close()

        # Reopening the marked snapshot must keep snapshot mode and the first
        # restored cursor rather than sampling the newer gate/recovery cursor.
        reopened = self.open_default(restore_path)
        self.assertNotEqual(reopened.store.cursor(), snapshot_cursor)
        gate = reopened.get("runtime_meta", DISPATCH_GATE_ID)
        self.assertTrue(gate["snapshot_restore"])
        self.assertEqual(
            gate["restored_cursor"], [snapshot_cursor[0], snapshot_cursor[1]]
        )
        report = reopened.recover("recover-2")
        self.assertTrue(report["snapshot_restore"])
        self.assertFalse(report["releasable"])

        # A trusted full external reconciliation can recover the missing
        # Effect and bind the original snapshot cursor before release.
        caught_up = reopened.prepare_effect(
            "restore-prepare", worker["attempt_id"], OPERATION_KEY, PARAMS
        )
        receipt = reopened.record_effect_receipt(
            "restore-receipt",
            caught_up["id"],
            "effective",
            worker["attempt_id"],
            evidence={
                "source": "fake-external-ledger",
                "external_ref": "fake-ext-1",
                "operation_key": OPERATION_KEY,
            },
        )
        self.assertEqual(receipt["outcome"], "effective")
        report = reopened.recover(
            "recover-3",
            snapshot_evidence=self.external_evidence(
                snapshot_cursor, [caught_up["id"]]
            ),
        )
        self.assertTrue(report["snapshot_evidence_valid"])
        self.assertTrue(report["releasable"])
        self.assertEqual(report["pending_effects"], [])
        self.assertEqual(
            reopened.get("runtime_meta", DISPATCH_GATE_ID)["restored_cursor"],
            [snapshot_cursor[0], snapshot_cursor[1]],
        )
        released = self.operator_release(reopened, "release-2", "recover-3")
        self.assertEqual(released["status"], "open")
        self.assertTrue(released["snapshot_restore"])
        self.assertEqual(len(self.sent), 1)

    def test_unmarked_old_snapshot_still_accepts_explicit_external_evidence(self) -> None:
        live = self.open_default(self.db_path)
        live.load_plan("load-plan", make_plan())
        worker = live.start_worker("worker-1", "work")
        snapshot_path = self.root / "snapshot.sqlite3"
        snapshot_cursor = live.snapshot(snapshot_path)
        self.dispatch_effect(live, worker)
        live.close()

        old_path = self.root / "old-snapshot.sqlite3"
        shutil.copyfile(snapshot_path, old_path)
        clear_application_id(old_path)

        restored = self.open_legacy_snapshot(old_path)
        report = restored.recover("old-recover-1")
        self.assertTrue(report["snapshot_restore"])
        self.assertFalse(report["releasable"])
        with self.assertRaises(ValueError):
            self.operator_release(restored, "old-release-1", "old-recover-1")
        with self.assertRaises(ValueError):
            restored.recover(
                "old-catch-up",
                snapshot_evidence={
                    "kind": "catch_up",
                    "adapter": "test-ledger-adapter",
                    "credential": "local-test-credential",
                    "cursor": [snapshot_cursor[0], snapshot_cursor[1]],
                },
            )
        report = restored.recover(
            "old-recover-2",
            snapshot_evidence=self.external_evidence(snapshot_cursor),
        )
        self.assertTrue(report["snapshot_evidence_valid"])
        self.assertTrue(report["releasable"])
        released = self.operator_release(restored, "old-release-2", "old-recover-2")
        self.assertEqual(released["status"], "open")

    def test_current_database_restart_keeps_normal_reopen_rules(self) -> None:
        live = self.open_default(self.db_path)
        live.load_plan("load-plan", make_plan())
        worker = live.start_worker("worker-1", "work")
        self.dispatch_effect(live, worker)
        self.assertEqual(len(self.sent), 1)
        live.close()

        reopened = self.open_default(self.db_path)
        gate = reopened.get("runtime_meta", DISPATCH_GATE_ID)
        self.assertFalse(gate["snapshot_restore"])
        self.assertIsNone(gate["restored_cursor"])
        self.assertEqual(gate["status"], "closed")
        report = reopened.recover("current-recover")
        self.assertFalse(report["snapshot_restore"])
        self.assertTrue(report["releasable"])
        self.assertFalse(report["snapshot_evidence_valid"])
        self.assertEqual(report["pending_effects"], [])
        released = self.operator_release(
            reopened, "current-release", "current-recover"
        )
        self.assertEqual(released["status"], "open")
        self.assertFalse(released["snapshot_restore"])


if __name__ == "__main__":
    unittest.main()
