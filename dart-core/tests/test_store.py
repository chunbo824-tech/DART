"""Acceptance tests for dart_core.store's durable SQLite contract."""

from __future__ import annotations

import copy
import hashlib
import json
import shutil
import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from dart_core.store import (
    ALLOWED_TABLES,
    GENESIS_DIGEST,
    IdempotencyConflict,
    Store,
    StoreCorruption,
    StoreError,
)


def canonical_json(value: object) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def sha256_json(value: object) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def row_event(event_type: str, table: str, row: dict, **extra: object) -> dict:
    event = {
        "type": event_type,
        "subject": {"table": table, "id": row["id"]},
        "data": {"seed": True},
        "changes": [{"table": table, "id": row["id"], "value": row}],
    }
    event.update(extra)
    return event


class StoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.tmp = Path(self.tempdir.name)
        self.db_path = self.tmp / "dart.db"

    def _task_command(
        self,
        task_id: str,
        *,
        title: str = "task",
        outbox_id: str | None = None,
    ):
        def decide(tx):
            self.assertIsNone(tx.get("tasks", task_id))
            events = [
                row_event(
                    "task.created",
                    "tasks",
                    {"id": task_id, "title": title, "status": "ready"},
                )
            ]
            if outbox_id is not None:
                events.append(
                    row_event(
                        "outbox.enqueued",
                        "outbox",
                        {"id": outbox_id, "task_id": task_id, "status": "pending"},
                    )
                )
            return events, {"task_id": task_id, "title": title}

        return decide

    def _raw_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def test_wal_full_pragmas_and_public_table_surface(self) -> None:
        store = Store(self.db_path)
        try:
            self.assertEqual(
                store._conn.execute("PRAGMA journal_mode").fetchone()[0].lower(),
                "wal",
            )
            self.assertEqual(
                store._conn.execute("PRAGMA synchronous").fetchone()[0], 2
            )
            self.assertEqual(store.cursor(), (0, GENESIS_DIGEST))
            self.assertEqual(store.events(), [])
            self.assertEqual(store.items("tasks"), [])
            self.assertIsNone(store.get("tasks", "missing"))
            self.assertEqual(store.table("tasks"), [])

            with self.assertRaises(ValueError):
                store.get("events", "1")
            with self.assertRaises(ValueError):
                store.items("command_receipts")
            with self.assertRaises(ValueError):
                store.table("store_checkpoints")
            with self.assertRaises(ValueError):
                store.transact("", {}, lambda tx: ([], {}))
            with self.assertRaises(ValueError):
                store.transact("bad-request", [], lambda tx: ([], {}))

            raw = self._raw_connection()
            try:
                tables = {
                    row[0]
                    for row in raw.execute(
                        "SELECT name FROM sqlite_master WHERE type = 'table'"
                    )
                }
                self.assertTrue(set(ALLOWED_TABLES).issubset(tables))
                self.assertTrue(
                    {"events", "command_receipts", "store_checkpoints"}.issubset(tables)
                )
                self.assertEqual(raw.execute("PRAGMA user_version").fetchone()[0], 1)
            finally:
                raw.close()
        finally:
            store.close()
        store.close()  # close() is idempotent

        reopened = Store(self.db_path)
        try:
            self.assertEqual(
                reopened._conn.execute("PRAGMA journal_mode").fetchone()[0].lower(),
                "wal",
            )
            self.assertEqual(
                reopened._conn.execute("PRAGMA synchronous").fetchone()[0], 2
            )
        finally:
            reopened.close()

    def test_transact_projection_retry_conflict_and_reopen(self) -> None:
        store = Store(self.db_path)
        calls = 0
        result_one: dict = {}
        original_events: list[dict] = []
        original_cursor: tuple[int, str] = (0, "")
        try:
            def decide(tx):
                nonlocal calls
                calls += 1
                self.assertIsNone(tx.get("tasks", "task-1"))
                self.assertEqual(tx.items("outbox"), [])
                return (
                    [
                        {
                            "type": "task.created",
                            "subject": {"task_id": "task-1"},
                            "data": {"title": "first"},
                            "changes": [
                                {
                                    "table": "tasks",
                                    "id": "task-1",
                                    "value": {
                                        "id": "task-1",
                                        "status": "ready",
                                        "title": "first",
                                    },
                                }
                            ],
                        },
                        {
                            "type": "outbox.enqueued",
                            "subject": {"task_id": "task-1"},
                            "data": {"kind": "dispatch"},
                            "changes": [
                                {
                                    "table": "outbox",
                                    "id": "outbox-1",
                                    "value": {
                                        "id": "outbox-1",
                                        "status": "pending",
                                    },
                                }
                            ],
                        },
                    ],
                    {"accepted": True, "task": {"id": "task-1", "n": 1}},
                )

            result_one = store.transact(
                "cmd-1", {"title": "first", "n": 1}, decide
            )
            self.assertEqual(calls, 1)
            self.assertEqual(
                result_one, {"accepted": True, "task": {"id": "task-1", "n": 1}}
            )
            self.assertEqual(
                store.get("tasks", "task-1"),
                {"id": "task-1", "status": "ready", "title": "first"},
            )
            self.assertEqual(
                store.table("tasks", "task-1"),
                {"id": "task-1", "status": "ready", "title": "first"},
            )
            self.assertEqual(
                store.items("outbox"),
                [{"id": "outbox-1", "status": "pending"}],
            )

            original_events = store.events()
            original_cursor = store.cursor()
            self.assertEqual(len(original_events), 2)
            self.assertEqual([e["seq"] for e in original_events], [1, 2])
            for event in original_events:
                self.assertEqual(event["schema_version"], 1)
                self.assertTrue(event["event_id"])
                self.assertEqual(event["source"], "runtime")
                self.assertTrue(event["recorded_at"].endswith("Z"))
                self.assertEqual(len(event["digest"]), 64)
                self.assertEqual(event["idempotency_key"], "cmd-1")
                self.assertEqual(
                    event["command"],
                    {
                        "key": "cmd-1",
                        "request_digest": sha256_json({"title": "first", "n": 1}),
                    },
                )
                self.assertNotIn("receipt_result", event)
            self.assertEqual(original_events[0]["prev_digest"], GENESIS_DIGEST)
            self.assertEqual(
                original_events[1]["prev_digest"], original_events[0]["digest"]
            )
            self.assertEqual(original_cursor, (2, original_events[-1]["digest"]))

            # Same key, same JSON request in another key order: replay receipt.
            replay = store.transact(
                "cmd-1", {"n": 1, "title": "first"}, decide
            )
            self.assertEqual(replay, result_one)
            self.assertEqual(calls, 1)
            self.assertEqual(store.cursor(), original_cursor)
            self.assertEqual(store.events(), original_events)

            with self.assertRaises(IdempotencyConflict):
                store.transact("cmd-1", {"title": "changed", "n": 1}, decide)
            self.assertEqual(calls, 1)
            self.assertEqual(store.cursor(), original_cursor)
            self.assertEqual(store.events(), original_events)
        finally:
            store.close()

        reopened_decide_calls = 0

        def should_not_run(tx):
            nonlocal reopened_decide_calls
            reopened_decide_calls += 1
            raise AssertionError("duplicate command must not call decide")

        reopened = Store(self.db_path)
        try:
            self.assertEqual(reopened.get("tasks", "task-1")["status"], "ready")
            self.assertEqual(reopened.cursor(), original_cursor)
            self.assertEqual(reopened.events(), original_events)
            self.assertEqual(
                reopened.transact("cmd-1", {"title": "first", "n": 1}, should_not_run),
                result_one,
            )
            with self.assertRaises(IdempotencyConflict):
                reopened.transact("cmd-1", {"title": "other"}, should_not_run)
            self.assertEqual(reopened_decide_calls, 0)

            def decide_second(tx):
                self.assertEqual(len(tx.items("tasks")), 1)
                return (
                    [
                        row_event(
                            "task.created",
                            "tasks",
                            {"id": "task-2", "status": "ready"},
                        )
                    ],
                    {"task_id": "task-2"},
                )

            result_two = reopened.transact(
                "cmd-2", {"title": "first", "n": 1}, decide_second
            )
            self.assertEqual(result_two, {"task_id": "task-2"})
            self.assertEqual(
                [row["id"] for row in reopened.items("tasks")],
                ["task-1", "task-2"],
            )
            self.assertEqual(len(reopened.events()), 3)
        finally:
            reopened.close()

    def test_transaction_rollback_and_key_reuse(self) -> None:
        store = Store(self.db_path)
        try:
            baseline = store.transact(
                "seed", {"v": 1}, self._task_command("task-1", outbox_id="outbox-1")
            )
            self.assertEqual(baseline, {"task_id": "task-1", "title": "task"})
            cursor0 = store.cursor()
            events0 = store.events()
            task0 = store.get("tasks", "task-1")
            outbox0 = store.items("outbox")

            # Callback exception: nothing from the attempted command survives.
            def raises(tx):
                self.assertEqual(tx.get("tasks", "task-1")["status"], "ready")
                raise RuntimeError("decide failed deliberately")

            with self.assertRaisesRegex(RuntimeError, "decide failed deliberately"):
                store.transact("rollback-error", {"v": 1}, raises)
            self.assertEqual(store.cursor(), cursor0)
            self.assertEqual(store.events(), events0)
            self.assertEqual(store.get("tasks", "task-1"), task0)
            self.assertEqual(store.items("outbox"), outbox0)

            # The failed key was not consumed: retrying it can commit once.
            self.assertEqual(
                store.transact(
                    "rollback-error", {"v": 1}, lambda tx: ([], {"recovered": True})
                ),
                {"recovered": True},
            )
            cursor1 = store.cursor()
            events1 = store.events()
            self.assertEqual(cursor1[0], cursor0[0] + 1)
            self.assertEqual(
                events1[-1]["type"], "command.accepted"
            )
            self.assertEqual(events1[-1]["changes"], [])

            # An invalid second change must undo the valid first change.
            def invalid_second_change(tx):
                return (
                    [
                        row_event(
                            "task.updated",
                            "tasks",
                            {"id": "task-1", "status": "completed"},
                        ),
                        {
                            "type": "outbox.enqueued",
                            "subject": {},
                            "data": {},
                            "changes": [
                                {
                                    "table": "outbox",
                                    "id": "bad-outbox",
                                    "value": {"status": "pending"},
                                }
                            ],
                        },
                    ],
                    {"must_not": "commit"},
                )

            with self.assertRaisesRegex(ValueError, "complete row whose id matches"):
                store.transact("invalid-change", {"v": 1}, invalid_second_change)
            self.assertEqual(store.cursor(), cursor1)
            self.assertEqual(store.events(), events1)
            self.assertEqual(store.get("tasks", "task-1"), task0)
            self.assertEqual(store.items("outbox"), outbox0)

            # A DB-level failure while inserting the second event rolls back
            # both the first event row and its projection write.
            def duplicate_event_ids(tx):
                return (
                    [
                        row_event(
                            "task.created",
                            "tasks",
                            {"id": "shadow-task", "status": "ready"},
                            event_id="duplicate-event-id",
                        ),
                        row_event(
                            "outbox.enqueued",
                            "outbox",
                            {"id": "shadow-outbox", "status": "pending"},
                            event_id="duplicate-event-id",
                        ),
                    ],
                    {"must_not": "commit"},
                )

            with self.assertRaises(sqlite3.IntegrityError):
                store.transact("db-failure", {"v": 1}, duplicate_event_ids)
            self.assertEqual(store.cursor(), cursor1)
            self.assertEqual(store.events(), events1)
            self.assertIsNone(store.get("tasks", "shadow-task"))
            self.assertIsNone(store.get("outbox", "shadow-outbox"))
            self.assertFalse(store._conn.in_transaction)

            # Non-JSON results are rejected before anything is committed.
            with self.assertRaises(ValueError):
                store.transact(
                    "bad-result",
                    {"v": 1},
                    lambda tx: (
                        [
                            row_event(
                                "task.created",
                                "tasks",
                                {"id": "bad-result-task", "status": "ready"},
                            )
                        ],
                        {"not_json": object()},
                    ),
                )
            self.assertEqual(store.cursor(), cursor1)
            self.assertEqual(store.events(), events1)
            self.assertIsNone(store.get("tasks", "bad-result-task"))
            self.assertEqual(
                store.transact(
                    "bad-result", {"v": 1}, lambda tx: ([], {"now": "valid"})
                ),
                {"now": "valid"},
            )

            # Event rows themselves are append-only via SQLite triggers.
            with self.assertRaises(sqlite3.IntegrityError):
                store._conn.execute(
                    "UPDATE events SET data = '{}' WHERE seq = ?",
                    (events1[0]["seq"],),
                )
            with self.assertRaises(sqlite3.IntegrityError):
                store._conn.execute(
                    "DELETE FROM events WHERE seq = ?", (events1[0]["seq"],)
                )
            self.assertEqual(store.events()[: len(events1)], events1)
        finally:
            store.close()

    def test_rebuild_restores_receipts_and_all_projections(self) -> None:
        seed_rows = {
            table: {"id": f"{table}-1", "table": table, "index": index}
            for index, table in enumerate(ALLOWED_TABLES)
        }
        expected_rows = {table: [copy.deepcopy(row)] for table, row in seed_rows.items()}
        expected_rows["tasks"] = [{"id": "tasks-1", "status": "running"}]
        expected_rows["effects"] = [
            {"id": "effects-1", "status": "unknown", "attempts": 2}
        ]
        expected_rows["outbox"] = []

        store = Store(self.db_path)
        try:
            def seed(tx):
                self.assertTrue(all(not tx.items(table) for table in ALLOWED_TABLES))
                return (
                    [
                        row_event(f"{table}.created", table, row)
                        for table, row in seed_rows.items()
                    ],
                    {"seeded": len(seed_rows), "unicode": "保留"},
                )

            seed_result = store.transact("seed-all", {"kind": "seed"}, seed)

            def mutate(tx):
                self.assertEqual(
                    tx.get("tasks", "tasks-1"),
                    seed_rows["tasks"],
                )
                return (
                    [
                        {
                            "type": "task.advanced",
                            "subject": {"task_id": "tasks-1"},
                            "data": {"to": "running"},
                            "changes": [
                                {
                                    "table": "tasks",
                                    "id": "tasks-1",
                                    "value": {"id": "tasks-1", "status": "running"},
                                }
                            ],
                        },
                        {
                            "type": "outbox.acknowledged",
                            "subject": {"outbox_id": "outbox-1"},
                            "data": {},
                            "changes": [
                                {
                                    "table": "outbox",
                                    "id": "outbox-1",
                                    "value": None,
                                },
                                {
                                    "table": "effects",
                                    "id": "effects-1",
                                    "value": {
                                        "id": "effects-1",
                                        "status": "unknown",
                                        "attempts": 2,
                                    },
                                },
                            ],
                        },
                    ],
                    {"mutated": True},
                )

            mutate_result = store.transact("mutate", {"kind": "mutate"}, mutate)
            empty_result = store.transact(
                "empty-command",
                {"kind": "empty"},
                lambda tx: ([], {"empty": True, "items": [1, 2, 3]}),
            )
            initial_events = store.events()
            initial_cursor = store.cursor()
            self.assertEqual(len(initial_events), len(ALLOWED_TABLES) + 3)
        finally:
            store.close()

        raw = self._raw_connection()
        try:
            for table in ALLOWED_TABLES:
                raw.execute(f'DELETE FROM "{table}"')
            raw.execute("DELETE FROM command_receipts")
            raw.execute("DELETE FROM store_checkpoints")
            raw.commit()
            self.assertEqual(
                raw.execute("SELECT COUNT(*) FROM events").fetchone()[0],
                len(initial_events),
            )
        finally:
            raw.close()

        rebuilt = Store(self.db_path)
        try:
            self.assertIsNone(rebuilt.get("tasks", "tasks-1"))
            self.assertEqual(rebuilt.items("effects"), [])
            self.assertEqual(rebuilt.cursor(), initial_cursor)
            self.assertEqual(rebuilt.events(), initial_events)

            checkpoint = rebuilt.rebuild()
            self.assertEqual((checkpoint["seq"], checkpoint["digest"]), initial_cursor)
            self.assertEqual(rebuilt.cursor(), initial_cursor)
            self.assertEqual(rebuilt.events(), initial_events)
            for table in ALLOWED_TABLES:
                self.assertEqual(
                    rebuilt.items(table),
                    expected_rows[table],
                    f"projection mismatch for {table}",
                )
            self.assertEqual(
                rebuilt._conn.execute(
                    "SELECT COUNT(*) FROM store_checkpoints"
                ).fetchone()[0],
                1,
            )

            no_decide_calls = 0

            def should_not_decide(tx):
                nonlocal no_decide_calls
                no_decide_calls += 1
                raise AssertionError("rebuild must restore receipts, not rerun commands")

            self.assertEqual(
                rebuilt.transact("seed-all", {"kind": "seed"}, should_not_decide),
                seed_result,
            )
            self.assertEqual(
                rebuilt.transact(
                    "empty-command", {"kind": "empty"}, should_not_decide
                ),
                empty_result,
            )
            self.assertEqual(
                rebuilt.transact("mutate", {"kind": "mutate"}, should_not_decide),
                mutate_result,
            )
            with self.assertRaises(IdempotencyConflict):
                rebuilt.transact("seed-all", {"kind": "different"}, should_not_decide)
            self.assertEqual(no_decide_calls, 0)
            self.assertEqual(rebuilt.cursor(), initial_cursor)
            self.assertEqual(rebuilt.events(), initial_events)
        finally:
            rebuilt.close()

    def test_rebuild_rejects_tampered_chain_without_partial_rebuild(self) -> None:
        store = Store(self.db_path)
        try:
            store.transact("seed", {"v": 1}, self._task_command("task-1"))
        finally:
            store.close()

        raw = self._raw_connection()
        try:
            raw.execute("DELETE FROM tasks WHERE id = 'task-1'")
            raw.execute("DROP TRIGGER events_append_only_update")
            raw.execute(
                "UPDATE events SET data = ? WHERE seq = 1",
                (canonical_json({"tampered": True}),),
            )
            raw.commit()
            receipt_count = raw.execute(
                "SELECT COUNT(*) FROM command_receipts"
            ).fetchone()[0]
            self.assertEqual(receipt_count, 1)
        finally:
            raw.close()

        reopened = Store(self.db_path)
        try:
            self.assertIsNone(reopened.get("tasks", "task-1"))
            with self.assertRaises(StoreCorruption):
                reopened.rebuild()
            # The failed rebuild transaction left caches untouched.
            self.assertIsNone(reopened.get("tasks", "task-1"))
            self.assertEqual(
                reopened._conn.execute(
                    "SELECT COUNT(*) FROM command_receipts"
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                reopened._conn.execute(
                    "SELECT COUNT(*) FROM store_checkpoints"
                ).fetchone()[0],
                0,
            )
            with self.assertRaises(StoreCorruption):
                reopened.events()
        finally:
            reopened.close()

    def test_checkpoint_is_persisted_and_checksum_verifiable(self) -> None:
        store = Store(self.db_path)
        try:
            result = store.transact(
                "cmd-1",
                {"v": 1},
                self._task_command("task-1", outbox_id="outbox-1"),
            )
            cursor = store.cursor()
            event_count = len(store.events())
            checkpoint = store.checkpoint()
            self.assertEqual((checkpoint["seq"], checkpoint["digest"]), cursor)
            self.assertEqual(store.cursor(), cursor)
            self.assertEqual(len(store.events()), event_count)
            self.assertEqual(
                checkpoint["state"]["cursor"],
                {"seq": cursor[0], "digest": cursor[1]},
            )
            self.assertEqual(
                set(checkpoint["state"]["tables"]), set(ALLOWED_TABLES)
            )
            self.assertEqual(
                checkpoint["state"]["tables"]["tasks"],
                [{"id": "task-1", "status": "ready", "title": "task"}],
            )
            self.assertIn(
                {
                    "key": "cmd-1",
                    "request_digest": sha256_json({"v": 1}),
                    "result": result,
                    "accepted_seq": cursor[0],
                    "accepted_digest": cursor[1],
                    "created_at": checkpoint["state"]["receipts"][0]["created_at"],
                },
                checkpoint["state"]["receipts"],
            )
            self.assertEqual(
                checkpoint["state_digest"], sha256_json(checkpoint["state"])
            )
            payload = {
                key: value
                for key, value in checkpoint.items()
                if key != "checksum"
            }
            self.assertEqual(checkpoint["checksum"], sha256_json(payload))

            row = store._conn.execute(
                """
                SELECT checkpoint_id, schema_version, seq, digest, created_at,
                       state_json, state_digest, checksum
                FROM store_checkpoints
                WHERE checkpoint_id = ?
                """,
                (checkpoint["checkpoint_id"],),
            ).fetchone()
            self.assertIsNotNone(row)
            self.assertEqual(row["seq"], cursor[0])
            self.assertEqual(row["digest"], cursor[1])
            self.assertEqual(row["schema_version"], 1)
            self.assertEqual(row["created_at"], checkpoint["created_at"])
            self.assertEqual(json.loads(row["state_json"]), checkpoint["state"])
            self.assertEqual(row["state_json"], canonical_json(checkpoint["state"]))
            self.assertEqual(row["state_digest"], checkpoint["state_digest"])
            self.assertEqual(row["checksum"], checkpoint["checksum"])

            store.transact(
                "cmd-2",
                {"v": 2},
                self._task_command("task-2"),
            )
            checkpoint_two = store.checkpoint()
            self.assertGreater(checkpoint_two["seq"], checkpoint["seq"])
            cursor_two = store.cursor()
            self.assertEqual(
                (checkpoint_two["seq"], checkpoint_two["digest"]), cursor_two
            )
            state_two = checkpoint_two["state"]
            self.assertEqual(
                [row["id"] for row in state_two["tables"]["tasks"]],
                ["task-1", "task-2"],
            )
            self.assertEqual(len(state_two["receipts"]), 2)
            self.assertEqual(
                store._conn.execute(
                    "SELECT COUNT(*) FROM store_checkpoints"
                ).fetchone()[0],
                2,
            )
            checkpoint_two_id = checkpoint_two["checkpoint_id"]
            checkpoint_two_checksum = checkpoint_two["checksum"]
        finally:
            store.close()

        reopened = Store(self.db_path)
        try:
            stored = reopened._conn.execute(
                "SELECT checksum FROM store_checkpoints WHERE checkpoint_id = ?",
                (checkpoint_two_id,),
            ).fetchone()
            self.assertEqual(stored["checksum"], checkpoint_two_checksum)
            self.assertEqual(reopened.cursor(), cursor_two)
            self.assertEqual(len(reopened.events()), 3)
        finally:
            reopened.close()

    def test_backup_is_consistent_standalone_and_uses_snapshot_cursor(self) -> None:
        backup_path = self.tmp / "snapshot.db"
        store = Store(self.db_path)
        try:
            before_result = store.transact(
                "before",
                {"v": 1},
                self._task_command("task-before", outbox_id="outbox-before"),
            )
            before_cursor = store.cursor()
            snapshot_cursor = store.backup(backup_path)
            self.assertEqual(snapshot_cursor, before_cursor)

            store.transact(
                "after",
                {"v": 2},
                self._task_command("task-after", outbox_id="outbox-after"),
            )
            live_cursor = store.cursor()
            self.assertGreater(live_cursor[0], snapshot_cursor[0])

            with self.assertRaises(ValueError):
                store.backup(self.db_path)

            # Prove the backup is standalone: copy only the snapshot file.
            standalone_copy = self.tmp / "standalone-copy.db"
            shutil.copyfile(backup_path, standalone_copy)
            raw = sqlite3.connect(standalone_copy)
            raw.row_factory = sqlite3.Row
            try:
                self.assertEqual(
                    raw.execute("PRAGMA integrity_check").fetchall()[0][0], "ok"
                )
                last = raw.execute(
                    "SELECT seq, digest FROM events ORDER BY seq DESC LIMIT 1"
                ).fetchone()
                self.assertEqual((last["seq"], last["digest"]), snapshot_cursor)
                self.assertEqual(
                    raw.execute("SELECT COUNT(*) FROM events").fetchone()[0], 2
                )
                self.assertEqual(
                    [row["id"] for row in raw.execute("SELECT id FROM tasks ORDER BY id")],
                    ["task-before"],
                )
                self.assertEqual(
                    raw.execute(
                        "SELECT COUNT(*) FROM command_receipts"
                    ).fetchone()[0],
                    1,
                )
            finally:
                raw.close()

            backup_store = Store(backup_path)
            try:
                self.assertEqual(backup_store.cursor(), snapshot_cursor)
                self.assertEqual(backup_store.events(), store.events()[:2])
                self.assertEqual(
                    backup_store.get("tasks", "task-before")["status"], "ready"
                )
                self.assertIsNone(backup_store.get("tasks", "task-after"))
                retried = backup_store.transact(
                    "before",
                    {"v": 1},
                    lambda tx: (_ for _ in ()).throw(
                        AssertionError("must use receipt in backup")
                    ),
                )
                self.assertEqual(retried, before_result)
                rebuilt_checkpoint = backup_store.rebuild()
                self.assertEqual(
                    (rebuilt_checkpoint["seq"], rebuilt_checkpoint["digest"]),
                    snapshot_cursor,
                )
                self.assertIsNone(backup_store.get("tasks", "task-after"))
            finally:
                backup_store.close()

            # Reusing the destination replaces it with a newer consistent snapshot.
            second_cursor = store.backup(backup_path)
            self.assertEqual(second_cursor, live_cursor)
            second = Store(backup_path)
            try:
                self.assertEqual(second.cursor(), live_cursor)
                self.assertEqual(
                    [row["id"] for row in second.items("tasks")],
                    ["task-after", "task-before"],
                )
            finally:
                second.close()
            self.assertEqual(store.cursor(), live_cursor)
        finally:
            store.close()

        # A backup of an empty database has the genesis cursor and is usable.
        empty_db = self.tmp / "empty.db"
        empty_backup = self.tmp / "empty-snapshot.db"
        empty = Store(empty_db)
        try:
            self.assertEqual(
                empty.backup(empty_backup), (0, GENESIS_DIGEST)
            )
        finally:
            empty.close()
        restored_empty = Store(empty_backup)
        try:
            self.assertEqual(restored_empty.cursor(), (0, GENESIS_DIGEST))
            self.assertEqual(restored_empty.events(), [])
            checkpoint = restored_empty.rebuild()
            self.assertEqual(
                (checkpoint["seq"], checkpoint["digest"]),
                (0, GENESIS_DIGEST),
            )
        finally:
            restored_empty.close()

    def test_event_envelope_metadata_and_stable_digest(self) -> None:
        request = {"title": "留存", "nested": {"b": 2, "a": 1}}
        result = {"accepted": True, "values": ["留存", 2]}
        event_input = {
            "type": "evidence.observed",
            "source": "worker",
            "event_id": "evt-explicit-1",
            "subject": {"task_id": "task-1"},
            "data": {"z": 2, "a": 1},
            "changes": [],
            "causation_id": "cause-7",
            "occurred_at": "2026-12-23T00:00:00Z",
        }
        store = Store(self.db_path)
        try:
            returned = store.transact(
                "cmd-meta", request, lambda tx: ([event_input], result)
            )
            self.assertEqual(returned, result)
            events = store.events()
            self.assertEqual(len(events), 1)
            event = events[0]
            self.assertEqual(event["event_id"], "evt-explicit-1")
            self.assertEqual(event["source"], "worker")
            self.assertEqual(event["causation_id"], "cause-7")
            self.assertEqual(event["occurred_at"], "2026-12-23T00:00:00Z")
            self.assertEqual(event["command"], {
                "key": "cmd-meta",
                "request_digest": sha256_json(request),
            })
            self.assertEqual(event["idempotency_key"], "cmd-meta")
            self.assertEqual(event["prev_digest"], GENESIS_DIGEST)
            expected_envelope = {
                "seq": 1,
                "schema_version": 1,
                "event_id": "evt-explicit-1",
                "source": "worker",
                "type": "evidence.observed",
                "subject": {"task_id": "task-1"},
                "data": {"z": 2, "a": 1},
                "changes": [],
                "command": {
                    "key": "cmd-meta",
                    "request_digest": sha256_json(request),
                },
                "idempotency_key": "cmd-meta",
                "recorded_at": event["recorded_at"],
                "prev_digest": GENESIS_DIGEST,
                "receipt_result": result,
                "causation_id": "cause-7",
                "occurred_at": "2026-12-23T00:00:00Z",
            }
            self.assertEqual(event["digest"], sha256_json(expected_envelope))

            cursor = store.cursor()
            with self.assertRaises(ValueError):
                store.transact(
                    "bad-metadata",
                    {},
                    lambda tx: (
                        [
                            {
                                "type": "bad",
                                "subject": {},
                                "data": {},
                                "changes": [],
                                "recorded_at": "caller-cannot-set-store-clock",
                            }
                        ],
                        {},
                    ),
                )
            self.assertEqual(store.cursor(), cursor)
            self.assertEqual(len(store.events()), 1)
        finally:
            store.close()

    def test_nested_transact_stale_tx_and_closed_store(self) -> None:
        store = Store(self.db_path)
        try:
            def nested(tx):
                store.transact("inner", {}, lambda inner_tx: ([], {"inner": True}))

            with self.assertRaisesRegex(StoreError, "nested transact"):
                store.transact("outer", {}, nested)
            self.assertEqual(store.cursor(), (0, GENESIS_DIGEST))
            self.assertEqual(store.events(), [])

            captured: dict[str, object] = {}

            def capture(tx):
                captured["tx"] = tx
                return (
                    [
                        {
                            "type": "noop",
                            "subject": {},
                            "data": {},
                            "changes": [],
                        }
                    ],
                    {"captured": True},
                )

            self.assertEqual(
                store.transact("capture", {}, capture), {"captured": True}
            )
            with self.assertRaisesRegex(StoreError, "no longer active"):
                captured["tx"].items("tasks")
            cursor = store.cursor()
            with self.assertRaises(ValueError):
                store.transact("secret-table", {}, lambda tx: (tx.items("events"), {}))
            self.assertEqual(store.cursor(), cursor)
            with self.assertRaises(ValueError):
                store.transact("bad-decision", {}, lambda tx: ([],))
            self.assertEqual(store.cursor(), cursor)
        finally:
            store.close()

        store.close()
        for operation in (
            lambda: store.get("tasks", "x"),
            lambda: store.items("tasks"),
            lambda: store.events(),
            lambda: store.cursor(),
            lambda: store.rebuild(),
            lambda: store.checkpoint(),
            lambda: store.transact("after-close", {}, lambda tx: ([], {})),
        ):
            with self.assertRaisesRegex(StoreError, "closed"):
                operation()

    def test_concurrent_callers_serialize_and_share_receipts(self) -> None:
        store = Store(self.db_path)
        barrier = threading.Barrier(2)
        count_lock = threading.Lock()
        calls = 0

        def decide(tx):
            nonlocal calls
            with count_lock:
                calls += 1
            self.assertEqual(tx.table("runtime_meta"), [])
            return (
                [
                    row_event(
                        "meta.incremented",
                        "runtime_meta",
                        {"id": "counter", "value": 1},
                    )
                ],
                {"serialized": True},
            )

        def call(_: int):
            barrier.wait(timeout=5)
            return store.transact("shared-command", {"x": 1}, decide)

        try:
            with ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(call, range(2)))
            self.assertEqual(results, [{"serialized": True}, {"serialized": True}])
            self.assertEqual(calls, 1)
            self.assertEqual(store.get("runtime_meta", "counter")["value"], 1)
            self.assertEqual(store.cursor()[0], 1)
            self.assertEqual(len(store.events()), 1)
        finally:
            store.close()

        # Separate Store connections still serialize through BEGIN IMMEDIATE
        # and deduplicate through the receipt written by the winning writer.
        other_path = self.tmp / "other.db"
        stores = [Store(other_path), Store(other_path)]
        second_barrier = threading.Barrier(2)
        second_calls = 0

        def decide_other(tx):
            nonlocal second_calls
            with count_lock:
                second_calls += 1
            return (
                [
                    row_event(
                        "meta.incremented",
                        "runtime_meta",
                        {"id": "counter", "value": 1},
                    )
                ],
                {"serialized": True, "connection": True},
            )

        def call_other(other: Store):
            second_barrier.wait(timeout=5)
            return other.transact("shared-command", {"x": 1}, decide_other)

        try:
            with ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(call_other, stores))
            self.assertEqual(
                results,
                [{"serialized": True, "connection": True}] * 2,
            )
            self.assertEqual(second_calls, 1)
            self.assertEqual(len(stores[0].events()), 1)
            self.assertEqual(stores[1].get("runtime_meta", "counter")["value"], 1)
        finally:
            for other in stores:
                other.close()


if __name__ == "__main__":
    unittest.main()
