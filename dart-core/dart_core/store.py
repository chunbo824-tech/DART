"""SQLite-backed durable storage primitives for the DART P2 local core.

The event chain is the only fact authority. Projection tables, command
receipts, and checkpoints are reproducible caches derived from that chain.
All writes use one connection with explicit ``BEGIN IMMEDIATE`` transactions;
``decide`` is never called while rebuilding or for a duplicate command.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable


SCHEMA_VERSION = 1
GENESIS_DIGEST = "0" * 64
EMPTY_COMMAND_EVENT_TYPE = "command.accepted"
# SQLite's file-header application_id marks a controlled snapshot backup.  It
# is storage metadata, not an event, projection row, or cursor change.
SNAPSHOT_APPLICATION_ID = 0x44415254  # ASCII "DART"

# Automatic checkpoint policy defaults.  A runtime enables event-driven
# checkpoints by default; a standalone Store leaves them off so callers that
# manage checkpoints explicitly keep the original behaviour.
DEFAULT_CHECKPOINT_RETENTION = 16
DEFAULT_SIGNIFICANT_EVENT_TYPES: frozenset[str] = frozenset(
    {
        "plan.loaded",
        "plan.revised",
        "task.created",
        "task.plan_updated",
        "task.removed",
        "task.completed",
        "task.cancelled",
        "task.paused",
        "task.resumed",
        "task.cancel_requested",
        "task.reconciliation_resolved",
        "task.retry_scheduled",
        "task.waiting",
        "activity_attempt.started",
        "activity_attempt.timed_out",
        "activity_attempt.failed",
        "candidate_attempt.timed_out",
        "candidate_attempt.failed",
        "child_attempt.timed_out",
        "verifier_attempt.timed_out",
        "verifier_attempt.failed",
        "quota.observed",
        "acceptance.invalidated",
        "acceptance.carried_forward",
        "candidate.recorded",
        "candidate.submitted",
        "candidate.adopted",
        "verification.passed",
        "verification.failed",
        "effect.prepared",
        "effect.authorization_issued",
        "effect.authorization_claimed",
        "effect.receipt_recorded",
        "effect.effective_confirmed",
        "effect.reconciliation_required",
        "effect.dispatch_window_expired",
        "exposure.pre_registered",
        "exposure.closed",
        "exposure.reconciliation_recorded",
        "timer.fired",
        "timer.delivery.enqueued",
        "timer.delivery.completed",
        "runtime.dispatch_gate.opened",
        "runtime.dispatch_gate.closed",
        "runtime.recovery.reported",
        "workflow.started",
        "workflow.child_started",
        "workflow.waiting",
        "workflow.finished",
        "c.policy.enabled",
        "c.round.started",
        "c.round.expired",
        "c.continuation.started",
        "c.pause.requested",
        "c.pause.resolved",
        "c.candidate.locked",
        "c.stop_proof.recorded",
        "c.owner_grant.issued",
        "c.owner_grant.revoked",
        "c.expiry.choice_recorded",
        "c.clock.evidence_recorded",
    }
)

# The public projection tables. Receipts and checkpoints are store-managed and
# deliberately cannot be addressed through get/table/items or event changes.
ALLOWED_TABLES: tuple[str, ...] = (
    "plans",
    "tasks",
    "workflow_executions",
    "activities",
    "activity_attempts",
    "candidates",
    "verifications",
    "effects",
    "effect_authorizations",
    "side_effect_exposures",
    "timers",
    "outbox",
    "runtime_meta",
)

TABLES = ALLOWED_TABLES

_REQUIRED_EVENT_KEYS = frozenset({"type", "subject", "data", "changes"})
_EVENT_INPUT_ONLY_KEYS = frozenset({"source", "event_id"})
_RESERVED_EVENT_KEYS = frozenset(
    {
        "seq",
        "schema_version",
        "event_id",
        "source",
        "type",
        "subject",
        "data",
        "changes",
        "command",
        "idempotency_key",
        "recorded_at",
        "prev_digest",
        "digest",
        "receipt_result",
    }
)

_PROJECTION_DDL = tuple(
    f"""
    CREATE TABLE IF NOT EXISTS "{table}" (
        id TEXT PRIMARY KEY,
        data TEXT NOT NULL CHECK (json_valid(data))
    )
    """
    for table in ALLOWED_TABLES
)

SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS events (
        seq INTEGER PRIMARY KEY CHECK (seq > 0),
        schema_version INTEGER NOT NULL,
        event_id TEXT NOT NULL UNIQUE,
        source TEXT NOT NULL,
        type TEXT NOT NULL,
        subject TEXT NOT NULL CHECK (json_valid(subject)),
        data TEXT NOT NULL CHECK (json_valid(data)),
        changes TEXT NOT NULL CHECK (json_valid(changes)),
        command_key TEXT NOT NULL,
        request_digest TEXT NOT NULL,
        receipt_result TEXT CHECK (receipt_result IS NULL OR json_valid(receipt_result)),
        recorded_at TEXT NOT NULL,
        prev_digest TEXT NOT NULL,
        digest TEXT NOT NULL UNIQUE,
        extras_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(extras_json))
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS command_receipts (
        key TEXT PRIMARY KEY,
        request_digest TEXT NOT NULL,
        result_json TEXT NOT NULL CHECK (json_valid(result_json)),
        accepted_seq INTEGER NOT NULL REFERENCES events(seq),
        accepted_digest TEXT NOT NULL,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS store_checkpoints (
        checkpoint_id TEXT PRIMARY KEY,
        schema_version INTEGER NOT NULL,
        seq INTEGER NOT NULL,
        digest TEXT NOT NULL,
        created_at TEXT NOT NULL,
        state_json TEXT NOT NULL CHECK (json_valid(state_json)),
        state_digest TEXT NOT NULL,
        checksum TEXT NOT NULL
    )
    """,
    *_PROJECTION_DDL,
    "CREATE INDEX IF NOT EXISTS events_command_key_idx ON events(command_key, seq)",
    "CREATE INDEX IF NOT EXISTS store_checkpoints_cursor_idx ON store_checkpoints(seq, digest)",
    """
    CREATE TRIGGER IF NOT EXISTS events_append_only_update
    BEFORE UPDATE ON events
    BEGIN
        SELECT RAISE(ABORT, 'events are append-only');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS events_append_only_delete
    BEFORE DELETE ON events
    BEGIN
        SELECT RAISE(ABORT, 'events are append-only');
    END
    """,
)

# Human-readable DDL for inspection/documentation. Execution uses the separate
# statements above because executescript() would implicitly commit.
SCHEMA_SQL = ";\n".join(statement.strip() for statement in SCHEMA_STATEMENTS) + ";"


class StoreError(RuntimeError):
    """Base error for invalid store use or failed storage operations."""


class StoreCorruption(StoreError):
    """Raised when the persisted event chain or a backup fails verification."""


class IdempotencyConflict(StoreError, ValueError):
    """Raised when a command key is reused with a different request."""


def _canonical_json(value: Any) -> str:
    _validate_json_value(value)
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise ValueError(f"value is not canonical JSON: {exc}") from exc


def _validate_json_value(value: Any, path: str = "$") -> None:
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"{path}: non-finite numbers are not JSON")
        return
    if isinstance(value, list):
        for index, item in enumerate(value):
            _validate_json_value(item, f"{path}[{index}]")
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError(f"{path}: JSON object keys must be strings")
            _validate_json_value(item, f"{path}.{key}")
        return
    raise ValueError(f"{path}: unsupported JSON value {type(value).__name__}")


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _sha256_json(value: Any) -> str:
    return _sha256_text(_canonical_json(value))


def _utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )


def _require_table(table: str) -> None:
    if not isinstance(table, str) or table not in ALLOWED_TABLES:
        raise ValueError(f"unknown projection table: {table!r}")


def _require_id(value: Any, *, nonempty: bool = False) -> None:
    if not isinstance(value, str) or (nonempty and not value):
        qualifier = "non-empty " if nonempty else ""
        raise ValueError(f"id must be a {qualifier}string")


def _validate_changes(changes: Any) -> None:
    if not isinstance(changes, list):
        raise ValueError("event changes must be a list")
    expected_keys = {"table", "id", "value"}
    for index, change in enumerate(changes):
        if not isinstance(change, dict) or set(change) != expected_keys:
            raise ValueError(
                f"change[{index}] must contain exactly table, id, and value"
            )
        _require_table(change["table"])
        _require_id(change["id"], nonempty=True)
        value = change["value"]
        if value is None:
            continue
        if not isinstance(value, dict):
            raise ValueError(f"change[{index}].value must be an object or null")
        if "id" not in value or value["id"] != change["id"]:
            raise ValueError(
                f"change[{index}].value must be a complete row whose id matches"
            )
        _canonical_json(value)


def _loads_json(text: str, what: str) -> Any:
    try:
        value = json.loads(text)
        _validate_json_value(value)
    except (TypeError, json.JSONDecodeError, ValueError) as exc:
        raise StoreCorruption(f"invalid JSON in {what}: {exc}") from exc
    return value


def _loads_json_object(text: str, what: str) -> dict[str, Any]:
    value = _loads_json(text, what)
    if not isinstance(value, dict):
        raise StoreCorruption(f"{what} must be a JSON object")
    return value


def _event_envelope(
    *,
    seq: int,
    event_id: str,
    source: str,
    event_type: str,
    subject: dict[str, Any],
    data: dict[str, Any],
    changes: list[dict[str, Any]],
    command_key: str,
    request_digest: str,
    recorded_at: str,
    prev_digest: str,
    extras: dict[str, Any],
    receipt_result: Any,
) -> dict[str, Any]:
    envelope = {
        "seq": seq,
        "schema_version": SCHEMA_VERSION,
        "event_id": event_id,
        "source": source,
        "type": event_type,
        "subject": subject,
        "data": data,
        "changes": changes,
        "command": {"key": command_key, "request_digest": request_digest},
        "idempotency_key": command_key,
        "recorded_at": recorded_at,
        "prev_digest": prev_digest,
        "receipt_result": receipt_result,
    }
    envelope.update(extras)
    return envelope


def _normalize_event_input(raw_event: Any, index: int) -> dict[str, Any]:
    if not isinstance(raw_event, dict):
        raise ValueError(f"event[{index}] must be a dict")
    missing = _REQUIRED_EVENT_KEYS.difference(raw_event)
    if missing:
        raise ValueError(f"event[{index}] is missing {sorted(missing)}")

    event_type = raw_event["type"]
    if not isinstance(event_type, str) or not event_type:
        raise ValueError(f"event[{index}].type must be a non-empty string")

    subject = raw_event["subject"]
    data = raw_event["data"]
    changes = raw_event["changes"]
    if not isinstance(subject, dict):
        raise ValueError(f"event[{index}].subject must be a dict")
    if not isinstance(data, dict):
        raise ValueError(f"event[{index}].data must be a dict")
    _validate_changes(changes)

    source = raw_event.get("source", "runtime")
    if not isinstance(source, str) or not source:
        raise ValueError(f"event[{index}].source must be a non-empty string")

    event_id = raw_event.get("event_id")
    if event_id is not None and (not isinstance(event_id, str) or not event_id):
        raise ValueError(f"event[{index}].event_id must be a non-empty string")

    extras = {
        key: value
        for key, value in raw_event.items()
        if key not in _REQUIRED_EVENT_KEYS
        and key not in _EVENT_INPUT_ONLY_KEYS
    }
    reserved = set(extras).intersection(_RESERVED_EVENT_KEYS)
    if reserved:
        raise ValueError(
            f"event[{index}] uses store-reserved fields: {sorted(reserved)}"
        )
    try:
        _canonical_json(subject)
        _canonical_json(data)
        _canonical_json(extras)
    except ValueError as exc:
        raise ValueError(f"event[{index}] is not JSON-compatible: {exc}") from exc

    return {
        "type": event_type,
        "source": source,
        "event_id": event_id,
        "subject": subject,
        "data": data,
        "changes": changes,
        "extras": extras,
    }


def _apply_change(conn: sqlite3.Connection, change: dict[str, Any]) -> None:
    _require_table(change["table"])
    table = change["table"]
    row = change["value"]
    if row is None:
        conn.execute(f'DELETE FROM "{table}" WHERE id = ?', (change["id"],))
        return
    conn.execute(
        f"""
        INSERT INTO "{table}" (id, data) VALUES (?, ?)
        ON CONFLICT(id) DO UPDATE SET data = excluded.data
        """,
        (change["id"], _canonical_json(row)),
    )


def _read_row(conn: sqlite3.Connection, table: str, row_id: str) -> dict[str, Any] | None:
    row = conn.execute(
        f'SELECT data FROM "{table}" WHERE id = ?', (row_id,)
    ).fetchone()
    if row is None:
        return None
    value = _loads_json(row[0], f"{table}.{row_id}")
    if not isinstance(value, dict):
        raise StoreCorruption(f"projection row {table}.{row_id} is not an object")
    return value


def _read_rows(conn: sqlite3.Connection, table: str) -> list[dict[str, Any]]:
    rows = conn.execute(f'SELECT id, data FROM "{table}" ORDER BY id ASC').fetchall()
    result: list[dict[str, Any]] = []
    for row in rows:
        value = _loads_json(row[1], f"{table}.{row[0]}")
        if not isinstance(value, dict):
            raise StoreCorruption(f"projection row {table}.{row[0]} is not an object")
        result.append(value)
    return result


def _read_cursor(conn: sqlite3.Connection) -> tuple[int, str]:
    row = conn.execute(
        "SELECT seq, digest FROM events ORDER BY seq DESC LIMIT 1"
    ).fetchone()
    if row is None:
        return (0, GENESIS_DIGEST)
    return (int(row[0]), str(row[1]))


def _is_hex_digest(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(char in "0123456789abcdef" for char in value)
    )


def _replay_event_tables(
    events: list[dict[str, Any]], *, upto_seq: int | None = None
) -> dict[str, list[dict[str, Any]]]:
    """Derive the projection tables from validated events up to ``upto_seq``."""

    tables: dict[str, dict[str, dict[str, Any]]] = {
        table: {} for table in ALLOWED_TABLES
    }
    for event in events:
        seq = event.get("seq")
        if upto_seq is not None and (not isinstance(seq, int) or seq > upto_seq):
            continue
        for change in event.get("changes", []):
            table = change["table"]
            row_id = change["id"]
            if change["value"] is None:
                tables[table].pop(row_id, None)
            else:
                tables[table][row_id] = change["value"]
    return {
        table: [tables[table][row_id] for row_id in sorted(tables[table])]
        for table in ALLOWED_TABLES
    }


def _checkpoint_receipt_view(
    receipts: list[dict[str, Any]], *, upto_seq: int | None = None
) -> list[dict[str, Any]]:
    """Convert chain-derived receipts to the checkpoint state representation."""

    view: list[dict[str, Any]] = []
    for receipt in receipts:
        if upto_seq is not None and int(receipt["accepted_seq"]) > upto_seq:
            continue
        view.append(
            {
                "key": receipt["key"],
                "request_digest": receipt["request_digest"],
                "result": json.loads(receipt["result_json"]),
                "accepted_seq": receipt["accepted_seq"],
                "accepted_digest": receipt["accepted_digest"],
                "created_at": receipt["created_at"],
            }
        )
    view.sort(key=lambda item: item["key"])
    return view


def _verify_chain(
    conn: sqlite3.Connection,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Validate the complete event chain and derive command receipts from it."""

    rows = conn.execute(
        """
        SELECT seq, schema_version, event_id, source, type, subject, data,
               changes, command_key, request_digest, receipt_result,
               recorded_at, prev_digest, digest, extras_json
        FROM events
        ORDER BY seq ASC
        """
    ).fetchall()

    public_events: list[dict[str, Any]] = []
    receipts: list[dict[str, Any]] = []
    command_groups: dict[str, dict[str, Any]] = {}
    seen_event_ids: set[str] = set()
    expected_prev = GENESIS_DIGEST
    current_group: dict[str, Any] | None = None

    for expected_seq, row in enumerate(rows, start=1):
        (
            seq,
            schema_version,
            event_id,
            source,
            event_type,
            subject_json,
            data_json,
            changes_json,
            command_key,
            request_digest,
            receipt_json,
            recorded_at,
            prev_digest,
            stored_digest,
            extras_json,
        ) = row
        if seq != expected_seq:
            raise StoreCorruption(
                f"event chain is not contiguous: expected {expected_seq}, got {seq}"
            )
        if schema_version != SCHEMA_VERSION:
            raise StoreCorruption(
                f"event {seq} has unsupported schema_version {schema_version!r}"
            )
        for field_name, value in (
            ("event_id", event_id),
            ("source", source),
            ("type", event_type),
            ("command_key", command_key),
            ("request_digest", request_digest),
            ("recorded_at", recorded_at),
            ("prev_digest", prev_digest),
            ("digest", stored_digest),
        ):
            if not isinstance(value, str) or not value:
                raise StoreCorruption(f"event {seq} has invalid {field_name}")
        if event_id in seen_event_ids:
            raise StoreCorruption(f"duplicate event_id {event_id!r}")
        seen_event_ids.add(event_id)

        subject = _loads_json_object(subject_json, f"event {seq} subject")
        data = _loads_json_object(data_json, f"event {seq} data")
        changes = _loads_json(changes_json, f"event {seq} changes")
        try:
            _validate_changes(changes)
        except ValueError as exc:
            raise StoreCorruption(f"event {seq} has invalid changes: {exc}") from exc
        extras = _loads_json_object(extras_json, f"event {seq} extras")
        overlap = set(extras).intersection(_RESERVED_EVENT_KEYS)
        if overlap:
            raise StoreCorruption(
                f"event {seq} extras overwrite reserved fields {sorted(overlap)}"
            )

        has_receipt = receipt_json is not None
        receipt_result: Any = None
        if has_receipt:
            receipt_result = _loads_json(receipt_json, f"event {seq} receipt result")
            try:
                canonical_receipt = _canonical_json(receipt_result)
            except ValueError as exc:
                raise StoreCorruption(f"event {seq} receipt result is invalid: {exc}") from exc
            if canonical_receipt != receipt_json:
                raise StoreCorruption(f"event {seq} receipt result is not canonical JSON")

        envelope = _event_envelope(
            seq=seq,
            event_id=event_id,
            source=source,
            event_type=event_type,
            subject=subject,
            data=data,
            changes=changes,
            command_key=command_key,
            request_digest=request_digest,
            recorded_at=recorded_at,
            prev_digest=prev_digest,
            extras=extras,
            receipt_result=receipt_result,
        )
        expected_digest = _sha256_json(envelope)
        if prev_digest != expected_prev:
            raise StoreCorruption(f"event {seq} breaks the previous digest link")
        if stored_digest != expected_digest:
            raise StoreCorruption(f"event {seq} digest mismatch")

        if current_group is None or current_group["key"] != command_key:
            if current_group is not None and not current_group["has_receipt"]:
                raise StoreCorruption(
                    f"command {current_group['key']!r} is missing its receipt result"
                )
            if command_key in command_groups:
                raise StoreCorruption(f"command {command_key!r} is not contiguous")
            current_group = {
                "key": command_key,
                "request_digest": request_digest,
                "has_receipt": False,
            }
            command_groups[command_key] = current_group
        else:
            if current_group["request_digest"] != request_digest:
                raise StoreCorruption(
                    f"command {command_key!r} has inconsistent request digests"
                )
            if current_group["has_receipt"]:
                raise StoreCorruption(
                    f"command {command_key!r} has events after its receipt result"
                )

        if has_receipt:
            current_group["has_receipt"] = True
            receipts.append(
                {
                    "key": command_key,
                    "request_digest": request_digest,
                    "result_json": receipt_json,
                    "accepted_seq": seq,
                    "accepted_digest": stored_digest,
                    "created_at": recorded_at,
                }
            )

        public_event = {
            key: value for key, value in envelope.items() if key != "receipt_result"
        }
        public_event["digest"] = stored_digest
        public_events.append(public_event)
        expected_prev = stored_digest

    if current_group is not None and not current_group["has_receipt"]:
        raise StoreCorruption(
            f"command {current_group['key']!r} is missing its receipt result"
        )

    return public_events, receipts


class _TransactionView:
    """Read-only view of committed state inside a ``decide`` callback."""

    def __init__(self, conn: sqlite3.Connection, path: str | None = None) -> None:
        self._conn = conn
        # The physical ledger location is part of instance binding.  Keeping
        # it on the transaction view lets in-transaction gates reject copied
        # or re-registered ledgers without ever trusting a copied row.
        self.path = path
        self._active = True

    def _ensure_active(self) -> None:
        if not self._active:
            raise StoreError("transaction view is no longer active")

    def get(self, table: str, id: str) -> dict[str, Any] | None:
        self._ensure_active()
        _require_table(table)
        _require_id(id)
        return _read_row(self._conn, table, id)

    def items(self, table: str) -> list[dict[str, Any]]:
        self._ensure_active()
        _require_table(table)
        return _read_rows(self._conn, table)

    def table(
        self, table: str, id: str | None = None
    ) -> list[dict[str, Any]] | dict[str, Any] | None:
        if id is None:
            return self.items(table)
        return self.get(table, id)


class Store:
    """Single-file SQLite store with event-sourced projections and receipts."""

    def __init__(self, path: str | os.PathLike[str], *, read_only: bool = False) -> None:
        raw_path = os.fspath(path)
        if not isinstance(raw_path, str) or not raw_path:
            raise ValueError("path must be a non-empty filesystem path")
        self.path = raw_path
        self._is_memory = raw_path == ":memory:"
        if read_only and self._is_memory:
            raise ValueError("read-only access requires an existing database file")
        if not self._is_memory and not read_only:
            Path(raw_path).parent.mkdir(parents=True, exist_ok=True)

        self._lock = threading.RLock()
        self._closed = False
        self._in_transaction = False
        # Automatic checkpoint policy (disabled until configure_checkpoints()).
        self._checkpoint_auto = False
        self._checkpoint_every_commit = False
        self._checkpoint_event_types = DEFAULT_SIGNIFICANT_EVENT_TYPES
        self._checkpoint_heartbeat_seconds: float | None = None
        self._checkpoint_retention = DEFAULT_CHECKPOINT_RETENTION
        self._checkpoint_clock: Callable[[], Any] | None = None
        self._last_checkpoint_at: float | None = None
        self._last_auto_checkpoint_error: str | None = None
        self._conn = sqlite3.connect(
            Path(raw_path).resolve(strict=True).as_uri() + "?mode=ro" if read_only else raw_path,
            uri=read_only,
            timeout=5.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        try:
            if read_only:
                self._conn.execute("PRAGMA query_only = ON")
            else:
                self._configure_connection()
                self._initialize_schema()
        except Exception:
            self._conn.close()
            self._closed = True
            raise

    def _configure_connection(self) -> None:
        self._conn.execute("PRAGMA busy_timeout = 5000")
        journal_mode = self._conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
        if not self._is_memory and str(journal_mode).lower() != "wal":
            raise StoreError(f"SQLite refused WAL journal mode: {journal_mode!r}")
        self._conn.execute("PRAGMA synchronous = FULL")
        self._conn.execute("PRAGMA foreign_keys = ON")

    def _initialize_schema(self) -> None:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            version = int(self._conn.execute("PRAGMA user_version").fetchone()[0])
            if version not in (0, SCHEMA_VERSION):
                raise StoreError(
                    f"unsupported store schema version {version}; expected {SCHEMA_VERSION}"
                )
            for statement in SCHEMA_STATEMENTS:
                self._conn.execute(statement)
            self._conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            self._conn.execute("COMMIT")
        except Exception:
            self._rollback_quietly()
            raise

    def _require_open(self) -> None:
        if self._closed:
            raise StoreError("store is closed")

    def _require_idle(self, operation: str) -> None:
        if self._in_transaction:
            raise StoreError(f"{operation} cannot run inside an active transaction")

    # ------------------------------------------------------------------
    # Checkpoint policy and integrity helpers
    # ------------------------------------------------------------------
    def configure_checkpoints(
        self,
        *,
        auto: bool = True,
        every_commit: bool = False,
        event_types: Iterable[str] | None = None,
        heartbeat_seconds: float | None = None,
        retention: int = DEFAULT_CHECKPOINT_RETENTION,
        clock: Callable[[], Any] | None = None,
    ) -> dict[str, Any]:
        """Configure automatic checkpoints written inside committing commands.

        With ``auto=True``, every successful ``transact`` whose events include
        one of ``event_types`` (default: :data:`DEFAULT_SIGNIFICANT_EVENT_TYPES`)
        commits a fresh checksummed checkpoint in the **same SQLite
        transaction** as the events, projections, and receipt.  A checkpoint is
        also written when ``heartbeat_seconds`` has elapsed since the last
        checkpoint according to ``clock``.  With no stored checkpoint clock
        the baseline is the trusted clock value at configuration time, so the
        first heartbeat checkpoint is written by the first commit at or after
        the interval.  Heartbeat checks happen at commit boundaries (there is
        no background thread); a state-changing command after the interval is
        checkpointed.  Replaying an already accepted command returns its
        receipt without writing events or another checkpoint.

        ``every_commit=True`` checkpoints every command; an empty
        ``event_types`` collection disables event-driven checkpointing while
        leaving heartbeat checkpoints active.  ``retention`` bounds the number
        of retained automatic (``generator.kind == "auto"``) checkpoints; older
        automatic rows are pruned first, while manual/rebuild/legacy rows are
        left for their callers.  ``clock`` is a trusted numeric clock (epoch
        seconds); when omitted, :func:`time.time` is used.  ``None`` disables
        heartbeat checkpoints.

        The policy is process-local configuration; it is not persisted or
        written as an event.  Call again to change it.  Returns the normalized
        policy (with event types as a sorted list).
        """

        if not isinstance(auto, bool):
            raise TypeError("auto must be a bool")
        if not isinstance(every_commit, bool):
            raise TypeError("every_commit must be a bool")
        if clock is not None and not callable(clock):
            raise TypeError("clock must be callable or None")
        if isinstance(retention, bool) or not isinstance(retention, int):
            raise TypeError("retention must be an integer")
        if retention < 1:
            raise ValueError("retention must be at least 1")
        if heartbeat_seconds is not None:
            if isinstance(heartbeat_seconds, bool) or not isinstance(
                heartbeat_seconds, (int, float)
            ):
                raise TypeError("heartbeat_seconds must be a number or None")
            heartbeat_seconds = float(heartbeat_seconds)
            if not math.isfinite(heartbeat_seconds) or heartbeat_seconds < 0:
                raise ValueError(
                    "heartbeat_seconds must be a finite non-negative number"
                )
        if event_types is None:
            normalized_types = DEFAULT_SIGNIFICANT_EVENT_TYPES
        else:
            if isinstance(event_types, (str, bytes)) or not isinstance(
                event_types, Iterable
            ):
                raise TypeError("event_types must be an iterable of event names")
            items = list(event_types)
            if any(not isinstance(item, str) or not item for item in items):
                raise ValueError("event_types entries must be non-empty strings")
            normalized_types = frozenset(items)

        with self._lock:
            self._require_open()
            self._require_idle("configure_checkpoints")
            self._checkpoint_auto = auto
            self._checkpoint_every_commit = every_commit
            self._checkpoint_event_types = normalized_types
            self._checkpoint_heartbeat_seconds = heartbeat_seconds
            self._checkpoint_retention = retention
            self._checkpoint_clock = clock
            self._last_auto_checkpoint_error = None
            if auto:
                last = self._latest_checkpoint_runtime_time()
                self._last_checkpoint_at = (
                    last if last is not None else self._checkpoint_now()
                )
            else:
                self._last_checkpoint_at = None
            return {
                "auto": auto,
                "every_commit": every_commit,
                "event_types": sorted(normalized_types),
                "heartbeat_seconds": heartbeat_seconds,
                "retention": retention,
                "clock_configured": clock is not None,
            }

    def _checkpoint_now(self) -> float:
        clock = self._checkpoint_clock if self._checkpoint_clock is not None else time.time
        value = clock()
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("checkpoint clock must return a finite real number")
        number = float(value)
        if not math.isfinite(number):
            raise ValueError("checkpoint clock must return a finite real number")
        return number

    def _safe_checkpoint_now(self) -> float | None:
        if self._checkpoint_clock is None:
            return None
        try:
            return self._checkpoint_now()
        except (TypeError, ValueError):
            return None

    def _latest_checkpoint_runtime_time(self) -> float | None:
        try:
            row = self._conn.execute(
                "SELECT state_json FROM store_checkpoints ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
        except sqlite3.Error:
            return None
        if row is None:
            return None
        try:
            state = json.loads(row[0])
            generator = state.get("generator") if isinstance(state, dict) else None
            value = generator.get("runtime_time") if isinstance(generator, dict) else None
        except (TypeError, ValueError):
            return None
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        number = float(value)
        return number if math.isfinite(number) else None

    def _maybe_auto_checkpoint(self, event_types: list[str]) -> float | None:
        """Write one automatic checkpoint in the current transaction, if due."""

        if not self._checkpoint_auto:
            return None
        now = self._checkpoint_now()
        reasons: list[str] = []
        if self._checkpoint_every_commit:
            reasons.append("commit")
        if set(event_types).intersection(self._checkpoint_event_types):
            reasons.append("event")
        heartbeat = self._checkpoint_heartbeat_seconds
        if heartbeat is not None:
            last = self._last_checkpoint_at
            if last is None or now - last >= heartbeat:
                reasons.append("heartbeat")
        if not reasons:
            return None
        try:
            checkpoint = self._build_checkpoint(
                generator={
                    "kind": "auto",
                    "reason": "+".join(reasons),
                    "runtime_time": now,
                }
            )
        except (StoreCorruption, ValueError) as exc:
            # A corrupt projection cache must not prevent the domain commit (or
            # recovery's gate close) from committing.  No checkpoint is written
            # in that case; recovery will audit and rebuild from the chain.
            self._last_auto_checkpoint_error = f"{type(exc).__name__}: {exc}"
            return None
        self._insert_checkpoint(checkpoint)
        self._last_auto_checkpoint_error = None
        return now

    def _prune_auto_checkpoints(self) -> int:
        """Delete automatic checkpoints beyond the configured retention."""

        retention = self._checkpoint_retention
        try:
            auto_rows = self._conn.execute(
                """
                SELECT rowid FROM store_checkpoints
                WHERE json_extract(state_json, '$.generator.kind') = 'auto'
                ORDER BY rowid DESC
                """
            ).fetchall()
            doomed = [int(row[0]) for row in auto_rows[retention:]]
        except sqlite3.Error:
            # Fallback for builds without JSON1 / unreadable rows: parse in
            # Python and preserve rows that cannot be classified for audit.
            rows = self._conn.execute(
                "SELECT rowid, state_json FROM store_checkpoints ORDER BY rowid DESC"
            ).fetchall()
            kept_auto = 0
            doomed = []
            for row in rows:
                try:
                    state = json.loads(row[1])
                except (TypeError, ValueError):
                    continue
                generator = state.get("generator") if isinstance(state, dict) else None
                kind = generator.get("kind") if isinstance(generator, dict) else None
                if kind != "auto":
                    continue
                kept_auto += 1
                if kept_auto > retention:
                    doomed.append(int(row[0]))
        for rowid in doomed:
            self._conn.execute(
                "DELETE FROM store_checkpoints WHERE rowid = ?", (rowid,)
            )
        return len(doomed)

    def _rollback_quietly(self) -> None:
        try:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass

    def get(self, table: str, id: str) -> dict[str, Any] | None:
        with self._lock:
            self._require_open()
            _require_table(table)
            _require_id(id)
            return _read_row(self._conn, table, id)

    def items(self, table: str) -> list[dict[str, Any]]:
        with self._lock:
            self._require_open()
            _require_table(table)
            return _read_rows(self._conn, table)

    def table(
        self, table: str, id: str | None = None
    ) -> list[dict[str, Any]] | dict[str, Any] | None:
        """List a projection table, or fetch one row when ``id`` is given."""

        if id is None:
            return self.items(table)
        return self.get(table, id)

    def transact(
        self,
        key: str,
        request: dict[str, Any],
        decide: Callable[
            [_TransactionView], tuple[list[dict[str, Any]], Any]
        ],
        *,
        checkpoint: bool = True,
        persist_noop: bool = True,
    ) -> Any:
        """Run one idempotent command and atomically commit its events/result.

        With automatic checkpoints configured, a due checkpoint is inserted
        inside this same transaction before ``COMMIT``.  Passing
        ``checkpoint=False`` suppresses that automatic checkpoint for this one
        command (used by recovery to audit the checkpoint that existed before
        the gate-close transaction); explicit/manual checkpointing is
        unaffected.

        Passing ``persist_noop=False`` is reserved for internal read-only
        validation commands: when ``decide`` returns no events, the transaction
        finishes without writing an event or command receipt.  Any events
        returned by ``decide`` still commit atomically with their receipt and
        normal checkpoint handling.
        """

        if not isinstance(key, str) or not key:
            raise ValueError("command key must be a non-empty string")
        if not isinstance(request, dict):
            raise ValueError("command request must be a dict")
        if not callable(decide):
            raise TypeError("decide must be callable")
        if not isinstance(checkpoint, bool):
            raise TypeError("checkpoint must be a bool")
        if not isinstance(persist_noop, bool):
            raise TypeError("persist_noop must be a bool")
        request_json = _canonical_json(request)
        request_digest = _sha256_text(request_json)

        with self._lock:
            self._require_open()
            if self._in_transaction:
                raise StoreError("nested transact() is not allowed")
            self._conn.execute("BEGIN IMMEDIATE")
            self._in_transaction = True
            try:
                receipt = self._conn.execute(
                    """
                    SELECT request_digest, result_json
                    FROM command_receipts
                    WHERE key = ?
                    """,
                    (key,),
                ).fetchone()
                if receipt is not None:
                    if receipt["request_digest"] != request_digest:
                        raise IdempotencyConflict(
                            f"command key {key!r} was already used with a different request"
                        )
                    result = _loads_json(
                        receipt["result_json"], f"receipt {key!r} result"
                    )
                    self._conn.execute("COMMIT")
                    return result

                tx = _TransactionView(self._conn, self.path)
                try:
                    decision = decide(tx)
                finally:
                    tx._active = False
                if not isinstance(decision, (tuple, list)) or len(decision) != 2:
                    raise ValueError("decide must return (events, result)")
                raw_events, raw_result = decision
                if not isinstance(raw_events, list):
                    raise ValueError("decide events must be a list")
                result_json = _canonical_json(raw_result)
                result = json.loads(result_json)

                if not raw_events and not persist_noop:
                    self._conn.execute("COMMIT")
                    return result
                if not raw_events:
                    raw_events = [
                        {
                            "type": EMPTY_COMMAND_EVENT_TYPE,
                            "source": "store",
                            "subject": {},
                            "data": {
                                "key": key,
                                "request_digest": request_digest,
                            },
                            "changes": [],
                        }
                    ]
                normalized_events = [
                    _normalize_event_input(raw_event, index)
                    for index, raw_event in enumerate(raw_events)
                ]

                last_seq, prev_digest = _read_cursor(self._conn)
                recorded_at = _utc_now()
                prepared: list[
                    tuple[dict[str, Any], dict[str, Any], str, str, bool]
                ] = []
                for index, event in enumerate(normalized_events):
                    seq = last_seq + 1
                    is_last = index == len(normalized_events) - 1
                    event_id = event["event_id"]
                    if event_id is None:
                        event_id = "evt_" + _sha256_json(
                            {
                                "seq": seq,
                                "position": index,
                                "command_key": key,
                                "request_digest": request_digest,
                                "event": {
                                    key: value
                                    for key, value in event.items()
                                    if key != "event_id"
                                },
                            }
                        )
                    envelope = _event_envelope(
                        seq=seq,
                        event_id=event_id,
                        source=event["source"],
                        event_type=event["type"],
                        subject=event["subject"],
                        data=event["data"],
                        changes=event["changes"],
                        command_key=key,
                        request_digest=request_digest,
                        recorded_at=recorded_at,
                        prev_digest=prev_digest,
                        extras=event["extras"],
                        receipt_result=result if is_last else None,
                    )
                    digest = _sha256_json(envelope)
                    prepared.append(
                        (event, envelope, digest, result_json if is_last else None, is_last)
                    )
                    prev_digest = digest
                    last_seq = seq

                for event, envelope, digest, receipt_json, _is_last in prepared:
                    self._conn.execute(
                        """
                        INSERT INTO events (
                            seq, schema_version, event_id, source, type, subject,
                            data, changes, command_key, request_digest,
                            receipt_result, recorded_at, prev_digest, digest,
                            extras_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            envelope["seq"],
                            envelope["schema_version"],
                            envelope["event_id"],
                            envelope["source"],
                            envelope["type"],
                            _canonical_json(envelope["subject"]),
                            _canonical_json(envelope["data"]),
                            _canonical_json(envelope["changes"]),
                            key,
                            request_digest,
                            receipt_json,
                            envelope["recorded_at"],
                            envelope["prev_digest"],
                            digest,
                            _canonical_json(event["extras"]),
                        ),
                    )
                    for change in event["changes"]:
                        _apply_change(self._conn, change)

                self._conn.execute(
                    """
                    INSERT INTO command_receipts (
                        key, request_digest, result_json, accepted_seq,
                        accepted_digest, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        key,
                        request_digest,
                        result_json,
                        last_seq,
                        prev_digest,
                        recorded_at,
                    ),
                )
                checkpoint_time = (
                    self._maybe_auto_checkpoint(
                        [event["type"] for event in normalized_events]
                    )
                    if checkpoint
                    else None
                )
                self._conn.execute("COMMIT")
                if checkpoint_time is not None:
                    self._last_checkpoint_at = checkpoint_time
                return result
            except Exception:
                self._rollback_quietly()
                raise
            finally:
                self._in_transaction = False

    def events(self) -> list[dict[str, Any]]:
        with self._lock:
            self._require_open()
            events, _receipts = _verify_chain(self._conn)
            return events

    def cursor(self) -> tuple[int, str]:
        with self._lock:
            self._require_open()
            return _read_cursor(self._conn)

    def is_pristine(self) -> bool:
        """Return True only for an empty ledger with no cached state at all.

        Runtime gate initialization uses this to decide that a database is a
        brand-new store.  A zero-event file that already contains projection,
        receipt, or checkpoint rows is *not* pristine: it is treated like a
        reopened store whose dispatch gate must stay closed until recovery
        rebuilds the caches from the event chain.
        """

        with self._lock:
            self._require_open()
            if self._conn.execute("SELECT 1 FROM events LIMIT 1").fetchone() is not None:
                return False
            for table in ALLOWED_TABLES:
                if (
                    self._conn.execute(
                        f'SELECT 1 FROM "{table}" LIMIT 1'
                    ).fetchone()
                    is not None
                ):
                    return False
            for table in ("command_receipts", "store_checkpoints"):
                if (
                    self._conn.execute(
                        f"SELECT 1 FROM {table} LIMIT 1"
                    ).fetchone()
                    is not None
                ):
                    return False
            return True

    def has_receipt(self, key: str) -> bool:
        """Return whether ``key`` already has an accepted command receipt.

        This is a read-only lookup of the receipt cache.  Runtime preflight
        hooks use it to skip side-effect-free evidence checks when the main
        command can only replay its stored result.  ``transact`` remains
        authoritative for request-digest checks and receipt decoding.
        """

        if not isinstance(key, str) or not key:
            raise ValueError("command key must be a non-empty string")
        with self._lock:
            self._require_open()
            row = self._conn.execute(
                "SELECT 1 FROM command_receipts WHERE key = ?", (key,)
            ).fetchone()
            return row is not None

    def has_snapshot_marker(self) -> bool:
        """Return whether this database file carries the snapshot marker."""

        with self._lock:
            self._require_open()
            marker = self._conn.execute("PRAGMA application_id").fetchone()[0]
            return int(marker) == SNAPSHOT_APPLICATION_ID

    def _build_checkpoint(
        self, generator: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        seq, digest = _read_cursor(self._conn)
        tables = {table: _read_rows(self._conn, table) for table in ALLOWED_TABLES}
        receipt_rows = self._conn.execute(
            """
            SELECT key, request_digest, result_json, accepted_seq,
                   accepted_digest, created_at
            FROM command_receipts
            ORDER BY key ASC
            """
        ).fetchall()
        receipts = [
            {
                "key": row["key"],
                "request_digest": row["request_digest"],
                "result": _loads_json(
                    row["result_json"], f"receipt {row['key']!r} result"
                ),
                "accepted_seq": row["accepted_seq"],
                "accepted_digest": row["accepted_digest"],
                "created_at": row["created_at"],
            }
            for row in receipt_rows
        ]
        state = {
            "cursor": {"seq": seq, "digest": digest},
            "tables": tables,
            "receipts": receipts,
            # Optional metadata used for retention and heartbeat baselines.
            # Readers of pre-existing checkpoints must tolerate its absence.
            "generator": (
                dict(generator)
                if generator is not None
                else {"kind": "manual", "reason": "manual", "runtime_time": None}
            ),
        }
        state_json = _canonical_json(state)
        state_digest = _sha256_text(state_json)
        payload = {
            "checkpoint_id": f"ckpt_{uuid.uuid4().hex}",
            "schema_version": SCHEMA_VERSION,
            "seq": seq,
            "digest": digest,
            "created_at": _utc_now(),
            "state_digest": state_digest,
            "state": state,
        }
        checksum = _sha256_json(payload)
        return {**payload, "checksum": checksum}

    def _insert_checkpoint(self, checkpoint: dict[str, Any]) -> None:
        self._conn.execute(
            """
            INSERT INTO store_checkpoints (
                checkpoint_id, schema_version, seq, digest, created_at,
                state_json, state_digest, checksum
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                checkpoint["checkpoint_id"],
                checkpoint["schema_version"],
                checkpoint["seq"],
                checkpoint["digest"],
                checkpoint["created_at"],
                _canonical_json(checkpoint["state"]),
                checkpoint["state_digest"],
                checkpoint["checksum"],
            ),
        )
        self._prune_auto_checkpoints()

    def checkpoint(self) -> dict[str, Any]:
        """Persist a checksummed cache of projections, receipts, and cursor."""

        with self._lock:
            self._require_open()
            self._require_idle("checkpoint")
            self._conn.execute("BEGIN IMMEDIATE")
            self._in_transaction = True
            try:
                now_value = self._safe_checkpoint_now()
                checkpoint = self._build_checkpoint(
                    generator={
                        "kind": "manual",
                        "reason": "manual",
                        "runtime_time": now_value,
                    }
                )
                self._insert_checkpoint(checkpoint)
                self._conn.execute("COMMIT")
                if now_value is not None:
                    self._last_checkpoint_at = now_value
                return checkpoint
            except Exception:
                self._rollback_quietly()
                raise
            finally:
                self._in_transaction = False

    def rebuild(self) -> dict[str, Any]:
        """Verify the event chain, then transactionally restore every cache."""

        with self._lock:
            self._require_open()
            self._require_idle("rebuild")
            self._conn.execute("BEGIN IMMEDIATE")
            self._in_transaction = True
            try:
                events, receipts = _verify_chain(self._conn)
                for table in ALLOWED_TABLES:
                    self._conn.execute(f'DELETE FROM "{table}"')
                self._conn.execute("DELETE FROM command_receipts")
                self._conn.execute("DELETE FROM store_checkpoints")

                for event in events:
                    for change in event["changes"]:
                        _apply_change(self._conn, change)
                for receipt in receipts:
                    self._conn.execute(
                        """
                        INSERT INTO command_receipts (
                            key, request_digest, result_json, accepted_seq,
                            accepted_digest, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            receipt["key"],
                            receipt["request_digest"],
                            receipt["result_json"],
                            receipt["accepted_seq"],
                            receipt["accepted_digest"],
                            receipt["created_at"],
                        ),
                    )

                now_value = self._safe_checkpoint_now()
                checkpoint = self._build_checkpoint(
                    generator={
                        "kind": "rebuild",
                        "reason": "event_chain_rebuild",
                        "runtime_time": now_value,
                    }
                )
                self._insert_checkpoint(checkpoint)
                self._conn.execute("COMMIT")
                if now_value is not None:
                    self._last_checkpoint_at = now_value
                return checkpoint
            except Exception:
                self._rollback_quietly()
                raise
            finally:
                self._in_transaction = False

    def _compare_caches_with(
        self,
        events: list[dict[str, Any]],
        receipts: list[dict[str, Any]],
    ) -> tuple[bool, str | None]:
        """Return whether persisted projections/receipts match the ledger."""

        try:
            persisted_tables = {
                table: _read_rows(self._conn, table) for table in ALLOWED_TABLES
            }
        except (StoreCorruption, ValueError) as exc:
            return False, f"projection cache unreadable: {exc}"
        expected_tables = _replay_event_tables(events)
        mismatched = [
            table
            for table in ALLOWED_TABLES
            if _canonical_json(persisted_tables[table])
            != _canonical_json(expected_tables[table])
        ]
        if mismatched:
            return False, "projection cache mismatch: " + ",".join(mismatched)
        try:
            rows = self._conn.execute(
                """
                SELECT key, request_digest, result_json, accepted_seq,
                       accepted_digest, created_at
                FROM command_receipts
                ORDER BY key ASC
                """
            ).fetchall()
            persisted_receipts = [
                {
                    "key": row["key"],
                    "request_digest": row["request_digest"],
                    "result": _loads_json(
                        row["result_json"], f"receipt {row['key']!r} result"
                    ),
                    "accepted_seq": row["accepted_seq"],
                    "accepted_digest": row["accepted_digest"],
                    "created_at": row["created_at"],
                }
                for row in rows
            ]
        except (StoreCorruption, ValueError) as exc:
            return False, f"receipt cache unreadable: {exc}"
        if _canonical_json(persisted_receipts) != _canonical_json(
            _checkpoint_receipt_view(receipts)
        ):
            return False, "receipt cache mismatch"
        return True, None

    def _checkpoint_row_invalid_reason(
        self,
        row: sqlite3.Row,
        events: list[dict[str, Any]],
        receipts: list[dict[str, Any]],
        chain_ok: bool,
    ) -> str | None:
        """Validate one stored checkpoint row against checksums and the chain."""

        checkpoint_id = row["checkpoint_id"]
        schema_version = row["schema_version"]
        seq = row["seq"]
        digest = row["digest"]
        created_at = row["created_at"]
        state_digest = row["state_digest"]
        checksum = row["checksum"]
        if not isinstance(checkpoint_id, str) or not checkpoint_id:
            return "invalid_checkpoint_id"
        if schema_version != SCHEMA_VERSION:
            return "unsupported_schema_version"
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
            return "invalid_cursor"
        if not _is_hex_digest(digest):
            return "invalid_cursor"
        if not isinstance(created_at, str) or not created_at:
            return "invalid_created_at"
        if not _is_hex_digest(state_digest):
            return "invalid_state_digest"
        if not _is_hex_digest(checksum):
            return "invalid_checksum"
        try:
            state = _loads_json_object(
                row["state_json"], f"checkpoint {checkpoint_id} state"
            )
            state_canonical = _canonical_json(state)
        except (StoreCorruption, ValueError):
            return "invalid_state_json"
        if _sha256_text(state_canonical) != state_digest:
            return "state_digest_mismatch"
        payload = {
            "checkpoint_id": checkpoint_id,
            "schema_version": schema_version,
            "seq": seq,
            "digest": digest,
            "created_at": created_at,
            "state_digest": state_digest,
            "state": state,
        }
        try:
            if _sha256_json(payload) != checksum:
                return "checksum_mismatch"
        except ValueError:
            return "invalid_state_json"
        cursor = state.get("cursor")
        if (
            not isinstance(cursor, dict)
            or cursor.get("seq") != seq
            or cursor.get("digest") != digest
        ):
            return "cursor_mismatch"
        tables = state.get("tables")
        if not isinstance(tables, dict) or set(tables) != set(ALLOWED_TABLES):
            return "tables_mismatch"
        state_receipts = state.get("receipts")
        if not isinstance(state_receipts, list) or any(
            not isinstance(item, dict) for item in state_receipts
        ):
            return "receipts_mismatch"
        if not chain_ok:
            return "event_chain_corrupt"
        current_seq = events[-1]["seq"] if events else 0
        if seq > current_seq:
            return "cursor_ahead"
        digests = {event["seq"]: event["digest"] for event in events}
        expected_digest = GENESIS_DIGEST if seq == 0 else digests.get(seq)
        if expected_digest is None or digest != expected_digest:
            return "cursor_not_in_chain"
        expected_tables = _replay_event_tables(events, upto_seq=seq)
        expected_receipts = _checkpoint_receipt_view(receipts, upto_seq=seq)
        try:
            if _canonical_json(tables) != _canonical_json(expected_tables):
                return "state_tables_mismatch"
            if _canonical_json(state_receipts) != _canonical_json(expected_receipts):
                return "state_receipts_mismatch"
        except ValueError:
            return "invalid_state_json"
        return None

    def inspect_latest_checkpoint(self) -> dict[str, Any]:
        """Validate the most recently inserted checkpoint and the live caches.

        Returns a JSON-serializable report:

        ``status``
            ``"valid"``, ``"invalid"``, or ``"missing"``.
        ``reason``
            ``None`` when valid, a stable reason code otherwise (for example
            ``"checksum_mismatch"``, ``"state_tables_mismatch"``,
            ``"state_receipts_mismatch"``, ``"cursor_ahead"``,
            ``"event_chain_corrupt"``, or ``"no_checkpoint"``).
        ``checkpoint_id`` / ``seq`` / ``digest`` / ``schema_version``
            Stored identity/cursor of the latest checkpoint, if any.
        ``count``
            Number of stored checkpoint rows.
        ``event_chain_valid``
            Whether the full event digest chain verifies.
        ``cache_matches_ledger`` / ``cache_reason``
            Whether the persisted projection and receipt caches equal the state
            derived from the validated event chain, and a reason when they do
            not.  Corruption in a cache is reported here without raising.

        This method is read-only and may be called inside an active
        transaction (on the same thread), for example from a gate-release
        decision.  A missing checkpoint is reported as ``"missing"`` rather
        than raised: recovery may rebuild from the event chain.
        """

        with self._lock:
            self._require_open()
            try:
                row = self._conn.execute(
                    """
                    SELECT checkpoint_id, schema_version, seq, digest,
                           created_at, state_json, state_digest, checksum
                    FROM store_checkpoints
                    ORDER BY rowid DESC
                    LIMIT 1
                    """
                ).fetchone()
                count = int(
                    self._conn.execute(
                        "SELECT COUNT(*) FROM store_checkpoints"
                    ).fetchone()[0]
                )
            except sqlite3.Error as exc:
                return {
                    "status": "invalid",
                    "reason": f"checkpoint table unreadable: {exc}",
                    "checkpoint_id": None,
                    "seq": None,
                    "digest": None,
                    "schema_version": None,
                    "count": 0,
                    "event_chain_valid": False,
                    "cache_matches_ledger": False,
                    "cache_reason": "checkpoint table unreadable",
                    "last_auto_checkpoint_error": self._last_auto_checkpoint_error,
                }
            try:
                events, receipts = _verify_chain(self._conn)
                chain_ok = True
            except StoreCorruption:
                events, receipts = [], []
                chain_ok = False
            if chain_ok:
                cache_ok, cache_reason = self._compare_caches_with(events, receipts)
            else:
                cache_ok, cache_reason = False, "event chain cannot be verified"
            result: dict[str, Any] = {
                "status": "missing",
                "reason": "no_checkpoint",
                "checkpoint_id": None,
                "seq": None,
                "digest": None,
                "schema_version": None,
                "count": count,
                "event_chain_valid": chain_ok,
                "cache_matches_ledger": bool(cache_ok),
                "cache_reason": cache_reason,
                "last_auto_checkpoint_error": self._last_auto_checkpoint_error,
            }
            if row is None:
                if not chain_ok:
                    result["status"] = "invalid"
                    result["reason"] = "event_chain_corrupt"
                return result
            result.update(
                {
                    "checkpoint_id": row["checkpoint_id"],
                    "seq": row["seq"],
                    "digest": row["digest"],
                    "schema_version": row["schema_version"],
                }
            )
            reason = self._checkpoint_row_invalid_reason(
                row, events, receipts, chain_ok
            )
            result["status"] = "valid" if reason is None else "invalid"
            result["reason"] = reason
            return result

    def check_cutover_caches(self) -> tuple[bool, str | None]:
        """Verify the event chain and caches, including under an existing write lock."""
        with self._lock:
            self._require_open()
            if self._in_transaction:
                events, receipts = _verify_chain(self._conn)
                return self._compare_caches_with(events, receipts)
            snapshot = self.read_consistent_state()
            return snapshot["cache_matches_ledger"], snapshot["cache_reason"]

    def read_consistent_state(self) -> dict[str, Any]:
        """Return a consistent, ledger-derived view for RESUME rendering.

        Runs one SQLite read transaction: validates the full event digest
        chain, replays ``events.changes`` into projection tables in memory,
        and compares the persisted projection/receipt caches with that replay.
        The returned ``tables`` always come from the validated event chain, so
        a corrupt cache cannot change the rendered resume; ``cache_matches_ledger``
        reports whether the persisted caches need a ``rebuild()``/``recover()``.

        Returns ``{"cursor": {"seq", "digest"}, "tables": {table: [rows]},
        "cache_matches_ledger": bool, "cache_reason": str|None,
        "checkpoint_status": "valid"|"invalid"|"missing",
        "checkpoint_reason": str|None, "checkpoint_id": str|None,
        "event_count": int, "receipt_count": int}``.  Raises
        :class:`StoreCorruption` when the event chain itself does not verify
        and :class:`StoreError` when called inside an active transaction.
        """

        with self._lock:
            self._require_open()
            self._require_idle("read_consistent_state")
            self._conn.execute("BEGIN")
            self._in_transaction = True
            try:
                events, receipts = _verify_chain(self._conn)
                tables = _replay_event_tables(events)
                cache_ok, cache_reason = self._compare_caches_with(events, receipts)
                row = self._conn.execute(
                    """
                    SELECT checkpoint_id, schema_version, seq, digest,
                           created_at, state_json, state_digest, checksum
                    FROM store_checkpoints
                    ORDER BY rowid DESC
                    LIMIT 1
                    """
                ).fetchone()
                if row is None:
                    checkpoint_status = "missing"
                    checkpoint_reason = "no_checkpoint"
                    checkpoint_id = None
                else:
                    checkpoint_reason = self._checkpoint_row_invalid_reason(
                        row, events, receipts, True
                    )
                    checkpoint_status = (
                        "valid" if checkpoint_reason is None else "invalid"
                    )
                    checkpoint_id = row["checkpoint_id"]
                seq, digest = _read_cursor(self._conn)
                self._conn.execute("COMMIT")
            except Exception:
                self._rollback_quietly()
                raise
            finally:
                self._in_transaction = False
            return {
                "cursor": {"seq": seq, "digest": digest},
                "tables": tables,
                "cache_matches_ledger": bool(cache_ok),
                "cache_reason": cache_reason,
                "checkpoint_status": checkpoint_status,
                "checkpoint_reason": checkpoint_reason,
                "checkpoint_id": checkpoint_id,
                "event_count": len(events),
                "receipt_count": len(receipts),
            }

    def backup(self, path: str | os.PathLike[str]) -> tuple[int, str]:
        """Write a standalone SQLite backup and return the snapshot's cursor."""

        raw_target = os.fspath(path)
        if not isinstance(raw_target, str) or not raw_target:
            raise ValueError("backup path must be a non-empty filesystem path")
        target = Path(raw_target)
        if not self._is_memory and target.resolve() == Path(self.path).resolve():
            raise ValueError("backup path must differ from the live database")
        if raw_target == ":memory:" or (target.exists() and target.is_dir()):
            raise ValueError("backup path must name a database file")

        with self._lock:
            self._require_open()
            self._require_idle("backup")
            target.parent.mkdir(parents=True, exist_ok=True)
            destination = sqlite3.connect(
                raw_target,
                timeout=5.0,
                isolation_level=None,
            )
            try:
                destination.row_factory = sqlite3.Row
                destination.execute("PRAGMA busy_timeout = 5000")
                destination.execute("PRAGMA journal_mode = DELETE")
                self._conn.backup(destination)
                # Keep the backup as one rollback-journal file with no WAL
                # sidecar dependency. The cursor is read from the snapshot.
                destination.execute("PRAGMA journal_mode = DELETE")
                integrity = [
                    row[0] for row in destination.execute("PRAGMA integrity_check")
                ]
                if integrity != ["ok"]:
                    raise StoreCorruption(
                        f"backup integrity check failed: {integrity!r}"
                    )
                _verify_chain(destination)
                destination.execute(
                    f"PRAGMA application_id = {SNAPSHOT_APPLICATION_ID}"
                )
                return _read_cursor(destination)
            finally:
                destination.close()

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            if self._in_transaction:
                raise StoreError("cannot close store inside an active transaction")
            self._conn.close()
            self._closed = True

    def __enter__(self) -> "Store":
        self._require_open()
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()


__all__ = [
    "ALLOWED_TABLES",
    "DEFAULT_CHECKPOINT_RETENTION",
    "DEFAULT_SIGNIFICANT_EVENT_TYPES",
    "GENESIS_DIGEST",
    "IdempotencyConflict",
    "SCHEMA_SQL",
    "SCHEMA_STATEMENTS",
    "SCHEMA_VERSION",
    "SNAPSHOT_APPLICATION_ID",
    "Store",
    "StoreCorruption",
    "StoreError",
    "TABLES",
]
