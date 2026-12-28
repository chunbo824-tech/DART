"""SQLite-backed, isolated test host for the controlled DSH handoff protocol.

This module is deliberately *not* a DSH desktop integration.  It implements
``dart_core.d_dsh.DSHHostProtocol`` against a caller-supplied temporary SQLite
file so H2/H3 can be exercised with synthetic data: one handoff id maps to at
most one queue receipt, conversation and received body.  Every mutating call
uses an immediate SQLite transaction, and every query reads the same durable
rows after a reopen.  A lost response can therefore be reconciled without
creating a second conversation.

The ``visible=True`` and ``armed=True`` fields describe only this isolated
record.  They do not prove a real visible DSH window, a real armed account, or
any real desktop delivery.  No desktop, browser, network, user profile, quota
or DSH process API is imported or called here.  Only use a fresh path under a
temporary directory, never the real runtime ledger or user configuration.
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

__all__ = [
    "IsolatedHostError",
    "IsolatedDSHHost",
    "SQLiteDSHHost",
]


_SCHEMA_VERSION = 1
_META = "isolated_host_meta"
_ENQUEUE = "isolated_host_enqueue"
_CONVERSATIONS = "isolated_host_conversations"
_INBOX = "isolated_host_inbox"
_EVENTS = "isolated_host_events"

_SCHEMA = (
    f"CREATE TABLE IF NOT EXISTS {_META} ("
    "key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    f"CREATE TABLE IF NOT EXISTS {_ENQUEUE} ("
    "handoff_id TEXT PRIMARY KEY, "
    "receipt_id TEXT NOT NULL UNIQUE, "
    "package_digest TEXT NOT NULL, "
    "target_session_id TEXT NOT NULL, "
    "accepted INTEGER NOT NULL CHECK (accepted = 1), "
    "enqueued_at REAL NOT NULL)",
    f"CREATE TABLE IF NOT EXISTS {_CONVERSATIONS} ("
    "handoff_id TEXT PRIMARY KEY, "
    "receipt_id TEXT NOT NULL UNIQUE, "
    "package_digest TEXT NOT NULL, "
    "package_text TEXT NOT NULL, "
    "thread_id TEXT NOT NULL UNIQUE, "
    "project_id TEXT NOT NULL, "
    "cwd TEXT NOT NULL, "
    "visible INTEGER NOT NULL CHECK (visible = 1), "
    "created_at REAL NOT NULL, "
    f"FOREIGN KEY (handoff_id) REFERENCES {_ENQUEUE}(handoff_id))",
    f"CREATE TABLE IF NOT EXISTS {_INBOX} ("
    "handoff_id TEXT PRIMARY KEY, "
    "receipt_id TEXT NOT NULL UNIQUE, "
    "thread_id TEXT NOT NULL, "
    "package_digest TEXT NOT NULL, "
    "package_text TEXT NOT NULL, "
    "package_text_sha256 TEXT NOT NULL, "
    "received INTEGER NOT NULL CHECK (received = 1), "
    "received_at REAL NOT NULL, "
    f"FOREIGN KEY (handoff_id) REFERENCES {_CONVERSATIONS}(handoff_id))",
    f"CREATE TABLE IF NOT EXISTS {_EVENTS} ("
    "seq INTEGER PRIMARY KEY AUTOINCREMENT, "
    "kind TEXT NOT NULL, "
    "handoff_id TEXT NOT NULL, "
    "at REAL NOT NULL, "
    "detail TEXT NOT NULL)",
)


class IsolatedHostError(ValueError):
    """A durable isolated-host operation was refused.

    ``reason`` is stable and machine-readable: for example ``target_mismatch``,
    ``cwd_mismatch``, ``project_mismatch``, ``receipt_conflict`` or
    ``receipt_lost`` (an injected post-commit lost response).
    """

    def __init__(
        self,
        message: str,
        *,
        reason: str = "isolated_host_rejected",
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.details = dict(details) if details is not None else None


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise IsolatedHostError(
            f"{name} must be a non-empty string", reason="invalid_argument"
        )
    return value


def _normal_path(value: str) -> str:
    return str(value).replace("\\", "/").rstrip("/").casefold()


def _generation(value: Any, name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise IsolatedHostError(f"{name} must be an integer or None", reason="invalid_argument")
    return value


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _queue_receipt(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "receipt_id": row["receipt_id"],
        "handoff_id": row["handoff_id"],
        "package_digest": row["package_digest"],
        "target_session_id": row["target_session_id"],
        "accepted": bool(row["accepted"]),
        "enqueued_at": float(row["enqueued_at"]),
        "isolated": True,
    }


def _conversation_receipt(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "receipt_id": row["receipt_id"],
        "handoff_id": row["handoff_id"],
        "package_digest": row["package_digest"],
        "created": True,
        "thread_id": row["thread_id"],
        "project_id": row["project_id"],
        "cwd": row["cwd"],
        "visible": bool(row["visible"]),
        "created_at": float(row["created_at"]),
        "isolated": True,
    }


def _inbox_receipt(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "receipt_id": row["receipt_id"],
        "handoff_id": row["handoff_id"],
        "thread_id": row["thread_id"],
        "package_digest": row["package_digest"],
        "received": bool(row["received"]),
        "received_at": float(row["received_at"]),
        "package_text_sha256": row["package_text_sha256"],
        "isolated": True,
    }


class IsolatedDSHHost:
    """A durable, synthetic host implementing ``DSHHostProtocol``.

    Example (all data must be temporary synthetic test data)::

        host = IsolatedDSHHost(
            Path(tmp) / "isolated-host.sqlite3",
            workspace=str(workspace),
            target_session_id="session-1",
            project_id="project-1",
            clock=clock,
        )

    The target/workspace/project binding is persisted in the database.  A
    reopen with a different target, workspace or explicit project is refused,
    and a send for any other target or cwd is refused before any row changes.
    Reusing a handoff id with different payload is a ``receipt_conflict``.
    ``same_key_idempotent`` is therefore True for retries and crash replay.
    """

    same_key_idempotent = True
    isolated = True

    def __init__(
        self,
        path: str | Path,
        clock: Callable[[], float] | None = None,
        *,
        workspace: str,
        target_session_id: str,
        project_id: str | None = None,
        auto_generation: int | None = None,
        armed: bool | None = None,
        timeout: float = 30.0,
    ) -> None:
        if path is None:
            raise IsolatedHostError("a temporary SQLite path is required", reason="invalid_argument")
        raw_path = str(path)
        if not raw_path.strip() or raw_path == ":memory:" or raw_path.startswith("file:"):
            raise IsolatedHostError(
                "an isolated host needs a file path, not memory or a URI",
                reason="invalid_argument",
            )
        if clock is not None and not callable(clock):
            raise IsolatedHostError("clock must be callable or None", reason="invalid_argument")
        workspace = _text(workspace, "workspace")
        target_session_id = _text(target_session_id, "target_session_id")
        if project_id is not None:
            project_id = _text(project_id, "project_id")
        auto_generation = _generation(auto_generation, "auto_generation")
        if armed is not None and not isinstance(armed, bool):
            raise IsolatedHostError("armed must be a boolean or None", reason="invalid_argument")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            raise IsolatedHostError("timeout must be a positive finite number", reason="invalid_argument")
        timeout = float(timeout)
        if not math.isfinite(timeout) or timeout <= 0:
            raise IsolatedHostError("timeout must be a positive finite number", reason="invalid_argument")

        target = Path(path).expanduser().resolve()
        if target.exists() and target.is_dir():
            raise IsolatedHostError("isolated host path is a directory", reason="invalid_argument")
        target.parent.mkdir(parents=True, exist_ok=True)

        self._path = str(target)
        self._clock = clock if clock is not None else time.time
        self._timeout = timeout
        self._target_session_id = target_session_id
        self._workspace = workspace
        self._workspace_key = _normal_path(workspace)
        self._fault_lock = threading.Lock()
        self.fail_enqueue_after_commit = False
        self.fail_create_after_commit = False
        self.fail_notify_after_commit = False
        # In-process counters mirror the convenience surface of the fake host.
        # Durable evidence is always read from events() instead.
        self.counts = {"enqueue": 0, "create": 0, "notify": 0}

        self._initialise(
            workspace=workspace,
            target_session_id=target_session_id,
            project_id=project_id,
            auto_generation=auto_generation,
            armed=armed,
        )
        self.host_id = str(self._meta_get_global("host_id"))

    # ------------------------------------------------------------------
    # SQLite plumbing
    # ------------------------------------------------------------------
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self._path,
            timeout=self._timeout,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout = {int(self._timeout * 1000)}")
        conn.execute("PRAGMA foreign_keys = ON")
        return conn

    @contextmanager
    def _read_connection(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def _write_transaction(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            raise
        finally:
            conn.close()

    def _now(self) -> float:
        try:
            value = float(self._clock())
        except Exception as exc:
            raise IsolatedHostError(
                "clock did not return a finite epoch time", reason="clock_invalid"
            ) from exc
        if not math.isfinite(value):
            raise IsolatedHostError(
                "clock did not return a finite epoch time", reason="clock_invalid"
            )
        return value

    @staticmethod
    def _read_meta(conn: sqlite3.Connection) -> dict[str, Any]:
        rows = conn.execute(f"SELECT key, value FROM {_META}").fetchall()
        result: dict[str, Any] = {}
        try:
            for row in rows:
                result[str(row["key"])] = json.loads(row["value"])
        except (TypeError, ValueError) as exc:
            raise IsolatedHostError(
                "isolated host metadata is not valid JSON", reason="metadata_invalid"
            ) from exc
        return result

    @staticmethod
    def _set_meta(conn: sqlite3.Connection, key: str, value: Any) -> None:
        conn.execute(
            f"INSERT INTO {_META}(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, _json(value)),
        )

    def _meta_get_global(self, key: str) -> Any:
        with self._read_connection() as conn:
            return self._read_meta(conn).get(key)

    def _binding_meta(self, conn: sqlite3.Connection) -> dict[str, Any]:
        meta = self._read_meta(conn)
        if (
            meta.get("target_session_id") != self._target_session_id
            or _normal_path(str(meta.get("workspace"))) != self._workspace_key
        ):
            raise IsolatedHostError(
                "the isolated host binding changed underneath this instance",
                reason="binding_changed",
            )
        return meta

    def _initialise(
        self,
        *,
        workspace: str,
        target_session_id: str,
        project_id: str | None,
        auto_generation: int | None,
        armed: bool | None,
    ) -> None:
        conn = self._connect()
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("BEGIN IMMEDIATE")
            for statement in _SCHEMA:
                conn.execute(statement)
            meta = self._read_meta(conn)
            if not meta:
                initial = {
                    "schema_version": _SCHEMA_VERSION,
                    "host_id": "isolated-host-" + uuid.uuid4().hex,
                    "target_session_id": target_session_id,
                    "workspace": workspace,
                    "project_id": project_id,
                    "auto_generation": auto_generation,
                    "armed": True if armed is None else armed,
                }
                for key, value in initial.items():
                    self._set_meta(conn, key, value)
            else:
                if meta.get("schema_version") != _SCHEMA_VERSION:
                    raise IsolatedHostError(
                        "unsupported isolated host schema version",
                        reason="schema_version",
                    )
                stored_target = meta.get("target_session_id")
                stored_workspace = meta.get("workspace")
                if not isinstance(stored_target, str) or not isinstance(stored_workspace, str):
                    raise IsolatedHostError(
                        "isolated host metadata is incomplete", reason="metadata_invalid"
                    )
                if stored_target != target_session_id:
                    raise IsolatedHostError(
                        "target_session_id does not match the persisted host binding",
                        reason="target_mismatch",
                    )
                if _normal_path(stored_workspace) != _normal_path(workspace):
                    raise IsolatedHostError(
                        "workspace does not match the persisted host binding",
                        reason="workspace_mismatch",
                    )
                stored_project = meta.get("project_id")
                if project_id is not None:
                    if stored_project is None:
                        self._set_meta(conn, "project_id", project_id)
                    elif stored_project != project_id:
                        raise IsolatedHostError(
                            "project_id does not match the persisted host binding",
                            reason="project_mismatch",
                        )
                if armed is not None:
                    self._set_meta(conn, "armed", armed)
                if auto_generation is not None:
                    self._set_meta(conn, "auto_generation", auto_generation)
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            raise
        finally:
            conn.close()

    def _new_receipt_id(self, kind: str, handoff_id: str) -> str:
        host_id = str(self.host_id) if hasattr(self, "host_id") else self._meta_get_global("host_id")
        token = hashlib.sha256(f"{host_id}:{kind}:{handoff_id}".encode("utf-8")).hexdigest()[:20]
        return f"isolated-{kind}-{token}"

    @staticmethod
    def _record_event(
        conn: sqlite3.Connection,
        kind: str,
        handoff_id: str,
        at: float,
        detail: Mapping[str, Any],
    ) -> None:
        conn.execute(
            f"INSERT INTO {_EVENTS}(kind, handoff_id, at, detail) VALUES(?, ?, ?, ?)",
            (kind, handoff_id, at, _json(dict(detail))),
        )

    def _after_new_row(self, kind: str) -> None:
        """Account for a committed new row and optionally drop its response."""

        flag = {
            "enqueue": "fail_enqueue_after_commit",
            "create": "fail_create_after_commit",
            "notify": "fail_notify_after_commit",
        }[kind]
        lose = False
        with self._fault_lock:
            self.counts[kind] += 1
            if bool(getattr(self, flag)):
                setattr(self, flag, False)
                lose = True
        if lose:
            raise IsolatedHostError(
                f"simulated lost {kind} receipt after durable commit",
                reason="receipt_lost",
            )

    # ------------------------------------------------------------------
    # Persisted readback / configuration
    # ------------------------------------------------------------------
    @property
    def target_session_id(self) -> str:
        return self._target_session_id

    @property
    def workspace(self) -> str:
        return self._workspace

    @property
    def project_id(self) -> str | None:
        value = self._meta_get_global("project_id")
        return str(value) if value is not None else None

    @property
    def armed(self) -> bool:
        return bool(self._meta_get_global("armed"))

    @armed.setter
    def armed(self, value: bool) -> None:
        self.set_armed(value)

    @property
    def auto_generation(self) -> int | None:
        return _generation(self._meta_get_global("auto_generation"), "auto_generation")

    @auto_generation.setter
    def auto_generation(self, value: int | None) -> None:
        self.set_auto_generation(value)

    def set_armed(self, armed: bool) -> bool:
        if not isinstance(armed, bool):
            raise IsolatedHostError("armed must be a boolean", reason="invalid_argument")
        with self._write_transaction() as conn:
            self._binding_meta(conn)
            self._set_meta(conn, "armed", armed)
        return armed

    def set_auto_generation(self, auto_generation: int | None) -> int | None:
        value = _generation(auto_generation, "auto_generation")
        with self._write_transaction() as conn:
            self._binding_meta(conn)
            self._set_meta(conn, "auto_generation", value)
        return value

    def readback(self, handoff_id: str) -> dict[str, Any]:
        """Return fresh, host-owned state backed by the isolated database."""

        _text(handoff_id, "handoff_id")
        with self._read_connection() as conn:
            meta = self._read_meta(conn)
            value: dict[str, Any] = {
                "armed": bool(meta.get("armed")),
                "target_session_id": meta.get("target_session_id"),
                "workspace": meta.get("workspace"),
                "read_at": self._now(),
            }
            if meta.get("auto_generation") is not None:
                value["auto_generation"] = meta.get("auto_generation")
            return value

    # ------------------------------------------------------------------
    # DSHHostProtocol mutations
    # ------------------------------------------------------------------
    def _delivery_meta(self, conn):
        meta = self._binding_meta(conn)
        if meta.get("armed") is not True:
            raise IsolatedHostError("delivery disabled", reason="host_not_armed")
        return meta

    def enqueue(
        self, handoff_id: str, package_digest: str, target_session_id: str
    ) -> dict[str, Any]:
        handoff_id = _text(handoff_id, "handoff_id")
        package_digest = _text(package_digest, "package_digest")
        target_session_id = _text(target_session_id, "target_session_id")
        if target_session_id != self._target_session_id:
            raise IsolatedHostError(
                "enqueue target_session_id does not match this isolated host",
                reason="target_mismatch",
                details={"expected": self._target_session_id, "got": target_session_id},
            )
        inserted = False
        receipt: dict[str, Any]
        with self._write_transaction() as conn:
            self._delivery_meta(conn)
            row = conn.execute(
                f"SELECT * FROM {_ENQUEUE} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if row is not None:
                if (
                    row["package_digest"] != package_digest
                    or row["target_session_id"] != target_session_id
                ):
                    raise IsolatedHostError(
                        "handoff id was reused with a different enqueue payload",
                        reason="receipt_conflict",
                    )
                receipt = _queue_receipt(row)
            else:
                now = self._now()
                receipt_id = self._new_receipt_id("enqueue", handoff_id)
                conn.execute(
                    f"INSERT INTO {_ENQUEUE}"
                    "(handoff_id, receipt_id, package_digest, target_session_id, accepted, enqueued_at) "
                    "VALUES(?, ?, ?, ?, 1, ?)",
                    (handoff_id, receipt_id, package_digest, target_session_id, now),
                )
                self._record_event(
                    conn, "enqueue", handoff_id, now, {"receipt_id": receipt_id}
                )
                row = conn.execute(
                    f"SELECT * FROM {_ENQUEUE} WHERE handoff_id = ?", (handoff_id,)
                ).fetchone()
                receipt = _queue_receipt(row)
                inserted = True
        if inserted:
            self._after_new_row("enqueue")
        return receipt

    def create_conversation(
        self,
        handoff_id: str,
        package_digest: str,
        package_text: str,
        project_id: str,
        cwd: str,
    ) -> dict[str, Any]:
        handoff_id = _text(handoff_id, "handoff_id")
        package_digest = _text(package_digest, "package_digest")
        if not isinstance(package_text, str):
            raise IsolatedHostError("package_text must be a string", reason="invalid_argument")
        project_id = _text(project_id, "project_id")
        cwd = _text(cwd, "cwd")
        if _normal_path(cwd) != self._workspace_key:
            raise IsolatedHostError(
                "conversation cwd does not match this isolated host workspace",
                reason="cwd_mismatch",
                details={"expected": self._workspace, "got": cwd},
            )
        inserted = False
        receipt: dict[str, Any]
        with self._write_transaction() as conn:
            meta = self._delivery_meta(conn)
            queued = conn.execute(
                f"SELECT * FROM {_ENQUEUE} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if queued is None:
                raise IsolatedHostError(
                    "no accepted queue receipt exists for this handoff",
                    reason="queue_missing",
                )
            if queued["package_digest"] != package_digest:
                raise IsolatedHostError(
                    "conversation package digest does not match the queue receipt",
                    reason="digest_mismatch",
                )
            if queued["target_session_id"] != meta.get("target_session_id"):
                raise IsolatedHostError(
                    "queue target does not match the isolated host binding",
                    reason="target_mismatch",
                )
            bound_project = meta.get("project_id")
            if bound_project is not None and bound_project != project_id:
                raise IsolatedHostError(
                    "conversation project_id does not match this isolated host binding",
                    reason="project_mismatch",
                    details={"expected": bound_project, "got": project_id},
                )
            row = conn.execute(
                f"SELECT * FROM {_CONVERSATIONS} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if row is not None:
                if (
                    row["package_digest"] != package_digest
                    or row["package_text"] != package_text
                    or row["project_id"] != project_id
                    or _normal_path(row["cwd"]) != _normal_path(cwd)
                ):
                    raise IsolatedHostError(
                        "handoff id was reused with a different conversation payload",
                        reason="receipt_conflict",
                    )
                receipt = _conversation_receipt(row)
            else:
                if bound_project is None:
                    self._set_meta(conn, "project_id", project_id)
                now = self._now()
                receipt_id = self._new_receipt_id("conversation", handoff_id)
                thread_id = "isolated-thread-" + uuid.uuid4().hex
                conn.execute(
                    f"INSERT INTO {_CONVERSATIONS}"
                    "(handoff_id, receipt_id, package_digest, package_text, thread_id, "
                    "project_id, cwd, visible, created_at) VALUES(?, ?, ?, ?, ?, ?, ?, 1, ?)",
                    (
                        handoff_id,
                        receipt_id,
                        package_digest,
                        package_text,
                        thread_id,
                        project_id,
                        cwd,
                        now,
                    ),
                )
                self._record_event(
                    conn,
                    "conversation_created",
                    handoff_id,
                    now,
                    {"receipt_id": receipt_id, "thread_id": thread_id},
                )
                row = conn.execute(
                    f"SELECT * FROM {_CONVERSATIONS} WHERE handoff_id = ?", (handoff_id,)
                ).fetchone()
                receipt = _conversation_receipt(row)
                inserted = True
        if inserted:
            self._after_new_row("create")
        return dict(receipt, target_session_id=self.target_session_id)

    def new_thread_received(
        self, handoff_id: str, thread_id: str, package_digest: str
    ) -> dict[str, Any]:
        handoff_id = _text(handoff_id, "handoff_id")
        thread_id = _text(thread_id, "thread_id")
        package_digest = _text(package_digest, "package_digest")
        inserted = False
        receipt: dict[str, Any]
        with self._write_transaction() as conn:
            self._delivery_meta(conn)
            conversation = conn.execute(
                f"SELECT * FROM {_CONVERSATIONS} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if conversation is None:
                raise IsolatedHostError(
                    "no isolated conversation exists for this handoff",
                    reason="conversation_missing",
                )
            if conversation["thread_id"] != thread_id:
                raise IsolatedHostError(
                    "new-thread receipt thread does not match the isolated conversation",
                    reason="thread_mismatch",
                )
            if conversation["package_digest"] != package_digest:
                raise IsolatedHostError(
                    "new-thread package digest does not match the isolated conversation",
                    reason="digest_mismatch",
                )
            row = conn.execute(
                f"SELECT * FROM {_INBOX} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if row is not None:
                if (
                    row["thread_id"] != thread_id
                    or row["package_digest"] != package_digest
                ):
                    raise IsolatedHostError(
                        "handoff id was reused with a different inbox payload",
                        reason="receipt_conflict",
                    )
                receipt = _inbox_receipt(row)
            else:
                now = self._now()
                receipt_id = self._new_receipt_id("inbox", handoff_id)
                text = conversation["package_text"]
                text_sha256 = hashlib.sha256(text.encode("utf-8")).hexdigest()
                conn.execute(
                    f"INSERT INTO {_INBOX}"
                    "(handoff_id, receipt_id, thread_id, package_digest, package_text, "
                    "package_text_sha256, received, received_at) VALUES(?, ?, ?, ?, ?, ?, 1, ?)",
                    (
                        handoff_id,
                        receipt_id,
                        thread_id,
                        package_digest,
                        text,
                        text_sha256,
                        now,
                    ),
                )
                self._record_event(
                    conn,
                    "inbox_received",
                    handoff_id,
                    now,
                    {"receipt_id": receipt_id, "thread_id": thread_id},
                )
                row = conn.execute(
                    f"SELECT * FROM {_INBOX} WHERE handoff_id = ?", (handoff_id,)
                ).fetchone()
                receipt = _inbox_receipt(row)
                inserted = True
        if inserted:
            self._after_new_row("notify")
        return receipt

    # ------------------------------------------------------------------
    # Authoritative queries and isolated inspection
    # ------------------------------------------------------------------
    def _query(
        self,
        handoff_id: str,
        table: str,
        builder: Callable[[sqlite3.Row], dict[str, Any]],
    ) -> dict[str, Any]:
        handoff_id = _text(handoff_id, "handoff_id")
        try:
            with self._read_connection() as conn:
                row = conn.execute(
                    f"SELECT * FROM {table} WHERE handoff_id = ?", (handoff_id,)
                ).fetchone()
        except sqlite3.Error:
            return {"outcome": "unknown", "receipt": None}
        if row is None:
            return {"outcome": "not_found", "receipt": None}
        return {"outcome": "found", "receipt": builder(row)}

    def query_enqueue(self, handoff_id: str) -> dict[str, Any]:
        return self._query(handoff_id, _ENQUEUE, _queue_receipt)

    def query_conversation(self, handoff_id: str) -> dict[str, Any]:
        return self._query(handoff_id, _CONVERSATIONS, lambda row: dict(
            _conversation_receipt(row), target_session_id=self.target_session_id))

    def query_new_thread(self, handoff_id: str) -> dict[str, Any]:
        return self._query(handoff_id, _INBOX, _inbox_receipt)

    def read_conversation(self, handoff_id: str) -> dict[str, Any] | None:
        """Return the isolated conversation receipt plus its exact package text."""

        handoff_id = _text(handoff_id, "handoff_id")
        with self._read_connection() as conn:
            row = conn.execute(
                f"SELECT * FROM {_CONVERSATIONS} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
        if row is None:
            return None
        value = _conversation_receipt(row)
        value["package_text"] = row["package_text"]
        return value

    def read_inbox(self, handoff_id: str) -> dict[str, Any] | None:
        """Return the body receipt and exact body received by the isolated thread."""

        handoff_id = _text(handoff_id, "handoff_id")
        with self._read_connection() as conn:
            row = conn.execute(
                f"SELECT * FROM {_INBOX} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
        if row is None:
            return None
        value = _inbox_receipt(row)
        value["package_text"] = row["package_text"]
        return value

    def list_conversations(self) -> list[dict[str, Any]]:
        with self._read_connection() as conn:
            rows = conn.execute(
                f"SELECT * FROM {_CONVERSATIONS} ORDER BY created_at, handoff_id"
            ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            value = _conversation_receipt(row)
            value["package_text"] = row["package_text"]
            result.append(value)
        return result

    def list_inbox(self) -> list[dict[str, Any]]:
        with self._read_connection() as conn:
            rows = conn.execute(
                f"SELECT * FROM {_INBOX} ORDER BY received_at, handoff_id"
            ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            value = _inbox_receipt(row)
            value["package_text"] = row["package_text"]
            result.append(value)
        return result

    def events(
        self, handoff_id: str | None = None, *, kind: str | None = None
    ) -> list[dict[str, Any]]:
        """Durable transition evidence: one row per new queue/conversation/inbox."""

        clauses: list[str] = []
        args: list[Any] = []
        if handoff_id is not None:
            clauses.append("handoff_id = ?")
            args.append(_text(handoff_id, "handoff_id"))
        if kind is not None:
            clauses.append("kind = ?")
            args.append(_text(kind, "kind"))
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        with self._read_connection() as conn:
            rows = conn.execute(
                f"SELECT * FROM {_EVENTS}{where} ORDER BY seq", tuple(args)
            ).fetchall()
        return [
            {
                "seq": int(row["seq"]),
                "kind": row["kind"],
                "handoff_id": row["handoff_id"],
                "at": float(row["at"]),
                "detail": json.loads(row["detail"]),
            }
            for row in rows
        ]

    def close(self) -> None:
        """No connection is held between calls; close exists for caller symmetry."""

    def __enter__(self) -> "IsolatedDSHHost":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()


# Obvious alternate name for callers that prefer to name the storage backend.
SQLiteDSHHost = IsolatedDSHHost
