"""Trusted H2/H3 window-creation gateway (interface only, isolated by design).

The gateway sits between DART and an *external* window authority that actually
creates visible conversations.  It does not contain or call any DSH desktop,
browser, network, quota or user-profile code: the authority is injected as a
``WindowEndpoint`` and tests must supply a local synthetic fake.  All durable
state lives in one caller-supplied temporary SQLite file.

The contract is deliberately conservative:

* The authorised target (session, project, workspace) is bound in the database
  on first open.  Reopening with another binding is refused, and a create call
  for another target is refused before anything is written or dispatched.
* A create request first commits a single ``dispatching`` reservation for its
  handoff id.  SQLite's primary key plus ``BEGIN IMMEDIATE`` make that check
  atomic across threads and processes.  A handoff id can therefore never be
  dispatched twice; reusing it with a different payload is a conflict.
* If the endpoint raises or returns an unusable reply after the reservation,
  the handoff becomes ``unknown``.  It is never dispatched again.  The only
  way forward is ``query_window`` (an authoritative lookup by handoff id);
  an unresolved or negative answer still requires manual review.
* A matching authoritative window may be adopted, at most once, from the
  ``dispatching``/``unknown`` state.  A window that names a different handoff,
  target session, project, cwd, digest or is not visible is a ``conflict``
  and is never adopted or modified.  Conflicts are sticky.
* Queries remain available while the gateway is not armed.  Disarming only
  refuses new reservations.

This is a contract and its local proof; it does not prove that a real desktop
window exists and is not a substitute for real H2/H3 host acceptance.
"""

from __future__ import annotations

import json
import math
import sqlite3
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

__all__ = ["WindowEndpoint", "WindowGateway", "WindowGatewayError"]

_SCHEMA_VERSION = 1
_META = "window_gateway_meta"
_WINDOWS = "window_gateway_windows"
_EVENTS = "window_gateway_events"
_WINDOW_TEXT_FIELDS = (
    "window_id",
    "handoff_id",
    "target_session_id",
    "project_id",
    "cwd",
    "package_digest",
)


@runtime_checkable
class WindowEndpoint(Protocol):
    """The external authority contract; a fake is used for all local tests.

    ``create_window`` receives a mapping with ``handoff_id``,
    ``package_digest``, ``target_session_id``, ``project_id`` and ``cwd``.  It
    creates at most one visible window for that handoff id and returns the
    receipt mapping described by :func:`_window_fields`.  The gateway never
    relies on endpoint idempotency: it calls this at most once per handoff id.

    ``query_window`` returns ``{"outcome": "found", "window": receipt}``,
    ``{"outcome": "not_found"}`` or ``{"outcome": "unknown"}``.  A receipt has
    non-empty ``window_id``, ``handoff_id``, ``target_session_id``,
    ``project_id``, ``cwd`` and ``package_digest`` strings, a boolean
    ``visible`` (``True`` is required to adopt it) and an optional finite
    numeric ``created_at``.  Extra keys are ignored.
    """

    def create_window(self, request: Mapping[str, Any]) -> Mapping[str, Any]: ...

    def query_window(self, handoff_id: str) -> Mapping[str, Any]: ...


class WindowGatewayError(ValueError):
    """A gateway operation was refused before any new dispatch."""

    def __init__(
        self,
        message: str,
        *,
        reason: str = "window_gateway_rejected",
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.details = dict(details) if details is not None else None


_SCHEMA = (
    f"CREATE TABLE IF NOT EXISTS {_META} (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    f"CREATE TABLE IF NOT EXISTS {_WINDOWS} ("
    "handoff_id TEXT PRIMARY KEY, "
    "target_session_id TEXT NOT NULL, "
    "project_id TEXT NOT NULL, "
    "cwd TEXT NOT NULL, "
    "package_digest TEXT NOT NULL, "
    "state TEXT NOT NULL CHECK (state IN ('dispatching','unknown','created','conflict')), "
    "attempt INTEGER NOT NULL CHECK (attempt >= 1), "
    "window_json TEXT, "
    "detail TEXT, "
    "reserved_at REAL NOT NULL, "
    "updated_at REAL NOT NULL)",
    f"CREATE TABLE IF NOT EXISTS {_EVENTS} ("
    "seq INTEGER PRIMARY KEY AUTOINCREMENT, "
    "kind TEXT NOT NULL, "
    "handoff_id TEXT NOT NULL, "
    "at REAL NOT NULL, "
    "detail TEXT NOT NULL)",
)


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise WindowGatewayError(
            f"{name} must be a non-empty string", reason="invalid_argument"
        )
    return value


def _normal_path(value: str) -> str:
    return value.replace("\\", "/").rstrip("/").casefold()


def _json(value: Any) -> str:
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def _window_fields(value: Any) -> dict[str, Any]:
    """Validate the structural shape of an endpoint window receipt."""

    if not isinstance(value, Mapping):
        raise WindowGatewayError(
            "window receipt must be a mapping", reason="window_invalid"
        )
    window: dict[str, Any] = {}
    for name in _WINDOW_TEXT_FIELDS:
        raw = value.get(name)
        if not isinstance(raw, str) or not raw.strip():
            raise WindowGatewayError(
                f"window receipt field {name!r} must be a non-empty string",
                reason="window_invalid",
                details={"field": name},
            )
        window[name] = raw
    visible = value.get("visible")
    if not isinstance(visible, bool):
        raise WindowGatewayError(
            "window receipt field 'visible' must be a boolean",
            reason="window_invalid",
            details={"field": "visible"},
        )
    window["visible"] = visible
    if "created_at" in value and value["created_at"] is not None:
        created_at = value["created_at"]
        if (
            isinstance(created_at, bool)
            or not isinstance(created_at, (int, float))
            or not math.isfinite(float(created_at))
        ):
            raise WindowGatewayError(
                "window receipt field 'created_at' must be a finite number",
                reason="window_invalid",
                details={"field": "created_at"},
            )
        window["created_at"] = float(created_at)
    return window


def _result(
    outcome: str,
    handoff_id: str,
    *,
    dispatched: bool = False,
    manual: bool = False,
    reason: str | None = None,
    window: Mapping[str, Any] | None = None,
    recovered: bool = False,
    detail: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "outcome": outcome,
        "handoff_id": handoff_id,
        "dispatched": dispatched,
        "requires_manual_review": manual,
        "recovered": recovered,
        "reason": reason,
        "window": dict(window) if window is not None else None,
        "detail": dict(detail) if detail is not None else None,
    }


class WindowGateway:
    """Durable, single-dispatch window gateway over a caller-supplied endpoint.

    Only pass a fresh temporary SQLite path and a local fake endpoint.  The
    gateway is not wired to any real ledger, profile, quota, desktop or
    network resource.
    """

    def __init__(
        self,
        path: str | Path,
        endpoint: WindowEndpoint,
        *,
        target_session_id: str,
        project_id: str,
        workspace: str,
        clock: Callable[[], float] | None = None,
        timeout: float = 30.0,
    ) -> None:
        if path is None:
            raise WindowGatewayError(
                "a temporary SQLite path is required", reason="invalid_argument"
            )
        raw_path = str(path)
        if not raw_path.strip() or raw_path == ":memory:" or raw_path.startswith("file:"):
            raise WindowGatewayError(
                "a window gateway needs a file path, not memory or a URI",
                reason="invalid_argument",
            )
        for method in ("create_window", "query_window"):
            if not callable(getattr(endpoint, method, None)):
                raise WindowGatewayError(
                    f"endpoint must provide a callable {method}()",
                    reason="invalid_argument",
                )
        if clock is not None and not callable(clock):
            raise WindowGatewayError(
                "clock must be callable or None", reason="invalid_argument"
            )
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            raise WindowGatewayError(
                "timeout must be a positive finite number", reason="invalid_argument"
            )
        timeout = float(timeout)
        if not math.isfinite(timeout) or timeout <= 0:
            raise WindowGatewayError(
                "timeout must be a positive finite number", reason="invalid_argument"
            )

        target = Path(path).expanduser().resolve()
        if target.exists() and target.is_dir():
            raise WindowGatewayError("window gateway path is a directory", reason="invalid_argument")
        target.parent.mkdir(parents=True, exist_ok=True)

        self._path = str(target)
        self._endpoint = endpoint
        self._clock = clock if clock is not None else time.time
        self._timeout = timeout
        self._target_session_id = _text(target_session_id, "target_session_id")
        self._project_id = _text(project_id, "project_id")
        self._workspace = _text(workspace, "workspace")
        self._workspace_key = _normal_path(self._workspace)

        self._initialise()

    # ------------------------------------------------------------------
    # SQLite plumbing
    # ------------------------------------------------------------------
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self._path, timeout=self._timeout, isolation_level=None
        )
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout = {int(self._timeout * 1000)}")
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
            raise WindowGatewayError(
                "clock did not return a finite epoch time", reason="clock_invalid"
            ) from exc
        if not math.isfinite(value):
            raise WindowGatewayError(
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
            raise WindowGatewayError(
                "window gateway metadata is not valid JSON", reason="metadata_invalid"
            ) from exc
        return result

    @staticmethod
    def _set_meta(conn: sqlite3.Connection, key: str, value: Any) -> None:
        conn.execute(
            f"INSERT INTO {_META}(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, _json(value)),
        )

    def _meta_get(self, key: str) -> Any:
        with self._read_connection() as conn:
            return self._read_meta(conn).get(key)

    def _initialise(self) -> None:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            for statement in _SCHEMA:
                conn.execute(statement)
            meta = self._read_meta(conn)
            if not meta:
                initial = {
                    "schema_version": _SCHEMA_VERSION,
                    "gateway_id": "window-gateway-" + uuid.uuid4().hex,
                    "target_session_id": self._target_session_id,
                    "project_id": self._project_id,
                    "workspace": self._workspace,
                    "armed": True,
                }
                for key, value in initial.items():
                    self._set_meta(conn, key, value)
            else:
                if meta.get("schema_version") != _SCHEMA_VERSION:
                    raise WindowGatewayError(
                        "unsupported window gateway schema version",
                        reason="schema_version",
                    )
                stored_target = meta.get("target_session_id")
                stored_project = meta.get("project_id")
                stored_workspace = meta.get("workspace")
                if not all(
                    isinstance(value, str)
                    for value in (stored_target, stored_project, stored_workspace)
                ):
                    raise WindowGatewayError(
                        "window gateway metadata is incomplete",
                        reason="metadata_invalid",
                    )
                if stored_target != self._target_session_id:
                    raise WindowGatewayError(
                        "target_session_id does not match the persisted gateway binding",
                        reason="target_mismatch",
                        details={"expected": stored_target, "got": self._target_session_id},
                    )
                if _normal_path(stored_workspace) != self._workspace_key:
                    raise WindowGatewayError(
                        "workspace does not match the persisted gateway binding",
                        reason="workspace_mismatch",
                        details={"expected": stored_workspace, "got": self._workspace},
                    )
                if stored_project != self._project_id:
                    raise WindowGatewayError(
                        "project_id does not match the persisted gateway binding",
                        reason="project_mismatch",
                        details={"expected": stored_project, "got": self._project_id},
                    )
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

    def _assert_binding(self, conn: sqlite3.Connection) -> None:
        meta = self._read_meta(conn)
        if (
            meta.get("target_session_id") != self._target_session_id
            or meta.get("project_id") != self._project_id
            or _normal_path(str(meta.get("workspace"))) != self._workspace_key
        ):
            raise WindowGatewayError(
                "the window gateway binding changed underneath this instance",
                reason="binding_changed",
            )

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

    @staticmethod
    def _row_window(row: sqlite3.Row) -> dict[str, Any] | None:
        return json.loads(row["window_json"]) if row["window_json"] else None

    @staticmethod
    def _same_window(left: Mapping[str, Any], right: Mapping[str, Any]) -> bool:
        keys = _WINDOW_TEXT_FIELDS + ("visible",)
        return all(left.get(key) == right.get(key) for key in keys)

    @staticmethod
    def _row_detail(row: sqlite3.Row) -> dict[str, Any]:
        return json.loads(row["detail"]) if row["detail"] else {}

    def _replay_result(
        self, row: sqlite3.Row, *, dispatched: bool = False
    ) -> dict[str, Any]:
        state = row["state"]
        detail = self._row_detail(row)
        if state == "created":
            return _result(
                "existing",
                row["handoff_id"],
                dispatched=dispatched,
                window=self._row_window(row),
            )
        if state == "conflict":
            return _result(
                "conflict",
                row["handoff_id"],
                dispatched=dispatched,
                manual=True,
                reason=detail.get("reason"),
                detail=detail.get("details"),
            )
        return _result(
            "unknown",
            row["handoff_id"],
            dispatched=dispatched,
            manual=True,
            reason=detail.get("reason") or "dispatch_unconfirmed",
            detail=detail.get("details"),
        )

    # ------------------------------------------------------------------
    # Persisted binding / inspection / arming
    # ------------------------------------------------------------------
    @property
    def gateway_id(self) -> str:
        return str(self._meta_get("gateway_id"))

    @property
    def target_session_id(self) -> str:
        return self._target_session_id

    @property
    def project_id(self) -> str:
        return self._project_id

    @property
    def workspace(self) -> str:
        return self._workspace

    @property
    def armed(self) -> bool:
        return bool(self._meta_get("armed"))

    def set_armed(self, armed: bool) -> bool:
        """Enable or disable new reservations; readback is never disabled."""

        if not isinstance(armed, bool):
            raise WindowGatewayError("armed must be a boolean", reason="invalid_argument")
        with self._write_transaction() as conn:
            self._assert_binding(conn)
            self._set_meta(conn, "armed", armed)
        return armed

    def read_local(self, handoff_id: str) -> dict[str, Any] | None:
        """Return the durable local record without calling the endpoint."""

        handoff_id = _text(handoff_id, "handoff_id")
        with self._read_connection() as conn:
            row = conn.execute(
                f"SELECT * FROM {_WINDOWS} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
        if row is None:
            return None
        detail = self._row_detail(row)
        return {
            "handoff_id": row["handoff_id"],
            "target_session_id": row["target_session_id"],
            "project_id": row["project_id"],
            "cwd": row["cwd"],
            "package_digest": row["package_digest"],
            "state": row["state"],
            "attempts": int(row["attempt"]),
            "window": self._row_window(row),
            "reason": detail.get("reason"),
            "detail": detail.get("details"),
            "reserved_at": float(row["reserved_at"]),
            "updated_at": float(row["updated_at"]),
        }

    def events(
        self, handoff_id: str | None = None, *, kind: str | None = None
    ) -> list[dict[str, Any]]:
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
        """No connection is held between calls; close exists for symmetry."""

    def __enter__(self) -> "WindowGateway":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()

    # ------------------------------------------------------------------
    # Target comparison
    # ------------------------------------------------------------------
    @staticmethod
    def _mismatch(
        window: Mapping[str, Any],
        *,
        handoff_id: str,
        target_session_id: str,
        project_id: str,
        cwd: str,
        package_digest: str,
    ) -> tuple[str, dict[str, Any]] | None:
        expected = {
            "handoff_id": handoff_id,
            "target_session_id": target_session_id,
            "project_id": project_id,
            "package_digest": package_digest,
        }
        differences: list[dict[str, Any]] = []
        for field, wanted in expected.items():
            if window[field] != wanted:
                differences.append(
                    {"field": field, "expected": wanted, "got": window[field]}
                )
        if _normal_path(str(window["cwd"])) != _normal_path(cwd):
            differences.append({"field": "cwd", "expected": cwd, "got": window["cwd"]})
        if window["visible"] is not True:
            differences.append(
                {"field": "visible", "expected": True, "got": window["visible"]}
            )
        if not differences:
            return None
        field = differences[0]["field"]
        reason = {
            "visible": "window_not_visible",
            "package_digest": "digest_mismatch",
            "target_session_id": "target_mismatch",
            "project_id": "project_mismatch",
        }.get(field, field + "_mismatch")
        return reason, {"differences": differences}

    # ------------------------------------------------------------------
    # State transitions
    # ------------------------------------------------------------------
    def _finish_unknown(
        self,
        handoff_id: str,
        reason: str,
        details: Mapping[str, Any] | None,
        *,
        dispatched: bool,
    ) -> dict[str, Any]:
        with self._write_transaction() as conn:
            self._assert_binding(conn)
            row = conn.execute(
                f"SELECT * FROM {_WINDOWS} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if row is None:
                return _result(
                    "unknown", handoff_id, dispatched=dispatched, manual=True,
                    reason=reason, detail=details,
                )
            state = row["state"]
            if state in ("dispatching", "unknown"):
                now = self._now()
                conn.execute(
                    f"UPDATE {_WINDOWS} SET state = 'unknown', detail = ?, updated_at = ? "
                    "WHERE handoff_id = ? AND state IN ('dispatching','unknown')",
                    (_json({"reason": reason, "details": details}), now, handoff_id),
                )
                if state == "dispatching":
                    self._record_event(
                        conn, "dispatch_unknown", handoff_id, now,
                        {"reason": reason, "details": details},
                    )
                return _result(
                    "unknown", handoff_id, dispatched=dispatched, manual=True,
                    reason=reason, detail=details,
                )
            return self._replay_result(row, dispatched=dispatched)

    def _finish_conflict(
        self,
        handoff_id: str,
        reason: str,
        details: Mapping[str, Any] | None,
        *,
        dispatched: bool,
    ) -> dict[str, Any]:
        with self._write_transaction() as conn:
            self._assert_binding(conn)
            row = conn.execute(
                f"SELECT * FROM {_WINDOWS} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if row is None:
                return _result(
                    "conflict", handoff_id, dispatched=dispatched, manual=True,
                    reason=reason, detail=details,
                )
            if row["state"] == "conflict":
                return self._replay_result(row, dispatched=dispatched)
            now = self._now()
            conn.execute(
                f"UPDATE {_WINDOWS} SET state = 'conflict', detail = ?, updated_at = ? "
                "WHERE handoff_id = ?",
                (_json({"reason": reason, "details": details}), now, handoff_id),
            )
            self._record_event(
                conn, "window_conflict", handoff_id, now,
                {"reason": reason, "details": details},
            )
        return _result(
            "conflict", handoff_id, dispatched=dispatched, manual=True,
            reason=reason, detail=details,
        )

    def _finish_created(
        self,
        handoff_id: str,
        window: Mapping[str, Any],
        *,
        event_kind: str,
        dispatched: bool,
        query: bool,
    ) -> dict[str, Any]:
        with self._write_transaction() as conn:
            self._assert_binding(conn)
            row = conn.execute(
                f"SELECT * FROM {_WINDOWS} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if row is None:
                raise WindowGatewayError(
                    "no reservation exists for this handoff", reason="invalid_state"
                )
            state = row["state"]
            if state == "conflict":
                return self._replay_result(row, dispatched=dispatched)
            if state == "created":
                existing = self._row_window(row)
                if existing is not None and self._same_window(existing, window):
                    return _result(
                        "found" if query else "existing",
                        handoff_id,
                        dispatched=dispatched,
                        window=existing,
                    )
                detail = {
                    "window_id": window["window_id"],
                    "existing_window_id": (existing or {}).get("window_id"),
                }
                now = self._now()
                conn.execute(
                    f"UPDATE {_WINDOWS} SET state = 'conflict', detail = ?, updated_at = ? "
                    "WHERE handoff_id = ? AND state = 'created'",
                    (_json({"reason": "duplicate_window", "details": detail}), now, handoff_id),
                )
                self._record_event(
                    conn, "window_conflict", handoff_id, now,
                    {"reason": "duplicate_window", "details": detail},
                )
                return _result(
                    "conflict", handoff_id, dispatched=dispatched, manual=True,
                    reason="duplicate_window", detail=detail,
                )
            now = self._now()
            conn.execute(
                f"UPDATE {_WINDOWS} SET state = 'created', window_json = ?, detail = NULL, "
                "updated_at = ? WHERE handoff_id = ? AND state IN ('dispatching','unknown')",
                (_json(dict(window)), now, handoff_id),
            )
            self._record_event(
                conn, event_kind, handoff_id, now,
                {"window_id": window["window_id"]},
            )
            return _result(
                "found" if query else "created",
                handoff_id,
                dispatched=dispatched,
                window=window,
                recovered=query,
            )

    # ------------------------------------------------------------------
    # Public operations
    # ------------------------------------------------------------------
    def create_window(
        self,
        handoff_id: str,
        package_digest: str,
        target_session_id: str,
        project_id: str,
        cwd: str,
    ) -> dict[str, Any]:
        """Reserve once, dispatch at most once, and return the local outcome.

        Outcomes are ``created`` (this call dispatched and the reply matched),
        ``existing`` (a validated window was already recorded and nothing was
        dispatched), ``unknown`` (no trustworthy result; never auto-retry),
        or ``conflict`` (wrong delivery or duplicate; manual review).  Only
        argument and binding violations raise.
        """

        handoff_id = _text(handoff_id, "handoff_id")
        package_digest = _text(package_digest, "package_digest")
        target_session_id = _text(target_session_id, "target_session_id")
        project_id = _text(project_id, "project_id")
        cwd = _text(cwd, "cwd")
        if target_session_id != self._target_session_id:
            raise WindowGatewayError(
                "target_session_id does not match the persisted gateway binding",
                reason="target_mismatch",
                details={"expected": self._target_session_id, "got": target_session_id},
            )
        if project_id != self._project_id:
            raise WindowGatewayError(
                "project_id does not match the persisted gateway binding",
                reason="project_mismatch",
                details={"expected": self._project_id, "got": project_id},
            )
        if _normal_path(cwd) != self._workspace_key:
            raise WindowGatewayError(
                "cwd does not match the persisted gateway binding",
                reason="cwd_mismatch",
                details={"expected": self._workspace, "got": cwd},
            )

        replay: dict[str, Any] | None = None
        with self._write_transaction() as conn:
            self._assert_binding(conn)
            row = conn.execute(
                f"SELECT * FROM {_WINDOWS} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if row is not None:
                differences = []
                if row["package_digest"] != package_digest:
                    differences.append("package_digest")
                if row["target_session_id"] != target_session_id:
                    differences.append("target_session_id")
                if row["project_id"] != project_id:
                    differences.append("project_id")
                if _normal_path(row["cwd"]) != _normal_path(cwd):
                    differences.append("cwd")
                if differences:
                    raise WindowGatewayError(
                        "handoff id was reused with a different window payload",
                        reason="receipt_conflict",
                        details={"fields": differences},
                    )
                replay = self._replay_result(row)
            else:
                if not bool(self._read_meta(conn).get("armed")):
                    raise WindowGatewayError(
                        "window gateway is not armed for new dispatches",
                        reason="gateway_not_armed",
                    )
                now = self._now()
                conn.execute(
                    f"INSERT INTO {_WINDOWS}"
                    "(handoff_id, target_session_id, project_id, cwd, package_digest, "
                    "state, attempt, window_json, detail, reserved_at, updated_at) "
                    "VALUES(?, ?, ?, ?, ?, 'dispatching', 1, NULL, NULL, ?, ?)",
                    (handoff_id, target_session_id, project_id, cwd, package_digest, now, now),
                )
                self._record_event(
                    conn, "dispatch_reserved", handoff_id, now, {"attempt": 1}
                )
        if replay is not None:
            return replay

        request = {
            "handoff_id": handoff_id,
            "package_digest": package_digest,
            "target_session_id": target_session_id,
            "project_id": project_id,
            "cwd": cwd,
        }
        try:
            reply = self._endpoint.create_window(request)
        except Exception as exc:
            return self._finish_unknown(
                handoff_id, "endpoint_error", {"error": type(exc).__name__},
                dispatched=True,
            )
        try:
            window = _window_fields(reply)
        except WindowGatewayError as exc:
            return self._finish_unknown(
                handoff_id, exc.reason, exc.details, dispatched=True
            )
        mismatch = self._mismatch(
            window,
            handoff_id=handoff_id,
            target_session_id=target_session_id,
            project_id=project_id,
            cwd=cwd,
            package_digest=package_digest,
        )
        if mismatch is not None:
            reason, details = mismatch
            return self._finish_conflict(
                handoff_id, reason, details, dispatched=True
            )
        return self._finish_created(
            handoff_id, window, event_kind="window_created", dispatched=True, query=False
        )

    def _query_unresolved(
        self, handoff_id: str, reason: str, details: Mapping[str, Any] | None
    ) -> dict[str, Any]:
        with self._read_connection() as conn:
            row = conn.execute(
                f"SELECT * FROM {_WINDOWS} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if row is None:
                return _result(
                    "unknown", handoff_id, manual=False, reason=reason, detail=details
                )
            if row["state"] == "conflict":
                return self._replay_result(row)
            if row["state"] == "created":
                return _result(
                    "unknown", handoff_id, manual=False, reason=reason, detail=details,
                    window=self._row_window(row),
                )
            return _result(
                "unknown", handoff_id, manual=True, reason=reason, detail=details
            )

    def _query_not_found(self, handoff_id: str) -> dict[str, Any]:
        with self._write_transaction() as conn:
            self._assert_binding(conn)
            row = conn.execute(
                f"SELECT * FROM {_WINDOWS} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if row is None:
                return _result("not_found", handoff_id)
            state = row["state"]
            if state == "conflict":
                return self._replay_result(row)
            now = self._now()
            detail = {"reason": "external_not_found", "details": None}
            if state == "created":
                conn.execute(
                    f"UPDATE {_WINDOWS} SET state = 'conflict', detail = ?, updated_at = ? "
                    "WHERE handoff_id = ? AND state = 'created'",
                    (_json(detail), now, handoff_id),
                )
                self._record_event(
                    conn, "window_conflict", handoff_id, now,
                    {"reason": "external_not_found", "details": None},
                )
                return _result(
                    "conflict", handoff_id, manual=True, reason="external_not_found"
                )
            conn.execute(
                f"UPDATE {_WINDOWS} SET state = 'unknown', detail = ?, updated_at = ? "
                "WHERE handoff_id = ? AND state IN ('dispatching','unknown')",
                (_json(detail), now, handoff_id),
            )
            if state == "dispatching":
                self._record_event(
                    conn, "dispatch_unknown", handoff_id, now,
                    {"reason": "external_not_found", "details": None},
                )
            return _result(
                "unknown", handoff_id, manual=True, reason="external_not_found"
            )

    def query_window(self, handoff_id: str) -> dict[str, Any]:
        """Ask the external authority by handoff id and reconcile once.

        ``found`` adopts a matching window from an unresolved state (once,
        with ``recovered=True``).  ``not_found``/``unknown`` never cause a
        dispatch.  ``conflict`` is sticky until an operator intervenes; there
        is deliberately no API that clears it automatically.
        """

        handoff_id = _text(handoff_id, "handoff_id")
        with self._read_connection() as conn:
            expected = conn.execute(
                f"SELECT * FROM {_WINDOWS} WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
        try:
            reply = self._endpoint.query_window(handoff_id)
        except Exception as exc:
            return self._query_unresolved(
                handoff_id, "query_error", {"error": type(exc).__name__}
            )
        if not isinstance(reply, Mapping):
            return self._query_unresolved(handoff_id, "query_invalid", None)
        answer = reply.get("outcome")
        if answer == "unknown":
            return self._query_unresolved(handoff_id, "query_unknown", None)
        if answer == "not_found":
            return self._query_not_found(handoff_id)
        if answer != "found":
            return self._query_unresolved(
                handoff_id, "query_invalid", {"outcome": repr(answer)[:80]}
            )
        try:
            window = _window_fields(reply.get("window"))
        except WindowGatewayError as exc:
            return self._query_unresolved(handoff_id, exc.reason, exc.details)
        if expected is None:
            return _result(
                "conflict", handoff_id, manual=True, reason="unbound_window",
                detail={"window_id": window["window_id"]},
            )
        mismatch = self._mismatch(
            window,
            handoff_id=expected["handoff_id"],
            target_session_id=expected["target_session_id"],
            project_id=expected["project_id"],
            cwd=expected["cwd"],
            package_digest=expected["package_digest"],
        )
        if mismatch is not None:
            reason, details = mismatch
            details = dict(details)
            details["window_id"] = window["window_id"]
            return self._finish_conflict(handoff_id, reason, details, dispatched=False)
        return self._finish_created(
            handoff_id, window, event_kind="window_recovered",
            dispatched=False, query=True,
        )
