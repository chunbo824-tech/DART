"""Shared runtime base for the DART P2 local durable core.

``RuntimeBase`` owns the SQLite ``Store``, the workspace path, the trusted
clock used by runtime commands, and the persisted dispatch gate.  Feature
mixins (tasks, attempts, Effects, verifiers, ...) are expected to perform
every write in ``self.store.transact(key, request, decide)``.  Calling
``self._transact(key, request, decide)`` is preferred: it gives ``decide`` a
stable trusted ``clock()`` value and makes ``get``/``rows`` read the active
transaction view on the same thread.  Plain ``self.store.transact`` remains
supported; ``clock()`` then calls the configured clock, and cross-module reads
should use the supplied ``tx``.

Dispatch gate contract
----------------------
* Gate state is the ``dispatch_gate`` row in the public ``runtime_meta`` table.
  It is created and changed only through ``Store.transact`` events.
* A brand-new database (no events and no gate row) starts with dispatch open.
  Every later construction on an existing database persists the gate closed;
  ``recover`` is required before dispatch can be released again.
* ``snapshot_restore=True`` always persists the gate closed and sets a sticky
  ``snapshot_restore`` marker.  Reopening the database never clears it.
* ``recover(key, *, snapshot_evidence=None)`` persists dispatch closed, replays
  the event chain with ``Store.rebuild()``, and reports blocking Effects and
  exposures.  It never reopens dispatch by itself.  An old snapshot stays
  closed until a recovery supplied explicit trusted external reconciliation
  evidence (see below).
* Trusted release is the explicit ``release_dispatch`` operator/adapter
  interface with structured evidence.  A boolean field is never accepted as
  permission.  The base validates structure and binds evidence to the recovery,
  snapshot cursor, and caller; possession of the adapter credential remains a
  caller/operator trust boundary.
* ``_require_open(tx, task_id=None)`` is the dispatch-time gate.  With a task
  id it checks that task's unresolved rows (rows without an owner are checked
  conservatively).  Without one it checks the whole runtime.  A pending
  Effect/exposure blocks new workers and timers.  An actually usable, not yet
  consumed authorization for the same Effect operation key (or exposure) is a
  fresh authorization and permits the authorized retry even while the
  historical outcome remains ``unknown``.  Concrete reconciliation or release
  of an Effect row belongs in the EffectsMixin transaction that updates the
  Effect/exposure; the base only reads those projections.
* Reads, receipts, reconciliation postings, and ``recover`` itself are allowed
  while dispatch is closed.  Only dispatch callers invoke ``_require_open``.

Rows used by this module
------------------------
* ``effects``: Effect rows as in :mod:`dart_core.effects`, plus ``id`` and
  ``task_id``.  Outcome is ``outcome`` (falling back to ``status``).
  Reconciliation markers (``reconciled``/``status="reconciled"`` and similar)
  are terminal, as are ``effective``, ``confirmed_effective``, ``prepared``,
  and ``known_ineffective`` with ``old_cannot_apply is True``.
* ``effect_authorizations``: authorization rows with ``id`` (or
  ``authorization_id``) and usually ``effect_id``/``operation_key``.  Status
  must be usable (issued/authorized/active/...); consumed, used, revoked,
  expired, dispatched, cancelled, or failed authorizations are not fresh.  An
  Effect/exposure may also name consumed ids in ``authorization_id`` or
  ``authorization_ids``.  Consumers must mark an authorization consumed when
  issuing dispatch.
* ``side_effect_exposures``: exposure rows with ``id``, optional ``task_id``,
  ``effect_id``, ``operation_key``, and ``status``/``state``/``outcome``.
  Non-terminal statuses (including missing status) block until reconciled.
* ``timers`` (see :meth:`RuntimeBase.run_due_timers`): ``id``, optional
  ``task_id``, ``kind``, ``payload``, numeric epoch ``due_at`` (also accepted:
  ``due``/``fire_at``/``fire``/``deadline``/``at``), pending ``status``
  (``pending``, ``scheduled``, ``armed``; absent/None is pending), and optional
  ``revision``/``generation``/``version``.
"""

from __future__ import annotations

import json
import math
import os
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from .store import DEFAULT_CHECKPOINT_RETENTION, Store

_GATE_TABLE = "runtime_meta"
DISPATCH_GATE_ID = "dispatch_gate"

_RECONCILED_STATUSES = frozenset(
    {"reconciled", "resolved", "released", "closed", "settled", "cleared"}
)
_EXPOSURE_TERMINAL_STATUSES = _RECONCILED_STATUSES | frozenset(
    {
        "effective",
        "confirmed_effective",
        "known_ineffective",
        "succeeded",
        "completed",
        "confirmed",
        "not_applied",
        "no_effect",
        "none",
        "safe",
    }
)
_AUTH_USABLE_STATUSES = frozenset(
    {
        "issued",
        "authorized",
        "authorised",
        "fresh",
        "active",
        "pending",
        "granted",
        "allowed",
        "ready",
        "new",
        "approved",
        "open",
    }
)
_AUTH_DEAD_STATUSES = frozenset(
    {
        "consumed",
        "used",
        "cancelled",
        "canceled",
        "revoked",
        "expired",
        "void",
        "superseded",
        "failed",
        "completed",
        "rejected",
        "denied",
        "closed",
        "finished",
        "spent",
        "dispatched",
        "claimed",
        "started",
        "in_flight",
        "inflight",
    }
)
_AUTH_DEAD_FLAGS = (
    "consumed",
    "used",
    "revoked",
    "cancelled",
    "canceled",
    "expired",
    "superseded",
    "dispatched",
)
_AUTH_DEAD_TIMESTAMPS = (
    "consumed_at",
    "used_at",
    "revoked_at",
    "cancelled_at",
    "canceled_at",
    "expired_at",
    "superseded_at",
    "dispatched_at",
)
_SUBJECT_AUTH_REF_FIELDS = (
    "authorization_id",
    "last_authorization_id",
    "consumed_authorization_id",
    "used_authorization_id",
    "current_authorization_id",
)
_SUBJECT_AUTH_LIST_FIELDS = (
    "authorization_ids",
    "consumed_authorization_ids",
    "used_authorization_ids",
)
_TIMER_PENDING_STATUSES = frozenset({"pending", "scheduled", "armed"})


class _GateAlreadyInitialized(Exception):
    """Internal race signal: another opener created the gate first."""


def _nonempty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _require_key(value: Any, name: str = "key") -> str:
    if not _nonempty_str(value):
        raise ValueError(f"{name} must be a non-empty string")
    return value


def _normalise_checkpoint_options(
    *,
    auto: Any,
    every_commit: Any,
    significant_events: Any,
    heartbeat_seconds: Any,
    retention: Any,
) -> dict[str, Any]:
    if not isinstance(auto, bool):
        raise TypeError("checkpoint_auto must be a bool")
    if not isinstance(every_commit, bool):
        raise TypeError("checkpoint_every_commit must be a bool")
    if isinstance(retention, bool) or not isinstance(retention, int):
        raise TypeError("checkpoint_retention must be an integer")
    if retention < 1:
        raise ValueError("checkpoint_retention must be at least 1")
    if heartbeat_seconds is not None:
        if isinstance(heartbeat_seconds, bool) or not isinstance(
            heartbeat_seconds, (int, float)
        ):
            raise TypeError(
                "checkpoint_heartbeat_seconds must be a number or None"
            )
        heartbeat_seconds = float(heartbeat_seconds)
        if not math.isfinite(heartbeat_seconds) or heartbeat_seconds < 0:
            raise ValueError(
                "checkpoint_heartbeat_seconds must be a finite non-negative number"
            )
    if significant_events is None:
        events: tuple[str, ...] | None = None
    else:
        if isinstance(significant_events, (str, bytes)):
            raise TypeError(
                "checkpoint_significant_events must be a collection of event names"
            )
        try:
            items = list(significant_events)
        except TypeError:
            raise TypeError(
                "checkpoint_significant_events must be a collection of event names"
            ) from None
        if any(not isinstance(item, str) or not item for item in items):
            raise ValueError(
                "checkpoint_significant_events entries must be non-empty strings"
            )
        events = tuple(sorted(set(items)))
    return {
        "auto": auto,
        "every_commit": every_commit,
        "event_types": events,
        "heartbeat_seconds": heartbeat_seconds,
        "retention": retention,
    }


def _coerce_now(value: Any, name: str = "clock()") -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be a finite real number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be a finite real number")
    return number


def _json_clone(value: Any, what: str) -> Any:
    try:
        text = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{what} must be JSON-compatible: {exc}") from exc
    return json.loads(text)


def _valid_credential(value: Any) -> bool:
    if _nonempty_str(value):
        return True
    return isinstance(value, Mapping) and bool(value)


def _normalise_cursor(value: Any, what: str) -> list[Any]:
    if isinstance(value, Mapping):
        seq = value.get("seq")
        digest = value.get("digest")
    elif isinstance(value, (list, tuple)) and len(value) == 2:
        seq, digest = value
    else:
        raise ValueError(
            f"{what} must be [seq, digest] or an object with seq and digest"
        )
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
        raise ValueError(f"{what}.seq must be a non-negative integer")
    if (
        not isinstance(digest, str)
        or len(digest) != 64
        or any(char not in "0123456789abcdef" for char in digest)
    ):
        raise ValueError(f"{what}.digest must be a 64-character lowercase hex digest")
    return [seq, digest]


def _validate_snapshot_evidence(
    evidence: Any, *, expected_cursor: Any
) -> dict[str, Any]:
    if not isinstance(evidence, Mapping):
        raise ValueError("snapshot_evidence must be a JSON object")
    normalised = _json_clone(dict(evidence), "snapshot_evidence")
    kind = normalised.get("kind")
    if kind != "external_reconciliation":
        raise ValueError(
            "snapshot_evidence.kind must be 'external_reconciliation'; "
            "catch_up is not a verified event import"
        )
    if not _nonempty_str(normalised.get("adapter")):
        raise ValueError("snapshot_evidence.adapter must be a non-empty string")
    if not _valid_credential(normalised.get("credential")):
        raise ValueError(
            "snapshot_evidence.credential must be a non-empty string or object"
        )
    expected = _normalise_cursor(expected_cursor, "expected cursor")
    if "cursor" in normalised:
        cursor = _normalise_cursor(
            normalised["cursor"], "snapshot_evidence.cursor"
        )
        if cursor != expected:
            raise ValueError(
                "snapshot_evidence.cursor does not match the restored snapshot "
                "cursor"
            )
        normalised["cursor"] = cursor
    for field in ("effects", "exposures"):
        if field not in normalised:
            continue
        ids = normalised[field]
        if not isinstance(ids, list) or any(not _nonempty_str(item) for item in ids):
            raise ValueError(
                f"snapshot_evidence.{field} must be a list of non-empty ids"
            )
        normalised[field] = sorted(set(ids))
    return normalised


def _validate_release_evidence(
    authority: Any, evidence: Any, recovery_key: str
) -> dict[str, Any]:
    if authority not in ("operator", "adapter"):
        raise ValueError("authority must be 'operator' or 'adapter'")
    if not isinstance(evidence, Mapping):
        raise ValueError("release evidence must be a JSON object")
    normalised = _json_clone(dict(evidence), "release evidence")
    expected_kind = (
        "operator_release" if authority == "operator" else "adapter_release"
    )
    if normalised.get("kind") != expected_kind:
        raise ValueError(f"release evidence.kind must be {expected_kind!r}")
    if normalised.get("recovery_key") != recovery_key:
        raise ValueError("release evidence must name the same recovery_key")
    if authority == "operator":
        if not _nonempty_str(normalised.get("operator_id")):
            raise ValueError(
                "operator release evidence requires a non-empty operator_id"
            )
    else:
        if not _nonempty_str(normalised.get("adapter")):
            raise ValueError(
                "adapter release evidence requires a non-empty adapter"
            )
        if not _valid_credential(normalised.get("credential")):
            raise ValueError(
                "adapter release evidence requires a non-empty credential"
            )
    return normalised


def _authorization_ids(auth: Mapping[str, Any]) -> set[str]:
    ids: set[str] = set()
    for field in ("id", "authorization_id", "auth_id"):
        value = auth.get(field)
        if _nonempty_str(value):
            ids.add(value)
    return ids


def _subject_authorization_refs(subject: Mapping[str, Any]) -> set[str]:
    refs: set[str] = set()
    for field in _SUBJECT_AUTH_REF_FIELDS:
        value = subject.get(field)
        if _nonempty_str(value):
            refs.add(value)
    for field in _SUBJECT_AUTH_LIST_FIELDS:
        values = subject.get(field)
        if isinstance(values, (list, tuple)):
            refs.update(item for item in values if _nonempty_str(item))
    return refs


def _auth_is_usable(auth: Mapping[str, Any]) -> bool:
    for flag in _AUTH_DEAD_FLAGS:
        if flag in auth and auth[flag] not in (None, False, 0, ""):
            return False
    for field in _AUTH_DEAD_TIMESTAMPS:
        if auth.get(field) not in (None, "", False):
            return False
    status = auth.get("status")
    if status is None:
        status = auth.get("state")
    if status is None:
        return True
    if not isinstance(status, str):
        return False
    status = status.strip().lower()
    if status in _AUTH_DEAD_STATUSES:
        return False
    return status in _AUTH_USABLE_STATUSES


def _auth_matches_effect(auth: Mapping[str, Any], effect: Mapping[str, Any]) -> bool:
    auth_effect = auth.get("effect_id")
    effect_id = effect.get("id")
    if auth_effect is not None and auth_effect != effect_id:
        return False
    auth_key = auth.get("operation_key")
    effect_key = effect.get("operation_key")
    if auth_key is not None and effect_key is not None and auth_key != effect_key:
        return False
    if auth_key is not None and effect_key is None:
        return auth_effect is not None and auth_effect == effect_id
    if auth_key is None and auth_effect is None:
        return False
    return True


def _fresh_effect_authorization(
    auths: list[Mapping[str, Any]], effect: Mapping[str, Any]
) -> bool:
    consumed = _subject_authorization_refs(effect)
    for auth in auths:
        if not _auth_is_usable(auth):
            continue
        if not _auth_matches_effect(auth, effect):
            continue
        if _authorization_ids(auth) & consumed:
            continue
        return True
    return False


def _fresh_exposure_authorization(
    auths: list[Mapping[str, Any]],
    exposure: Mapping[str, Any],
    effect: Mapping[str, Any] | None,
) -> bool:
    exposure_id = exposure.get("id")
    exposure_consumed = _subject_authorization_refs(exposure)
    effect_consumed = (
        _subject_authorization_refs(effect) if effect is not None else set()
    )
    for auth in auths:
        if not _auth_is_usable(auth):
            continue
        ids = _authorization_ids(auth)
        if ids & exposure_consumed:
            continue
        auth_exposure = auth.get("exposure_id")
        if auth_exposure is not None and auth_exposure != exposure_id:
            continue
        if effect is not None:
            if _auth_matches_effect(auth, effect):
                if ids & effect_consumed:
                    continue
                return True
            if auth_exposure is not None and auth_exposure == exposure_id:
                return True
            continue
        if auth_exposure is not None and auth_exposure == exposure_id:
            return True
        auth_key = auth.get("operation_key")
        exposure_key = exposure.get("operation_key")
        if (
            _nonempty_str(auth_key)
            and auth_key == exposure_key
            and auth.get("effect_id") is None
        ):
            return True
    return False


def _row_explicitly_reconciled(row: Mapping[str, Any]) -> bool:
    for flag in ("reconciled", "resolved", "released", "settled", "closed"):
        if row.get(flag) is True:
            return True
    for field in (
        "reconciled_at",
        "resolved_at",
        "released_at",
        "settled_at",
        "closed_at",
    ):
        if row.get(field) not in (None, "", False):
            return True
    status = row.get("status")
    if status is None:
        status = row.get("state")
    if isinstance(status, str) and status.strip().lower() in _RECONCILED_STATUSES:
        return True
    return False


def _effect_unresolved(effect: Mapping[str, Any]) -> bool:
    outcome = effect.get("outcome")
    if outcome is None:
        outcome = effect.get("status")
    normalised = outcome.strip().lower() if isinstance(outcome, str) else None
    if normalised in ("prepared", "effective", "confirmed_effective"):
        return False
    if normalised == "known_ineffective" and effect.get("old_cannot_apply") is True:
        return False
    if _row_explicitly_reconciled(effect):
        return False
    return True


def _exposure_unresolved(exposure: Mapping[str, Any]) -> bool:
    for field in ("status", "state", "outcome"):
        value = exposure.get(field)
        if (
            isinstance(value, str)
            and value.strip().lower() in _EXPOSURE_TERMINAL_STATUSES
        ):
            return False
    if _row_explicitly_reconciled(exposure):
        return False
    return True


def _row_id(row: Mapping[str, Any]) -> str:
    value = row.get("id")
    return value if isinstance(value, str) else str(value)


def _row_owner(row: Mapping[str, Any]) -> str | None:
    value = row.get("task_id")
    return value if _nonempty_str(value) else None


def _pending_items(reader: Any, task_id: str | None = None) -> dict[str, list[str]]:
    """Classify unresolved projections without writing anything.

    ``reader`` is either the Store or a transaction view.  Rows without a
    ``task_id`` are included for every task-scoped check (conservative).
    """

    effects = reader.items("effects")
    exposures = reader.items("side_effect_exposures")
    authorizations = reader.items("effect_authorizations")
    effect_by_id: dict[str, Mapping[str, Any]] = {}
    for effect in effects:
        effect_id = effect.get("id")
        if isinstance(effect_id, str):
            effect_by_id[effect_id] = effect

    def in_scope(owner: str | None) -> bool:
        return task_id is None or owner is None or owner == task_id

    pending_effects: list[str] = []
    pending_exposures: list[str] = []
    retry_authorized_effects: list[str] = []
    retry_authorized_exposures: list[str] = []

    for effect in effects:
        if not in_scope(_row_owner(effect)):
            continue
        if not _effect_unresolved(effect):
            continue
        effect_id = _row_id(effect)
        if _fresh_effect_authorization(authorizations, effect):
            retry_authorized_effects.append(effect_id)
        else:
            pending_effects.append(effect_id)

    for exposure in exposures:
        linked_effect_id = exposure.get("effect_id")
        linked_effect = (
            effect_by_id.get(linked_effect_id)
            if isinstance(linked_effect_id, str)
            else None
        )
        owner = _row_owner(exposure)
        if owner is None and linked_effect is not None:
            owner = _row_owner(linked_effect)
        if not in_scope(owner):
            continue
        if not _exposure_unresolved(exposure):
            continue
        exposure_id = _row_id(exposure)
        if _fresh_exposure_authorization(
            authorizations, exposure, linked_effect
        ):
            retry_authorized_exposures.append(exposure_id)
        else:
            pending_exposures.append(exposure_id)

    return {
        "pending_effects": sorted(pending_effects),
        "pending_exposures": sorted(pending_exposures),
        "retry_authorized_effects": sorted(retry_authorized_effects),
        "retry_authorized_exposures": sorted(retry_authorized_exposures),
    }


def _timer_due_time(timer: Mapping[str, Any]) -> float | None:
    for field in ("due_at", "due", "fire_at", "fire", "deadline", "at"):
        if field not in timer:
            continue
        value = timer[field]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        number = float(value)
        return number if math.isfinite(number) else None
    return None


def _timer_pending(timer: Mapping[str, Any]) -> bool:
    for field in ("fired_at", "cancelled_at", "canceled_at", "completed_at"):
        if timer.get(field) not in (None, "", False):
            return False
    status = timer.get("status")
    if status is None:
        return True
    if not isinstance(status, str):
        return False
    return status.strip().lower() in _TIMER_PENDING_STATUSES


def _timer_token(timer: Mapping[str, Any]) -> str:
    due = _timer_due_time(timer)
    revision = timer.get(
        "revision", timer.get("generation", timer.get("version", 0))
    )
    return json.dumps(
        [due, revision, timer.get("kind")],
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def _due_timer_ids(reader: Any, now: float) -> list[str]:
    due_ids: list[str] = []
    for timer in reader.items("timers"):
        if not _timer_pending(timer):
            continue
        due = _timer_due_time(timer)
        if due is None or due > now:
            continue
        timer_id = timer.get("id")
        if isinstance(timer_id, str):
            due_ids.append(timer_id)
    return sorted(due_ids)


def _gate_event(
    event_type: str,
    gate: dict[str, Any],
    *,
    subject: dict[str, Any],
    data: dict[str, Any],
) -> dict[str, Any]:
    return {
        "type": event_type,
        "subject": subject,
        "data": data,
        "changes": [
            {"table": _GATE_TABLE, "id": DISPATCH_GATE_ID, "value": gate}
        ],
    }


class RuntimeBase:
    """Durable local runtime base shared by the P2 feature mixins.

    ``clock`` is the only trusted time source for runtime commands.  It must
    return a finite real number (epoch seconds).  Command decisions executed
    through :meth:`_transact` see one stable value for the whole decision via
    ``self.clock()``; that value is thread-local.  Callers never pass time in a
    command request.

    P4 checkpoint policy (keyword options, all optional)
    ----------------------------------------------------
    ``checkpoint_auto=True`` writes checksummed checkpoints automatically
    inside the committing SQLite transaction for significant event types and
    for heartbeat intervals.  ``checkpoint_every_commit=False`` checkpoints
    every successful command when true.  ``checkpoint_significant_events=None``
    uses :data:`dart_core.store.DEFAULT_SIGNIFICANT_EVENT_TYPES` (an empty
    collection disables event-driven checkpointing while retaining heartbeat
    checkpoints).  ``checkpoint_heartbeat_seconds=None`` disables heartbeat
    checkpoints; when set, the first commit at or after that many trusted-clock
    seconds since the last checkpoint (or since configuration if no checkpoint
    clock is stored) writes one checkpoint atomically with that commit.
    ``checkpoint_retention=16`` bounds the retained automatic checkpoints
    (oldest automatic rows are pruned; manual/rebuild/legacy rows are kept).
    The policy is process-local configuration, not a ledger fact.  Replaying a
    command receipt never writes events or another checkpoint.

    Recovery validates the latest checkpoint and the live caches against the
    event chain, records a distinct audit event (``checkpoint.verified`` /
    ``checkpoint.missing`` / ``checkpoint.invalid`` /
    ``checkpoint.cache_invalid``), rebuilds every cache from the chain while
    dispatch stays closed, and ``release_dispatch`` re-verifies checkpoint and
    cache integrity in the transaction that opens the gate.  Corrupt,
    transitional (for example cursor-ahead), or missing checkpoints therefore
    cannot open dispatch; only an explicit release after recovery can.
    """

    def __init__(
        self,
        db_path: str | os.PathLike[str],
        workspace: str | os.PathLike[str],
        clock: Callable[[], float] = time.time,
        *,
        snapshot_restore: bool = False,
        checkpoint_auto: bool = True,
        checkpoint_every_commit: bool = False,
        checkpoint_significant_events: Any = None,
        checkpoint_heartbeat_seconds: float | None = None,
        checkpoint_retention: int = DEFAULT_CHECKPOINT_RETENTION,
    ) -> None:
        """Open the SQLite ledger and persist the closed-gate reopen hold.

        Checkpoint keyword options are documented on the class.  They are
        validated before the store is opened and applied after the gate
        transition so a database with corrupt caches can still close its gate
        and rebuild from the event chain during ``recover``.
        """

        if not callable(clock):
            raise TypeError("clock must be callable")
        if not isinstance(snapshot_restore, bool):
            raise TypeError("snapshot_restore must be a bool")
        checkpoint_options = _normalise_checkpoint_options(
            auto=checkpoint_auto,
            every_commit=checkpoint_every_commit,
            significant_events=checkpoint_significant_events,
            heartbeat_seconds=checkpoint_heartbeat_seconds,
            retention=checkpoint_retention,
        )
        raw_workspace = os.fspath(workspace)
        if not isinstance(raw_workspace, str) or not raw_workspace:
            raise ValueError("workspace must be a non-empty filesystem path")

        self.workspace = Path(raw_workspace)
        self._clock = clock
        self._snapshot_restore = snapshot_restore
        self._local = threading.local()
        self.store = Store(db_path)
        self.db_path = self.store.path
        try:
            if self.store.has_snapshot_marker():
                self._snapshot_restore = True
            self._initialize_gate()
            # Configure automatic checkpoints only after the gate transition so
            # reopening a database with corrupted projection caches can still
            # persist its closed gate and recover from the event chain.
            self.store.configure_checkpoints(
                auto=checkpoint_options["auto"],
                every_commit=checkpoint_options["every_commit"],
                event_types=checkpoint_options["event_types"],
                heartbeat_seconds=checkpoint_options["heartbeat_seconds"],
                retention=checkpoint_options["retention"],
                clock=self.clock,
            )
        except Exception:
            self.store.close()
            raise

    # ------------------------------------------------------------------
    # Thread-local trusted clock and reads
    # ------------------------------------------------------------------
    def _frames(self) -> list[dict[str, Any]]:
        frames = getattr(self._local, "frames", None)
        if frames is None:
            frames = []
            self._local.frames = frames
        return frames

    def _read_clock(self) -> float:
        return _coerce_now(self._clock())

    @contextmanager
    def _trusted_clock(
        self, now: float, tx: Any = None
    ) -> Iterator[float]:
        """Bind one validated trusted time (and optional tx) to this thread.

        Mixins that must call ``self.store.transact`` directly can wrap their
        decision in ``with self._trusted_clock(now):`` to obtain the same
        stable ``clock()`` and transaction-scoped ``get``/``rows`` behavior.
        """

        value = _coerce_now(now, "now")
        frames = self._frames()
        frames.append({"now": value, "tx": tx})
        try:
            yield value
        finally:
            frames.pop()

    def clock(self) -> float:
        """Return the trusted time for this thread/decision (epoch seconds)."""

        frames = getattr(self._local, "frames", None)
        if frames:
            return frames[-1]["now"]
        return self._read_clock()

    def _active_tx(self) -> Any:
        frames = getattr(self._local, "frames", None)
        if frames:
            return frames[-1].get("tx")
        return None

    def _transact(
        self,
        key: str,
        request: dict[str, Any],
        decide: Callable[[Any], tuple[list[dict[str, Any]], Any]],
        *,
        checkpoint: bool = True,
    ) -> Any:
        """Run ``Store.transact`` with one stable trusted clock per decision."""

        if not callable(decide):
            raise TypeError("decide must be callable")

        def wrapped(tx: Any) -> tuple[list[dict[str, Any]], Any]:
            now = self._read_clock()
            with self._trusted_clock(now, tx=tx):
                return decide(tx)

        return self.store.transact(key, request, wrapped, checkpoint=checkpoint)

    def _transact_at(
        self,
        now: float,
        key: str,
        request: dict[str, Any],
        decide: Callable[[Any], tuple[list[dict[str, Any]], Any]],
    ) -> Any:
        """Run one transact with a caller-held trusted time (internal scans)."""

        if not callable(decide):
            raise TypeError("decide must be callable")
        value = _coerce_now(now, "now")

        def wrapped(tx: Any) -> tuple[list[dict[str, Any]], Any]:
            with self._trusted_clock(value, tx=tx):
                return decide(tx)

        return self.store.transact(key, request, wrapped)

    def get(self, table: str, id: str) -> dict[str, Any] | None:
        """Read one projection row (active transaction view when present)."""

        tx = self._active_tx()
        if tx is not None:
            return tx.get(table, id)
        return self.store.get(table, id)

    def rows(self, table: str) -> list[dict[str, Any]]:
        """Read all rows of a projection table (allowed during recovery)."""

        tx = self._active_tx()
        if tx is not None:
            return tx.items(table)
        return self.store.items(table)

    def items(self, table: str) -> list[dict[str, Any]]:
        """Alias for :meth:`rows`."""

        return self.rows(table)

    def checkpoint_status(self) -> dict[str, Any]:
        """Validate the latest checkpoint and live caches (read-only).

        Returns the report from :meth:`dart_core.store.Store.inspect_latest_checkpoint`:
        ``status`` (``valid``/``invalid``/``missing``), ``reason``,
        ``checkpoint_id``/``seq``/``digest``, ``cache_matches_ledger`` and
        cache/chain diagnostics.  It never changes the dispatch gate.
        """

        return self.store.inspect_latest_checkpoint()

    def close(self) -> None:
        """Close the underlying Store.  Idempotent; gate state is persisted."""

        self.store.close()

    def __enter__(self) -> "RuntimeBase":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()

    # ------------------------------------------------------------------
    # Persisted gate lifecycle
    # ------------------------------------------------------------------
    @staticmethod
    def _closed_gate(
        previous: Mapping[str, Any] | None,
        *,
        reason: str,
        now: float,
        command_key: str,
        snapshot_restore: bool,
        restored_cursor: list[Any] | None,
    ) -> dict[str, Any]:
        prev = dict(previous) if isinstance(previous, Mapping) else {}
        sticky = bool(prev.get("snapshot_restore")) or snapshot_restore
        if prev.get("restored_cursor") is not None:
            restored = prev.get("restored_cursor")
        elif snapshot_restore and restored_cursor is not None:
            restored = list(restored_cursor)
        else:
            restored = None
        return {
            "id": DISPATCH_GATE_ID,
            "kind": "dispatch_gate",
            "status": "closed",
            "reason": reason,
            "snapshot_restore": sticky,
            "restored_cursor": restored,
            "generation": int(prev.get("generation", 0)) + 1,
            "updated_at": now,
            "updated_by": command_key,
            "recovery_complete": False,
            "recovery_key": None,
            "recovery_evidence": None,
            "recovery_cursor": None,
            "recovered_at": None,
            "release": None,
        }

    def _initialize_gate(self) -> None:
        cursor = self.store.cursor()
        previous = self.store.get(_GATE_TABLE, DISPATCH_GATE_ID)
        # An empty event chain with pre-existing projection/receipt/checkpoint
        # rows is not a fresh store: keep dispatch closed so recovery can
        # rebuild or reject those caches from the (empty) event chain.
        is_new = (
            cursor[0] == 0 and previous is None and self.store.is_pristine()
        )
        restored_cursor = (
            [int(cursor[0]), str(cursor[1])]
            if self._snapshot_restore
            and not (
                isinstance(previous, Mapping)
                and previous.get("restored_cursor") is not None
            )
            else None
        )

        if is_new and not self._snapshot_restore:
            command_key = "runtime:dispatch_gate:init:" + uuid.uuid4().hex

            def decide_new(tx: Any) -> tuple[list[dict[str, Any]], Any]:
                if tx.get(_GATE_TABLE, DISPATCH_GATE_ID) is not None:
                    raise _GateAlreadyInitialized()
                now = self.clock()
                gate = {
                    "id": DISPATCH_GATE_ID,
                    "kind": "dispatch_gate",
                    "status": "open",
                    "reason": "new",
                    "snapshot_restore": False,
                    "restored_cursor": None,
                    "generation": 1,
                    "updated_at": now,
                    "updated_by": command_key,
                    "recovery_complete": False,
                    "recovery_key": None,
                    "recovery_evidence": None,
                    "recovery_cursor": None,
                    "recovered_at": None,
                    "release": None,
                }
                result = {
                    "status": "open",
                    "reason": "new",
                    "snapshot_restore": False,
                    "generation": 1,
                }
                return (
                    [
                        _gate_event(
                            "runtime.dispatch_gate.opened",
                            gate,
                            subject={"gate": DISPATCH_GATE_ID},
                            data={"reason": "new", "snapshot_restore": False},
                        )
                    ],
                    result,
                )

            try:
                self._transact(
                    command_key,
                    {
                        "operation": "initialize_dispatch_gate",
                        "snapshot_restore": False,
                    },
                    decide_new,
                )
                return
            except _GateAlreadyInitialized:
                pass

        command_key = "runtime:dispatch_gate:close:" + uuid.uuid4().hex
        reason = "snapshot_restore" if self._snapshot_restore else "reopen"

        def decide_closed(tx: Any) -> tuple[list[dict[str, Any]], Any]:
            now = self.clock()
            prev = tx.get(_GATE_TABLE, DISPATCH_GATE_ID)
            gate = self._closed_gate(
                prev,
                reason=reason,
                now=now,
                command_key=command_key,
                snapshot_restore=self._snapshot_restore,
                restored_cursor=restored_cursor,
            )
            result = {
                "status": "closed",
                "reason": reason,
                "snapshot_restore": gate["snapshot_restore"],
                "restored_cursor": gate["restored_cursor"],
                "generation": gate["generation"],
            }
            return (
                [
                    _gate_event(
                        "runtime.dispatch_gate.closed",
                        gate,
                        subject={"gate": DISPATCH_GATE_ID},
                        data={
                            "reason": reason,
                            "snapshot_restore": gate["snapshot_restore"],
                            "recovery_required": True,
                        },
                    )
                ],
                result,
            )

        self._transact(
            command_key,
            {
                "operation": "close_dispatch_gate",
                "reason": reason,
                "snapshot_restore": self._snapshot_restore,
                "restored_cursor": restored_cursor,
            },
            decide_closed,
        )

    # ------------------------------------------------------------------
    # Dispatch gate
    # ------------------------------------------------------------------
    def _require_open(self, tx: Any, task_id: str | None = None) -> None:
        """Validate the persisted gate and unresolved Effects/exposures.

        Raises ``ValueError`` when dispatch is not permitted.  This is a
        dispatch-only check: reconciliation and receipt writes must not call it.
        """

        if task_id is not None and not _nonempty_str(task_id):
            raise ValueError("task_id must be a non-empty string or None")
        reader = tx if tx is not None else self._active_tx()
        if reader is None:
            reader = self.store
        gate = reader.get(_GATE_TABLE, DISPATCH_GATE_ID)
        if not isinstance(gate, Mapping):
            raise ValueError(
                "runtime dispatch gate is missing; recover is required"
            )
        if gate.get("status") != "open":
            raise ValueError(
                "runtime dispatch is closed "
                f"({gate.get('reason', 'recovery required')})"
            )
        if bool(gate.get("snapshot_restore")):
            release = gate.get("release")
            if not (
                isinstance(release, Mapping)
                and release.get("recovery_key") == gate.get("recovery_key")
                and isinstance(release.get("evidence"), Mapping)
                and isinstance(gate.get("recovery_evidence"), Mapping)
            ):
                raise ValueError(
                    "snapshot-restored runtime has no trusted release; "
                    "dispatch is closed"
                )
        pending = _pending_items(reader, task_id)
        if pending["pending_effects"] or pending["pending_exposures"]:
            details: list[str] = []
            if pending["pending_effects"]:
                details.append(
                    "effects=" + ",".join(pending["pending_effects"])
                )
            if pending["pending_exposures"]:
                details.append(
                    "exposures=" + ",".join(pending["pending_exposures"])
                )
            scope = f"task {task_id!r}" if task_id is not None else "runtime"
            raise ValueError(
                f"{scope} dispatch blocked by unreconciled "
                + "; ".join(details)
            )

    def recover(
        self,
        key: str,
        *,
        snapshot_evidence: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Replay the ledger, keep dispatch closed, and report blockers.

        Replay first closes dispatch persistently, then validates the latest
        checkpoint/caches against the event chain and records a distinct audit
        event: ``checkpoint.verified``, ``checkpoint.missing``,
        ``checkpoint.invalid`` (corrupt or transitional checkpoint), or
        ``checkpoint.cache_invalid`` (valid checkpoint but projection/receipt
        caches differ from the ledger).  It then runs ``Store.rebuild``
        (event-chain verification and full projection restoration) and records
        an audit report while dispatch remains closed.  Unresolved
        Effects/exposures are listed as ``pending_effects``/``pending_exposures``;
        retries already covered by a fresh same-key authorization are listed
        separately.  The report includes ``checkpoint_status``,
        ``checkpoint_reason``, ``checkpoint_id``, ``checkpoint_seq``,
        ``checkpoint_audit_event`` and ``checkpoint_cache_matches_ledger`` so a
        damaged checkpoint is never silently treated as a clean start.

        ``snapshot_evidence`` is only meaningful for a snapshot-restored
        runtime and must be an explicit object from an operator adapter:

        ``{"kind": "external_reconciliation", "adapter": str,
        "credential": str|object, "effects"?: [id], "exposures"?: [id],
        "cursor"?: [seq, digest]}``
            Explicit external reconciliation credentials; a supplied cursor
            is checked in the same way.

        This method never opens dispatch.  A later ``release_dispatch`` is
        required after reviewing the report and reconciling all blockers.
        Invalid evidence or a failed rebuild leaves the persisted gate closed.
        Repeating the same recovery key returns the already recorded report
        and does not duplicate audit events or checkpoints.
        """

        _require_key(key)
        if snapshot_evidence is not None and not isinstance(
            snapshot_evidence, Mapping
        ):
            raise ValueError("snapshot_evidence must be a JSON object or None")

        close_key = f"recover:{key}:close"

        def decide_close(tx: Any) -> tuple[list[dict[str, Any]], Any]:
            now = self.clock()
            prev = tx.get(_GATE_TABLE, DISPATCH_GATE_ID)
            gate = self._closed_gate(
                prev,
                reason="recover",
                now=now,
                command_key=close_key,
                snapshot_restore=self._snapshot_restore,
                restored_cursor=None,
            )
            result = {
                "key": key,
                "status": "closed",
                "reason": "recover",
                "snapshot_restore": gate["snapshot_restore"],
                "generation": gate["generation"],
            }
            return (
                [
                    _gate_event(
                        "runtime.dispatch_gate.closed",
                        gate,
                        subject={"gate": DISPATCH_GATE_ID, "recovery_key": key},
                        data={
                            "reason": "recover",
                            "snapshot_restore": gate["snapshot_restore"],
                            "recovery_key": key,
                        },
                    )
                ],
                result,
            )

        self._transact(
            close_key,
            {"operation": "recover", "step": "close", "key": key},
            decide_close,
            checkpoint=False,
        )

        checkpoint_key = f"recover:{key}:checkpoint-audit"

        def decide_checkpoint_audit(
            tx: Any,
        ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            inspection = self.store.inspect_latest_checkpoint()
            status = inspection.get("status")
            cache_ok = bool(inspection.get("cache_matches_ledger"))
            if status == "invalid":
                audit_type = "checkpoint.invalid"
            elif not cache_ok:
                audit_type = "checkpoint.cache_invalid"
            elif status == "missing":
                audit_type = "checkpoint.missing"
            else:
                audit_type = "checkpoint.verified"
            audit = {
                "status": status,
                "reason": inspection.get("reason"),
                "checkpoint_id": inspection.get("checkpoint_id"),
                "seq": inspection.get("seq"),
                "digest": inspection.get("digest"),
                "cache_matches_ledger": cache_ok,
                "cache_reason": inspection.get("cache_reason"),
                "audit_event": audit_type,
                "recovery_key": key,
            }
            event = {
                "type": audit_type,
                "subject": {
                    "recovery_key": key,
                    "checkpoint_id": inspection.get("checkpoint_id"),
                },
                "data": {
                    "status": status,
                    "reason": inspection.get("reason"),
                    "checkpoint_id": inspection.get("checkpoint_id"),
                    "seq": inspection.get("seq"),
                    "digest": inspection.get("digest"),
                    "cache_matches_ledger": cache_ok,
                    "cache_reason": inspection.get("cache_reason"),
                    "recovery_key": key,
                },
                "changes": [],
            }
            return [event], audit

        checkpoint_audit = self._transact(
            checkpoint_key,
            {"operation": "recover", "step": "checkpoint_audit", "key": key},
            decide_checkpoint_audit,
        )

        rebuilt = self.store.rebuild()
        replayed_cursor = [int(rebuilt["seq"]), str(rebuilt["digest"])]

        gate_after_rebuild = self.store.get(_GATE_TABLE, DISPATCH_GATE_ID)
        gate_after_rebuild = (
            gate_after_rebuild
            if isinstance(gate_after_rebuild, Mapping)
            else {}
        )
        restored_cursor = gate_after_rebuild.get("restored_cursor")
        expected_cursor = (
            restored_cursor
            if restored_cursor is not None
            else replayed_cursor
        )
        normalised_evidence: dict[str, Any] | None = None
        if snapshot_evidence is not None:
            normalised_evidence = _validate_snapshot_evidence(
                snapshot_evidence, expected_cursor=expected_cursor
            )

        report_key = f"recover:{key}:report"

        def decide_report(tx: Any) -> tuple[list[dict[str, Any]], Any]:
            now = self.clock()
            gate = tx.get(_GATE_TABLE, DISPATCH_GATE_ID)
            if not isinstance(gate, Mapping):
                raise ValueError(
                    "runtime dispatch gate is missing during recovery report"
                )
            prev = dict(gate)
            sticky = bool(prev.get("snapshot_restore")) or self._snapshot_restore
            pending = _pending_items(tx, None)
            due_timers = _due_timer_ids(tx, now)
            unresolved = bool(
                pending["pending_effects"] or pending["pending_exposures"]
            )
            releasable = not unresolved and (
                not sticky or normalised_evidence is not None
            )
            new_gate = dict(prev)
            new_gate.update(
                {
                    "id": DISPATCH_GATE_ID,
                    "status": "closed",
                    "reason": "recover",
                    "snapshot_restore": sticky,
                    "generation": int(prev.get("generation", 0)) + 1,
                    "updated_at": now,
                    "updated_by": report_key,
                    "recovery_complete": True,
                    "recovery_key": key,
                    "recovery_evidence": normalised_evidence,
                    "recovery_cursor": replayed_cursor,
                    "recovered_at": now,
                    "release": None,
                }
            )
            report = {
                "key": key,
                "status": "closed",
                "reason": "recover",
                "dispatch_open": False,
                "dispatch_closed": True,
                "snapshot_restore": sticky,
                "snapshot_evidence": normalised_evidence,
                "snapshot_evidence_valid": normalised_evidence is not None,
                "recovery_complete": True,
                "recovery_key": key,
                "replayed_cursor": replayed_cursor,
                "checkpoint_status": checkpoint_audit.get("status"),
                "checkpoint_reason": checkpoint_audit.get("reason"),
                "checkpoint_id": checkpoint_audit.get("checkpoint_id"),
                "checkpoint_seq": checkpoint_audit.get("seq"),
                "checkpoint_digest": checkpoint_audit.get("digest"),
                "checkpoint_audit_event": checkpoint_audit.get("audit_event"),
                "checkpoint_cache_matches_ledger": checkpoint_audit.get(
                    "cache_matches_ledger"
                ),
                "checkpoint_cache_reason": checkpoint_audit.get("cache_reason"),
                "rebuilt_from_event_chain": True,
                "pending_effects": pending["pending_effects"],
                "pending_exposures": pending["pending_exposures"],
                "pending_effect_count": len(pending["pending_effects"]),
                "pending_exposure_count": len(pending["pending_exposures"]),
                "retry_authorized_effects": pending["retry_authorized_effects"],
                "retry_authorized_exposures": pending[
                    "retry_authorized_exposures"
                ],
                "due_timers": due_timers,
                "unresolved": unresolved,
                "releasable": releasable,
                "recovered_at": now,
                "generation": new_gate["generation"],
            }
            event = _gate_event(
                "runtime.recovery.reported",
                new_gate,
                subject={"gate": DISPATCH_GATE_ID, "recovery_key": key},
                data={
                    "recovery_key": key,
                    "replayed_cursor": replayed_cursor,
                    "checkpoint_status": checkpoint_audit.get("status"),
                    "checkpoint_reason": checkpoint_audit.get("reason"),
                    "checkpoint_id": checkpoint_audit.get("checkpoint_id"),
                    "checkpoint_audit_event": checkpoint_audit.get("audit_event"),
                    "checkpoint_cache_matches_ledger": checkpoint_audit.get(
                        "cache_matches_ledger"
                    ),
                    "pending_effects": pending["pending_effects"],
                    "pending_exposures": pending["pending_exposures"],
                    "retry_authorized_effects": pending[
                        "retry_authorized_effects"
                    ],
                    "retry_authorized_exposures": pending[
                        "retry_authorized_exposures"
                    ],
                    "due_timers": due_timers,
                    "snapshot_restore": sticky,
                    "snapshot_evidence_valid": normalised_evidence is not None,
                    "releasable": releasable,
                },
            )
            return [event], report

        return self._transact(
            report_key,
            {
                "operation": "recover",
                "step": "report",
                "key": key,
                "snapshot_evidence": normalised_evidence,
            },
            decide_report,
        )

    def release_dispatch(
        self,
        key: str,
        *,
        recovery_key: str,
        authority: str,
        evidence: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Explicit operator/adapter interface that reopens dispatch.

        Preconditions, all checked in the same transaction that opens the gate:
        a closed gate with a completed ``recover(recovery_key)``; no blocking
        Effects/exposures; and, for a snapshot-restored database, valid
        external-reconciliation evidence recorded by that recovery.
        ``evidence`` is structured and must bind the same
        ``recovery_key``:

        * operator: ``{"kind": "operator_release", "operator_id": str,
          "recovery_key": recovery_key}``
        * adapter: ``{"kind": "adapter_release", "adapter": str,
          "credential": str|object, "recovery_key": recovery_key}``

        Booleans or free-form "allow" fields are rejected.  The command itself
        is deduplicated by the caller-supplied ``key``.

        The same transaction also re-verifies the latest checkpoint and the
        live projection/receipt caches against the event chain.  A corrupt or
        missing checkpoint, or a cache that differs from the ledger, refuses
        the release (``ValueError``) and leaves dispatch closed until
        ``recover()`` restores the caches from the event chain.
        """

        _require_key(key)
        _require_key(recovery_key, "recovery_key")
        normalised = _validate_release_evidence(
            authority, evidence, recovery_key
        )
        request = {
            "operation": "release_dispatch",
            "recovery_key": recovery_key,
            "authority": authority,
            "evidence": normalised,
        }

        def decide(tx: Any) -> tuple[list[dict[str, Any]], Any]:
            now = self.clock()
            gate = tx.get(_GATE_TABLE, DISPATCH_GATE_ID)
            if not isinstance(gate, Mapping):
                raise ValueError(
                    "runtime dispatch gate is missing; recover is required"
                )
            if gate.get("status") != "closed":
                raise ValueError("dispatch is not closed; release is not applicable")
            if (
                gate.get("recovery_complete") is not True
                or gate.get("recovery_key") != recovery_key
            ):
                raise ValueError(
                    "release requires a completed recover() for recovery_key"
                )
            integrity = self.store.inspect_latest_checkpoint()
            if integrity.get("status") != "valid" or not integrity.get(
                "cache_matches_ledger"
            ):
                raise ValueError(
                    "cannot release dispatch: checkpoint/cache integrity check "
                    f"failed (checkpoint={integrity.get('status')}, "
                    f"reason={integrity.get('reason')}, "
                    f"cache_reason={integrity.get('cache_reason')}); "
                    "run recover() again"
                )
            pending = _pending_items(tx, None)
            if pending["pending_effects"] or pending["pending_exposures"]:
                raise ValueError(
                    "cannot release dispatch with unreconciled Effects or exposures"
                )
            sticky = bool(gate.get("snapshot_restore")) or self._snapshot_restore
            stored_evidence = gate.get("recovery_evidence")
            if sticky:
                if not isinstance(stored_evidence, Mapping):
                    raise ValueError(
                        "snapshot-restored runtime requires trusted "
                        "snapshot_evidence supplied to recover()"
                    )
                expected_cursor = gate.get("restored_cursor")
                if expected_cursor is None:
                    expected_cursor = gate.get("recovery_cursor")
                if expected_cursor is None:
                    raise ValueError(
                        "snapshot-restored runtime has no recovery cursor"
                    )
                _validate_snapshot_evidence(
                    stored_evidence, expected_cursor=expected_cursor
                )
            release_record = {
                "authority": authority,
                "evidence": normalised,
                "recovery_key": recovery_key,
                "at": now,
            }
            new_gate = dict(gate)
            new_gate.update(
                {
                    "id": DISPATCH_GATE_ID,
                    "status": "open",
                    "reason": "released",
                    "snapshot_restore": sticky,
                    "generation": int(gate.get("generation", 0)) + 1,
                    "updated_at": now,
                    "updated_by": key,
                    "release": release_record,
                }
            )
            report = {
                "key": key,
                "status": "open",
                "reason": "released",
                "dispatch_open": True,
                "dispatch_closed": False,
                "generation": new_gate["generation"],
                "snapshot_restore": sticky,
                "recovery_key": recovery_key,
                "authority": authority,
                "release_evidence": normalised,
                "released_at": now,
                "pending_effects": [],
                "pending_exposures": [],
                "retry_authorized_effects": pending[
                    "retry_authorized_effects"
                ],
                "retry_authorized_exposures": pending[
                    "retry_authorized_exposures"
                ],
            }
            event = _gate_event(
                "runtime.dispatch_gate.opened",
                new_gate,
                subject={
                    "gate": DISPATCH_GATE_ID,
                    "recovery_key": recovery_key,
                },
                data={
                    "reason": "released",
                    "authority": authority,
                    "recovery_key": recovery_key,
                    "snapshot_restore": sticky,
                    "generation": new_gate["generation"],
                },
            )
            return [event], report

        revalidate = getattr(self, "_revalidate_before_work", None)
        if callable(revalidate):
            revalidate(key)
        return self._transact(key, request, decide)

    # ------------------------------------------------------------------
    # Durable timers
    # ------------------------------------------------------------------
    def _on_timer_fired(
        self, tx: Any, timer: Mapping[str, Any], now: float
    ) -> tuple[list[dict[str, Any]], Any]:
        """Hook for domain timers; return additional events and detail.

        ``tx`` is the active transaction view, the timer is the current row,
        and dispatch has already passed ``_require_open(tx, task_id)``.  The
        base always records the one-way timer transition itself, so an
        override must only add domain events (for example timeout a started
        attempt) and must not rewrite the timer row.
        """

        return [], None

    def run_due_timers(self, key: str) -> dict[str, Any]:
        """Advance every pending timer due at the trusted scan time, once.

        Each timer transition runs in its own ``Store.transact`` command with
        the stable id ``f"{key}:timer:{timer_id}:{token}"``.  ``token`` binds
        the scheduled due time, revision/generation/version, and kind, so a
        retry of the same scan or timer uses the same command id.  The timer
        row is marked fired inside that same transaction; another scan skips
        it.  Before advancing, the transaction calls ``_require_open`` with
        the timer's task id, so a pending Effect/exposure or a closed gate
        blocks the timer instead of being bypassed.  Blocked timers consume no
        key and remain pending for a later scan.
        """

        _require_key(key)
        now = self._read_clock()
        due_ids: list[str] = []
        fired: list[str] = []
        blocked: list[dict[str, str]] = []
        invalid: list[str] = []
        results: dict[str, Any] = {}

        for timer in self.store.items("timers"):
            timer_id = timer.get("id")
            if not _nonempty_str(timer_id):
                invalid.append(_row_id(timer))
                continue
            if not _timer_pending(timer):
                continue
            due = _timer_due_time(timer)
            if due is None:
                invalid.append(timer_id)
                continue
            if due > now:
                continue
            due_ids.append(timer_id)
            token = _timer_token(timer)
            command_key = f"{key}:timer:{timer_id}:{token}"
            request = {
                "operation": "run_due_timers",
                "timer_id": timer_id,
                "due": due,
                "token": token,
                "scan_key": key,
            }

            def decide(tx: Any) -> tuple[list[dict[str, Any]], Any]:
                current = tx.get("timers", timer_id)
                if not isinstance(current, Mapping) or not _timer_pending(current):
                    raise ValueError("timer is no longer pending")
                current_due = _timer_due_time(current)
                if current_due is None or current_due > self.clock():
                    raise ValueError("timer is no longer due")
                if _timer_token(current) != token:
                    raise ValueError("timer changed; rescan required")
                self._require_open(tx, _row_owner(current))
                extra_events, detail = self._on_timer_fired(
                    tx, current, self.clock()
                )
                if not isinstance(extra_events, list):
                    raise TypeError(
                        "_on_timer_fired must return (events, detail)"
                    )
                fired_row = dict(current)
                fired_row.update(
                    {
                        "id": timer_id,
                        "status": "fired",
                        "fired_at": self.clock(),
                        "fired_by": command_key,
                    }
                )
                fired_event = {
                    "type": "timer.fired",
                    "subject": {"timer_id": timer_id},
                    "data": {
                        "timer_id": timer_id,
                        "task_id": _row_owner(current),
                        "kind": current.get("kind"),
                        "due_at": current_due,
                        "fired_at": self.clock(),
                        "command_key": command_key,
                    },
                    "changes": [
                        {
                            "table": "timers",
                            "id": timer_id,
                            "value": fired_row,
                        }
                    ],
                }
                result = {
                    "timer_id": timer_id,
                    "status": "fired",
                    "fired_at": self.clock(),
                    "command_key": command_key,
                    "detail": detail,
                }
                return [*extra_events, fired_event], result

            try:
                result = self._transact_at(now, command_key, request, decide)
            except ValueError as exc:
                blocked.append({"id": timer_id, "reason": str(exc)})
                continue
            fired.append(timer_id)
            results[timer_id] = result

        report = {
            "key": key,
            "now": now,
            "due": sorted(due_ids),
            "fired": sorted(fired),
            "advanced": sorted(fired),
            "blocked": sorted(blocked, key=lambda item: item["id"]),
            "invalid": sorted(invalid),
            "results": results,
        }
        return report

    def scan_due_timers(self, key: str) -> dict[str, Any]:
        """Alias for :meth:`run_due_timers`."""

        return self.run_due_timers(key)

    def scan_timers(self, key: str) -> dict[str, Any]:
        """Alias for :meth:`run_due_timers`."""

        return self.run_due_timers(key)

    # ------------------------------------------------------------------
    # Snapshot backup
    # ------------------------------------------------------------------
    def snapshot(self, path: str | os.PathLike[str]) -> tuple[int, str]:
        """Write a consistent standalone SQLite backup via ``Store.backup``.

        The live database is not modified.  Restoring the file requires
        constructing the runtime with ``snapshot_restore=True`` or opening the
        marked backup directly to persist the sticky snapshot hold before any
        command is accepted.  The returned ``(seq, digest)`` is the backup's
        cursor (the restored snapshot cursor).
        """

        return self.store.backup(path)

    def backup(self, path: str | os.PathLike[str]) -> tuple[int, str]:
        """Alias for :meth:`snapshot`."""

        return self.snapshot(path)


__all__ = ["DISPATCH_GATE_ID", "RuntimeBase"]
