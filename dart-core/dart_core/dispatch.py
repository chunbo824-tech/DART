"""Durable effect dispatch and side-effect exposure transactions (P2).

``DispatchMixin`` supplies the section 8 write paths on top of the existing
SQLite :class:`dart_core.store.Store`.  It never talks to a worker or any
external service.  A host runtime mixes it in and provides:

* ``store`` -- an open ``Store``;
* ``workspace`` -- the host workspace (unused here, kept for the host API);
* ``clock()`` -- a finite numeric current time;
* ``_require_open(tx, task_id=None)`` -- the dispatch control gate, raising
  ``ValueError`` when the task is paused, cancelled, or otherwise closed.

All mutations happen in ``Store.transact(key, request, decide)``.  The caller's
``key`` is the command dedupe key.  Duplicate keys replay the stored receipt
and therefore never run ``decide`` a second time.

Public effect protocol
----------------------
``prepare_effect(key, attempt_id, operation_key, params)``
    Create (or reuse across attempts) one logical effect, keyed by task and
    ``operation_key``.  Different params for the same logical effect are
    rejected.  A duplicate never resets an existing outcome.

``authorize_effect(key, effect_id, attempt_id, *, dedupe_until=None,
acceptance_deadline=None)``
    Run the pure :func:`dart_core.effects.retry_decision`.  Only ``allow``
    issues one fresh authorization.  Issuing an authorization also records
    ``outcome="unknown"`` / ``may_have_dispatched=True`` and supersedes any
    older unconsumed authorization for the effect, so at most one fresh
    authorization is claimable.  ``reconcile`` / ``confirmed_effective`` only
    record evidence and issue nothing.  When ``dedupe_until`` is ``None`` the
    value already stored on the effect is used.

``claim_dispatch(key, authorization_id, *, acceptance_deadline=None)``
    The actual dispatch gate.  It re-checks the task control gate, the current
    started candidate attempt/generation, the authorization state, the
    acceptance deadline, and (when the authorization came through the same-key
    dedupe branch) that ``now <= acceptance_deadline < dedupe_until``.  A
    successful claim commits single consumption and returns a one-shot
    :class:`DispatchPermit`.  Only a claim whose own transaction ran returns a
    permit; replaying the same command key returns a plain non-sendable
    result, as does a restart.  A new command key targeting an already claimed
    authorization raises ``ValueError``.  ``acceptance_deadline=None`` falls
    back to the bound stored on the authorization, if any.

    ``DispatchPermit`` is a ``dict`` carrying the dispatch payload and
    ``sendable``.  ``permit.send(callable, *args, **kwargs)`` invokes the
    callable at most once; a copied plain dict has no ``send`` method.  At the
    moment ``send`` is called it re-reads the trusted runtime ``clock()`` and
    enforces the already-validated acceptance deadline and, for a same-key
    dedupe retry, the dedupe window.  If the window has passed, the permit is
    consumed without calling the callable and the durable claim is marked as
    needing reconciliation (outcome stays ``unknown``).  An initial
    authorization, or a retry whose old invocation is confirmed unable to
    apply, may omit ``acceptance_deadline``; an explicitly supplied deadline
    is always enforced.  ``dispatch_once(key, authorization_id, sender=None,
    *args, acceptance_deadline=None, **kwargs)`` is the convenience one-shot
    entry: it calls ``sender`` only for the winning, still-live claim.

``record_effect_receipt(key, effect_id, outcome=None, attempt_id=None, *,
evidence=None, old_cannot_apply=None, dedupe_until=None,
acceptance_deadline=None)``
    Record a worker receipt or a read-only reconciliation result.  An old
    attempt may be named; current-attempt and control gates are deliberately
    not required for evidence.  ``effective`` / ``confirmed_effective`` only
    records evidence and marks the effect effective (never authorizes).
    ``unknown`` / ``reconcile`` immediately requires reconciliation, without
    any attempt/time threshold, while keeping ``outcome="unknown"`` so a
    still-valid same-key dedupe window may later permit one fresh
    authorization.  ``known_ineffective`` requires positive
    ``old_cannot_apply=True`` evidence to leave reconciliation.  Recording a
    receipt voids outstanding unconsumed authorizations for the effect.

``reconcile_effect`` / ``record_receipt`` / ``observe_effect`` are aliases for
the same receipt path; ``reconcile_effect`` with no outcome records
reconciliation directly.  ``effect_gate`` is a pure read-only preview.

Tool exposure protocol
----------------------
``register_exposure(key, attempt_id, exposure_key=None, *, tool_name=None,
activity_id=None, params=None)``
    Pre-register an exposure for any tool activity before invocation.  Identity
    is ``(task_id, activity_id, exposure_key)`` and is preserved across
    attempts; re-registering never resets an existing record.

``close_exposure(key, exposure, outcome="unknown", *, attempt_id=None,
evidence=None, old_cannot_apply=None)``
    Record reconciliation evidence and close the exposure when justified.
    ``effective`` closes as effective.  ``known_ineffective`` closes only with
    ``old_cannot_apply=True``; otherwise it moves to/report reconciliation.
    ``unknown`` (the default) moves an open exposure to reconciliation without
    a threshold.  Old attempts may be named.  ``reconcile_exposure``,
    ``reconcile_close_exposure`` and ``finish_exposure`` are aliases.

``exposure_gate(attempt_id, exposure_key=None, *, activity_id=None)``
    Read-only fail-closed check.  A missing registration -- including an
    empty exposure ledger after restart -- returns ``isolated=True`` and
    ``allowed=False``; an unresolved exposure from an old attempt is likewise
    isolated.  No automatic tool invocation happens here.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import threading
import uuid
from collections.abc import Callable, Mapping
from typing import Any

from .effects import ALLOW, CONFIRMED_EFFECTIVE, RECONCILE, retry_decision

__all__ = [
    "DispatchMixin",
    "DispatchPermit",
    "DispatchPermitUsed",
]


_EFFECT_OUTCOMES = frozenset({"prepared", "unknown", "effective", "known_ineffective"})
_RECEIPT_OUTCOMES = {
    "effective": "effective",
    "confirmed_effective": "effective",
    "known_ineffective": "known_ineffective",
    "unknown": "unknown",
    "reconcile": "unknown",
    "reconciliation": "unknown",
}
_EFFECT_TABLE = "effects"
_AUTH_TABLE = "effect_authorizations"
_EXPOSURE_TABLE = "side_effect_exposures"


class DispatchPermitUsed(ValueError):
    """Raised when a one-shot dispatch permit is used more than once."""


def _validate_json(value: Any, path: str = "$") -> None:
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"{path}: non-finite numbers are not JSON")
        return
    if isinstance(value, list):
        for index, item in enumerate(value):
            _validate_json(item, f"{path}[{index}]")
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError(f"{path}: JSON object keys must be strings")
            _validate_json(item, f"{path}.{key}")
        return
    raise ValueError(f"{path}: unsupported JSON value {type(value).__name__}")


def _canonical_json(value: Any) -> str:
    _validate_json(value)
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


def _sha256_json(value: Any) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _require_key(value: Any, field: str = "key") -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    return value


def _require_time(
    value: Any, field: str, *, allow_none: bool = True
) -> int | float | None:
    if value is None:
        if allow_none:
            return None
        raise ValueError(f"{field} must be a finite real number")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be a finite real number")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"{field} must be a finite real number")
    return value


def _json_object(value: Any, field: str, *, default: dict[str, Any] | None = None) -> dict[str, Any]:
    if value is None and default is not None:
        return copy.deepcopy(default)
    if not isinstance(value, dict):
        raise ValueError(f"{field} must be a JSON object/dict")
    try:
        text = _canonical_json(value)
    except ValueError as exc:
        raise ValueError(f"{field} must be JSON-compatible: {exc}") from exc
    return json.loads(text)


def _receipt_outcome(value: Any, field: str = "outcome") -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a string")
    try:
        return _RECEIPT_OUTCOMES[value]
    except KeyError:
        raise ValueError(
            f"{field} must be one of effective, known_ineffective, unknown, or reconcile"
        ) from None


def _looks_like_outcome(value: Any) -> bool:
    return isinstance(value, str) and value in _RECEIPT_OUTCOMES


def _change(table: str, row: Mapping[str, Any]) -> dict[str, Any]:
    return {"table": table, "id": row["id"], "value": row}


def _effect_view(effect: Mapping[str, Any], **extra: Any) -> dict[str, Any]:
    view = copy.deepcopy(dict(effect))
    view["effect_id"] = view.get("effect_id") or view.get("id")
    view.update(extra)
    return view


def _exposure_view(exposure: Mapping[str, Any], **extra: Any) -> dict[str, Any]:
    view = copy.deepcopy(dict(exposure))
    view["exposure_id"] = view.get("exposure_id") or view.get("id")
    view.update(extra)
    return view


class DispatchPermit(dict):
    """In-process single-use dispatch permit returned only by a winning claim.

    The object is a plain ``dict`` payload with ``sendable=True``.  ``send``
    marks it consumed *before* checking the trusted clock or calling the
    supplied dispatch callable, so an expired, failing, or successful send can
    never be retried with the same permit.  Converting this object to a plain
    dict produces data only, not a usable permit.
    """

    def __init__(
        self,
        record: Mapping[str, Any],
        *,
        clock: Callable[[], Any],
        acceptance_deadline: int | float | None,
        dedupe_until: int | float | None,
        dedupe_required: bool,
        on_expire: Callable[[str, int | float], Any] | None = None,
        before_send: Callable[[], Any] | None = None,
    ) -> None:
        if not callable(clock):
            raise ValueError("DispatchPermit requires a trusted callable clock")
        if before_send is not None and not callable(before_send):
            raise ValueError("before_send must be callable or None")
        super().__init__(copy.deepcopy(dict(record)))
        super().__setitem__("sendable", True)
        self._permit_lock = threading.Lock()
        self._used = False
        self._dispatched = False
        self._expired = False
        self._expiry_reason: str | None = None
        self._clock = clock
        self._acceptance_deadline = acceptance_deadline
        self._dedupe_until = dedupe_until
        self._dedupe_required = bool(dedupe_required)
        self._on_expire = on_expire
        self._before_send = before_send

    @property
    def sendable(self) -> bool:
        return not self._used

    @property
    def used(self) -> bool:
        return self._used

    @property
    def dispatched(self) -> bool:
        return self._dispatched

    @property
    def expired(self) -> bool:
        return self._expired

    @property
    def expiry_reason(self) -> str | None:
        return self._expiry_reason

    def __getitem__(self, key: str) -> Any:
        if key == "sendable":
            return self.sendable
        return super().__getitem__(key)

    def get(self, key: str, default: Any = None) -> Any:
        if key == "sendable":
            return self.sendable
        return super().get(key, default)

    def send(self, sender: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        if not callable(sender):
            raise ValueError("sender must be callable")
        with self._permit_lock:
            if self._used:
                raise DispatchPermitUsed("dispatch permit has already been used")
            self._used = True
            super().__setitem__("sendable", False)

        if self._before_send is not None:
            # The permit is already consumed.  A host freshness hook may
            # invalidate stale evidence and raise; the sender is never called.
            self._before_send()

        # A claimed permit is not yet permission to dispatch: sample the
        # trusted clock after evidence validation, immediately before sending,
        # and fail closed if the exclusive acceptance/dedupe window no longer
        # covers this instant.
        try:
            now = _require_time(self._clock(), "clock()", allow_none=False)
            assert now is not None
        except Exception as exc:
            self._expired = True
            self._expiry_reason = "trusted_clock_unavailable"
            self._notify_expired("trusted_clock_unavailable", None)
            raise ValueError(
                f"trusted clock unavailable at dispatch time: {exc}"
            ) from exc

        expired_reason: str | None = None
        if self._dedupe_required:
            # Same-key dedupe retries always need a trusted acceptance upper
            # bound lying strictly inside the still-open dedupe window.
            if (
                self._acceptance_deadline is None
                or self._dedupe_until is None
                or not (
                    now <= self._acceptance_deadline < self._dedupe_until
                )
            ):
                expired_reason = "dedupe_window_expired"
        elif (
            self._acceptance_deadline is not None
            and now > self._acceptance_deadline
        ):
            # Prepared / confirmed-old-cannot-apply dispatches do not depend
            # on dedupe, but an explicitly supplied deadline is still binding.
            expired_reason = "acceptance_deadline_passed"

        if expired_reason is not None:
            self._expired = True
            self._expiry_reason = expired_reason
            self._notify_expired(expired_reason, now)
            return False

        # The permit is consumed before the side effect; an exception from the
        # sender must go to reconciliation, never to a second use of the permit.
        self._dispatched = True
        return sender(*args, **kwargs)

    dispatch = send
    redeem = send

    def _notify_expired(self, reason: str, now: int | float | None) -> None:
        if self._on_expire is None:
            return
        try:
            self._on_expire(reason, now)
        except Exception:
            # The permit is already consumed and the sender is never called.
            # A persistence failure must not turn an expired permit into a send.
            pass

    def __call__(self, sender: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        return self.send(sender, *args, **kwargs)


class _ReadTx:
    """Minimal ``tx`` adapter for read-only checks outside a transaction."""

    def __init__(self, store: Any) -> None:
        self._store = store

    def get(self, table: str, id: str) -> dict[str, Any] | None:
        return self._store.get(table, id)

    def items(self, table: str) -> list[dict[str, Any]]:
        return self._store.items(table)


class DispatchMixin:
    """Section 8 effect dispatch and tool exposure transactions."""

    # ------------------------------------------------------------------ helpers

    def _clock_now(self) -> int | float:
        clock = getattr(self, "clock", None)
        if not callable(clock):
            raise ValueError("DispatchMixin requires a callable clock()")
        value = clock()
        result = _require_time(value, "clock()", allow_none=False)
        assert result is not None
        return result

    def _store(self) -> Any:
        store = getattr(self, "store", None)
        if store is None:
            raise ValueError("DispatchMixin requires an open store")
        return store

    @staticmethod
    def _task_id_of(task: Mapping[str, Any]) -> str:
        logical = task.get("task_id")
        if isinstance(logical, str) and logical:
            return logical
        row_id = task.get("id")
        if isinstance(row_id, str) and row_id:
            return row_id
        raise ValueError("task row has no id/task_id")

    def _task_row(self, tx: Any, task_id: str) -> dict[str, Any] | None:
        row = tx.get("tasks", task_id)
        if isinstance(row, dict) and (
            row.get("id") == task_id or row.get("task_id") == task_id
        ):
            return row
        for candidate in tx.items("tasks"):
            if candidate.get("id") == task_id or candidate.get("task_id") == task_id:
                return candidate
        return None

    def _attempt_row(self, tx: Any, attempt_id: str) -> dict[str, Any] | None:
        row = tx.get("activity_attempts", attempt_id)
        if isinstance(row, dict):
            return row
        for candidate in tx.items("activity_attempts"):
            if candidate.get("id") == attempt_id:
                return candidate
        return None

    def _require_control(self, tx: Any, task_id: str) -> None:
        gate = getattr(self, "_require_open", None)
        if not callable(gate):
            raise ValueError("DispatchMixin requires _require_open(tx, task_id)")
        gate(tx, task_id)

    def _require_current_attempt(
        self, tx: Any, task: Mapping[str, Any], attempt_id: str
    ) -> dict[str, Any]:
        attempt = self._attempt_row(tx, attempt_id)
        if attempt is None:
            raise ValueError(f"unknown activity attempt: {attempt_id!r}")
        task_id = self._task_id_of(task)
        if attempt.get("task_id") != task_id:
            raise ValueError(
                f"attempt {attempt_id!r} does not belong to task {task_id!r}"
            )
        attempt_row_id = attempt.get("id", attempt_id)
        if task.get("candidate_attempt_id") != attempt_row_id:
            raise ValueError(
                f"attempt {attempt_id!r} is not the task's current candidate attempt"
            )
        if task.get("candidate_generation") is not None:
            if attempt.get("candidate_generation") != task.get("candidate_generation"):
                raise ValueError(
                    f"attempt {attempt_id!r} does not match the current candidate generation"
                )
        if (
            task.get("candidate_id") is not None
            and attempt.get("candidate_id") is not None
            and task.get("candidate_id") != attempt.get("candidate_id")
        ):
            raise ValueError(
                f"attempt {attempt_id!r} does not match the current candidate id"
            )
        if attempt.get("status") != "started":
            raise ValueError(f"attempt {attempt_id!r} is not started")
        return attempt

    @staticmethod
    def _void_issued_authorizations(
        tx: Any, effect_id: str, now: int | float, reason: str
    ) -> tuple[list[dict[str, Any]], list[str]]:
        changes: list[dict[str, Any]] = []
        voided: list[str] = []
        for auth in tx.items(_AUTH_TABLE):
            if auth.get("effect_id") != effect_id:
                continue
            if auth.get("status") != "issued" or auth.get("consumed"):
                continue
            updated = copy.deepcopy(auth)
            updated["status"] = "voided"
            updated["voided_at"] = now
            updated["voided_reason"] = reason
            updated["may_have_dispatched"] = bool(auth.get("may_have_dispatched", False))
            changes.append(_change(_AUTH_TABLE, updated))
            voided.append(str(auth.get("id", "")))
        return changes, voided

    def _find_exposure(self, tx: Any, identifier: str) -> dict[str, Any]:
        row = tx.get(_EXPOSURE_TABLE, identifier)
        if isinstance(row, dict):
            return row
        matches = [
            item
            for item in tx.items(_EXPOSURE_TABLE)
            if item.get("exposure_key") == identifier
        ]
        if len(matches) == 1:
            return matches[0]
        if not matches:
            raise ValueError(f"unknown exposure: {identifier!r}")
        raise ValueError(
            f"exposure key {identifier!r} is ambiguous across tasks; pass exposure_id"
        )

    # ------------------------------------------------------------- effect paths

    def prepare_effect(
        self,
        key: str,
        attempt_id: str,
        operation_key: str,
        params: dict[str, Any],
    ) -> dict[str, Any]:
        """Create or preserve the logical effect for (task, operation_key)."""

        _require_key(key)
        _require_key(attempt_id, "attempt_id")
        _require_key(operation_key, "operation_key")
        params_norm = _json_object(params, "params")
        request = {
            "op": "prepare_effect",
            "attempt_id": attempt_id,
            "operation_key": operation_key,
            "params": params_norm,
        }
        store = self._store()

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            attempt = self._attempt_row(tx, attempt_id)
            if attempt is None:
                raise ValueError(f"unknown activity attempt: {attempt_id!r}")
            attempt_task = attempt.get("task_id")
            if not isinstance(attempt_task, str) or not attempt_task:
                raise ValueError(f"attempt {attempt_id!r} has no task_id")
            task = self._task_row(tx, attempt_task)
            if task is None:
                raise ValueError(f"unknown task: {attempt_task!r}")
            task_id = self._task_id_of(task)
            if task_id != attempt_task:
                raise ValueError(
                    f"attempt {attempt_id!r} does not belong to task {task_id!r}"
                )
            now = self._clock_now()
            params_digest = _sha256_json(params_norm)
            effect_id = "eff_" + _sha256_json(
                {"task_id": task_id, "operation_key": operation_key}
            )[:32]

            existing = tx.get(_EFFECT_TABLE, effect_id)
            if existing is None:
                for candidate in tx.items(_EFFECT_TABLE):
                    if (
                        candidate.get("task_id") == task_id
                        and candidate.get("operation_key") == operation_key
                    ):
                        existing = candidate
                        break
            if existing is not None:
                if existing.get("task_id") not in (None, task_id) or existing.get(
                    "operation_key"
                ) not in (None, operation_key):
                    raise ValueError("effect identity collision")
                stored_digest = existing.get("params_digest")
                if stored_digest is not None and stored_digest != params_digest:
                    raise ValueError(
                        f"operation_key {operation_key!r} is already bound to different params"
                    )
                stored_params = existing.get("params")
                if stored_params is not None and stored_params != params_norm:
                    raise ValueError(
                        f"operation_key {operation_key!r} is already bound to different params"
                    )
                return [], _effect_view(existing, created=False)

            row: dict[str, Any] = {
                "id": effect_id,
                "task_id": task_id,
                "activity_id": attempt.get("activity_id"),
                "operation_key": operation_key,
                "params": copy.deepcopy(params_norm),
                "params_digest": params_digest,
                "outcome": "prepared",
                "status": "prepared",
                "old_cannot_apply": False,
                "dedupe_until": None,
                "acceptance_deadline": None,
                "last_acceptance_deadline": None,
                "attempt_id": attempt_id,
                "prepared_attempt_id": attempt_id,
                "may_have_dispatched": False,
                "authorization_count": 0,
                "last_authorization_id": None,
                "reconciliation_required": False,
                "reconciliation_count": 0,
                "effective_confirmed": False,
                "evidence": [],
                "evidence_count": 0,
                "created_at": now,
                "updated_at": now,
            }
            event = {
                "type": "effect.prepared",
                "subject": {"effect_id": effect_id, "task_id": task_id},
                "data": {
                    "operation_key": operation_key,
                    "params_digest": params_digest,
                    "attempt_id": attempt_id,
                },
                "changes": [_change(_EFFECT_TABLE, row)],
            }
            return [event], _effect_view(row, created=True)

        return store.transact(key, request, decide)

    def _authorize_effect_tx(
        self,
        tx: Any,
        effect: Mapping[str, Any],
        task: Mapping[str, Any],
        attempt: Mapping[str, Any],
        *,
        now: int | float,
        dedupe_arg: int | float | None,
        deadline_arg: int | float | None,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Apply the section 8.3 gate and build one authorization event."""

        task_id = self._task_id_of(task)
        effect_id = effect.get("id")
        attempt_id = attempt.get("id") or attempt.get("attempt_id")
        for field in ("outcome", "operation_key", "params_digest"):
            if field not in effect:
                raise ValueError(f"effect {effect_id!r} is missing {field}")
        effective_dedupe = (
            effect.get("dedupe_until") if dedupe_arg is None else dedupe_arg
        )
        gate_input = {
            "outcome": effect.get("outcome"),
            "old_cannot_apply": effect.get("old_cannot_apply", False),
            "dedupe_until": effective_dedupe,
            "operation_key": effect.get("operation_key"),
            "params_digest": effect.get("params_digest"),
        }
        try:
            decision = retry_decision(
                gate_input, now, acceptance_deadline=deadline_arg
            )
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"effect {effect_id!r} is invalid for retry gate: {exc}"
            ) from exc

        updated = copy.deepcopy(dict(effect))
        updated["dedupe_until"] = effective_dedupe
        updated["acceptance_deadline"] = deadline_arg
        updated["last_acceptance_deadline"] = deadline_arg
        updated["last_gate"] = decision
        updated["last_gate_at"] = now
        updated["updated_at"] = now

        if decision == ALLOW:
            outcome_before = effect.get("outcome")
            dedupe_required = not (
                outcome_before == "prepared"
                or (
                    outcome_before == "known_ineffective"
                    and effect.get("old_cannot_apply", False) is True
                )
            )
            superseded_changes, superseded_ids = self._void_issued_authorizations(
                tx, effect_id, now, "superseded_by_new_authorization"
            )
            auth_id = "auth_" + uuid.uuid4().hex
            auth: dict[str, Any] = {
                "id": auth_id,
                "authorization_id": auth_id,
                "effect_id": effect_id,
                "task_id": task_id,
                "attempt_id": attempt_id,
                "activity_id": attempt.get("activity_id"),
                "candidate_generation": task.get("candidate_generation"),
                "candidate_id": task.get("candidate_id"),
                "operation_key": effect.get("operation_key"),
                "params_digest": effect.get("params_digest"),
                "status": "issued",
                "issued_at": now,
                "acceptance_deadline": deadline_arg,
                "dedupe_until": effective_dedupe,
                "dedupe_required": dedupe_required,
                "outcome_before": outcome_before,
                "gate_decision": "allow",
                "may_have_dispatched": True,
                "consumed": False,
                "consumed_at": None,
                "claim_id": None,
                "claim_key": None,
            }
            updated["outcome"] = "unknown"
            updated["status"] = "unknown"
            updated["old_cannot_apply"] = False
            updated["may_have_dispatched"] = True
            updated["authorization_count"] = int(
                effect.get("authorization_count", 0)
            ) + 1
            updated["last_authorization_id"] = auth_id
            updated["reconciliation_required"] = False
            updated["attempt_id"] = attempt_id
            updated["last_attempt_id"] = attempt_id
            event = {
                "type": "effect.authorization_issued",
                "subject": {
                    "effect_id": effect_id,
                    "authorization_id": auth_id,
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                },
                "data": {
                    "decision": "allow",
                    "operation_key": effect.get("operation_key"),
                    "params_digest": effect.get("params_digest"),
                    "acceptance_deadline": deadline_arg,
                    "dedupe_until": effective_dedupe,
                    "dedupe_required": dedupe_required,
                    "superseded_authorization_ids": superseded_ids,
                },
                "changes": [
                    *superseded_changes,
                    _change(_AUTH_TABLE, auth),
                    _change(_EFFECT_TABLE, updated),
                ],
            }
            return event, _effect_view(
                updated,
                decision="allow",
                authorized=True,
                issued=True,
                authorization_id=auth_id,
                authorization=copy.deepcopy(auth),
                dedupe_required=dedupe_required,
                superseded_authorization_ids=superseded_ids,
                may_have_dispatched=True,
            )

        void_changes, voided_ids = self._void_issued_authorizations(
            tx, effect_id, now, f"retry_gate_{decision}"
        )
        if decision == CONFIRMED_EFFECTIVE:
            updated["outcome"] = "effective"
            updated["status"] = "effective"
            updated["effective_confirmed"] = True
            updated["old_cannot_apply"] = True
            updated["reconciliation_required"] = False
            updated["confirmed_at"] = effect.get("confirmed_at", now)
            event = {
                "type": "effect.effective_confirmed",
                "subject": {
                    "effect_id": effect_id,
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                },
                "data": {
                    "decision": decision,
                    "authorized": False,
                    "voided_authorization_ids": voided_ids,
                },
                "changes": [*void_changes, _change(_EFFECT_TABLE, updated)],
            }
            return event, _effect_view(
                updated,
                decision=decision,
                authorized=False,
                issued=False,
                authorization_id=None,
                voided_authorization_ids=voided_ids,
                may_have_dispatched=bool(effect.get("may_have_dispatched", False)),
            )

        # RECONCILE: keep the evidence outcome (unknown stays unknown), do
        # not issue an authorization, and make reconciliation explicit.
        updated["reconciliation_required"] = True
        updated["reconciliation_count"] = int(
            effect.get("reconciliation_count", 0)
        ) + 1
        updated["last_reconcile_at"] = now
        updated["last_reconcile_reason"] = "retry_gate_reconcile"
        event = {
            "type": "effect.reconciliation_required",
            "subject": {
                "effect_id": effect_id,
                "task_id": task_id,
                "attempt_id": attempt_id,
            },
            "data": {
                "decision": decision,
                "authorized": False,
                "acceptance_deadline": deadline_arg,
                "dedupe_until": effective_dedupe,
                "voided_authorization_ids": voided_ids,
            },
            "changes": [*void_changes, _change(_EFFECT_TABLE, updated)],
        }
        return event, _effect_view(
            updated,
            decision=decision,
            authorized=False,
            issued=False,
            authorization_id=None,
            voided_authorization_ids=voided_ids,
            may_have_dispatched=bool(effect.get("may_have_dispatched", False)),
        )

    def authorize_effect(
        self,
        key: str,
        effect_id: str,
        attempt_id: str,
        *,
        dedupe_until: int | float | None = None,
        acceptance_deadline: int | float | None = None,
    ) -> dict[str, Any]:
        """Gate and, only on ``allow``, issue one fresh authorization."""

        _require_key(key)
        _require_key(effect_id, "effect_id")
        _require_key(attempt_id, "attempt_id")
        dedupe_arg = _require_time(dedupe_until, "dedupe_until")
        deadline_arg = _require_time(acceptance_deadline, "acceptance_deadline")
        request = {
            "op": "authorize_effect",
            "effect_id": effect_id,
            "attempt_id": attempt_id,
            "dedupe_until": dedupe_arg,
            "acceptance_deadline": deadline_arg,
        }
        revalidate = getattr(self, "_revalidate_before_work", None)
        if callable(revalidate):
            revalidate(key)
        store = self._store()

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._clock_now()
            effect = tx.get(_EFFECT_TABLE, effect_id)
            if effect is None:
                raise ValueError(f"unknown effect: {effect_id!r}")
            task_id = effect.get("task_id")
            if not isinstance(task_id, str) or not task_id:
                raise ValueError(f"effect {effect_id!r} has no task_id")
            task = self._task_row(tx, task_id)
            if task is None:
                raise ValueError(f"unknown task: {task_id!r}")
            task_id = self._task_id_of(task)
            attempt = self._require_current_attempt(tx, task, attempt_id)
            from .e_review import assert_e_tool_authority_in_reader

            assert_e_tool_authority_in_reader(tx, task_id, "authorize_effect")
            self._require_control(tx, task_id)
            event, result = self._authorize_effect_tx(
                tx,
                effect,
                task,
                attempt,
                now=now,
                dedupe_arg=dedupe_arg,
                deadline_arg=deadline_arg,
            )
            return [event], result

        return store.transact(key, request, decide)

    def _mark_claim_window_expired(
        self,
        effect_id: Any,
        authorization_id: str,
        claim_id: Any,
        reason: str,
        expired_at: int | float | None,
    ) -> dict[str, Any]:
        """Durably invalidate an expired permit without changing uncertainty.

        The authorization stays consumed (a persistent claim is never reusable)
        and an effect that was not already confirmed effective is marked as
        requiring reconciliation while its outcome remains unchanged.
        """

        try:
            store = self._store()
            request = {
                "op": "dispatch_permit_expired",
                "effect_id": effect_id,
                "authorization_id": authorization_id,
                "claim_id": claim_id,
                "reason": reason,
                "expired_at": expired_at,
            }

            def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
                auth = tx.get(_AUTH_TABLE, authorization_id)
                effect = (
                    tx.get(_EFFECT_TABLE, effect_id)
                    if isinstance(effect_id, str)
                    else None
                )
                if auth is None or effect is None or auth.get("claim_id") != claim_id:
                    return [], {
                        "expired": True,
                        "recorded": False,
                        "authorization_id": authorization_id,
                        "effect_id": effect_id,
                        "claim_id": claim_id,
                        "reason": reason,
                    }
                updated_auth = copy.deepcopy(auth)
                updated_auth["consumed"] = True
                updated_auth["dispatch_window_expired"] = True
                updated_auth["dispatch_window_expired_at"] = expired_at
                updated_auth["dispatch_window_expiry_reason"] = reason
                updated_auth["permit_invalidated"] = True
                changes = [_change(_AUTH_TABLE, updated_auth)]
                result: dict[str, Any] = {
                    "expired": True,
                    "recorded": True,
                    "authorization_id": authorization_id,
                    "effect_id": effect_id,
                    "claim_id": claim_id,
                    "reason": reason,
                }
                reconciliation_required = False
                if effect.get("outcome") != "effective":
                    updated_effect = copy.deepcopy(effect)
                    updated_effect["reconciliation_required"] = True
                    updated_effect["reconciliation_count"] = int(
                        effect.get("reconciliation_count", 0)
                    ) + 1
                    updated_effect["last_reconcile_at"] = expired_at
                    updated_effect["last_reconcile_reason"] = (
                        "dispatch_window_expired_before_send:" + reason
                    )
                    updated_effect["updated_at"] = expired_at
                    changes.append(_change(_EFFECT_TABLE, updated_effect))
                    result["effect"] = _effect_view(updated_effect)
                    result["reconciliation_required"] = True
                    reconciliation_required = True
                else:
                    result["effect"] = _effect_view(effect)
                    result["reconciliation_required"] = False
                event = {
                    "type": "effect.dispatch_window_expired",
                    "subject": {
                        "effect_id": effect_id,
                        "authorization_id": authorization_id,
                        "task_id": auth.get("task_id"),
                        "attempt_id": auth.get("attempt_id"),
                    },
                    "data": {
                        "claim_id": claim_id,
                        "reason": reason,
                        "expired_at": expired_at,
                        "consumed": True,
                        "reconciliation_required": reconciliation_required,
                    },
                    "changes": changes,
                }
                return [event], result

            return store.transact(
                "dispatch-window-expired:" + str(claim_id), request, decide
            )
        except Exception:
            # send() has already consumed the permit and will not call the
            # sender.  Persistence failure cannot be allowed to cause a send.
            return {
                "expired": True,
                "recorded": False,
                "authorization_id": authorization_id,
                "effect_id": effect_id,
                "claim_id": claim_id,
                "reason": reason,
            }

    def claim_dispatch(
        self,
        key: str,
        authorization_id: str,
        *,
        acceptance_deadline: int | float | None = None,
    ) -> dict[str, Any]:
        """Consume one authorization and return a sendable permit only once."""

        _require_key(key)
        _require_key(authorization_id, "authorization_id")
        deadline_arg = _require_time(acceptance_deadline, "acceptance_deadline")
        request = {
            "op": "claim_dispatch",
            "authorization_id": authorization_id,
            "acceptance_deadline": deadline_arg,
        }
        revalidate = getattr(self, "_revalidate_before_work", None)
        if callable(revalidate):
            revalidate(key)
        store = self._store()
        created = {"value": False}

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._clock_now()
            auth = tx.get(_AUTH_TABLE, authorization_id)
            if auth is None:
                raise ValueError(f"unknown authorization: {authorization_id!r}")
            effect_id = auth.get("effect_id")
            effect = tx.get(_EFFECT_TABLE, effect_id) if isinstance(effect_id, str) else None
            if effect is None:
                raise ValueError(
                    f"authorization {authorization_id!r} has no effect record"
                )
            task_id = effect.get("task_id")
            if not isinstance(task_id, str) or not task_id:
                raise ValueError(f"effect {effect_id!r} has no task_id")
            task = self._task_row(tx, task_id)
            if task is None:
                raise ValueError(f"unknown task: {task_id!r}")
            task_id = self._task_id_of(task)
            attempt_id = auth.get("attempt_id")
            if not isinstance(attempt_id, str) or not attempt_id:
                raise ValueError(
                    f"authorization {authorization_id!r} has no attempt_id"
                )
            attempt = self._require_current_attempt(tx, task, attempt_id)
            from .e_review import assert_e_tool_authority_in_reader

            assert_e_tool_authority_in_reader(tx, task_id, "claim_dispatch")
            self._require_control(tx, task_id)

            if auth.get("status") != "issued" or auth.get("consumed"):
                raise ValueError(
                    f"authorization {authorization_id!r} is not an unconsumed issued authorization"
                )
            if auth.get("effect_id") != effect.get("id"):
                raise ValueError("authorization does not belong to this effect")
            if effect.get("outcome") != "unknown":
                raise ValueError(
                    f"effect {effect_id!r} is not awaiting dispatch (outcome={effect.get('outcome')!r})"
                )
            last_auth = effect.get("last_authorization_id")
            if last_auth is not None and last_auth != authorization_id:
                raise ValueError(
                    f"authorization {authorization_id!r} has been superseded"
                )
            if task.get("candidate_generation") is not None:
                auth_generation = auth.get("candidate_generation")
                if (
                    auth_generation is not None
                    and auth_generation != task.get("candidate_generation")
                ):
                    raise ValueError(
                        "authorization was issued for a different candidate generation"
                    )
            if task.get("candidate_id") is not None and auth.get("candidate_id") is not None:
                if auth.get("candidate_id") != task.get("candidate_id"):
                    raise ValueError(
                        "authorization was issued for a different candidate id"
                    )

            dedupe_required = bool(auth.get("dedupe_required", False))
            requested_deadline = (
                deadline_arg if deadline_arg is not None else auth.get("acceptance_deadline")
            )
            deadline: int | float | None
            if requested_deadline is None:
                if dedupe_required:
                    raise ValueError(
                        "same-key dedupe retry requires a trusted finite acceptance_deadline"
                    )
                # Prepared effects and retries whose old invocation is known
                # unable to apply do not depend on dedupe: no supplied bound
                # means the claim can dispatch now, while any explicitly
                # supplied/authorized bound below is still enforced.
                deadline = None
            else:
                deadline = _require_time(
                    requested_deadline, "acceptance_deadline", allow_none=False
                )
                assert deadline is not None
                if deadline < now:
                    raise ValueError(
                        "acceptance_deadline has already passed; reconcile instead of dispatching"
                    )
            auth_deadline = auth.get("acceptance_deadline")
            if auth_deadline is not None:
                auth_deadline_value = _require_time(
                    auth_deadline, "authorization.acceptance_deadline", allow_none=False
                )
                assert auth_deadline_value is not None
                if deadline is not None and deadline > auth_deadline_value:
                    raise ValueError(
                        "acceptance_deadline exceeds the authorization's trusted bound"
                    )
            if dedupe_required:
                if deadline is None:
                    raise ValueError(
                        "same-key dedupe retry requires a trusted finite acceptance_deadline"
                    )
                dedupe_until = _require_time(
                    auth.get("dedupe_until"), "authorization.dedupe_until", allow_none=False
                )
                assert dedupe_until is not None
                if not (now <= deadline < dedupe_until):
                    raise ValueError(
                        "same-key dedupe window no longer covers actual acceptance; reconcile instead of dispatching"
                    )
            if bool(effect.get("reconciliation_required", False)) and not dedupe_required:
                # A fresh non-dedupe authorization clears reconciliation when it
                # is issued, so reaching this branch means stale control state.
                raise ValueError(
                    "effect requires reconciliation before any new dispatch"
                )

            claim_id = "claim_" + uuid.uuid4().hex
            updated_auth = copy.deepcopy(auth)
            updated_auth.update(
                {
                    "status": "claimed",
                    "consumed": True,
                    "consumed_at": now,
                    "claimed_at": now,
                    "claim_id": claim_id,
                    "claim_key": key,
                    "claimed_attempt_id": attempt.get("id", attempt_id),
                    "claimed_candidate_generation": task.get("candidate_generation"),
                    "claimed_acceptance_deadline": deadline,
                    "may_have_dispatched": True,
                }
            )
            updated_effect = copy.deepcopy(effect)
            updated_effect["last_claim_id"] = claim_id
            updated_effect["last_claim_at"] = now
            updated_effect["last_claimed_attempt_id"] = attempt.get("id", attempt_id)
            updated_effect["claim_count"] = int(effect.get("claim_count", 0)) + 1
            updated_effect["may_have_dispatched"] = True
            updated_effect["updated_at"] = now
            if updated_effect.get("reconciliation_required") and dedupe_required:
                updated_effect["reconciliation_required"] = False
            event = {
                "type": "effect.authorization_claimed",
                "subject": {
                    "effect_id": effect_id,
                    "authorization_id": authorization_id,
                    "task_id": task_id,
                    "attempt_id": attempt.get("id", attempt_id),
                },
                "data": {
                    "decision": "claimed",
                    "claim_id": claim_id,
                    "acceptance_deadline": deadline,
                    "dedupe_until": auth.get("dedupe_until"),
                    "dedupe_required": dedupe_required,
                    "operation_key": effect.get("operation_key"),
                    "command_key": key,
                },
                "changes": [
                    _change(_AUTH_TABLE, updated_auth),
                    _change(_EFFECT_TABLE, updated_effect),
                ],
            }
            payload = {
                "status": "claimed",
                "claimed": True,
                "authorization_id": authorization_id,
                "effect_id": effect_id,
                "task_id": task_id,
                "attempt_id": attempt.get("id", attempt_id),
                "candidate_generation": task.get("candidate_generation"),
                "operation_key": effect.get("operation_key"),
                "params": copy.deepcopy(effect.get("params")),
                "params_digest": effect.get("params_digest"),
                "claim_id": claim_id,
                "claimed_at": now,
                "acceptance_deadline": deadline,
                "dedupe_until": auth.get("dedupe_until"),
                "dedupe_required": dedupe_required,
                "may_have_dispatched": True,
            }
            created["value"] = True
            return [event], payload

        receipt_result = store.transact(key, request, decide)
        if created["value"]:
            # The permit is minted only after the consuming transaction commits.
            effect_id = receipt_result.get("effect_id")
            claim_id = receipt_result.get("claim_id")
            dedupe_required = bool(receipt_result.get("dedupe_required", False))
            acceptance_bound = receipt_result.get("acceptance_deadline")
            dedupe_bound = (
                receipt_result.get("dedupe_until") if dedupe_required else None
            )

            def read_trusted_clock() -> Any:
                # Resolve clock dynamically: the trusted runtime clock (or a
                # test double replacing it) is authoritative at send time.
                clock = getattr(self, "clock", None)
                if not callable(clock):
                    raise ValueError("DispatchMixin requires a callable clock()")
                return clock()

            def record_send_expiry(reason: str, expired_at: int | float | None) -> None:
                self._mark_claim_window_expired(
                    effect_id,
                    authorization_id,
                    claim_id,
                    reason,
                    expired_at,
                )

            before_send = None
            send_guard = getattr(self, "_before_effect_send", None)
            if callable(send_guard):
                claim_record = copy.deepcopy(dict(receipt_result))

                def check_before_send() -> None:
                    send_guard(claim_record)

                before_send = check_before_send

            return DispatchPermit(
                receipt_result,
                clock=read_trusted_clock,
                acceptance_deadline=acceptance_bound,
                dedupe_until=dedupe_bound,
                dedupe_required=dedupe_required,
                on_expire=record_send_expiry,
                before_send=before_send,
            )
        replay = (
            copy.deepcopy(receipt_result)
            if isinstance(receipt_result, dict)
            else {"receipt": receipt_result}
        )
        replay.update(
            {
                "sendable": False,
                "claimed": False,
                "status": "already_claimed",
                "replayed": True,
                "reason": "command key already consumed; dispatch permit not reissued",
            }
        )
        return replay

    def dispatch_once(
        self,
        key: str,
        authorization_id: str,
        sender: Callable[..., Any] | None = None,
        *sender_args: Any,
        acceptance_deadline: int | float | None = None,
        **sender_kwargs: Any,
    ) -> dict[str, Any]:
        """One-shot entry: invoke ``sender`` only for the winning claim."""

        if sender is None or not callable(sender):
            raise ValueError("dispatch_once requires a callable sender")
        claim = self.claim_dispatch(
            key, authorization_id, acceptance_deadline=acceptance_deadline
        )
        if not claim.get("sendable"):
            return {
                "dispatched": False,
                "status": "already_claimed",
                "sendable": False,
                "authorization_id": authorization_id,
                "effect_id": claim.get("effect_id"),
                "claim_id": claim.get("claim_id"),
                "claim": copy.deepcopy(dict(claim)),
            }
        assert isinstance(claim, DispatchPermit)
        value = claim.send(sender, *sender_args, **sender_kwargs)
        if not claim.dispatched:
            return {
                "dispatched": False,
                "status": "window_expired",
                "sendable": False,
                "authorization_id": authorization_id,
                "effect_id": claim.get("effect_id"),
                "claim_id": claim.get("claim_id"),
                "reason": claim.expiry_reason,
                "claim": copy.deepcopy(dict(claim)),
            }
        return {
            "dispatched": True,
            "status": "dispatched",
            "sendable": False,
            "authorization_id": authorization_id,
            "effect_id": claim.get("effect_id"),
            "claim_id": claim.get("claim_id"),
            "result": value,
        }

    def record_effect_receipt(
        self,
        key: str,
        effect_id: str,
        outcome: str | None = None,
        attempt_id: str | None = None,
        *,
        evidence: dict[str, Any] | None = None,
        old_cannot_apply: bool | None = None,
        dedupe_until: int | float | None = None,
        acceptance_deadline: int | float | None = None,
    ) -> dict[str, Any]:
        """Record a receipt/reconciliation result, including from an old attempt."""

        _require_key(key)
        _require_key(effect_id, "effect_id")
        # Accept the natural (attempt_id, outcome) positional order as well as
        # the documented (outcome, attempt_id) order.
        if (
            outcome is not None
            and not _looks_like_outcome(outcome)
            and _looks_like_outcome(attempt_id)
        ):
            outcome, attempt_id = attempt_id, outcome
        if outcome is None:
            raise ValueError("record_effect_receipt requires an outcome")
        mapped = _receipt_outcome(outcome)
        if attempt_id is not None:
            _require_key(attempt_id, "attempt_id")
        if old_cannot_apply is not None and not isinstance(old_cannot_apply, bool):
            raise ValueError("old_cannot_apply must be a bool or None")
        evidence_norm = _json_object(evidence, "evidence", default={})
        dedupe_arg = _require_time(dedupe_until, "dedupe_until")
        deadline_arg = _require_time(acceptance_deadline, "acceptance_deadline")
        request = {
            "op": "record_effect_receipt",
            "effect_id": effect_id,
            "outcome": mapped,
            "attempt_id": attempt_id,
            "evidence": evidence_norm,
            "old_cannot_apply": old_cannot_apply,
            "dedupe_until": dedupe_arg,
            "acceptance_deadline": deadline_arg,
        }
        store = self._store()

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._clock_now()
            effect = tx.get(_EFFECT_TABLE, effect_id)
            if effect is None:
                raise ValueError(f"unknown effect: {effect_id!r}")
            task_id = effect.get("task_id")
            if not isinstance(task_id, str) or not task_id:
                raise ValueError(f"effect {effect_id!r} has no task_id")
            if attempt_id is not None:
                attempt = self._attempt_row(tx, attempt_id)
                if attempt is None:
                    raise ValueError(f"unknown activity attempt: {attempt_id!r}")
                # Evidence may come from an old attempt, but only from the same
                # task.  Current-attempt and control gates are intentionally not
                # applied to receipts / reconciliation.
                if attempt.get("task_id") != task_id:
                    raise ValueError(
                        f"attempt {attempt_id!r} does not belong to task {task_id!r}"
                    )

            updated = copy.deepcopy(effect)
            previous_outcome = updated.get("outcome", "unknown")
            was_effective = previous_outcome == "effective"
            receipt: dict[str, Any] = {
                "attempt_id": attempt_id,
                "outcome": mapped,
                "recorded_at": now,
                "data": copy.deepcopy(evidence_norm),
                "old_cannot_apply": old_cannot_apply,
            }
            if mapped == "effective":
                updated["outcome"] = "effective"
                updated["status"] = "effective"
                updated["effective_confirmed"] = True
                updated["old_cannot_apply"] = True
                updated["reconciliation_required"] = False
                updated["confirmed_at"] = updated.get("confirmed_at", now)
                updated["last_effective_at"] = now
            elif not was_effective:
                updated["outcome"] = mapped
                updated["status"] = mapped
                if mapped == "known_ineffective":
                    if old_cannot_apply is not None:
                        updated["old_cannot_apply"] = old_cannot_apply
                    else:
                        # Do not invent negative proof: preserve recorded proof,
                        # defaulting an unseen field to False.
                        updated["old_cannot_apply"] = bool(
                            updated.get("old_cannot_apply", False)
                        )
                    if updated["old_cannot_apply"] is True:
                        updated["reconciliation_required"] = False
                    else:
                        updated["reconciliation_required"] = True
                        updated["reconciliation_count"] = int(
                            effect.get("reconciliation_count", 0)
                        ) + 1
                        updated["last_reconcile_at"] = now
                        updated["last_reconcile_reason"] = "known_ineffective_without_old_cannot_apply"
                else:
                    # unknown / reconcile: no attempt or time threshold.
                    updated["reconciliation_required"] = True
                    updated["reconciliation_count"] = int(
                        effect.get("reconciliation_count", 0)
                    ) + 1
                    updated["last_reconcile_at"] = now
                    updated["last_reconcile_reason"] = "unknown_outcome_no_threshold"
            else:
                # Effective evidence is never downgraded by a later receipt.
                updated["reconciliation_required"] = False

            if dedupe_arg is not None:
                updated["dedupe_until"] = dedupe_arg
            if deadline_arg is not None:
                updated["acceptance_deadline"] = deadline_arg
                updated["last_acceptance_deadline"] = deadline_arg
            updated["updated_at"] = now
            updated["last_receipt_at"] = now
            updated["evidence_count"] = int(effect.get("evidence_count", 0)) + 1
            history = effect.get("evidence")
            history = copy.deepcopy(history) if isinstance(history, list) else []
            history.append(receipt)
            updated["evidence"] = history

            void_changes, voided_ids = self._void_issued_authorizations(
                tx, effect_id, now, "effect_receipt_recorded"
            )
            event = {
                "type": (
                    "effect.effective_confirmed"
                    if updated.get("outcome") == "effective"
                    else "effect.receipt_recorded"
                ),
                "subject": {
                    "effect_id": effect_id,
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                },
                "data": {
                    "outcome": updated.get("outcome"),
                    "received_outcome": mapped,
                    "attempt_id": attempt_id,
                    "old_cannot_apply": updated.get("old_cannot_apply", False),
                    "reconciliation_required": bool(
                        updated.get("reconciliation_required", False)
                    ),
                    "voided_authorization_ids": voided_ids,
                },
                "changes": [*void_changes, _change(_EFFECT_TABLE, updated)],
            }
            return [event], _effect_view(
                updated,
                recorded=True,
                receipt=copy.deepcopy(receipt),
                authorized=False,
                issued=False,
                dispatched=False,
                voided_authorization_ids=voided_ids,
            )

        return store.transact(key, request, decide)

    record_receipt = record_effect_receipt
    observe_effect = record_effect_receipt

    def reconcile_effect(
        self,
        key: str,
        effect_id: str,
        attempt_id: str | None = None,
        *,
        outcome: str | None = None,
        observed_outcome: str | None = None,
        evidence: dict[str, Any] | None = None,
        old_cannot_apply: bool | None = None,
        dedupe_until: int | float | None = None,
        acceptance_deadline: int | float | None = None,
    ) -> dict[str, Any]:
        """Record read-only reconciliation; unknown moves to reconciliation."""

        chosen = observed_outcome if observed_outcome is not None else outcome
        if chosen is None:
            chosen = "reconcile"
        result = self.record_effect_receipt(
            key,
            effect_id,
            chosen,
            attempt_id,
            evidence=evidence,
            old_cannot_apply=old_cannot_apply,
            dedupe_until=dedupe_until,
            acceptance_deadline=acceptance_deadline,
        )
        joined = isinstance(result, dict)
        if joined:
            result = copy.deepcopy(result)
            result["reconciled"] = True
            result["authorized"] = False
            result["issued"] = False
            result["dispatched"] = False
        return result

    begin_reconciliation = reconcile_effect

    def effect_gate(
        self, effect_id: str, *, acceptance_deadline: int | float | None = None
    ) -> dict[str, Any]:
        """Pure read-only preview of the retry gate for an effect."""

        _require_key(effect_id, "effect_id")
        deadline = _require_time(acceptance_deadline, "acceptance_deadline")
        store = self._store()
        effect = store.get(_EFFECT_TABLE, effect_id)
        if effect is None:
            raise ValueError(f"unknown effect: {effect_id!r}")
        now = self._clock_now()
        try:
            decision = retry_decision(
                {
                    "outcome": effect.get("outcome"),
                    "old_cannot_apply": effect.get("old_cannot_apply", False),
                    "dedupe_until": effect.get("dedupe_until"),
                    "operation_key": effect.get("operation_key"),
                    "params_digest": effect.get("params_digest"),
                },
                now,
                acceptance_deadline=deadline,
            )
        except (TypeError, ValueError) as exc:
            raise ValueError(f"effect {effect_id!r} is invalid for retry gate: {exc}") from exc
        return _effect_view(
            effect,
            decision=decision,
            checked_at=now,
            acceptance_deadline=deadline,
            authorized=False,
            issued=False,
            dispatched=False,
        )

    # ----------------------------------------------------------- exposure paths

    def register_exposure(
        self,
        key: str,
        attempt_id: str,
        exposure_key: str | None = None,
        *,
        tool_name: str | None = None,
        activity_id: str | None = None,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Pre-register a tool activity exposure before invocation."""

        _require_key(key)
        _require_key(attempt_id, "attempt_id")
        if exposure_key is not None:
            _require_key(exposure_key, "exposure_key")
        if tool_name is not None:
            _require_key(tool_name, "tool_name")
        if activity_id is not None:
            _require_key(activity_id, "activity_id")
        params_norm = _json_object(params, "params", default={})
        request = {
            "op": "register_exposure",
            "attempt_id": attempt_id,
            "exposure_key": exposure_key,
            "tool_name": tool_name,
            "activity_id": activity_id,
            "params": params_norm,
        }
        store = self._store()

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._clock_now()
            attempt = self._attempt_row(tx, attempt_id)
            if attempt is None:
                raise ValueError(f"unknown activity attempt: {attempt_id!r}")
            attempt_task = attempt.get("task_id")
            if not isinstance(attempt_task, str) or not attempt_task:
                raise ValueError(f"attempt {attempt_id!r} has no task_id")
            task = self._task_row(tx, attempt_task)
            if task is None:
                raise ValueError(f"unknown task: {attempt_task!r}")
            task_id = self._task_id_of(task)
            self._require_current_attempt(tx, task, attempt_id)
            self._require_control(tx, task_id)

            attempt_activity = attempt.get("activity_id")
            if (
                activity_id is not None
                and attempt_activity is not None
                and activity_id != attempt_activity
            ):
                raise ValueError(
                    f"activity_id {activity_id!r} does not match attempt {attempt_id!r}"
                )
            act_id = activity_id if activity_id is not None else attempt_activity
            if act_id is not None and (not isinstance(act_id, str) or not act_id):
                act_id = None
            stable_key = (
                exposure_key
                if exposure_key is not None
                else (act_id if act_id is not None else attempt_id)
            )
            exposure_id = "exp_" + _sha256_json(
                {
                    "task_id": task_id,
                    "activity_id": act_id,
                    "exposure_key": stable_key,
                }
            )[:32]
            params_digest = _sha256_json(params_norm)

            existing = tx.get(_EXPOSURE_TABLE, exposure_id)
            if existing is None:
                for candidate in tx.items(_EXPOSURE_TABLE):
                    if (
                        candidate.get("task_id") == task_id
                        and candidate.get("activity_id") == act_id
                        and candidate.get("exposure_key") == stable_key
                    ):
                        existing = candidate
                        break
            if existing is not None:
                if existing.get("params_digest") not in (None, params_digest):
                    raise ValueError(
                        f"exposure {stable_key!r} is already bound to different params"
                    )
                if (
                    existing.get("tool_name") is not None
                    and tool_name is not None
                    and existing.get("tool_name") != tool_name
                ):
                    raise ValueError(
                        f"exposure {stable_key!r} is already bound to a different tool_name"
                    )
                invocable = bool(
                    existing.get("attempt_id") == attempt.get("id", attempt_id)
                    and existing.get("status") == "pre_registered"
                    and not existing.get("closed", False)
                    and existing.get("open", True)
                )
                return [], _exposure_view(
                    existing,
                    created=False,
                    invocable=invocable,
                    allowed=invocable,
                    isolated=not invocable and not existing.get("closed", False),
                )

            row: dict[str, Any] = {
                "id": exposure_id,
                "task_id": task_id,
                "attempt_id": attempt.get("id", attempt_id),
                "activity_id": act_id,
                "kind": attempt.get("kind"),
                "exposure_key": stable_key,
                "tool_name": tool_name,
                "params": copy.deepcopy(params_norm),
                "params_digest": params_digest,
                "candidate_generation": task.get("candidate_generation"),
                "status": "pre_registered",
                "outcome": None,
                "resolution": None,
                "open": True,
                "closed": False,
                "old_cannot_apply": False,
                "reconciliation_required": False,
                "reconciliation_count": 0,
                "evidence": [],
                "evidence_count": 0,
                "registered_at": now,
                "created_at": now,
                "updated_at": now,
                "closed_at": None,
            }
            event = {
                "type": "exposure.pre_registered",
                "subject": {
                    "exposure_id": exposure_id,
                    "task_id": task_id,
                    "attempt_id": attempt.get("id", attempt_id),
                    "activity_id": act_id,
                },
                "data": {
                    "exposure_key": stable_key,
                    "tool_name": tool_name,
                    "params_digest": params_digest,
                    "kind": attempt.get("kind"),
                },
                "changes": [_change(_EXPOSURE_TABLE, row)],
            }
            return [event], _exposure_view(
                row,
                created=True,
                invocable=True,
                allowed=True,
                isolated=False,
            )

        return store.transact(key, request, decide)

    preregister_exposure = register_exposure
    prepare_exposure = register_exposure
    record_exposure = register_exposure

    def close_exposure(
        self,
        key: str,
        exposure: str,
        outcome: str = "unknown",
        *,
        attempt_id: str | None = None,
        evidence: dict[str, Any] | None = None,
        old_cannot_apply: bool | None = None,
    ) -> dict[str, Any]:
        """Reconcile an exposure and close it when the evidence permits."""

        _require_key(key)
        _require_key(exposure, "exposure")
        mapped = _receipt_outcome(outcome)
        if attempt_id is not None:
            _require_key(attempt_id, "attempt_id")
        if old_cannot_apply is not None and not isinstance(old_cannot_apply, bool):
            raise ValueError("old_cannot_apply must be a bool or None")
        evidence_norm = _json_object(evidence, "evidence", default={})
        request = {
            "op": "close_exposure",
            "exposure": exposure,
            "outcome": mapped,
            "attempt_id": attempt_id,
            "evidence": evidence_norm,
            "old_cannot_apply": old_cannot_apply,
        }
        store = self._store()

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._clock_now()
            row = self._find_exposure(tx, exposure)
            task_id = row.get("task_id")
            if not isinstance(task_id, str) or not task_id:
                raise ValueError(f"exposure {exposure!r} has no task_id")
            if attempt_id is not None:
                attempt = self._attempt_row(tx, attempt_id)
                if attempt is None:
                    raise ValueError(f"unknown activity attempt: {attempt_id!r}")
                # Old attempts are valid evidence sources; no control/current gate.
                if attempt.get("task_id") != task_id:
                    raise ValueError(
                        f"attempt {attempt_id!r} does not belong to task {task_id!r}"
                    )

            updated = copy.deepcopy(row)
            was_effective = updated.get("outcome") == "effective" and (
                updated.get("status") == "closed" or updated.get("closed") is True
            )
            already_closed = bool(
                updated.get("closed") is True or updated.get("status") == "closed"
            )
            entry: dict[str, Any] = {
                "attempt_id": attempt_id,
                "outcome": mapped,
                "recorded_at": now,
                "data": copy.deepcopy(evidence_norm),
                "old_cannot_apply": old_cannot_apply,
            }
            if mapped == "effective":
                updated["outcome"] = "effective"
                updated["status"] = "closed"
                updated["closed"] = True
                updated["open"] = False
                updated["closed_at"] = updated.get("closed_at") or now
                updated["resolution"] = "effective"
                updated["old_cannot_apply"] = True
                updated["reconciliation_required"] = False
            elif not already_closed:
                if mapped == "known_ineffective":
                    old_flag = bool(old_cannot_apply)
                    updated["outcome"] = "known_ineffective"
                    updated["old_cannot_apply"] = old_flag
                    if old_flag:
                        updated["status"] = "closed"
                        updated["closed"] = True
                        updated["open"] = False
                        updated["closed_at"] = now
                        updated["resolution"] = "known_ineffective"
                        updated["reconciliation_required"] = False
                    else:
                        updated["status"] = "reconciliation"
                        updated["closed"] = False
                        updated["open"] = True
                        updated["closed_at"] = None
                        updated["resolution"] = None
                        updated["reconciliation_required"] = True
                        updated["reconciliation_count"] = int(
                            row.get("reconciliation_count", 0)
                        ) + 1
                        updated["last_reconcile_at"] = now
                        updated["last_reconcile_reason"] = "known_ineffective_without_old_cannot_apply"
                else:
                    updated["outcome"] = "unknown"
                    updated["status"] = "reconciliation"
                    updated["closed"] = False
                    updated["open"] = True
                    updated["closed_at"] = None
                    updated["resolution"] = None
                    updated["reconciliation_required"] = True
                    updated["reconciliation_count"] = int(
                        row.get("reconciliation_count", 0)
                    ) + 1
                    updated["last_reconcile_at"] = now
                    updated["last_reconcile_reason"] = "unknown_exposure_no_threshold"
            else:
                # Already closed: never reopen or downgrade on a later receipt.
                if not was_effective:
                    updated["reconciliation_required"] = False

            updated["updated_at"] = now
            updated["last_receipt_at"] = now
            updated["evidence_count"] = int(row.get("evidence_count", 0)) + 1
            history = row.get("evidence")
            history = copy.deepcopy(history) if isinstance(history, list) else []
            history.append(entry)
            updated["evidence"] = history
            closed = bool(updated.get("closed", False))
            event = {
                "type": "exposure.closed" if closed else "exposure.reconciliation_recorded",
                "subject": {
                    "exposure_id": updated.get("id"),
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                    "activity_id": updated.get("activity_id"),
                },
                "data": {
                    "outcome": updated.get("outcome"),
                    "received_outcome": mapped,
                    "attempt_id": attempt_id,
                    "closed": closed,
                    "reconciliation_required": bool(
                        updated.get("reconciliation_required", False)
                    ),
                },
                "changes": [_change(_EXPOSURE_TABLE, updated)],
            }
            return [event], _exposure_view(
                updated,
                recorded=True,
                invocable=False,
                allowed=False,
                isolated=not closed,
            )

        return store.transact(key, request, decide)

    reconcile_exposure = close_exposure
    reconcile_close_exposure = close_exposure
    finish_exposure = close_exposure
    resolve_exposure = close_exposure

    def exposure_gate(
        self,
        attempt_id: str,
        exposure_key: str | None = None,
        *,
        activity_id: str | None = None,
    ) -> dict[str, Any]:
        """Fail-closed read-only gate for an arbitrary tool activity's exposure."""

        _require_key(attempt_id, "attempt_id")
        if exposure_key is not None:
            _require_key(exposure_key, "exposure_key")
        if activity_id is not None:
            _require_key(activity_id, "activity_id")
        store = self._store()
        tx = _ReadTx(store)
        attempt = self._attempt_row(tx, attempt_id)
        if attempt is None:
            raise ValueError(f"unknown activity attempt: {attempt_id!r}")
        task_ref = attempt.get("task_id")
        task = self._task_row(tx, task_ref) if isinstance(task_ref, str) else None
        act_id = activity_id if activity_id is not None else attempt.get("activity_id")
        result: dict[str, Any] = {
            "allowed": False,
            "invocable": False,
            "isolated": True,
            "reason": "empty_exposure_ledger",
            "attempt_id": attempt_id,
            "task_id": task_ref,
            "activity_id": act_id,
            "exposure_key": exposure_key,
            "exposure_id": None,
            "exposure_ids": [],
            "exposure": None,
            "requires_reconciliation": False,
        }
        if task is None:
            result["reason"] = "task_not_found"
            return result
        task_id = self._task_id_of(task)
        result["task_id"] = task_id
        rows = tx.items(_EXPOSURE_TABLE)
        if exposure_key is not None:
            matches = [
                row
                for row in rows
                if row.get("task_id") == task_id
                and row.get("activity_id") == act_id
                and row.get("exposure_key") == exposure_key
            ]
        elif activity_id is not None:
            matches = [
                row
                for row in rows
                if row.get("task_id") == task_id and row.get("activity_id") == act_id
            ]
        else:
            matches = [
                row
                for row in rows
                if row.get("task_id") == task_id
                and (
                    row.get("attempt_id") == attempt_id
                    or (
                        attempt.get("activity_id") is not None
                        and row.get("activity_id") == attempt.get("activity_id")
                    )
                )
            ]
        if not matches:
            return result

        result["exposure_ids"] = [row.get("id") for row in matches]
        if len(matches) == 1:
            result["exposure_id"] = matches[0].get("id")
            result["exposure"] = copy.deepcopy(matches[0])

        def is_closed(row: Mapping[str, Any]) -> bool:
            return bool(row.get("closed") is True or row.get("status") == "closed")

        unresolved = [row for row in matches if not is_closed(row)]
        result["requires_reconciliation"] = bool(unresolved)
        if not unresolved:
            result["isolated"] = False
            result["reason"] = "exposure_closed"
            return result

        # Control and current-attempt checks apply only to allowing a new
        # invocation; their absence still reports unresolved exposures.
        blocked_reason: str | None = None
        try:
            self._require_control(tx, task_id)
            self._require_current_attempt(tx, task, attempt_id)
        except ValueError:
            blocked_reason = "attempt_not_current_or_control_blocked"

        attempt_row_id = attempt.get("id", attempt_id)
        for row in unresolved:
            if row.get("attempt_id") != attempt_row_id:
                result["reason"] = "stale_attempt_exposure"
                return result
        if len(matches) != 1 or len(unresolved) != 1:
            result["reason"] = "multiple_exposures_require_specific_key"
            return result
        row = unresolved[0]
        if row.get("status") != "pre_registered" or row.get("open", True) is not True:
            result["reason"] = "unresolved_exposure_requires_reconciliation"
            return result
        if blocked_reason is not None:
            result["reason"] = blocked_reason
            return result
        result.update(
            {
                "allowed": True,
                "invocable": True,
                "isolated": False,
                "reason": "pre_registered",
            }
        )
        return result

    check_exposure = exposure_gate
    exposure_status = exposure_gate
    tool_exposure_gate = exposure_gate
