"""D phase: isolated quota-interruption handoff and controlled DSH protocol.

This module is a local, backend-neutral protocol domain.  It never contacts a
network, changes user configuration, starts a desktop window, or writes outside
the supplied ``LocalRuntime``/``Store`` ledger.  The real DSH/desktop entry
remains blocked; the tests and the adapter only use a controlled fake host.

Lifecycle
---------
``pending_recheck`` -> ``delivery_authorized`` -> ``dsh_received`` ->
``creating`` -> ``created`` -> ``new_thread_received`` -> ``continued`` ->
``started``.

``outcome_unknown`` and ``manual_review`` are explicit exception states; a
lost host response is never treated as success.  A handoff is bound to C's
quota interruption (``interruption_id``), the B source thread/turn binding,
the C attempt/round and one dedupe key made of source request, thread, turn,
attempt and failure class.

Every external action (queue handoff, create conversation, notify the new
thread, C continuation) re-validates, immediately before the action, that
the allowed quota snapshot was read within 60 seconds, the B ledger instance
and current source-thread head are unchanged, the task's armed auto
generation/target/workspace are unchanged, and the controlled host returns a
fresh armed readback for the same target and workspace.  The adapter records
a durable per-step intent first (``begin_external_action``); if the process
dies after a host send, a restarted handler queries the host receipt and never
blindly resends.  A direct ``C.continue_c_round`` call cannot bypass a
captured D handoff; C's transaction guard requires the matching D handoff id
and its consuming same-transaction extension.  Recheck/passed records can
only be used inside that 60-second window; stale evidence returns to
``pending_recheck`` (before any send) or requires manual review.

A passing trusted quota recheck resolves, in that same transaction, only the
C quota blocker fixed at capture (matching blocker id, source event id,
attempt, authority version, ledger instance and verified stop proof).  Manual,
dependency and any other quota blockers remain; authorization is refused with
``pause_blocked`` and the handoff goes to explicit manual review.

Wiring for the separate Windows wake scheduler (``d_wake.py``)
---------------------------------------------------------------
``pending_wakes(runtime)`` is the read-only schedule source.  It returns only
unrevoked records that still need a quota recheck or are eligible for a lease
takeover.  Every entry has at least ``handoff_id`` and ``due_at`` (UTC epoch
seconds).  A live lease contributes its expiry as the takeover boundary.
``process_due_wakes(runtime, owner=..., quota_probe=...)`` is the batch due
entry point; call it at/after a returned ``due_at``.  ``d_wake.on_wake`` uses
the single-item callback ``recheck(runtime, handoff_id)``; wire that callback
to ``process_due_wake(runtime, handoff_id, quota_probe=...)`` (or wrap it).
Both acquire one bounded lease per due item, record the quota recheck and,
only when the fresh snapshot says allowed, authorize delivery.  Neither
delivers to a host; the controlled DSH adapter then drives the receipt-based
state machine.
Closing the host changes no handoff state.  ``set_auto_mode(...,
enabled=False)`` is the user-visible automatic-mode kill switch and revokes
every outstanding automatic right in that transaction.

The ``quota_probe`` callback must be supplied by a trusted host integration
and returns the same snapshot shape accepted by ``assess_quota_snapshot``
(or ``None``).  Without it the due entry only reports what is due.

Constructing a test ledger
--------------------------
All tests build a brand-new temporary SQLite file, register a B instance and
bridge, load a plan, enable C for a task, then use
``C.start_c_round``/``C.record_c_quota_observation``/``C.request_c_pause``/
``C.record_c_stop_proof``.  They install the C host verifiers exactly like the
C tests and never open a real account, credential, project, or desktop
conversation.  See ``tests/test_d_handoff.py``.

The package is deterministic: it is rebuilt from the validated event chain
(``Store.read_consistent_state``), sanitizes/truncates external text, and its
digest excludes D-owned audit rows.  Appending only handoff receipts therefore
does not change ``business_version`` or the package digest.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import re
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from typing import Any

from . import b_pilot as B
from . import c_control as C
from .e_review import EReviewError, check_quota_resume
from .store import ALLOWED_TABLES
from .tasks import _change, _digest, _event, _make_id

__all__ = [
    "D_BACKOFF_SECONDS",
    "D_BACKGROUND_SCHEMA",
    "D_FALLBACK_SECONDS",
    "D_HANDOFF_KIND",
    "D_MAX_RECHECKS",
    "D_RECHECK_GRACE_SECONDS",
    "D_SNAPSHOT_MAX_AGE_SECONDS",
    "DHandoffError",
    "assess_quota_snapshot",
    "acquire_lease",
    "authorize_delivery",
    "background_for_dart",
    "background_for_dsh",
    "begin_external_action",
    "begin_creation",
    "build_background",
    "business_version",
    "c_continue_guard",
    "capture_dsh_tool_entry",
    "capture_post_model_request",
    "capture_quota_interruption",
    "continue_handoff",
    "determine_due_at",
    "evaluate_handoff",
    "link_conversation_manually",
    "list_handoffs",
    "mark_authorization_blocked",
    "mark_step_unknown",
    "pending_wakes",
    "process_due_wake",
    "process_due_wakes",
    "read_auto_mode",
    "read_handoff",
    "recheck_handoff",
    "record_action_blocked",
    "refresh_background",
    "record_created",
    "record_dsh_received",
    "record_first_valid_action",
    "record_new_thread_received",
    "record_quota_precheck",
    "release_lease",
    "renew_lease",
    "resolve_outcome",
    "revoke_handoff",
    "set_auto_mode",
]


D_HANDOFF_KIND = "dart.d.handoff.v1"
D_BACKGROUND_SCHEMA = "dart.d.background.v1"
D_PRECHECK_KIND = "dart.d.quota_precheck.v1"
D_ORPHAN_KIND = "dart.d.quota_orphan.v1"
D_AUTO_KIND = "dart.d.auto_mode.v1"

D_RECHECK_GRACE_SECONDS = 60.0
D_FALLBACK_SECONDS = 18_060.0
D_SNAPSHOT_MAX_AGE_SECONDS = 60.0
D_MAX_RESET_HORIZON_SECONDS = 8 * 24 * 3600.0
D_BACKOFF_SECONDS = (60.0, 300.0, 900.0, 1800.0, 3600.0)
D_MAX_RECHECKS = len(D_BACKOFF_SECONDS)

D_ENTRIES = frozenset({"post_model_request", "dsh_tool"})
_QUOTA_FAILURE = "quota_exhausted"
_IGNORED_FAILURES = frozenset(
    {"auth_error", "network_timeout", "tool_timeout", "ordinary_error"}
)
_APPLICABLE_WINDOWS = ("five_hour", "weekly")
_HANDOFF_PREFIX = "d:handoff:"
_INTERRUPTION_PREFIX = "d:interruption:"
_ORPHAN_PREFIX = "d:orphan:"
_PRECHECK_PREFIX = "d:quota_precheck:"
_AUTO_PREFIX = "d:auto:"
_TERMINAL_STATUSES = frozenset(
    {"started", "manual_review", "obsolete", "cancelled", "closed"}
)
_DELIVERY_STATUSES = frozenset(
    {
        "delivery_authorized",
        "dsh_received",
        "creating",
        "created",
        "new_thread_received",
        "continued",
        "outcome_unknown",
    }
)
_LEASE_EPS = 1e-6
_EXTERNAL_STEP_STATUS = {
    "delivery": "delivery_authorized",
    "creation": "dsh_received",
    "notification": "created",
}
_EXTERNAL_STEPS = frozenset(_EXTERNAL_STEP_STATUS)
_RECHECK_BLOCK_REASONS = frozenset(
    {
        "recheck_required",
        "snapshot_stale",
        "snapshot_time_unknown",
        "snapshot_before_due",
    }
)
_LEAVE_BLOCK_REASONS = frozenset({"background_changed", "auto_revoked"})


class DHandoffError(ValueError):
    """A local D handoff decision was rejected; ``reason`` is machine-readable."""

    def __init__(
        self,
        message: str,
        *,
        reason: str = "d_handoff_rejected",
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.details = copy.deepcopy(dict(details)) if details is not None else None


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise DHandoffError(f"{name} must be a non-empty string", reason="invalid_argument")
    return value


def _finite(value: Any, name: str) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
    ):
        raise DHandoffError(f"{name} must be finite", reason="invalid_argument")
    return float(value)


def _now(runtime: Any) -> float:
    return float(runtime.clock())


def _handoff_row_id(handoff_id: str) -> str:
    return _HANDOFF_PREFIX + handoff_id


def _auto_row_id(task_id: str) -> str:
    return _AUTO_PREFIX + task_id


def _is_d_row(row: Mapping[str, Any]) -> bool:
    row_id = row.get("id")
    kind = row.get("kind")
    return (
        isinstance(row_id, str)
        and (row_id.startswith("d:") or row_id.startswith("d_"))
    ) or (isinstance(kind, str) and kind.startswith("dart.d."))


def _safe_digest(value: Any) -> str:
    try:
        return _digest(value)
    except (TypeError, ValueError):
        return "0" * 64


# ---------------------------------------------------------------------------
# Trusted quota snapshots and due-time decisions (M14, M16)
# ---------------------------------------------------------------------------


def _window_map(snapshot: Mapping[str, Any] | None) -> dict[str, Mapping[str, Any]]:
    if not isinstance(snapshot, Mapping):
        return {}
    raw = snapshot.get("windows")
    result: dict[str, Mapping[str, Any]] = {}
    if isinstance(raw, Mapping):
        for key, value in raw.items():
            if isinstance(value, Mapping):
                result[str(key)] = value
    elif isinstance(raw, list):
        for value in raw:
            if not isinstance(value, Mapping):
                continue
            name = value.get("id") or value.get("window") or value.get("name")
            if isinstance(name, str) and name:
                result[name] = value
    return result


def _numeric(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return number


def _parse_reset_at(window: Mapping[str, Any]) -> float:
    """Return epoch seconds or raise (reason, text); units must be explicit."""

    raw = window.get("resets_at")
    if raw is None:
        raw = window.get("reset_at")
    if raw is None:
        raise DHandoffError("reset time missing", reason="reset_missing")
    unit = window.get("reset_unit", window.get("resets_at_unit", window.get("unit")))
    if not isinstance(unit, str) or not unit.strip():
        raise DHandoffError("reset unit missing", reason="reset_unit_missing")
    unit = unit.strip().lower()
    if unit in {"s", "sec", "second", "seconds", "unix_seconds", "epoch_seconds"}:
        number = _numeric(raw)
        if number is None:
            raise DHandoffError("reset time is not numeric", reason="reset_unparseable")
        return number
    if unit in {"ms", "millisecond", "milliseconds"}:
        number = _numeric(raw)
        if number is None:
            raise DHandoffError("reset time is not numeric", reason="reset_unparseable")
        return number / 1000.0
    if unit in {"ns", "nanosecond", "nanoseconds"}:
        number = _numeric(raw)
        if number is None:
            raise DHandoffError("reset time is not numeric", reason="reset_unparseable")
        return number / 1_000_000_000.0
    if unit in {"iso", "iso8601", "datetime", "rfc3339"}:
        text = str(raw).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError as exc:
            raise DHandoffError(
                "reset time is not parseable", reason="reset_unparseable"
            ) from exc
        if parsed.tzinfo is None:
            raise DHandoffError(
                "reset time has no timezone", reason="reset_unparseable"
            )
        return parsed.astimezone(timezone.utc).timestamp()
    raise DHandoffError("unsupported reset unit", reason="reset_unit_invalid")


def assess_quota_snapshot(
    snapshot: Mapping[str, Any] | None,
    *,
    now: float,
    max_age: float = D_SNAPSHOT_MAX_AGE_SECONDS,
) -> dict[str, Any]:
    """Classify a quota precheck without ever creating a handoff.

    Percentages alone are never an incident.  A contradictory allowed flag,
    missing/stale usage, missing reset data, and untrusted or mismatched
    identity all become ``pending_review``.  This is a pure classification
    helper; persistence is only through :func:`record_quota_precheck`.
    """

    now = float(now)
    reasons: list[str] = []
    if not isinstance(snapshot, Mapping):
        return {
            "verdict": "pending_review",
            "reasons": ["snapshot_missing"],
            "allowed": None,
            "read_at": None,
        }
    if snapshot.get("trusted") is not True:
        reasons.append("snapshot_untrusted")
    source = snapshot.get("source")
    if not isinstance(source, str) or not source.strip():
        reasons.append("snapshot_source_missing")
    for field in ("account_id", "environment", "bucket"):
        value = snapshot.get(field)
        if not isinstance(value, str) or not value.strip():
            reasons.append(field + "_missing")
    read_at = _numeric(snapshot.get("read_at"))
    if read_at is None:
        reasons.append("read_at_missing")
    else:
        if read_at > now + 5.0:
            reasons.append("usage_from_future")
        if now - read_at > float(max_age):
            reasons.append("usage_stale")
    allowed = snapshot.get("allowed")
    if not isinstance(allowed, bool):
        reasons.append("allowed_missing")
        allowed = None
    windows = _window_map(snapshot)
    used_percents: list[float] = []
    for name in _APPLICABLE_WINDOWS:
        window = windows.get(name)
        if not isinstance(window, Mapping):
            reasons.append("window_missing:" + name)
            continue
        used = _numeric(window.get("used_percent"))
        if used is None or used < 0:
            reasons.append("used_percent_missing:" + name)
        else:
            used_percents.append(used)
        try:
            reset_at = _parse_reset_at(window)
        except DHandoffError as exc:
            reasons.append(f"{exc.reason}:{name}")
            continue
        if read_at is not None and reset_at < read_at - 5.0:
            reasons.append("reset_in_past:" + name)
    if allowed is True and any(value >= 100 for value in used_percents):
        reasons.append("percent_conflicts_with_allowed")
    unique = sorted(set(reasons))
    verdict = (
        "pending_review"
        if unique
        else ("allow" if allowed is True else "deny")
    )
    return {
        "verdict": verdict,
        "reasons": unique,
        "allowed": allowed,
        "read_at": read_at,
        "account_id": snapshot.get("account_id"),
        "environment": snapshot.get("environment"),
        "bucket": snapshot.get("bucket"),
    }


def record_quota_precheck(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    snapshot: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Persist the latest precheck classification (never a handoff)."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    request = {
        "op": "d_record_quota_precheck",
        "task_id": task_id,
        "snapshot": copy.deepcopy(dict(snapshot)) if isinstance(snapshot, Mapping) else None,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        if tx.get("tasks", task_id) is None:
            raise DHandoffError("unknown task", reason="task_missing")
        assessment = assess_quota_snapshot(snapshot, now=now)
        row = {
            "id": _PRECHECK_PREFIX + task_id,
            "kind": D_PRECHECK_KIND,
            "task_id": task_id,
            "verdict": assessment["verdict"],
            "reasons": list(assessment["reasons"]),
            "snapshot_digest": _safe_digest(snapshot),
            "read_at": assessment.get("read_at"),
            "observed_at": now,
        }
        event = _event(
            "d.quota.precheck_recorded",
            {"task_id": task_id},
            {
                "verdict": row["verdict"],
                "reasons": row["reasons"],
                "snapshot_digest": row["snapshot_digest"],
            },
            [_change("runtime_meta", row)],
        )
        return [event], copy.deepcopy(row)

    return copy.deepcopy(runtime._transact(key, request, decide))


def determine_due_at(
    failed_at: float,
    *,
    server_time: float | None = None,
    snapshot: Mapping[str, Any] | None = None,
    account_id: str | None = None,
    environment: str | None = None,
    bucket: str | None = None,
    denial_id: str | None = None,
    applicable_windows: tuple[str, ...] = _APPLICABLE_WINDOWS,
) -> dict[str, Any]:
    """Compute the single recheck time from trusted evidence.

    Trusted complete windows produce ``max(reset_at) + 60``.  Everything else
    (partial, stale, mismatched, malformed units, missing server time) falls
    back to the original failure time plus 18,060 seconds.  Repeated reports do
    not call this function again for an existing handoff.
    """

    failed = _finite(failed_at, "failed_at")
    reasons: list[str] = []
    reference = failed
    server_valid = server_time is None
    if server_time is not None:
        parsed = _numeric(server_time)
        if (
            parsed is not None
            and 0 < parsed <= failed + D_RECHECK_GRACE_SECONDS
            and failed - parsed <= 3600.0
        ):
            reference = parsed
            server_valid = True
        else:
            reasons.append("server_time_invalid")
    if snapshot is None:
        reasons.append("snapshot_missing")
    else:
        if snapshot.get("trusted") is not True:
            reasons.append("snapshot_untrusted")
        source = snapshot.get("source")
        if not isinstance(source, str) or not source.strip():
            reasons.append("snapshot_source_missing")
        expected = {
            "account_id": account_id,
            "environment": environment,
            "bucket": bucket,
        }
        for field, expected_value in expected.items():
            actual = snapshot.get(field)
            if not isinstance(expected_value, str) or not expected_value:
                reasons.append("expected_" + field + "_missing")
            elif actual != expected_value:
                reasons.append(field + "_mismatch")
        actual_denial = snapshot.get("denial_id")
        if not isinstance(denial_id, str) or not denial_id:
            reasons.append("denial_id_missing")
        elif actual_denial != denial_id:
            reasons.append("denial_id_mismatch")
        read_at = _numeric(snapshot.get("read_at"))
        if read_at is None:
            reasons.append("snapshot_read_at_missing")
        elif read_at < reference - 5.0:
            reasons.append("snapshot_before_failure")
        elif read_at > reference + D_RECHECK_GRACE_SECONDS + 5.0:
            reasons.append("snapshot_stale")
        windows = _window_map(snapshot)
        for name in applicable_windows:
            window = windows.get(name)
            if not isinstance(window, Mapping):
                reasons.append("window_missing:" + name)
                continue
            used = _numeric(window.get("used_percent"))
            if used is None or used < 0:
                reasons.append("used_percent_missing:" + name)
            try:
                reset_at = _parse_reset_at(window)
            except DHandoffError as exc:
                reasons.append(f"{exc.reason}:{name}")
                continue
            if reset_at <= reference:
                reasons.append("reset_not_after_failure:" + name)
            elif reset_at > reference + D_MAX_RESET_HORIZON_SECONDS:
                reasons.append("reset_out_of_range:" + name)
        resets = []
        for name in applicable_windows:
            window = windows.get(name)
            if isinstance(window, Mapping):
                try:
                    resets.append(_parse_reset_at(window))
                except DHandoffError:
                    pass
        if reasons:
            pass
        else:
            max_reset = max(resets)
            return {
                "due_at": max_reset + D_RECHECK_GRACE_SECONDS,
                "reference_at": reference,
                "failed_at": failed,
                "due_basis": {
                    "kind": "trusted_reset_plus_60",
                    "reasons": [],
                    "failed_at": failed,
                    "reference_at": reference,
                    "server_time_valid": server_valid,
                    "max_reset_at": max_reset,
                    "windows": list(applicable_windows),
                    "denial_id": denial_id,
                    "snapshot_read_at": _numeric(snapshot.get("read_at")),
                },
            }
    unique = sorted(set(reasons))
    return {
        "due_at": reference + D_FALLBACK_SECONDS,
        "reference_at": reference,
        "failed_at": failed,
        "due_basis": {
            "kind": "fallback_18060",
            "reasons": unique,
            "failed_at": failed,
            "reference_at": reference,
            "server_time_valid": server_valid,
            "denial_id": denial_id,
        },
    }


def _snapshot_evidence(snapshot: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(snapshot, Mapping):
        return None
    windows = _window_map(snapshot)
    return {
        "trusted": snapshot.get("trusted"),
        "source": snapshot.get("source"),
        "account_id": snapshot.get("account_id"),
        "environment": snapshot.get("environment"),
        "bucket": snapshot.get("bucket"),
        "read_at": _numeric(snapshot.get("read_at")),
        "allowed": snapshot.get("allowed"),
        "denial_id": snapshot.get("denial_id"),
        "server_time": _numeric(snapshot.get("server_time")),
        "windows": {
            name: {
                key: window.get(key)
                for key in ("used_percent", "resets_at", "reset_unit")
                if key in window
            }
            for name, window in windows.items()
            if isinstance(window, Mapping)
        },
    }


def _identity_from(*sources: Any) -> dict[str, str]:
    result: dict[str, str] = {}
    for source in sources:
        if not isinstance(source, Mapping):
            continue
        for field in ("account_id", "environment", "bucket"):
            value = source.get(field)
            if field not in result and isinstance(value, str) and value.strip():
                result[field] = value
    return result


# ---------------------------------------------------------------------------
# Reading handoffs and the wake schedule
# ---------------------------------------------------------------------------


def read_handoff(runtime: Any, handoff_id: str) -> dict[str, Any] | None:
    handoff_id = _text(handoff_id, "handoff_id")
    row = runtime.get("runtime_meta", _handoff_row_id(handoff_id))
    return copy.deepcopy(row) if isinstance(row, Mapping) else None


def list_handoffs(runtime: Any, *, task_id: str | None = None) -> list[dict[str, Any]]:
    rows = [
        copy.deepcopy(row)
        for row in runtime.items("runtime_meta")
        if isinstance(row, Mapping) and row.get("kind") == D_HANDOFF_KIND
    ]
    if task_id is not None:
        rows = [row for row in rows if row.get("task_id") == task_id]
    rows.sort(key=lambda row: str(row.get("handoff_id")))
    return rows


def pending_wakes(runtime: Any) -> list[dict[str, Any]]:
    """Return unrevoked recheck / takeover schedule entries.

    At minimum each entry has ``handoff_id`` and ``due_at`` (UTC epoch
    seconds).  A record with a live lease is represented at the lease's
    expiry; an unleased active phase is immediately takeover-able.  Revoked
    records and terminal records are intentionally absent.
    """

    now = float(runtime.clock())
    result: list[dict[str, Any]] = []
    for row in runtime.items("runtime_meta"):
        if not isinstance(row, Mapping) or row.get("kind") != D_HANDOFF_KIND:
            continue
        if row.get("auto_revoked_at") is not None:
            continue
        status = row.get("status")
        if status in _TERMINAL_STATUSES or status == "continued":
            # The C continuation right was consumed; no scheduler wake or
            # takeover can add an action.  ``started`` is terminal as well.
            continue
        lease = row.get("lease") if isinstance(row.get("lease"), Mapping) else None
        lease_expires = None
        if isinstance(lease, Mapping):
            candidate = _numeric(lease.get("expires_at"))
            if candidate is not None and candidate > now:
                lease_expires = candidate
        if lease_expires is not None:
            due_at = lease_expires
            reason = "lease_expires"
        elif status == "pending_recheck":
            candidate = _numeric(row.get("next_wake_at"))
            if candidate is None:
                candidate = _numeric(row.get("due_at"))
            if candidate is None:
                continue
            due_at = candidate
            reason = "recheck"
        elif status in _DELIVERY_STATUSES:
            due_at = now
            reason = "takeover"
        else:
            continue
        item = {
            "handoff_id": row["handoff_id"],
            "scheduler_execution": row.get("scheduler_execution"),
            "due_at": float(due_at),
            "status": status,
            "task_id": row.get("task_id"),
            "reason": reason,
        }
        if lease_expires is not None:
            item["lease_expires_at"] = lease_expires
        result.append(item)
    result.sort(key=lambda item: (item["due_at"], item["handoff_id"]))
    return result


# ---------------------------------------------------------------------------
# Capture (M15)
# ---------------------------------------------------------------------------


def _fingerprint(
    source_request_id: str,
    thread_id: str,
    turn_id: str,
    attempt_id: str,
    failure_class: str,
) -> str:
    return _digest(
        [
            "d-handoff",
            source_request_id,
            thread_id,
            turn_id,
            attempt_id,
            failure_class,
        ]
    )


def _orphan_decision(
    tx: Any,
    *,
    now: float,
    fingerprint: str,
    task_id: str | None,
    entry: str,
    source_request_id: str,
    thread_id: str,
    turn_id: str,
    attempt_id: str,
    failure_class: str,
    reasons: list[str],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    orphan_id = _make_id("dorph", fingerprint)
    row = {
        "id": _ORPHAN_PREFIX + orphan_id,
        "kind": D_ORPHAN_KIND,
        "orphan_id": orphan_id,
        "fingerprint": fingerprint,
        "task_id": task_id,
        "entry": entry,
        "source_request_id": source_request_id,
        "thread_id": thread_id,
        "turn_id": turn_id,
        "attempt_id": attempt_id,
        "failure_class": failure_class,
        "reasons": list(reasons),
        "created_at": now,
    }
    event = _event(
        "d.handoff.pending_correlation",
        {"task_id": task_id, "entry": entry},
        {
            "orphan_id": orphan_id,
            "reasons": row["reasons"],
            "source_request_id": source_request_id,
        },
        [_change("runtime_meta", row)],
    )
    return [event], {
        "created": False,
        "outcome": "pending_correlation",
        "handoff_id": None,
        "orphan_id": orphan_id,
        "reasons": row["reasons"],
        "failure_class": failure_class,
    }


def capture_quota_interruption(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    entry: str,
    source_request_id: str,
    thread_id: str,
    turn_id: str,
    attempt_id: str,
    failure_class: str = _QUOTA_FAILURE,
    failed_at: float | None = None,
    server_time: float | None = None,
    snapshot: Mapping[str, Any] | None = None,
    account_id: str | None = None,
    environment: str | None = None,
    bucket: str | None = None,
    denial_id: str | None = None,
) -> dict[str, Any]:
    """Capture one normalized quota interruption from either entry point.

    Both the native ``post_model_request`` and ``dsh_tool`` entries call this
    rule.  Only ``quota_exhausted`` can create a handoff.  Association to the
    current C attempt and the immutable B thread/turn binding is required;
    missing association is persisted as a pending-correlation record.
    """

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    entry = _text(entry, "entry")
    if entry not in D_ENTRIES:
        raise DHandoffError("unknown entry point", reason="entry_not_allowed")
    source_request_id = _text(source_request_id, "source_request_id")
    thread_id = _text(thread_id, "thread_id")
    turn_id = _text(turn_id, "turn_id")
    attempt_id = _text(attempt_id, "attempt_id")
    failure_class = _text(failure_class, "failure_class")
    if failure_class != _QUOTA_FAILURE and failure_class not in _IGNORED_FAILURES:
        raise DHandoffError("unknown failure class", reason="failure_class_unknown")
    if failure_class in _IGNORED_FAILURES:
        return {
            "created": False,
            "handoff_id": None,
            "outcome": "ignored_non_quota",
            "failure_class": failure_class,
            "entry": entry,
            "quota_incident": False,
        }
    failed = (
        float(runtime.clock())
        if failed_at is None
        else _finite(failed_at, "failed_at")
    )
    due = determine_due_at(
        failed,
        server_time=server_time,
        snapshot=snapshot,
        account_id=account_id,
        environment=environment,
        bucket=bucket,
        denial_id=denial_id,
    )
    fingerprint = _fingerprint(
        source_request_id, thread_id, turn_id, attempt_id, failure_class
    )
    request = {
        "op": "d_capture_quota_interruption",
        "task_id": task_id,
        "entry": entry,
        "source_request_id": source_request_id,
        "thread_id": thread_id,
        "turn_id": turn_id,
        "attempt_id": attempt_id,
        "failure_class": failure_class,
        "failed_at": failed,
        "fingerprint": fingerprint,
        "due_at": due["due_at"],
        "due_basis": due["due_basis"],
        "snapshot_digest": _safe_digest(snapshot),
    }
    task = runtime.get("tasks", task_id)
    if not isinstance(task, Mapping):
        raise DHandoffError("unknown task", reason="task_missing")
    project_id = task.get("project_id")
    try:
        binding = B.resolve_thread_binding(
            runtime, project_id=project_id, thread_id=thread_id, turn_id=turn_id
        )
    except Exception:
        binding = None

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        task_row = tx.get("tasks", task_id)
        reasons: list[str] = []
        if not isinstance(task_row, Mapping):
            reasons.append("task_missing")
            task_row = {}
        if binding is None:
            reasons.extend(["binding_missing", "attempt_unassociated"])
        else:
            binding_row = tx.get("runtime_meta", binding.get("id"))
            if not isinstance(binding_row, Mapping):
                reasons.append("binding_missing")
            else:
                if binding_row.get("task_id") != task_id:
                    reasons.append("binding_task_mismatch")
                if binding_row.get("source_thread_id") != thread_id:
                    reasons.append("binding_thread_mismatch")
                if binding_row.get("source_turn_id") != turn_id:
                    reasons.append("binding_turn_mismatch")
                if binding_row.get("attempt_id") != attempt_id:
                    reasons.append("binding_attempt_mismatch")
                if binding_row.get("current") is not True:
                    # ``current`` was computed on the pre-transaction view;
                    # tolerate an absent key for callers using a raw row.
                    head = tx.get(
                        "runtime_meta",
                        B._thread_head_id(project_id, thread_id),
                    )
                    if not isinstance(head, Mapping) or head.get("binding_id") != binding_row.get("id"):
                        reasons.append("binding_not_current")
        c_state = C._load_state(tx, task_id)
        c_attempt = c_state.get("c_attempt")
        round_row = c_state.get("round")
        if not isinstance(c_attempt, Mapping):
            reasons.append("c_attempt_missing")
        else:
            if c_attempt.get("attempt_id") != attempt_id:
                reasons.append("attempt_not_current")
            revocation = c_attempt.get("revocation")
            if not isinstance(revocation, Mapping):
                reasons.append("interruption_missing")
            elif revocation.get("continuation_class") != "quota":
                reasons.append("interruption_not_quota")
        if not isinstance(round_row, Mapping):
            reasons.append("round_missing")
        if reasons:
            return _orphan_decision(
                tx,
                now=now,
                fingerprint=fingerprint,
                task_id=task_id,
                entry=entry,
                source_request_id=source_request_id,
                thread_id=thread_id,
                turn_id=turn_id,
                attempt_id=attempt_id,
                failure_class=failure_class,
                reasons=sorted(set(reasons)),
            )
        auto = tx.get("runtime_meta", _auto_row_id(task_id))
        if not isinstance(auto, Mapping) or auto.get("enabled") is not True:
            return [], {
                "created": False,
                "handoff_id": None,
                "outcome": "auto_mode_disabled",
                "failure_class": failure_class,
                "entry": entry,
                "quota_incident": True,
            }
        target_session = binding_row.get("target_session_id")
        if auto.get("target_session_id") != target_session:
            return [], {
                "created": False,
                "handoff_id": None,
                "outcome": "auto_mode_target_mismatch",
                "failure_class": failure_class,
                "entry": entry,
                "quota_incident": True,
            }
        interruption_id = c_attempt["revocation"].get("interruption_id")
        if not isinstance(interruption_id, str) or not interruption_id:
            return _orphan_decision(
                tx,
                now=now,
                fingerprint=fingerprint,
                task_id=task_id,
                entry=entry,
                source_request_id=source_request_id,
                thread_id=thread_id,
                turn_id=turn_id,
                attempt_id=attempt_id,
                failure_class=failure_class,
                reasons=["interruption_id_missing"],
            )
        quota_blocker: dict[str, Any] | None = None
        revocation = c_attempt.get("revocation")
        source_event_id = (
            revocation.get("source_event_id")
            if isinstance(revocation, Mapping)
            else None
        )
        pause_set = c_state.get("pause_set")
        if isinstance(pause_set, Mapping):
            for blocker in pause_set.get("blockers", []):
                if (
                    isinstance(blocker, Mapping)
                    and blocker.get("source") == "quota"
                    and blocker.get("source_event_id") == source_event_id
                    and blocker.get("attempt_id") == attempt_id
                ):
                    quota_blocker = {
                        "blocker_id": blocker.get("blocker_id"),
                        "source": "quota",
                        "source_event_id": blocker.get("source_event_id"),
                        "attempt_id": blocker.get("attempt_id"),
                        "state": blocker.get("state"),
                        "stop_proof_id": blocker.get("stop_proof_id"),
                    }
                    break
        handoff_id = _make_id(
            "dh",
            source_request_id,
            thread_id,
            turn_id,
            attempt_id,
            failure_class,
        )
        existing_id = tx.get("runtime_meta", _INTERRUPTION_PREFIX + interruption_id)
        if isinstance(existing_id, Mapping):
            existing_id = existing_id.get("handoff_id")
        if isinstance(existing_id, str) and existing_id:
            handoff_id = existing_id
        row_id = _handoff_row_id(handoff_id)
        existing = tx.get("runtime_meta", row_id)
        if isinstance(existing, Mapping):
            updated = copy.deepcopy(dict(existing))
            entries = list(updated.get("entries") or [])
            if entry not in entries:
                entries.append(entry)
            updated["entries"] = sorted(entries)
            requests = list(updated.get("source_requests") or [])
            if source_request_id not in requests:
                requests.append(source_request_id)
            updated["source_requests"] = sorted(requests)
            updated["seen_count"] = int(updated.get("seen_count", 1)) + 1
            updated["last_seen_at"] = now
            updated["updated_at"] = now
            event = _event(
                "d.handoff.duplicate_seen",
                {"handoff_id": handoff_id, "task_id": task_id},
                {
                    "handoff_id": handoff_id,
                    "entry": entry,
                    "due_at": updated.get("due_at"),
                    "due_unchanged": True,
                },
                [_change("runtime_meta", updated)],
            )
            return [event], {
                "created": False,
                "duplicate": True,
                "handoff_id": handoff_id,
                "outcome": "duplicate_ignored",
                "handoff": copy.deepcopy(updated),
            }
        stop = None
        for candidate in tx.items("runtime_meta"):
            if (
                candidate.get("kind") == getattr(C, "_STOP_KIND", "dart.c.stop_proof.v1")
                and candidate.get("attempt_id") == attempt_id
            ):
                stop = candidate
                break
        checkpoint = None
        if isinstance(stop, Mapping):
            checkpoint = {
                "basis": "c_stop_proof",
                "proof_id": stop.get("proof_id"),
                "digest": stop.get("checkpoint_digest"),
                "observed_at": stop.get("observed_at"),
                "admitted": stop.get("admitted"),
                "outcome": stop.get("outcome"),
            }
        instance = tx.get("runtime_meta", "ledger_instance")
        instance = instance if isinstance(instance, Mapping) else {}
        writer = instance.get("writer") if isinstance(instance.get("writer"), Mapping) else {}
        identity = _identity_from(
            {
                "account_id": account_id,
                "environment": environment,
                "bucket": bucket,
            },
            snapshot,
        )
        jobs = [job for job in tx.items("outbox")
                if job.get("kind") == "task_execution" and job.get("task_id") == task_id
                and job.get("status") == "running"]
        if len(jobs) > 1:
            raise DHandoffError("ambiguous scheduler", reason="scheduler_conflict")
        row = {
            "id": row_id,
            "kind": D_HANDOFF_KIND,
            "scheduler_execution": jobs[0]["id"] if jobs else None,
            "handoff_id": handoff_id,
            "status": "pending_recheck",
            "task_id": task_id,
            "project_id": project_id,
            "instance_id": instance.get("instance_id"),
            "writer_id": writer.get("writer_id"),
            "entry": entry,
            "entries": [entry],
            "source_request_id": source_request_id,
            "source_requests": [source_request_id],
            "source_thread_id": thread_id,
            "source_turn_id": turn_id,
            "source_attempt_id": attempt_id,
            "round_id": round_row.get("round_id"),
            "interruption_id": interruption_id,
            "quota_blocker_id": (
                quota_blocker.get("blocker_id") if quota_blocker else None
            ),
            "quota_blocker_source_event_id": (
                quota_blocker.get("source_event_id") if quota_blocker else None
            ),
            "quota_blocker": copy.deepcopy(quota_blocker),
            "failure_class": failure_class,
            "failed_at": failed,
            "reference_at": due["reference_at"],
            "due_at": due["due_at"],
            "due_basis": copy.deepcopy(due["due_basis"]),
            "next_wake_at": due["due_at"],
            "quota_identity": identity,
            "quota_snapshot": _snapshot_evidence(snapshot),
            "authority_version": c_attempt.get("authority_version"),
            "binding_id": binding_row.get("id"),
            "binding_version": binding_row.get("binding_version"),
            "target": {
                "session_id": target_session,
                "project_id": project_id,
                "workspace": str(runtime.workspace),
            },
            "auto_generation": auto.get("generation"),
            "checkpoint": checkpoint,
            "remaining_ms": round_row.get("remaining_ms"),
            "round_status_at_capture": round_row.get("status"),
            "capture_plan_version": task_row.get("plan_version"),
            "capture_spec_digest": task_row.get("spec_digest"),
            "capture_task_status": task_row.get("status"),
            "business_version_at_capture": business_version(tx),
            "progress_digests_at_capture": list(
                round_row.get("progress_digests") or []
            ),
            "auto_revoked_at": None,
            "auto_revoke_reason": None,
            "lease": None,
            "lease_epoch": 0,
            "recheck": None,
            "recheck_passed": False,
            "recheck_attempts": 0,
            "seen_count": 1,
            "receipts": [],
            "created_at": now,
            "updated_at": now,
            "last_seen_at": now,
        }
        index = {
            "id": _INTERRUPTION_PREFIX + interruption_id,
            "kind": "dart.d.interruption_index.v1",
            "interruption_id": interruption_id,
            "handoff_id": handoff_id,
            "created_at": now,
        }
        event = _event(
            "d.handoff.captured",
            {"handoff_id": handoff_id, "task_id": task_id},
            {
                "handoff_id": handoff_id,
                "entry": entry,
                "attempt_id": attempt_id,
                "interruption_id": interruption_id,
                "due_at": row["due_at"],
                "due_kind": row["due_basis"].get("kind"),
            },
            [_change("runtime_meta", row), _change("runtime_meta", index)],
        )
        return [event], {
            "created": True,
            "duplicate": False,
            "handoff_id": handoff_id,
            "outcome": "captured",
            "handoff": copy.deepcopy(row),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def capture_post_model_request(runtime: Any, **kwargs: Any) -> dict[str, Any]:
    """Native PostModelRequest entry: identical normalization/dedupe rule."""

    kwargs["entry"] = "post_model_request"
    return capture_quota_interruption(runtime, **kwargs)


def capture_dsh_tool_entry(runtime: Any, **kwargs: Any) -> dict[str, Any]:
    """DSH tool entry: identical normalization/dedupe rule."""

    kwargs["entry"] = "dsh_tool"
    return capture_quota_interruption(runtime, **kwargs)


# ---------------------------------------------------------------------------
# Bounded, fencing leases (M17, M29)
# ---------------------------------------------------------------------------


def acquire_lease(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    seconds: float = 60.0,
) -> dict[str, Any]:
    """Acquire or renew a bounded lease; an expired lease is taken over."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    seconds = _finite(seconds, "seconds")
    if seconds <= 0:
        raise DHandoffError("lease seconds must be positive", reason="invalid_argument")
    request = {
        "op": "d_acquire_lease",
        "handoff_id": handoff_id,
        "owner": owner,
        "seconds": seconds,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        updated = copy.deepcopy(dict(row))
        lease = updated.get("lease") if isinstance(updated.get("lease"), Mapping) else None
        if (
            isinstance(lease, Mapping)
            and float(lease.get("expires_at", 0)) > now + _LEASE_EPS
            and lease.get("owner") != owner
        ):
            return [], {
                "acquired": False,
                "reason": "leased",
                "handoff_id": handoff_id,
                "lease": copy.deepcopy(dict(lease)),
            }
        if (
            isinstance(lease, Mapping)
            and lease.get("owner") == owner
            and float(lease.get("expires_at", 0)) > now + _LEASE_EPS
        ):
            lease = dict(lease)
            lease["expires_at"] = now + seconds
            lease["renewed_at"] = now
            updated["lease"] = lease
            updated["updated_at"] = now
            event = _event(
                "d.handoff.lease_renewed",
                {"handoff_id": handoff_id},
                {"owner": owner, "token": lease.get("token"), "expires_at": lease["expires_at"]},
                [_change("runtime_meta", updated)],
            )
            return [event], {
                "acquired": True,
                "renewed": True,
                "handoff_id": handoff_id,
                "lease": copy.deepcopy(lease),
            }
        epoch = int(updated.get("lease_epoch", 0)) + 1
        previous = (
            lease.get("owner") if isinstance(lease, Mapping) else None
        )
        new_lease = {
            "owner": owner,
            "token": epoch,
            "epoch": epoch,
            "acquired_at": now,
            "expires_at": now + seconds,
        }
        updated["lease_epoch"] = epoch
        updated["lease"] = new_lease
        updated["updated_at"] = now
        event = _event(
            "d.handoff.lease_acquired",
            {"handoff_id": handoff_id},
            {
                "owner": owner,
                "token": epoch,
                "epoch": epoch,
                "expires_at": new_lease["expires_at"],
                "takeover_from": previous,
                "takeover": bool(previous is not None and previous != owner),
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "acquired": True,
            "renewed": False,
            "takeover": bool(previous is not None and previous != owner),
            "takeover_from": previous,
            "handoff_id": handoff_id,
            "lease": copy.deepcopy(new_lease),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def renew_lease(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
    seconds: float = 60.0,
) -> dict[str, Any]:
    """Renew only the exact current owner/token; expired or stale tokens fail."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    seconds = _finite(seconds, "seconds")
    request = {
        "op": "d_renew_lease",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
        "seconds": seconds,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        updated = copy.deepcopy(dict(row))
        updated["lease"]["expires_at"] = now + seconds
        updated["lease"]["renewed_at"] = now
        updated["updated_at"] = now
        event = _event(
            "d.handoff.lease_renewed",
            {"handoff_id": handoff_id},
            {"owner": owner, "token": token, "expires_at": now + seconds},
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "lease": copy.deepcopy(updated["lease"]),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def release_lease(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
) -> dict[str, Any]:
    """Release only the exact current unexpired owner/token lease."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    request = {
        "op": "d_release_lease",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        updated = copy.deepcopy(dict(row))
        updated["lease"] = None
        updated["updated_at"] = now
        event = _event(
            "d.handoff.lease_released",
            {"handoff_id": handoff_id},
            {"owner": owner, "token": token},
            [_change("runtime_meta", updated)],
        )
        return [event], {"handoff_id": handoff_id, "released": True}

    return copy.deepcopy(runtime._transact(key, request, decide))


def _assert_lease(
    row: Mapping[str, Any], owner: str, token: Any, now: float
) -> dict[str, Any]:
    lease = row.get("lease")
    if not isinstance(lease, Mapping):
        raise DHandoffError("no lease held", reason="lease_missing")
    if lease.get("owner") != owner or lease.get("token") != token:
        raise DHandoffError(
            "lease token is stale or belongs to another handler",
            reason="lease_fenced",
        )
    if float(lease.get("expires_at", 0)) <= now + _LEASE_EPS:
        raise DHandoffError("lease expired", reason="lease_expired")
    return dict(lease)


# ---------------------------------------------------------------------------
# Due recheck (M16, M17)
# ---------------------------------------------------------------------------


def _trusted_replan(
    row: Mapping[str, Any],
    snapshot: Mapping[str, Any] | None,
    *,
    now: float,
) -> dict[str, Any] | None:
    """Use a fresh trusted denial snapshot with a complete window set."""

    if not isinstance(snapshot, Mapping):
        return None
    identity = row.get("quota_identity") if isinstance(row.get("quota_identity"), Mapping) else {}
    denial = snapshot.get("denial_id")
    if not isinstance(denial, str) or not denial:
        denial = None
    due = determine_due_at(
        now,
        server_time=snapshot.get("server_time"),
        snapshot=snapshot,
        account_id=identity.get("account_id"),
        environment=identity.get("environment"),
        bucket=identity.get("bucket"),
        denial_id=denial,
    )
    if due["due_basis"].get("kind") != "trusted_reset_plus_60":
        return None
    candidate = float(due["due_at"])
    if candidate <= now:
        return None
    return due


def _resolve_captured_quota_blocker(
    tx: Any, row: Mapping[str, Any], *, now: float, key: str
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Resolve only the captured, stopped, still-current C quota blocker.

    The blocker id and source event id were fixed at capture.  Identity,
    attempt, authority version and stop proof are re-checked here; a manual,
    dependency or different-quota blocker is never touched.
    """

    captured = row.get("quota_blocker")
    if (
        not isinstance(captured, Mapping)
        or not isinstance(captured.get("blocker_id"), str)
        or not isinstance(captured.get("source_event_id"), str)
    ):
        return None, {
            "resolved": False,
            "reason": "captured_blocker_missing",
            "remaining_blockers": [],
        }
    instance = tx.get("runtime_meta", "ledger_instance")
    if (
        not isinstance(instance, Mapping)
        or instance.get("instance_id") != row.get("instance_id")
        or instance.get("project_id") != row.get("project_id")
    ):
        return None, {
            "resolved": False,
            "reason": "instance_changed",
            "blocker_id": captured.get("blocker_id"),
            "source_event_id": captured.get("source_event_id"),
            "remaining_blockers": [],
        }
    state = C._load_state(tx, str(row.get("task_id")))
    attempt = state.get("c_attempt")
    if (
        not isinstance(attempt, Mapping)
        or attempt.get("attempt_id") != row.get("source_attempt_id")
        or attempt.get("round_id") != row.get("round_id")
        or attempt.get("authority_version") != row.get("authority_version")
    ):
        return None, {
            "resolved": False,
            "reason": "attempt_or_authority_changed",
            "blocker_id": captured.get("blocker_id"),
            "source_event_id": captured.get("source_event_id"),
            "remaining_blockers": [],
        }
    stop_proof_id = attempt.get("stop_proof_id")
    if (
        attempt.get("stop_verified") is not True
        or not isinstance(stop_proof_id, str)
        or not stop_proof_id
        or captured.get("stop_proof_id") not in (None, stop_proof_id)
    ):
        return None, {
            "resolved": False,
            "reason": "stop_unconfirmed",
            "blocker_id": captured.get("blocker_id"),
            "source_event_id": captured.get("source_event_id"),
            "remaining_blockers": [],
        }
    pause_set = state.get("pause_set")
    if not isinstance(pause_set, Mapping):
        return None, {
            "resolved": False,
            "reason": "pause_set_missing",
            "blocker_id": captured.get("blocker_id"),
            "source_event_id": captured.get("source_event_id"),
            "remaining_blockers": [],
        }
    updated = copy.deepcopy(dict(pause_set))
    match = None
    for blocker in updated.get("blockers", []):
        if isinstance(blocker, dict) and blocker.get("blocker_id") == captured.get("blocker_id"):
            match = blocker
            break
    if match is None:
        return None, {
            "resolved": False,
            "reason": "captured_blocker_not_found",
            "blocker_id": captured.get("blocker_id"),
            "source_event_id": captured.get("source_event_id"),
            "remaining_blockers": [],
        }
    if (
        match.get("source") != "quota"
        or match.get("source_event_id") != captured.get("source_event_id")
        or match.get("attempt_id") != row.get("source_attempt_id")
    ):
        return None, {
            "resolved": False,
            "reason": "captured_blocker_mismatch",
            "blocker_id": captured.get("blocker_id"),
            "source_event_id": captured.get("source_event_id"),
            "remaining_blockers": [],
        }
    if match.get("state") == "resolved":
        return None, {
            "resolved": False,
            "already_resolved": True,
            "reason": "already_resolved",
            "blocker_id": captured.get("blocker_id"),
            "source_event_id": captured.get("source_event_id"),
            "remaining_blockers": [],
        }
    if (
        match.get("state") != "stopped"
        or match.get("stopped") is not True
        or match.get("stop_proof_id") != stop_proof_id
    ):
        return None, {
            "resolved": False,
            "reason": "stop_unconfirmed",
            "blocker_id": captured.get("blocker_id"),
            "source_event_id": captured.get("source_event_id"),
            "remaining_blockers": [],
        }
    match["state"] = "resolved"
    match["stopped"] = bool(match.get("stopped", True))
    match["resolved_at"] = now
    match["resolved_by_key"] = key
    match["resolved_by"] = "d-handoff-recheck"
    updated["updated_at"] = now
    remaining = C._active_blockers({"pause_set": updated})
    return updated, {
        "resolved": True,
        "blocker_id": match.get("blocker_id"),
        "source_event_id": match.get("source_event_id"),
        "attempt_id": match.get("attempt_id"),
        "stop_proof_id": stop_proof_id,
        "remaining_blockers": [
            {
                "blocker_id": blocker.get("blocker_id"),
                "source": blocker.get("source"),
                "source_event_id": blocker.get("source_event_id"),
                "state": blocker.get("state"),
            }
            for blocker in remaining
            if isinstance(blocker, Mapping)
        ],
    }


def recheck_handoff(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
    snapshot: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Record one due-time quota recheck.  Failure never authorizes delivery."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    request = {
        "op": "d_recheck_handoff",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
        "snapshot_digest": _safe_digest(snapshot),
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("auto_revoked_at") is not None:
            raise DHandoffError("automatic right was revoked", reason="auto_revoked")
        if row.get("status") != "pending_recheck":
            raise DHandoffError("handoff is not pending recheck", reason="status_not_pending_recheck")
        if row.get("recheck_passed") is True:
            return [], {
                "handoff_id": handoff_id,
                "allowed": True,
                "already": True,
                "verdict": "allow",
                "handoff": copy.deepcopy(dict(row)),
            }
        due_at = float(row.get("due_at", 0))
        wake_at = row.get("next_wake_at")
        wake_at = float(wake_at) if isinstance(wake_at, (int, float)) else due_at
        if now + _LEASE_EPS < wake_at:
            raise DHandoffError("recheck is not due yet", reason="not_due")
        identity = row.get("quota_identity") if isinstance(row.get("quota_identity"), Mapping) else {}
        assess = assess_quota_snapshot(snapshot, now=now)
        reasons = list(assess["reasons"])
        read_at = _numeric(snapshot.get("read_at")) if isinstance(snapshot, Mapping) else None
        if read_at is not None and read_at < due_at - 5.0:
            reasons.append("snapshot_before_due")
        if isinstance(snapshot, Mapping):
            for field in ("account_id", "environment", "bucket"):
                expected = identity.get(field)
                if expected is not None and snapshot.get(field) != expected:
                    reasons.append(field + "_mismatch")
        allowed = assess["verdict"] == "allow" and not reasons
        updated = copy.deepcopy(dict(row))
        attempts = int(updated.get("recheck_attempts", 0))
        updated["recheck_attempts"] = attempts + 1
        updated["last_recheck_at"] = now
        updated["updated_at"] = now
        updated["recheck"] = {
            "at": now,
            "verdict": "allow" if allowed else "not_allowed",
            "reasons": sorted(set(reasons)),
            "snapshot_digest": _safe_digest(snapshot),
            "read_at": read_at,
            "delayed_by": max(0.0, now - wake_at),
        }
        if allowed:
            updated_pause_set, quota_resolution = _resolve_captured_quota_blocker(
                tx, updated, now=now, key=key
            )
            updated["recheck_passed"] = True
            updated["recheck_passed_at"] = now
            updated["next_wake_at"] = None
            updated["quota_blocker_resolution"] = copy.deepcopy(quota_resolution)
            if isinstance(snapshot, Mapping):
                updated["quota_identity"] = _identity_from(identity, snapshot)
            changes = [_change("runtime_meta", updated)]
            if updated_pause_set is not None:
                changes.append(_change("runtime_meta", updated_pause_set))
            event = _event(
                "d.handoff.recheck_passed",
                {"handoff_id": handoff_id, "task_id": updated.get("task_id")},
                {
                    "handoff_id": handoff_id,
                    "attempt": attempts + 1,
                    "read_at": read_at,
                    "snapshot_digest": updated["recheck"]["snapshot_digest"],
                    "quota_blocker_resolved": bool(
                        quota_resolution.get("resolved")
                    ),
                    "remaining_blockers": quota_resolution.get(
                        "remaining_blockers", []
                    ),
                },
                changes,
            )
            return [event], {
                "handoff_id": handoff_id,
                "allowed": True,
                "already": False,
                "verdict": "allow",
                "quota_blocker_resolution": copy.deepcopy(quota_resolution),
                "handoff": copy.deepcopy(updated),
            }
        replanned = _trusted_replan(updated, snapshot, now=now)
        if replanned is not None:
            updated["next_wake_at"] = float(replanned["due_at"])
            updated["replan_due_basis"] = copy.deepcopy(replanned["due_basis"])
            event_data = {
                "handoff_id": handoff_id,
                "allowed": False,
                "next_wake_at": updated["next_wake_at"],
                "reason": "trusted_replan",
            }
        elif attempts + 1 >= D_MAX_RECHECKS:
            updated["status"] = "manual_review"
            updated["next_wake_at"] = None
            updated["manual_review_reason"] = "recheck_limit_reached"
            event_data = {
                "handoff_id": handoff_id,
                "allowed": False,
                "reason": "recheck_limit_reached",
                "next_wake_at": None,
            }
        else:
            delay = D_BACKOFF_SECONDS[attempts]
            updated["next_wake_at"] = now + delay
            event_data = {
                "handoff_id": handoff_id,
                "allowed": False,
                "reason": "backoff",
                "next_wake_at": updated["next_wake_at"],
                "delay": delay,
            }
        event = _event(
            "d.handoff.recheck_failed",
            {"handoff_id": handoff_id, "task_id": updated.get("task_id")},
            {
                **event_data,
                "reasons": updated["recheck"]["reasons"],
                "attempt": attempts + 1,
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "allowed": False,
            "already": False,
            "verdict": updated["recheck"]["verdict"],
            "next_wake_at": updated.get("next_wake_at"),
            "status": updated.get("status"),
            "reasons": updated["recheck"]["reasons"],
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def process_due_wakes(
    runtime: Any,
    *,
    owner: str = "d-wake",
    lease_seconds: float = 60.0,
    quota_probe: Callable[[dict[str, Any], float], Mapping[str, Any] | None] | None = None,
    handoff_ids: set[str] | frozenset[str] | None = None,
) -> dict[str, Any]:
    """Due entry point for the external wake scheduler.

    For an unrevoked ``pending_recheck`` record at/after its wake time this
    acquires a bounded lease, calls the trusted ``quota_probe`` and records
    the recheck.  A passing recheck is then eligible for delivery
    authorization (built fresh from the ledger).  No host delivery, new
    conversation, or C continuation happens here.  Items with a live lease,
    not yet due, or already past the recheck phase are reported without
    changing state.  If a previous recheck passed but authorization was
    blocked, it is attempted once more and then terminated as
    ``manual_review`` rather than spinning forever in ``pending_recheck``.
    """

    now = float(runtime.clock())
    report: dict[str, Any] = {
        "now": now,
        "due": [],
        "processed": [],
        "awaiting_host": [],
        "not_due": [],
        "errors": [],
    }
    for item in pending_wakes(runtime):
        handoff_id = item["handoff_id"]
        if handoff_ids is not None and handoff_id not in handoff_ids:
            continue
        if float(item["due_at"]) > now + _LEASE_EPS:
            report["not_due"].append(handoff_id)
            continue
        report["due"].append(handoff_id)
        row = read_handoff(runtime, handoff_id)
        if not isinstance(row, Mapping):
            continue
        if row.get("status") != "pending_recheck":
            report["awaiting_host"].append(handoff_id)
            continue
        if row.get("recheck_passed") is True:
            # A previous recheck passed but authorization was blocked.  Make
            # one more authorization attempt and then terminally hand it to
            # manual review; never loop forever in pending_recheck.
            seq = runtime.store.cursor()[0]
            auth_lease = acquire_lease(
                runtime,
                key=f"d-wake-auth-lease:{handoff_id}:{row.get('lease_epoch', 0)}:{seq}:{owner}",
                handoff_id=handoff_id,
                owner=owner,
                seconds=lease_seconds,
            )
            if not auth_lease.get("acquired"):
                report["awaiting_host"].append(handoff_id)
                continue
            auth_token = int(auth_lease["lease"]["token"])
            try:
                try:
                    authorized = authorize_delivery(
                        runtime,
                        key=f"d-wake-reauthorize:{handoff_id}:{seq}:{auth_token}",
                        handoff_id=handoff_id,
                        owner=owner,
                        token=auth_token,
                    )
                    report["processed"].append(
                        {
                            "handoff_id": handoff_id,
                            "action": "delivery_authorized",
                            "status": authorized.get("handoff", {}).get("status"),
                            "package_digest": authorized.get("package_digest"),
                        }
                    )
                except Exception as exc:
                    reason = (
                        exc.reason
                        if isinstance(exc, DHandoffError)
                        else type(exc).__name__
                    )
                    try:
                        blocked = mark_authorization_blocked(
                            runtime,
                            key=f"d-wake-auth-block:{handoff_id}:{seq}:{auth_token}",
                            handoff_id=handoff_id,
                            owner=owner,
                            token=auth_token,
                            reason=reason,
                        )
                        report["processed"].append(
                            {
                                "handoff_id": handoff_id,
                                "action": "manual_review",
                                "status": blocked.get("status"),
                                "authorization_blocked": reason,
                            }
                        )
                    except Exception as block_exc:
                        report["errors"].append(
                            {
                                "handoff_id": handoff_id,
                                "error": type(block_exc).__name__,
                                "message": str(block_exc),
                            }
                        )
            finally:
                try:
                    release_lease(
                        runtime,
                        key=f"d-wake-auth-release:{handoff_id}:{auth_token}",
                        handoff_id=handoff_id,
                        owner=owner,
                        token=auth_token,
                    )
                except DHandoffError:
                    pass
            continue
        if quota_probe is None:
            report["awaiting_host"].append(handoff_id)
            continue
        seq = runtime.store.cursor()[0]
        lease_key = (
            f"d-wake-lease:{handoff_id}:{item['due_at']}:"
            f"{row.get('lease_epoch', 0)}:{seq}:{owner}"
        )
        lease_result = acquire_lease(
            runtime,
            key=lease_key,
            handoff_id=handoff_id,
            owner=owner,
            seconds=lease_seconds,
        )
        if not lease_result.get("acquired"):
            report["awaiting_host"].append(handoff_id)
            continue
        token = int(lease_result["lease"]["token"])
        try:
            snapshot = quota_probe(copy.deepcopy(row), now)
            result = recheck_handoff(
                runtime,
                key=f"d-wake-recheck:{handoff_id}:{int(row.get('recheck_attempts', 0)) + 1}",
                handoff_id=handoff_id,
                owner=owner,
                token=token,
                snapshot=snapshot,
            )
            action = "recheck_passed" if result.get("allowed") else "recheck_failed"
            if result.get("allowed"):
                try:
                    authorized = authorize_delivery(
                        runtime,
                        key=f"d-wake-authorize:{handoff_id}:{seq}:{token}",
                        handoff_id=handoff_id,
                        owner=owner,
                        token=token,
                    )
                    action = "delivery_authorized"
                    report["processed"].append(
                        {
                            "handoff_id": handoff_id,
                            "action": action,
                            "status": authorized.get("handoff", {}).get("status"),
                            "package_digest": authorized.get("package_digest"),
                        }
                    )
                except Exception as exc:
                    reason = (
                        exc.reason
                        if isinstance(exc, DHandoffError)
                        else type(exc).__name__
                    )
                    try:
                        blocked = mark_authorization_blocked(
                            runtime,
                            key=f"d-wake-auth-block:{handoff_id}:{seq}:{token}",
                            handoff_id=handoff_id,
                            owner=owner,
                            token=token,
                            reason=reason,
                        )
                        report["processed"].append(
                            {
                                "handoff_id": handoff_id,
                                "action": "manual_review",
                                "status": blocked.get("status"),
                                "authorization_blocked": reason,
                            }
                        )
                    except Exception as block_exc:
                        report["errors"].append(
                            {
                                "handoff_id": handoff_id,
                                "error": type(block_exc).__name__,
                                "message": str(block_exc),
                            }
                        )
                        report["processed"].append(
                            {
                                "handoff_id": handoff_id,
                                "action": "recheck_passed",
                                "authorization_blocked": reason,
                            }
                        )
            else:
                report["processed"].append(
                    {
                        "handoff_id": handoff_id,
                        "action": action,
                        "next_wake_at": result.get("next_wake_at"),
                        "status": result.get("status"),
                    }
                )
        except Exception as exc:  # report, do not pretend a due item succeeded
            report["errors"].append(
                {"handoff_id": handoff_id, "error": type(exc).__name__, "message": str(exc)}
            )
        finally:
            current = read_handoff(runtime, handoff_id)
            lease = current.get("lease") if isinstance(current, Mapping) else None
            if isinstance(lease, Mapping) and lease.get("owner") == owner and lease.get("token") == token:
                try:
                    release_lease(
                        runtime,
                        key=f"d-wake-release:{handoff_id}:{token}",
                        handoff_id=handoff_id,
                        owner=owner,
                        token=token,
                    )
                except DHandoffError:
                    pass
    return report


def process_due_wake(
    runtime: Any,
    handoff_id: str,
    *,
    owner: str = "d-wake",
    lease_seconds: float = 60.0,
    quota_probe: Callable[[dict[str, Any], float], Mapping[str, Any] | None] | None = None,
) -> dict[str, Any]:
    """Single-handoff due entry suitable for ``d_wake.on_wake``'s callback.

    ``d_wake.py`` calls ``recheck(runtime, handoff_id)``; wire that callback to
    this function (or a closure adding your trusted ``quota_probe``).  It uses
    the same bounded-lease recheck as :func:`process_due_wakes` but reports
    only the requested handoff.  A takeover-eligible record that is not a
    pending recheck is reported as awaiting the host adapter; this function
    never delivers or starts a conversation.
    """

    handoff_id = _text(handoff_id, "handoff_id")
    return process_due_wakes(
        runtime,
        owner=owner,
        lease_seconds=lease_seconds,
        quota_probe=quota_probe,
        handoff_ids={handoff_id},
    )


# ---------------------------------------------------------------------------
# Deterministic background and business version (M18, M20, M29)
# ---------------------------------------------------------------------------


def _rows(source: Any, table: str) -> list[dict[str, Any]]:
    if isinstance(source, Mapping):
        tables = source.get("tables")
        if isinstance(tables, Mapping):
            rows = tables.get(table, [])
            return list(rows) if isinstance(rows, list) else []
        rows = source.get(table)
        if isinstance(rows, list):
            return list(rows)
    items = getattr(source, "items", None)
    if callable(items):
        try:
            rows = items(table)
        except TypeError:
            return []
        return list(rows) if isinstance(rows, list) else []
    return []


class _ItemsView:
    """Minimal read-only transaction-like view over a replayed tables mapping."""

    def __init__(self, tables: Mapping[str, Any]) -> None:
        self._tables = tables

    def items(self, table: str) -> list[dict[str, Any]]:
        rows = self._tables.get(table, [])
        return list(rows) if isinstance(rows, list) else []

    def get(self, table: str, row_id: str) -> dict[str, Any] | None:
        for row in self.items(table):
            if isinstance(row, Mapping) and row.get("id") == row_id:
                return dict(row)
        return None


def business_version(source: Any) -> str:
    """Stable digest of business projections, excluding D audit rows."""

    tables: dict[str, list[dict[str, Any]]] = {}
    for table in ALLOWED_TABLES:
        rows = [copy.deepcopy(dict(row)) for row in _rows(source, table) if isinstance(row, Mapping)]
        if table == "activities":
            # Entering a scheduler step records delivery, not business progress.
            # Otherwise each D step invalidates the package it is about to send.
            rows = [r for r in rows if not (r.get("kind") == "execution_delivery"
                    and r.get("stage") == "controlled" and r.get("status") == "entered")]
        if table == "runtime_meta":
            rows = [
                row
                for row in rows
                if not _is_d_row(row) and row.get("id") != "dispatch_gate"
            ]
        rows.sort(key=lambda row: str(row.get("id", "")))
        tables[table] = rows
    return _digest(tables)


_SECRET_KEY = re.compile(
    r"(?i)\b(?:api[_-]?key|access[_-]?token|refresh[_-]?token|id[_-]?token|"
    r"secret|password|passwd|credential|authorization|cookie)\b\s*[:=]\s*[^\s,;]+"
)
_BEARER = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{4,}")
_SK_TOKEN = re.compile(r"\bsk-[A-Za-z0-9_-]{6,}\b")
# Long opaque secrets are redacted, but deterministic SHA-256 digests (lower
# hex, exactly 64 characters) are protocol data and must survive sanitizing.
_LONG_OPAQUE = re.compile(
    r"\b(?![0-9a-f]{64}\b)[A-Za-z0-9_-]{48,}\b"
)


def _redact_text(value: str) -> str:
    text = _BEARER.sub("[REDACTED]", value)
    text = _SECRET_KEY.sub("[REDACTED]", text)
    text = _SK_TOKEN.sub("[REDACTED]", text)
    text = _LONG_OPAQUE.sub("[REDACTED]", text)
    return text


def _sanitize(value: Any, *, depth: int = 0) -> Any:
    if depth > 8:
        return "[TRUNCATED]"
    if isinstance(value, str):
        text = _redact_text(value)
        if len(text) > 600:
            return text[:597] + "..."
        return text
    if isinstance(value, Mapping):
        result = {}
        for index, (key, item) in enumerate(value.items()):
            if index >= 64:
                result["[truncated]"] = True
                break
            text_key = str(key)[:120]
            lowered = text_key.lower()
            if any(
                word in lowered
                for word in ("secret", "password", "passwd", "api_key", "apikey", "cookie")
            ):
                result[text_key] = "[REDACTED]"
            else:
                result[text_key] = _sanitize(item, depth=depth + 1)
        return result
    if isinstance(value, (list, tuple)):
        items = [_sanitize(item, depth=depth + 1) for item in list(value)[:64]]
        if len(value) > 64:
            items.append("[TRUNCATED]")
        return items
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if isinstance(value, float) and not math.isfinite(value):
            return None
        return value
    if value is None or isinstance(value, bool):
        return value
    return _sanitize(str(value), depth=depth + 1)


def _by_id(rows: list[dict[str, Any]], wanted: Any) -> dict[str, Any] | None:
    for row in rows:
        if row.get("id") == wanted:
            return row
    return None


def _meta_by_kind(rows: list[dict[str, Any]], kind: str) -> list[dict[str, Any]]:
    return [row for row in rows if row.get("kind") == kind]


def _artifact_digests(candidate: Mapping[str, Any] | None) -> list[str]:
    if not isinstance(candidate, Mapping):
        return []
    digests: list[str] = []
    for artifact in candidate.get("artifacts") or []:
        if isinstance(artifact, Mapping) and isinstance(artifact.get("sha256"), str):
            digests.append(artifact["sha256"])
    for digest in candidate.get("artifact_digests") or []:
        if isinstance(digest, str):
            digests.append(digest)
    return sorted(set(digests))


def _background_document(
    tables: Mapping[str, Any],
    *,
    task_id: str,
    handoff: Mapping[str, Any] | None,
    runtime: Any,
    ledger_cursor: Mapping[str, Any],
) -> dict[str, Any]:
    tasks = _rows(tables, "tasks")
    task = _by_id(tasks, task_id)
    if not isinstance(task, Mapping):
        raise DHandoffError("task missing for background", reason="task_missing")
    meta_rows = _rows(tables, "runtime_meta")
    rounds = _meta_by_kind(meta_rows, getattr(C, "_ROUND_KIND", "dart.c.round.v1"))
    round_row = None
    if isinstance(handoff, Mapping):
        for candidate in rounds:
            if candidate.get("round_id") == handoff.get("round_id"):
                round_row = candidate
                break
    else:
        state_rows = [
            row
            for row in meta_rows
            if row.get("kind") == getattr(C, "_TASK_KIND", "dart.c.task.v1")
            and row.get("task_id") == task_id
        ]
        if state_rows:
            current = state_rows[-1].get("current_round_id")
            for candidate in rounds:
                if candidate.get("round_id") == current:
                    round_row = candidate
                    break
    attempt = None
    if isinstance(round_row, Mapping):
        attempts = _meta_by_kind(meta_rows, getattr(C, "_ATTEMPT_KIND", "dart.c.attempt.v1"))
        for candidate in attempts:
            if candidate.get("attempt_id") == round_row.get("current_attempt_id"):
                attempt = candidate
                break
    candidate_id = None
    if isinstance(round_row, Mapping) and isinstance(round_row.get("last_candidate"), Mapping):
        candidate_id = round_row["last_candidate"].get("candidate_id")
    if candidate_id is None:
        candidate_id = task.get("candidate_id")
    candidate = _by_id(_rows(tables, "candidates"), candidate_id) if candidate_id else None
    pause_set = None
    for row in _meta_by_kind(meta_rows, getattr(C, "_PAUSE_SET_KIND", "dart.c.pause_set.v1")):
        if row.get("task_id") == task_id:
            pause_set = row
            break
    blockers = []
    if isinstance(pause_set, Mapping):
        blockers = [
            {
                "blocker_id": blocker.get("blocker_id"),
                "source": blocker.get("source"),
                "reason": blocker.get("reason"),
                "state": blocker.get("state"),
            }
            for blocker in pause_set.get("blockers", [])
            if isinstance(blocker, Mapping)
            and blocker.get("state") in {"requested", "stopped"}
        ]
    pending_effects = []
    for effect in _rows(tables, "effects"):
        if effect.get("task_id") != task_id:
            continue
        if effect.get("resolved") is True:
            continue
        pending_effects.append(
            {
                "id": effect.get("id"),
                "status": effect.get("status"),
                "operation_key": effect.get("operation_key"),
            }
        )
    pending_exposures = []
    for exposure in _rows(tables, "side_effect_exposures"):
        if exposure.get("task_id") != task_id:
            continue
        if exposure.get("closed") is True or exposure.get("open") is False:
            continue
        pending_exposures.append(
            {"id": exposure.get("id"), "status": exposure.get("status")}
        )
    progress = []
    if isinstance(round_row, Mapping):
        progress = [str(item) for item in round_row.get("progress_digests") or []]
    artifacts = _artifact_digests(candidate)
    do_not_repeat = [
        {"kind": "artifact", "digest": digest} for digest in artifacts
    ] + [{"kind": "progress", "digest": digest} for digest in progress[-32:]]
    for effect in _rows(tables, "effects"):
        if effect.get("task_id") == task_id and effect.get("resolved") is True:
            do_not_repeat.append(
                {"kind": "effect", "id": effect.get("id"), "outcome": effect.get("outcome")}
            )
    remaining = None
    budget = None
    if isinstance(round_row, Mapping):
        remaining = round_row.get("remaining_ms")
        budget = {
            "round_id": round_row.get("round_id"),
            "status": round_row.get("status"),
            "remaining_ms": remaining,
            "deadline_at": round_row.get("deadline_at"),
            "auto_continuations_used": round_row.get("auto_continuations_used"),
            "manual_continuations_used": round_row.get("manual_continuations_used"),
            "max_auto_continuations": round_row.get("max_auto_continuations"),
            "progress_serial": round_row.get("progress_serial"),
        }
    interruption = None
    if isinstance(attempt, Mapping):
        revocation = attempt.get("revocation")
        if isinstance(revocation, Mapping):
            interruption = {
                "attempt_id": attempt.get("attempt_id"),
                "authority_version": attempt.get("authority_version"),
                "continuation_class": revocation.get("continuation_class"),
                "interruption_id": revocation.get("interruption_id"),
                "source": revocation.get("source"),
                "revoked_at": revocation.get("revoked_at"),
            }
    next_step = {
        "kind": "continue_c_round",
        "task_id": task_id,
        "round_id": round_row.get("round_id") if isinstance(round_row, Mapping) else None,
        "attempt_id": round_row.get("current_attempt_id") if isinstance(round_row, Mapping) else None,
        "remaining_ms": remaining,
    }
    if task.get("status") in {"completed", "failed", "cancelled", "removed"}:
        next_step = None
    task_spec = task.get("spec") if isinstance(task.get("spec"), Mapping) else {}
    document = {
        "schema": D_BACKGROUND_SCHEMA,
        "version": 1,
        "handoff_id": handoff.get("handoff_id") if isinstance(handoff, Mapping) else None,
        "project_root": str(runtime.workspace),
        "task": {
            "id": task.get("id"),
            "title": task_spec.get("title", task.get("title")),
            "description": task_spec.get("description", task.get("description")),
            "status": task.get("status"),
            "project_id": task.get("project_id"),
            "plan_version": task.get("plan_version"),
            "spec_digest": task.get("spec_digest"),
        },
        "cursor": {"business_version": None},
        "checkpoint": None,
        "interruption": interruption,
        "remaining_budget": remaining,
        "budget": budget,
        "candidate": {
            "id": candidate.get("id"),
            "status": candidate.get("status"),
            "artifacts_digest": candidate.get("artifacts_digest"),
            "artifacts": _artifact_digests(candidate),
        }
        if isinstance(candidate, Mapping)
        else None,
        "completed": [
            {"kind": "artifact", "digest": digest} for digest in artifacts
        ],
        "pending": {
            "blockers": blockers,
            "effects": pending_effects,
            "exposures": pending_exposures,
        },
        "do_not_repeat": do_not_repeat,
        "next_step": next_step,
        "authority_binding": {
            "binding_id": handoff.get("binding_id") if isinstance(handoff, Mapping) else None,
            "binding_version": handoff.get("binding_version")
            if isinstance(handoff, Mapping)
            else None,
            "authority_version": attempt.get("authority_version")
            if isinstance(attempt, Mapping)
            else None,
            "authority_status": attempt.get("authority_status")
            if isinstance(attempt, Mapping)
            else None,
            "target": handoff.get("target") if isinstance(handoff, Mapping) else None,
        },
        "data_policy": {
            "untrusted_text_is_data": True,
            "mechanical_template": True,
            "external_text_is_quoted_json": True,
        },
    }
    return document


def build_background(
    runtime: Any,
    task_id: str,
    *,
    handoff_id: str | None = None,
    enhanced: bool = False,
) -> dict[str, Any]:
    """Build the deterministic background from the validated event chain."""

    task_id = _text(task_id, "task_id")
    state = runtime.store.read_consistent_state()
    if not state.get("cache_matches_ledger"):
        raise DHandoffError(
            "projection cache differs from the event chain",
            reason="ledger_cache_mismatch",
        )
    handoff = None
    if handoff_id is not None:
        handoff = read_handoff(runtime, handoff_id)
        if handoff is None:
            raise DHandoffError("unknown handoff", reason="handoff_missing")
    document = _background_document(
        state["tables"],
        task_id=task_id,
        handoff=handoff,
        runtime=runtime,
        ledger_cursor=state["cursor"],
    )
    document["cursor"]["business_version"] = business_version(state["tables"])
    document["checkpoint"] = {
        "status": state.get("checkpoint_status"),
        "reason": state.get("checkpoint_reason"),
        "checkpoint_id": state.get("checkpoint_id"),
    }
    clean = _sanitize(document)
    text = json.dumps(clean, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    return {
        "schema": D_BACKGROUND_SCHEMA,
        "version": 1,
        "document": clean,
        "text": text,
        "digest": digest,
        "business_version": clean["cursor"]["business_version"],
        "ledger_cursor": copy.deepcopy(state["cursor"]),
        "evaluation": {
            "enhanced": bool(enhanced),
            "advisory_only": True,
            "changes_mechanical_text": False,
        },
    }


def background_for_dsh(
    runtime: Any,
    task_id: str,
    *,
    handoff_id: str | None = None,
    enhanced: bool = False,
) -> dict[str, Any]:
    """DSH entry: same deterministic builder (enhanced is advisory only)."""

    return build_background(runtime, task_id, handoff_id=handoff_id, enhanced=enhanced)


def background_for_dart(
    runtime: Any,
    task_id: str,
    *,
    handoff_id: str | None = None,
) -> dict[str, Any]:
    """Direct DART entry: same deterministic builder as the DSH entry."""

    return build_background(runtime, task_id, handoff_id=handoff_id, enhanced=False)


def evaluate_handoff(runtime: Any, handoff_id: str) -> dict[str, Any]:
    """Read-only current-state check used before delivery authorization."""

    handoff_id = _text(handoff_id, "handoff_id")
    row = read_handoff(runtime, handoff_id)
    if row is None:
        raise DHandoffError("unknown handoff", reason="handoff_missing")
    reasons: list[str] = []
    if row.get("auto_revoked_at") is not None:
        reasons.append("auto_revoked")
    if row.get("status") == "pending_recheck" and row.get("recheck_passed") is not True:
        reasons.append("recheck_required")
    state = runtime.store.read_consistent_state()
    if not state.get("cache_matches_ledger"):
        reasons.append("ledger_cache_mismatch")
    tables = state["tables"]
    task = _by_id(_rows(tables, "tasks"), row.get("task_id"))
    task_status = None
    if not isinstance(task, Mapping):
        reasons.append("task_missing")
    else:
        task_status = task.get("status")
        if task.get("project_id") != row.get("project_id"):
            reasons.append("project_changed")
        if task_status in {"completed", "failed", "cancelled", "removed"}:
            reasons.append("task_" + str(task_status))
        if task.get("cancel_requested"):
            reasons.append("task_cancel_requested")
        if task.get("plan_version") != row.get("capture_plan_version"):
            reasons.append("plan_changed")
        if task.get("spec_digest") != row.get("capture_spec_digest"):
            reasons.append("spec_changed")
    meta_rows = _rows(tables, "runtime_meta")
    rounds = _meta_by_kind(meta_rows, getattr(C, "_ROUND_KIND", "dart.c.round.v1"))
    round_row = None
    for candidate in rounds:
        if candidate.get("round_id") == row.get("round_id"):
            round_row = candidate
            break
    if not isinstance(round_row, Mapping):
        reasons.append("round_missing")
    else:
        if round_row.get("status") != "waiting":
            reasons.append("round_not_waiting")
        if round_row.get("current_attempt_id") != row.get("source_attempt_id"):
            reasons.append("attempt_changed")
    try:
        impacts = C._pending_impact_ids(_ItemsView(state["tables"]), row.get("task_id"))
    except Exception:
        impacts = []
    if impacts:
        reasons.append("unknown_impacts")
    active_blockers: list[dict[str, Any]] = []
    for pause_set in _meta_by_kind(
        meta_rows, getattr(C, "_PAUSE_SET_KIND", "dart.c.pause_set.v1")
    ):
        if pause_set.get("task_id") != row.get("task_id"):
            continue
        for blocker in pause_set.get("blockers", []):
            if (
                isinstance(blocker, Mapping)
                and blocker.get("state") in {"requested", "stopped"}
            ):
                active_blockers.append(
                    {
                        "blocker_id": blocker.get("blocker_id"),
                        "source": blocker.get("source"),
                        "source_event_id": blocker.get("source_event_id"),
                        "state": blocker.get("state"),
                    }
                )
    if active_blockers:
        reasons.append("pause_blocked")
    unique = sorted(set(reasons))
    return {
        "handoff_id": handoff_id,
        "eligible": not unique,
        "reasons": unique,
        "task_status": task_status,
        "business_version": business_version(state["tables"]),
        "ledger_cursor": copy.deepcopy(state["cursor"]),
        "remaining_blockers": active_blockers,
    }


def _recheck_freshness(row: Mapping[str, Any], now: float) -> tuple[bool, str | None]:
    """The quota evidence is valid for at most 60 seconds after its read."""

    if row.get("recheck_passed") is not True:
        return False, "recheck_required"
    recheck = row.get("recheck") if isinstance(row.get("recheck"), Mapping) else {}
    if recheck.get("verdict") != "allow":
        return False, "recheck_required"
    read_at = _numeric(recheck.get("read_at"))
    if read_at is None:
        return False, "recheck_required"
    if read_at > now + 5.0:
        return False, "snapshot_time_unknown"
    if now - read_at > D_SNAPSHOT_MAX_AGE_SECONDS:
        return False, "snapshot_stale"
    due = _numeric(row.get("due_at"))
    if due is not None and read_at < due - 5.0:
        return False, "snapshot_before_due"
    return True, None


def _action_preconditions(
    tx: Any,
    row: Mapping[str, Any],
    now: float,
    readback: Mapping[str, Any] | None,
) -> tuple[list[str], str | None]:
    """Validate everything that can authorize ONE external action now.

    Returns ``(reasons, mode)`` where mode is ``manual`` for identity /
    target / host-armed mismatches, ``recheck`` for expired quota evidence,
    ``none`` for a changed business background (the caller may refresh it),
    or ``None`` when the action is allowed.
    """

    if row.get("auto_revoked_at") is not None:
        return ["auto_revoked"], "none"
    hard: list[str] = []
    recheck: list[str] = []
    fresh, reason = _recheck_freshness(row, now)
    if not fresh and reason:
        recheck.append(reason)
    project_id = row.get("project_id")
    instance = tx.get("runtime_meta", "ledger_instance")
    if (
        not isinstance(instance, Mapping)
        or instance.get("instance_id") != row.get("instance_id")
        or instance.get("project_id") != project_id
    ):
        hard.append("instance_changed")
    try:
        head = tx.get(
            "runtime_meta",
            B._thread_head_id(str(project_id), str(row.get("source_thread_id"))),
        )
    except Exception:
        head = None
    if (
        not isinstance(head, Mapping)
        or head.get("binding_id") != row.get("binding_id")
        or head.get("binding_version") != row.get("binding_version")
        or head.get("task_id") != row.get("task_id")
        or head.get("attempt_id") != row.get("source_attempt_id")
    ):
        hard.append("thread_head_changed")
    target = row.get("target") if isinstance(row.get("target"), Mapping) else {}
    auto = tx.get("runtime_meta", _auto_row_id(str(row.get("task_id"))))
    if not isinstance(auto, Mapping):
        hard.append("auto_missing")
    else:
        if auto.get("enabled") is not True:
            hard.append("auto_disabled")
        elif auto.get("generation") != row.get("auto_generation"):
            hard.append("auto_version_changed")
        elif auto.get("target_session_id") != target.get("session_id"):
            hard.append("auto_target_mismatch")
        elif _normal_path(str(auto.get("workspace"))) != _normal_path(
            str(target.get("workspace"))
        ):
            hard.append("auto_workspace_mismatch")
    try:
        state = C._load_state(tx, str(row.get("task_id")))
    except Exception:
        state = {}
    round_row = state.get("round")
    c_attempt = state.get("c_attempt")
    if not isinstance(round_row, Mapping) or round_row.get("status") != "waiting":
        hard.append("round_not_waiting")
    elif (
        round_row.get("current_attempt_id") != row.get("source_attempt_id")
        or not isinstance(c_attempt, Mapping)
        or c_attempt.get("attempt_id") != row.get("source_attempt_id")
    ):
        hard.append("attempt_changed")
    else:
        task = tx.get("tasks", row["task_id"])
        if not task:
            hard.append("task_missing")
        else:
            try:
                check_quota_resume(tx, task, row["round_id"], now)
            except EReviewError as exc:
                return [exc.reason], "manual"
    if not isinstance(readback, Mapping):
        hard.append("readback_missing")
    else:
        read_at = _numeric(readback.get("read_at"))
        if read_at is None:
            hard.append("readback_time_missing")
        elif read_at > now + 5.0:
            hard.append("readback_from_future")
        elif now - read_at > D_SNAPSHOT_MAX_AGE_SECONDS:
            hard.append("readback_stale")
        if readback.get("armed") is not True:
            hard.append("host_not_armed")
        if readback.get("target_session_id") != target.get("session_id"):
            hard.append("readback_target_mismatch")
        if _normal_path(str(readback.get("workspace"))) != _normal_path(
            str(target.get("workspace"))
        ):
            hard.append("readback_workspace_mismatch")
        if (
            readback.get("auto_generation") is not None
            and readback.get("auto_generation") != row.get("auto_generation")
        ):
            hard.append("readback_auto_version_mismatch")
    if hard:
        return sorted(set(hard + recheck)), "manual"
    if business_version(tx) != row.get("package_business_version"):
        return ["background_changed"], "none"
    if recheck:
        return sorted(set(recheck)), "recheck"
    return [], None


def _blocked_mode(reason: str) -> str:
    if reason in _RECHECK_BLOCK_REASONS:
        return "recheck"
    if reason in _LEAVE_BLOCK_REASONS:
        return "none"
    return "manual"


def _apply_blocked_state(updated: dict[str, Any], reason: str, now: float) -> str:
    """Persist a refused action without ever touching the host.

    A stale snapshot may return to ``pending_recheck`` only for a not-yet-sent
    delivery.  After any conversation has been started it becomes manual
    review instead, so an already-created thread can never be re-created by a
    recheck loop.
    """

    mode = _blocked_mode(reason)
    updated["pending_external"] = None
    if mode == "recheck" and updated.get("status") == "delivery_authorized":
        updated["status"] = "pending_recheck"
        updated["recheck_passed"] = False
        updated["next_wake_at"] = now
        updated["recheck_blocked"] = {"at": now, "reason": reason}
    elif mode == "none":
        updated["last_action_blocked"] = {"at": now, "reason": reason, "mode": mode}
    else:
        updated["status"] = "manual_review"
        updated["manual_review_reason"] = reason
        updated["next_wake_at"] = None
        updated["manual_review_at"] = now
    effective = (
        "manual"
        if mode == "recheck" and updated.get("status") != "pending_recheck"
        else mode
    )
    updated["last_action_blocked"] = {
        "at": now,
        "reason": reason,
        "mode": effective,
    }
    updated["updated_at"] = now
    return effective


def begin_external_action(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
    step: str,
    readback: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Durably mark one host-send intent after re-validating every precondition.

    The caller must invoke this immediately before each external host call
    (queue handoff, create conversation, notify new thread) and must not call
    the host when ``allowed`` is false.  The pending intent survives a crash:
    after restart the adapter must reconcile by authoritative query instead
    of blindly re-sending.  A stale snapshot before the first delivery returns
    to ``pending_recheck``; other safety failures require manual review.
    """

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    step = _text(step, "step")
    if step not in _EXTERNAL_STEPS:
        raise DHandoffError("unknown external step", reason="invalid_argument")
    request = {
        "op": "d_begin_external_action",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
        "step": step,
        "readback_digest": _safe_digest(readback),
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("auto_revoked_at") is not None:
            raise DHandoffError("automatic right was revoked", reason="auto_revoked")
        if row.get("pending_external") is not None:
            raise DHandoffError(
                "an external action is already pending; reconcile first",
                reason="external_action_pending",
            )
        expected = _EXTERNAL_STEP_STATUS[step]
        if row.get("status") != expected:
            raise DHandoffError(
                "handoff is not at this external step",
                reason="status_not_external_step",
                details={"status": row.get("status"), "expected": expected, "step": step},
            )
        attempts = int(row.get("create_attempts", 0))
        if step == "creation" and attempts and row.get("create_retry_authorized") is not True:
            raise DHandoffError(
                "a creation request already exists; reconcile before retrying",
                reason="creation_already_attempted",
            )
        reasons, mode = _action_preconditions(tx, row, now, readback)
        if reasons:
            updated = copy.deepcopy(dict(row))
            applied_mode = _apply_blocked_state(updated, reasons[0], now)
            updated["blocked_reasons"] = list(reasons)
            event = _event(
                "d.handoff.action_blocked",
                {"handoff_id": handoff_id, "task_id": row.get("task_id")},
                {
                    "handoff_id": handoff_id,
                    "step": step,
                    "reasons": reasons,
                    "mode": applied_mode,
                    "status": updated.get("status"),
                },
                [_change("runtime_meta", updated)],
            )
            return [event], {
                "allowed": False,
                "reason": reasons[0],
                "reasons": reasons,
                "mode": applied_mode,
                "status": updated.get("status"),
                "handoff": copy.deepcopy(updated),
            }
        updated = copy.deepcopy(dict(row))
        if step == "creation":
            updated["create_attempts"] = attempts + 1
            updated["create_retry_authorized"] = False
            updated["status"] = "creating"
            updated["create_started_at"] = now
        updated["pending_external"] = {
            "step": step,
            "started_at": now,
            "owner": owner,
            "token": token,
            "package_digest": row.get("package_digest"),
        }
        updated["updated_at"] = now
        event = _event(
            "d.handoff.external_action_started",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "step": step,
                "create_attempt": int(updated.get("create_attempts", 0))
                if step == "creation"
                else None,
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "allowed": True,
            "pending_external": copy.deepcopy(updated["pending_external"]),
            "status": updated.get("status"),
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def record_action_blocked(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
    reason: str,
) -> dict[str, Any]:
    """Convert a refused external action into recheck or manual review."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    reason = _text(reason, "reason")
    request = {
        "op": "d_record_action_blocked",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
        "reason": reason,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("auto_revoked_at") is not None:
            return [], {
                "handoff_id": handoff_id,
                "status": row.get("status"),
                "blocked": False,
                "reason": "auto_revoked",
                "handoff": copy.deepcopy(dict(row)),
            }
        updated = copy.deepcopy(dict(row))
        mode = _apply_blocked_state(updated, reason, now)
        event = _event(
            "d.handoff.action_blocked",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "reason": reason,
                "mode": mode,
                "status": updated.get("status"),
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "status": updated.get("status"),
            "mode": mode,
            "reason": reason,
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def mark_authorization_blocked(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
    reason: str,
) -> dict[str, Any]:
    """End a passed-recheck/blocked-authorization loop in manual review."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    reason = _text(reason, "reason")
    request = {
        "op": "d_mark_authorization_blocked",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
        "reason": reason,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("status") == "manual_review":
            return [], {
                "handoff_id": handoff_id,
                "already": True,
                "status": "manual_review",
                "handoff": copy.deepcopy(dict(row)),
            }
        if row.get("status") != "pending_recheck" or row.get("recheck_passed") is not True:
            raise DHandoffError(
                "authorization is not blocked after a passed recheck",
                reason="status_not_recheck_passed",
            )
        if row.get("auto_revoked_at") is not None:
            return [], {
                "handoff_id": handoff_id,
                "status": row.get("status"),
                "already": True,
                "reason": "auto_revoked",
                "handoff": copy.deepcopy(dict(row)),
            }
        updated = copy.deepcopy(dict(row))
        updated["status"] = "manual_review"
        updated["manual_review_reason"] = reason
        updated["manual_review_stage"] = "authorization"
        updated["authorization_blocked_at"] = now
        updated["next_wake_at"] = None
        updated["pending_external"] = None
        updated["updated_at"] = now
        event = _event(
            "d.handoff.authorization_blocked",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {"handoff_id": handoff_id, "reason": reason, "status": "manual_review"},
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "already": False,
            "status": "manual_review",
            "reason": reason,
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def authorize_delivery(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
) -> dict[str, Any]:
    """Authorize host delivery using a background rebuilt from the latest ledger."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    before = read_handoff(runtime, handoff_id)
    if before is None:
        raise DHandoffError("unknown handoff", reason="handoff_missing")
    if before.get("status") != "pending_recheck":
        raise DHandoffError("handoff is not pending recheck", reason="status_not_pending_recheck")
    evaluation = evaluate_handoff(runtime, handoff_id)
    if not evaluation["eligible"]:
        raise DHandoffError(
            "handoff cannot be authorized: " + ", ".join(evaluation["reasons"]),
            reason=(evaluation["reasons"][0] if evaluation["reasons"] else "not_eligible"),
            details={"reasons": evaluation["reasons"]},
        )
    background = build_background(
        runtime, str(before["task_id"]), handoff_id=handoff_id
    )
    request = {
        "op": "d_authorize_delivery",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
        "package_digest": background["digest"],
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("auto_revoked_at") is not None:
            raise DHandoffError("automatic right was revoked", reason="auto_revoked")
        if row.get("status") != "pending_recheck" or row.get("recheck_passed") is not True:
            raise DHandoffError("recheck is not complete", reason="recheck_required")
        if business_version(tx) != background["business_version"]:
            raise DHandoffError(
                "business state changed while the background was built",
                reason="background_changed",
            )
        task = tx.get("tasks", row.get("task_id"))
        if not isinstance(task, Mapping):
            raise DHandoffError("task missing", reason="task_missing")
        if task.get("project_id") != row.get("project_id"):
            raise DHandoffError("project changed", reason="project_changed")
        if task.get("plan_version") != row.get("capture_plan_version"):
            raise DHandoffError("plan changed", reason="plan_changed")
        if task.get("spec_digest") != row.get("capture_spec_digest"):
            raise DHandoffError("spec changed", reason="spec_changed")
        try:
            check_quota_resume(tx, task, row["round_id"], now)
        except EReviewError as exc:
            raise DHandoffError(str(exc), reason=exc.reason) from exc
        updated = copy.deepcopy(dict(row))
        updated["status"] = "delivery_authorized"
        updated["authorized_at"] = now
        updated["package"] = copy.deepcopy(background)
        updated["package_digest"] = background["digest"]
        updated["package_business_version"] = background["business_version"]
        updated["next_wake_at"] = None
        updated["updated_at"] = now
        event = _event(
            "d.handoff.delivery_authorized",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "package_digest": background["digest"],
                "business_version": background["business_version"],
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "status": "delivery_authorized",
            "package_digest": background["digest"],
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def refresh_background(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
) -> dict[str, Any]:
    """Regenerate the background and require a fresh new-thread receipt.

    Only pre-continuation delivery phases are refreshable.  ``new_thread_received``
    is deliberately returned to ``created``: the changed package digest must
    be acknowledged again by the same new conversation before C continuation
    may consume the right.  There is never a second conversation creation.
    """

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    before = read_handoff(runtime, handoff_id)
    if before is None:
        raise DHandoffError("unknown handoff", reason="handoff_missing")
    if before.get("auto_revoked_at") is not None:
        raise DHandoffError("automatic right was revoked", reason="auto_revoked")
    if before.get("pending_external") is not None:
        raise DHandoffError(
            "an external action is pending; reconcile before refreshing",
            reason="external_action_pending",
        )
    if before.get("status") not in {
        "delivery_authorized",
        "dsh_received",
        "created",
        "new_thread_received",
    }:
        raise DHandoffError(
            "background can only be refreshed before continuation",
            reason="status_not_refreshable",
        )
    background = build_background(
        runtime, str(before["task_id"]), handoff_id=handoff_id
    )
    request = {
        "op": "d_refresh_background",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
        "package_digest": background["digest"],
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("auto_revoked_at") is not None:
            raise DHandoffError("automatic right was revoked", reason="auto_revoked")
        if row.get("pending_external") is not None:
            raise DHandoffError(
                "an external action is pending; reconcile before refreshing",
                reason="external_action_pending",
            )
        if row.get("status") not in {
            "delivery_authorized",
            "dsh_received",
            "created",
            "new_thread_received",
        }:
            raise DHandoffError(
                "background can only be refreshed before continuation",
                reason="status_not_refreshable",
            )
        if business_version(tx) != background["business_version"]:
            raise DHandoffError(
                "business state changed while refreshing", reason="background_changed"
            )
        updated = copy.deepcopy(dict(row))
        prior_digest = updated.get("package_digest")
        updated["package"] = copy.deepcopy(background)
        updated["package_digest"] = background["digest"]
        updated["package_business_version"] = background["business_version"]
        updated["package_revision"] = int(updated.get("package_revision", 0)) + 1
        previous_status = updated.get("status")
        if previous_status == "new_thread_received":
            updated["status"] = "created"
        elif previous_status == "dsh_received":
            updated["status"] = "delivery_authorized"
        elif previous_status == "created":
            updated["status"] = "created"
        updated["updated_at"] = now
        event = _event(
            "d.handoff.background_refreshed",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "previous_digest": prior_digest,
                "package_digest": background["digest"],
                "previous_status": previous_status,
                "status": updated["status"],
                "package_revision": updated["package_revision"],
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "status": updated["status"],
            "package_digest": background["digest"],
            "package_revision": updated["package_revision"],
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


# ---------------------------------------------------------------------------
# Receipt-driven delivery state machine (M19)
# ---------------------------------------------------------------------------


def _receipt_identity(receipt: Mapping[str, Any]) -> tuple[str, str]:
    receipt_id = receipt.get("receipt_id")
    if not isinstance(receipt_id, str) or not receipt_id.strip():
        raise DHandoffError("receipt_id missing", reason="receipt_invalid")
    return receipt_id, _digest(receipt)


def _remember_receipt(
    updated: dict[str, Any], step: str, receipt: Mapping[str, Any], now: float
) -> bool:
    receipt_id, fingerprint = _receipt_identity(receipt)
    receipts = list(updated.get("receipts") or [])
    for item in receipts:
        if item.get("step") == step and item.get("receipt_id") == receipt_id:
            if item.get("fingerprint") != fingerprint:
                raise DHandoffError(
                    "receipt id was reused with different content",
                    reason="receipt_conflict",
                )
            return False
    receipts.append(
        {
            "step": step,
            "receipt_id": receipt_id,
            "fingerprint": fingerprint,
            "recorded_at": now,
        }
    )
    updated["receipts"] = receipts
    return True


def _already_recorded(row: Mapping[str, Any], step: str, receipt: Mapping[str, Any]) -> bool:
    receipt_id, fingerprint = _receipt_identity(receipt)
    for item in row.get("receipts") or []:
        if item.get("step") == step and item.get("receipt_id") == receipt_id:
            if item.get("fingerprint") != fingerprint:
                raise DHandoffError(
                    "receipt id was reused with different content",
                    reason="receipt_conflict",
                )
            return True
    return False


def _expected_digest(row: Mapping[str, Any], name: str) -> str:
    value = row.get(name)
    if not isinstance(value, str) or not value:
        raise DHandoffError("handoff has no " + name, reason="package_missing")
    return value


def _check_dsh_receipt(
    row: Mapping[str, Any], receipt: Mapping[str, Any]
) -> None:
    if receipt.get("handoff_id") != row.get("handoff_id"):
        raise DHandoffError("receipt handoff id mismatch", reason="receipt_handoff_mismatch")
    if receipt.get("package_digest") != _expected_digest(row, "package_digest"):
        raise DHandoffError("receipt package digest mismatch", reason="receipt_digest_mismatch")
    if receipt.get("accepted") is not True:
        raise DHandoffError("DSH did not accept the handoff", reason="receipt_not_accepted")
    target = row.get("target") if isinstance(row.get("target"), Mapping) else {}
    if receipt.get("target_session_id") != target.get("session_id"):
        raise DHandoffError("receipt target session mismatch", reason="receipt_target_mismatch")
    enqueued = receipt.get("enqueued_at")
    if _numeric(enqueued) is None:
        raise DHandoffError("receipt enqueue time missing", reason="receipt_invalid")


def _check_creation_receipt(
    row: Mapping[str, Any],
    receipt: Mapping[str, Any],
    *,
    workspace: str,
) -> None:
    if receipt.get("handoff_id") != row.get("handoff_id"):
        raise DHandoffError("receipt handoff id mismatch", reason="receipt_handoff_mismatch")
    if receipt.get("package_digest") != _expected_digest(row, "package_digest"):
        raise DHandoffError("receipt package digest mismatch", reason="receipt_digest_mismatch")
    if receipt.get("created") is not True:
        raise DHandoffError("conversation was not created", reason="receipt_not_created")
    thread_id = receipt.get("thread_id")
    if not isinstance(thread_id, str) or not thread_id.strip():
        raise DHandoffError("new thread id missing", reason="receipt_invalid")
    if thread_id == row.get("source_thread_id"):
        raise DHandoffError(
            "new conversation must be a different thread", reason="receipt_same_thread"
        )
    if receipt.get("project_id") != row.get("project_id"):
        raise DHandoffError("new conversation project mismatch", reason="receipt_project_mismatch")
    if receipt.get("visible") is not True:
        raise DHandoffError("new conversation is not visible", reason="receipt_not_visible")
    cwd = receipt.get("cwd")
    if not isinstance(cwd, str) or not cwd.strip():
        raise DHandoffError("new conversation cwd missing", reason="receipt_invalid")
    if _normal_path(cwd) != _normal_path(workspace):
        raise DHandoffError("new conversation cwd mismatch", reason="receipt_cwd_mismatch")


def _normal_path(value: str) -> str:
    return str(value).replace("\\", "/").rstrip("/").casefold()


def _check_new_thread_receipt(
    row: Mapping[str, Any], receipt: Mapping[str, Any]
) -> None:
    if receipt.get("handoff_id") != row.get("handoff_id"):
        raise DHandoffError("receipt handoff id mismatch", reason="receipt_handoff_mismatch")
    if receipt.get("package_digest") != _expected_digest(row, "package_digest"):
        raise DHandoffError("receipt package digest mismatch", reason="receipt_digest_mismatch")
    if receipt.get("received") is not True:
        raise DHandoffError("new thread did not receive the background", reason="receipt_not_received")
    if receipt.get("thread_id") != row.get("new_thread_id"):
        raise DHandoffError("new thread id mismatch", reason="receipt_thread_mismatch")


def record_dsh_received(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
    receipt: Mapping[str, Any],
) -> dict[str, Any]:
    """Record the DSH queue receipt for the authorized handoff package."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    if not isinstance(receipt, Mapping):
        raise DHandoffError("receipt must be a mapping", reason="receipt_invalid")
    request = {
        "op": "d_record_dsh_received",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
        "receipt_id": receipt.get("receipt_id"),
        "receipt_digest": _digest(receipt),
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("auto_revoked_at") is not None:
            raise DHandoffError("automatic right was revoked", reason="auto_revoked")
        _check_dsh_receipt(row, receipt)
        if _already_recorded(row, "delivery", receipt):
            return [], {
                "handoff_id": handoff_id,
                "already": True,
                "status": row.get("status"),
                "handoff": copy.deepcopy(dict(row)),
            }
        if row.get("status") != "delivery_authorized":
            raise DHandoffError(
                "handoff is not awaiting DSH delivery", reason="status_not_delivery_authorized"
            )
        updated = copy.deepcopy(dict(row))
        _remember_receipt(updated, "delivery", receipt, now)
        updated["status"] = "dsh_received"
        updated["pending_external"] = None
        updated["dsh_received_at"] = now
        updated["delivery_receipt"] = {
            "receipt_id": receipt.get("receipt_id"),
            "enqueued_at": receipt.get("enqueued_at"),
            "receipt_digest": _digest(receipt),
        }
        updated["updated_at"] = now
        event = _event(
            "d.handoff.dsh_received",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "receipt_id": receipt.get("receipt_id"),
                "package_digest": row.get("package_digest"),
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "already": False,
            "status": "dsh_received",
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def begin_creation(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
) -> dict[str, Any]:
    """Enter the single in-flight creation phase."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    request = {
        "op": "d_begin_creation",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("auto_revoked_at") is not None:
            raise DHandoffError("automatic right was revoked", reason="auto_revoked")
        if row.get("status") != "dsh_received":
            raise DHandoffError("handoff is not ready to create", reason="status_not_dsh_received")
        attempts = int(row.get("create_attempts", 0))
        if attempts and row.get("create_retry_authorized") is not True:
            raise DHandoffError(
                "a creation request already exists; reconcile before retrying",
                reason="creation_already_attempted",
            )
        updated = copy.deepcopy(dict(row))
        updated["create_attempts"] = attempts + 1
        updated["create_retry_authorized"] = False
        updated["status"] = "creating"
        updated["create_started_at"] = now
        updated["updated_at"] = now
        event = _event(
            "d.handoff.creation_started",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "attempt": attempts + 1,
                "package_digest": row.get("package_digest"),
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "status": "creating",
            "create_attempt": attempts + 1,
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def _apply_creation_receipt(
    updated: dict[str, Any],
    receipt: Mapping[str, Any],
    *,
    now: float,
    workspace: str,
) -> None:
    _check_creation_receipt(updated, receipt, workspace=workspace)
    _remember_receipt(updated, "creation", receipt, now)
    updated["status"] = "created"
    updated["pending_external"] = None
    updated["new_thread_id"] = receipt["thread_id"]
    updated["created_at"] = now
    updated["creation_receipt"] = {
        "receipt_id": receipt.get("receipt_id"),
        "thread_id": receipt.get("thread_id"),
        "created_at": receipt.get("created_at"),
        "receipt_digest": _digest(receipt),
    }
    updated["updated_at"] = now


def record_created(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
    receipt: Mapping[str, Any],
) -> dict[str, Any]:
    """Record one created, visible conversation in the same project/cwd."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    if not isinstance(receipt, Mapping):
        raise DHandoffError("receipt must be a mapping", reason="receipt_invalid")
    request = {
        "op": "d_record_created",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
        "receipt_id": receipt.get("receipt_id"),
        "receipt_digest": _digest(receipt),
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("auto_revoked_at") is not None:
            raise DHandoffError("automatic right was revoked", reason="auto_revoked")
        _check_creation_receipt(row, receipt, workspace=str(runtime.workspace))
        if _already_recorded(row, "creation", receipt):
            return [], {
                "handoff_id": handoff_id,
                "already": True,
                "status": row.get("status"),
                "handoff": copy.deepcopy(dict(row)),
            }
        if row.get("status") != "creating":
            raise DHandoffError("handoff is not creating", reason="status_not_creating")
        updated = copy.deepcopy(dict(row))
        _apply_creation_receipt(
            updated, receipt, now=now, workspace=str(runtime.workspace)
        )
        event = _event(
            "d.handoff.created",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "new_thread_id": updated["new_thread_id"],
                "receipt_id": receipt.get("receipt_id"),
                "package_digest": row.get("package_digest"),
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "already": False,
            "status": "created",
            "new_thread_id": updated["new_thread_id"],
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def record_new_thread_received(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
    receipt: Mapping[str, Any],
) -> dict[str, Any]:
    """Record that the new conversation acknowledged the package digest."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    if not isinstance(receipt, Mapping):
        raise DHandoffError("receipt must be a mapping", reason="receipt_invalid")
    request = {
        "op": "d_record_new_thread_received",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
        "receipt_id": receipt.get("receipt_id"),
        "receipt_digest": _digest(receipt),
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("auto_revoked_at") is not None:
            raise DHandoffError("automatic right was revoked", reason="auto_revoked")
        _check_new_thread_receipt(row, receipt)
        if _already_recorded(row, "new_thread_received", receipt):
            return [], {
                "handoff_id": handoff_id,
                "already": True,
                "status": row.get("status"),
                "handoff": copy.deepcopy(dict(row)),
            }
        if row.get("status") != "created":
            raise DHandoffError("handoff has no created conversation", reason="status_not_created")
        updated = copy.deepcopy(dict(row))
        _remember_receipt(updated, "new_thread_received", receipt, now)
        updated["status"] = "new_thread_received"
        updated["pending_external"] = None
        updated["new_thread_received_at"] = now
        updated["new_thread_receipt"] = {
            "receipt_id": receipt.get("receipt_id"),
            "received_at": receipt.get("received_at"),
            "receipt_digest": _digest(receipt),
        }
        updated["updated_at"] = now
        event = _event(
            "d.handoff.new_thread_received",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "new_thread_id": row.get("new_thread_id"),
                "receipt_id": receipt.get("receipt_id"),
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "already": False,
            "status": "new_thread_received",
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def mark_step_unknown(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
    step: str,
    detail: str | None = None,
) -> dict[str, Any]:
    """Keep the last confirmed step and mark a lost host response as unknown."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    step = _text(step, "step")
    expected = {
        "delivery": "delivery_authorized",
        "creation": "creating",
        "new_thread": "created",
    }
    if step not in expected:
        raise DHandoffError("unknown unknown-step kind", reason="invalid_argument")
    request = {"op": "d_mark_step_unknown", "handoff_id": handoff_id, "owner": owner, "token": token, "step": step}

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("status") != expected[step]:
            raise DHandoffError(
                "handoff is not at the step that became unknown",
                reason="status_not_step",
                details={"status": row.get("status"), "step": step},
            )
        updated = copy.deepcopy(dict(row))
        updated["last_confirmed_status"] = updated.get("status")
        updated["status"] = "outcome_unknown"
        updated["pending_external"] = None
        updated["unknown_step"] = step
        updated["unknown_since"] = now
        updated["unknown_seq"] = int(row.get("unknown_seq", 0)) + 1
        updated["unknown_detail"] = _redact_text(str(detail))[:300] if detail else None
        updated["updated_at"] = now
        event = _event(
            "d.handoff.outcome_unknown",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "step": step,
                "last_confirmed_status": updated["last_confirmed_status"],
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "status": "outcome_unknown",
            "unknown_step": step,
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def resolve_outcome(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
    query: str,
    receipt: Mapping[str, Any] | None = None,
    retry_safe: bool = False,
) -> dict[str, Any]:
    """Resolve an outcome-unknown step using an authoritative host query."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    query = _text(query, "query")
    if query not in {"found", "not_found", "unknown"}:
        raise DHandoffError("invalid query outcome", reason="invalid_argument")
    request = {
        "op": "d_resolve_outcome",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
        "query": query,
        "retry_safe": bool(retry_safe),
        "receipt_digest": _digest(receipt) if isinstance(receipt, Mapping) else None,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("status") != "outcome_unknown":
            raise DHandoffError("handoff has no unknown outcome", reason="status_not_unknown")
        step = row.get("unknown_step")
        updated = copy.deepcopy(dict(row))
        if query == "found":
            if not isinstance(receipt, Mapping):
                raise DHandoffError("found query requires a receipt", reason="receipt_invalid")
            if step == "delivery":
                _check_dsh_receipt(updated, receipt)
                _remember_receipt(updated, "delivery", receipt, now)
                updated["status"] = "dsh_received"
                updated["dsh_received_at"] = now
                updated["delivery_receipt"] = {
                    "receipt_id": receipt.get("receipt_id"),
                    "enqueued_at": receipt.get("enqueued_at"),
                    "receipt_digest": _digest(receipt),
                }
            elif step == "creation":
                _apply_creation_receipt(
                    updated, receipt, now=now, workspace=str(runtime.workspace)
                )
            elif step == "new_thread":
                _check_new_thread_receipt(updated, receipt)
                _remember_receipt(updated, "new_thread_received", receipt, now)
                updated["status"] = "new_thread_received"
                updated["new_thread_received_at"] = now
                updated["new_thread_receipt"] = {
                    "receipt_id": receipt.get("receipt_id"),
                    "received_at": receipt.get("received_at"),
                    "receipt_digest": _digest(receipt),
                }
            else:
                raise DHandoffError("unknown unknown-step", reason="state_invalid")
            updated["unknown_step"] = None
            updated["unknown_since"] = None
            updated["unknown_detail"] = None
            updated["updated_at"] = now
            event_type = "d.handoff.receipt_recovered"
            result = {
                "handoff_id": handoff_id,
                "action": "receipt_recovered",
                "status": updated["status"],
                "handoff": copy.deepcopy(updated),
            }
        elif query == "not_found" and retry_safe and step in {"delivery", "creation"}:
            previous = updated.get("last_confirmed_status")
            if step == "creation":
                previous = "dsh_received"
                updated["create_retry_authorized"] = True
            if previous not in {"delivery_authorized", "dsh_received"}:
                previous = "delivery_authorized" if step == "delivery" else "dsh_received"
            updated["status"] = previous
            updated["unknown_step"] = None
            updated["unknown_since"] = None
            updated["unknown_detail"] = None
            updated["retry_authorized_at"] = now
            updated["updated_at"] = now
            event_type = "d.handoff.retry_authorized"
            result = {
                "handoff_id": handoff_id,
                "action": "retry_authorized",
                "status": previous,
                "handoff": copy.deepcopy(updated),
            }
        else:
            updated["status"] = "manual_review"
            updated["manual_review_reason"] = (
                "query_unknown" if query == "unknown" else "query_not_found_without_safe_retry"
            )
            updated["updated_at"] = now
            event_type = "d.handoff.manual_review"
            result = {
                "handoff_id": handoff_id,
                "action": "manual_review",
                "status": "manual_review",
                "handoff": copy.deepcopy(updated),
            }
        updated["pending_external"] = None
        event = _event(
            event_type,
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "step": step,
                "query": query,
                "retry_safe": bool(retry_safe),
                "status": updated.get("status"),
            },
            [_change("runtime_meta", updated)],
        )
        return [event], result

    return copy.deepcopy(runtime._transact(key, request, decide))


def link_conversation_manually(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    thread_id: str,
    actor: str,
    evidence: Mapping[str, Any],
) -> dict[str, Any]:
    """Link a human-confirmed existing conversation with explicit evidence."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    thread_id = _text(thread_id, "thread_id")
    actor = _text(actor, "actor")
    if not isinstance(evidence, Mapping):
        raise DHandoffError("manual link requires structured evidence", reason="evidence_required")
    evidence_id = evidence.get("evidence_id") or evidence.get("receipt_id")
    if not isinstance(evidence_id, str) or not evidence_id.strip():
        raise DHandoffError("manual link evidence id missing", reason="evidence_required")
    request = {
        "op": "d_link_conversation_manually",
        "handoff_id": handoff_id,
        "thread_id": thread_id,
        "actor": actor,
        "evidence_digest": _digest(evidence),
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        if thread_id == row.get("source_thread_id"):
            raise DHandoffError("manual link cannot reuse the source thread", reason="same_thread")
        if row.get("status") not in {"outcome_unknown", "manual_review", "created", "new_thread_received"}:
            raise DHandoffError("handoff is not in a manual-link state", reason="status_not_linkable")
        updated = copy.deepcopy(dict(row))
        if row.get("status") in {"created", "new_thread_received"} and row.get("new_thread_id") == thread_id:
            return [], {
                "handoff_id": handoff_id,
                "already": True,
                "status": row.get("status"),
                "handoff": copy.deepcopy(dict(row)),
            }
        updated.setdefault("create_attempts", max(1, int(updated.get("create_attempts", 0))))
        updated["new_thread_id"] = thread_id
        updated["status"] = "created"
        updated["manual_link"] = {
            "thread_id": thread_id,
            "actor": actor,
            "evidence_id": evidence_id,
            "evidence": _sanitize(dict(evidence)),
            "recorded_at": now,
        }
        updated["unknown_step"] = None
        updated["updated_at"] = now
        event = _event(
            "d.handoff.manual_link_recorded",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "thread_id": thread_id,
                "actor": actor,
                "evidence_id": evidence_id,
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "status": "created",
            "new_thread_id": thread_id,
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


# ---------------------------------------------------------------------------
# Atomic C continuation consumption (M29)
# ---------------------------------------------------------------------------


def c_continue_guard(
    tx: Any, *, task_id: str, handoff_id: str | None = None
) -> dict[str, Any]:
    """C's transaction-time guard against bypassing D's single-use right.

    If a D handoff was captured for the current C interruption, a direct
    ``C.continue_c_round`` call (no D handoff id) is refused.  The legitimate
    D path passes its handoff id and the same-transaction extension that
    validates and consumes the right.  Interruptions with no D handoff keep
    the original C behaviour unchanged.
    """

    state = C._load_state(tx, task_id)
    previous = state.get("c_attempt")
    revocation = (
        previous.get("revocation") if isinstance(previous, Mapping) else None
    )
    interruption_id = (
        revocation.get("interruption_id")
        if isinstance(revocation, Mapping)
        else None
    )
    if not isinstance(interruption_id, str) or not interruption_id:
        return {"required": False, "allowed": True}
    match = None
    for row in tx.items("runtime_meta"):
        if (
            isinstance(row, Mapping)
            and row.get("kind") == D_HANDOFF_KIND
            and row.get("task_id") == task_id
            and row.get("interruption_id") == interruption_id
        ):
            match = row
            break
    if match is None:
        return {"required": False, "allowed": True}
    owner_id = match.get("handoff_id")
    if handoff_id is None:
        return {
            "required": True,
            "allowed": False,
            "reason": "d_handoff_required",
            "handoff_id": owner_id,
        }
    if handoff_id != owner_id:
        return {
            "required": True,
            "allowed": False,
            "reason": "d_handoff_required",
            "handoff_id": owner_id,
        }
    if match.get("auto_revoked_at") is not None:
        return {
            "required": True,
            "allowed": False,
            "reason": "auto_revoked",
            "handoff_id": owner_id,
        }
    if match.get("status") != "new_thread_received":
        return {
            "required": True,
            "allowed": False,
            "reason": "d_handoff_not_ready",
            "handoff_id": owner_id,
        }
    return {"required": True, "allowed": True, "handoff_id": owner_id}


def c_continue_consumption_recorded(events: Any, handoff_id: str) -> bool:
    """Whether the decision would persist a real D single-use consumption."""

    if not isinstance(events, list):
        return False
    for event in events:
        if not isinstance(event, Mapping) or event.get("type") != "d.handoff.continued":
            continue
        subject = event.get("subject")
        if not isinstance(subject, Mapping) or subject.get("handoff_id") != handoff_id:
            continue
        for change in event.get("changes", []):
            if not isinstance(change, Mapping):
                continue
            if (
                change.get("table") != "runtime_meta"
                or change.get("id") != _handoff_row_id(handoff_id)
            ):
                continue
            value = change.get("value")
            if not isinstance(value, Mapping) or value.get("status") != "continued":
                continue
            continuation = value.get("continuation")
            if (
                isinstance(continuation, Mapping)
                and continuation.get("consumed") is True
            ):
                return True
    return False


def continue_handoff(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
    turn_id: str | None = None,
    writer_id: str | None = None,
    mode: str = "auto",
    owner_grant_id: str | None = None,
    readback: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Consume the D right and register the C continuation in ONE transaction.

    The C continuation hook re-reads the handoff inside C's transaction,
    validates the same lease/fencing token, checks the delivered package's
    business version against the live projection, and only then records the
    D ``continued`` state alongside C's new Attempt/round registration.  Any
    failure rolls back both sides.
    """

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    before = read_handoff(runtime, handoff_id)
    if before is None:
        raise DHandoffError("unknown handoff", reason="handoff_missing")
    if before.get("status") in {"continued", "started"}:
        return {
            "handoff_id": handoff_id,
            "already": True,
            "status": before.get("status"),
            "continuation": copy.deepcopy(before.get("continuation")),
            "handoff": before,
        }
    if before.get("status") != "new_thread_received":
        raise DHandoffError(
            "handoff is not ready for continuation",
            reason="status_not_new_thread_received",
        )
    if before.get("auto_revoked_at") is not None:
        raise DHandoffError("automatic right was revoked", reason="auto_revoked")
    if before.get("pending_external") is not None:
        raise DHandoffError(
            "a previous external action is still pending", reason="external_action_pending"
        )
    if before.get("new_thread_id") == before.get("source_thread_id"):
        raise DHandoffError("continuation would reuse the source thread", reason="same_thread")
    # Verify the complete digest chain before entering C's write transaction.
    consistent = runtime.store.read_consistent_state()
    if not consistent.get("cache_matches_ledger"):
        raise DHandoffError("ledger cache is not consistent", reason="ledger_cache_mismatch")
    # Revocation changes the business digest too. Classify it before a
    # background refresh can mask a terminal authorization failure.
    task = runtime.get("tasks", before["task_id"])
    if task and mode == "auto":
        try:
            check_quota_resume(runtime.store, task, before["round_id"], float(runtime.clock()))
        except EReviewError as exc:
            record_action_blocked(
                runtime, key=f"d-resume-refused:{handoff_id}:{token}:{exc.reason}",
                handoff_id=handoff_id, owner=owner, token=token, reason=exc.reason,
            )
            raise DHandoffError(str(exc), reason=exc.reason) from exc
    if business_version(consistent["tables"]) != before.get("package_business_version"):
        raise DHandoffError(
            "business state changed after background delivery",
            reason="background_changed",
        )
    new_thread_id = before.get("new_thread_id")
    writer = writer_id or before.get("writer_id")
    if not isinstance(writer, str) or not writer.strip():
        raise DHandoffError("handoff has no writer id", reason="writer_missing")
    if not isinstance(new_thread_id, str) or not new_thread_id:
        raise DHandoffError("handoff has no new thread", reason="new_thread_missing")
    turn = turn_id or ("d-handoff:" + handoff_id)
    target = before.get("target") if isinstance(before.get("target"), Mapping) else {}
    target_session = target.get("session_id")
    if not isinstance(target_session, str) or not target_session:
        raise DHandoffError("handoff has no target session", reason="target_missing")
    c_key = "d-handoff-continue:" + handoff_id
    c_command_key = "c-continue:" + c_key

    def extra_extension(tx: Any, now: float, context: Mapping[str, Any]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("handoff disappeared", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("auto_revoked_at") is not None:
            raise DHandoffError("automatic right was revoked", reason="auto_revoked")
        if row.get("pending_external") is not None:
            raise DHandoffError(
                "a previous external action is still pending",
                reason="external_action_pending",
            )
        if row.get("status") != "new_thread_received":
            raise DHandoffError("handoff state changed", reason="status_not_new_thread_received")
        if row.get("new_thread_id") != new_thread_id:
            raise DHandoffError("new thread binding changed", reason="thread_changed")
        reasons, _mode = _action_preconditions(tx, row, now, readback)
        if reasons:
            raise DHandoffError(
                "continuation precondition failed: " + ", ".join(reasons),
                reason=reasons[0],
                details={"reasons": reasons},
            )
        result = context.get("result") or {}
        new_attempt_id = result.get("attempt_id") or result.get("c_attempt_id")
        if not isinstance(new_attempt_id, str) or new_attempt_id == row.get("source_attempt_id"):
            raise DHandoffError("continuation did not register a new attempt", reason="attempt_not_advanced")
        if result.get("c_attempt_id") != new_attempt_id:
            raise DHandoffError("continuation attempt id is inconsistent", reason="attempt_not_current")
        if result.get("c_round_id") != row.get("round_id"):
            raise DHandoffError("continuation landed in a different round", reason="round_changed")
        if not isinstance(result.get("c_continuation_id"), str):
            raise DHandoffError("continuation right was not consumed", reason="continuation_missing")
        state = C._load_state(tx, row.get("task_id"))
        old_round = state.get("round")
        old_attempt = state.get("c_attempt")
        if not isinstance(old_round, Mapping) or old_round.get("round_id") != row.get("round_id"):
            raise DHandoffError("continuation round is not the interrupted round", reason="round_changed")
        if not isinstance(old_attempt, Mapping) or old_attempt.get("attempt_id") != row.get("source_attempt_id"):
            raise DHandoffError("continuation did not follow the interrupted attempt", reason="attempt_changed")
        updated = copy.deepcopy(dict(row))
        updated["status"] = "continued"
        updated["continuation"] = {
            "consumed": True,
            "consumed_at": now,
            "attempt_id": new_attempt_id,
            "round_id": result.get("c_round_id"),
            "source_attempt_id": row.get("source_attempt_id"),
            "c_key": c_key,
            "writer_id": writer,
            "target_session_id": target_session,
            "new_thread_id": new_thread_id,
            "turn_id": turn,
            "c_continuation_id": result.get("c_continuation_id"),
            "auto_continuations_used": result.get("c_auto_continuations_used"),
            "manual_continuations_used": result.get("c_manual_continuations_used"),
            "progress_serial_at_continue": old_round.get("progress_serial"),
            "package_digest": row.get("package_digest"),
        }
        updated["updated_at"] = now
        event = _event(
            "d.handoff.continued",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "attempt_id": new_attempt_id,
                "round_id": result.get("c_round_id"),
                "package_digest": row.get("package_digest"),
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "d_handoff_id": handoff_id,
            "d_handoff_status": "continued",
            "d_handoff_attempt_id": new_attempt_id,
        }

    extra_extension._d_handoff_consumes = handoff_id  # type: ignore[attr-defined]
    try:
        result = C.continue_c_round(
            runtime,
            key=c_key,
            task_id=before["task_id"],
            thread_id=new_thread_id,
            turn_id=turn,
            target_session_id=target_session,
            writer_id=writer,
            source="d-handoff",
            mode=mode,
            owner_grant_id=owner_grant_id,
            _extra_extension=extra_extension,
            _d_handoff_id=handoff_id,
        )
    except (DHandoffError, EReviewError, C.CPolicyError) as exc:
        # C rolled back its Attempt (zero extra action).  Convert a refused
        # action into recheck/manual review so no scheduler loop can spin.
        try:
            record_action_blocked(
                runtime,
                key=(
                    f"d-handoff-blocked:{handoff_id}:{exc.reason}:"
                    f"{runtime.store.cursor()[0]}"
                ),
                handoff_id=handoff_id,
                owner=owner,
                token=token,
                reason=exc.reason,
            )
        except DHandoffError:
            pass
        if not isinstance(exc, DHandoffError):
            raise DHandoffError(str(exc), reason=exc.reason) from exc
        raise
    after = read_handoff(runtime, handoff_id)
    result.setdefault("d_handoff_id", handoff_id)
    result["d_handoff_status"] = after.get("status") if after else None
    result["d_handoff_already"] = False
    return copy.deepcopy(result)


def record_first_valid_action(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    owner: str,
    token: int,
    progress_digest: str,
    receipt: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Mark ``started`` only for a new trusted C progress record on the new Attempt."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    owner = _text(owner, "owner")
    progress_digest = _text(progress_digest, "progress_digest")
    if receipt is not None and not isinstance(receipt, Mapping):
        raise DHandoffError("receipt must be a mapping or None", reason="receipt_invalid")
    request = {
        "op": "d_record_first_valid_action",
        "handoff_id": handoff_id,
        "owner": owner,
        "token": token,
        "progress_digest": progress_digest,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        _assert_lease(row, owner, token, now)
        if row.get("status") == "started":
            return [], {
                "handoff_id": handoff_id,
                "already": True,
                "status": "started",
                "handoff": copy.deepcopy(dict(row)),
            }
        if row.get("status") != "continued":
            raise DHandoffError("handoff has not continued", reason="status_not_continued")
        continuation = row.get("continuation") if isinstance(row.get("continuation"), Mapping) else {}
        state = C._load_state(tx, row.get("task_id"))
        round_row = state.get("round")
        c_attempt = state.get("c_attempt")
        if not isinstance(round_row, Mapping) or not isinstance(c_attempt, Mapping):
            raise DHandoffError("C round missing", reason="round_missing")
        if c_attempt.get("attempt_id") != continuation.get("attempt_id"):
            raise DHandoffError("progress is not on the continuation attempt", reason="attempt_changed")
        digests = list(round_row.get("progress_digests") or [])
        if progress_digest not in digests:
            raise DHandoffError("progress digest is not a C verified record", reason="progress_unverified")
        if progress_digest in (row.get("progress_digests_at_capture") or []):
            raise DHandoffError(
                "first action repeats a pre-interruption completed step",
                reason="repeated_completed_step",
            )
        serial = int(round_row.get("progress_serial", 0))
        if serial <= int(continuation.get("progress_serial_at_continue", 0)):
            raise DHandoffError("no new progress after continuation", reason="no_new_progress")
        last = round_row.get("last_progress") if isinstance(round_row.get("last_progress"), Mapping) else {}
        if last.get("digest") != progress_digest:
            raise DHandoffError("progress is not the latest verified action", reason="progress_not_latest")
        if receipt is not None:
            if receipt.get("handoff_id") != handoff_id or receipt.get("valid") is not True:
                raise DHandoffError("first-action receipt invalid", reason="receipt_invalid")
            if receipt.get("digest") != progress_digest:
                raise DHandoffError("first-action receipt digest mismatch", reason="receipt_digest_mismatch")
            if receipt.get("attempt_id") != continuation.get("attempt_id"):
                raise DHandoffError("first-action receipt attempt mismatch", reason="receipt_attempt_mismatch")
            if not isinstance(receipt.get("receipt_id"), str) or not receipt.get("receipt_id"):
                raise DHandoffError("first-action receipt id missing", reason="receipt_invalid")
        updated = copy.deepcopy(dict(row))
        updated["status"] = "started"
        updated["started_at"] = now
        updated["first_action"] = {
            "digest": progress_digest,
            "progress_serial": serial,
            "attempt_id": continuation.get("attempt_id"),
            "receipt": _sanitize(dict(receipt)) if receipt is not None else None,
            "recorded_at": now,
        }
        updated["updated_at"] = now
        event = _event(
            "d.handoff.started",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "attempt_id": continuation.get("attempt_id"),
                "progress_digest": progress_digest,
                "progress_serial": serial,
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "already": False,
            "status": "started",
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


# ---------------------------------------------------------------------------
# Automatic mode revocation (M17)
# ---------------------------------------------------------------------------


def read_auto_mode(runtime: Any, task_id: str) -> dict[str, Any] | None:
    task_id = _text(task_id, "task_id")
    row = runtime.get("runtime_meta", _auto_row_id(task_id))
    return copy.deepcopy(row) if isinstance(row, Mapping) else None


def set_auto_mode(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    enabled: bool,
    target_session_id: str,
    actor: str | None = None,
    reason: str | None = None,
) -> dict[str, Any]:
    """Set the user-visible automatic mode; disabling revokes outstanding rights."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    if not isinstance(enabled, bool):
        raise DHandoffError("enabled must be a bool", reason="invalid_argument")
    target_session_id = _text(target_session_id, "target_session_id")
    request = {
        "op": "d_set_auto_mode",
        "task_id": task_id,
        "enabled": enabled,
        "target_session_id": target_session_id,
        "actor": actor,
        "reason": reason,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        task = tx.get("tasks", task_id)
        if not isinstance(task, Mapping):
            raise DHandoffError("unknown task", reason="task_missing")
        previous = tx.get("runtime_meta", _auto_row_id(task_id))
        generation = (
            int(previous.get("generation", 0)) + 1
            if isinstance(previous, Mapping)
            else 1
        )
        mode_row = {
            "id": _auto_row_id(task_id),
            "kind": D_AUTO_KIND,
            "task_id": task_id,
            "enabled": enabled,
            "target_session_id": target_session_id,
            "workspace": str(runtime.workspace),
            "generation": generation,
            "updated_at": now,
            "actor": actor,
            "reason": reason,
        }
        changes = [_change("runtime_meta", mode_row)]
        revoked: list[str] = []
        if not enabled:
            for row in tx.items("runtime_meta"):
                if (
                    isinstance(row, Mapping)
                    and row.get("kind") == D_HANDOFF_KIND
                    and row.get("task_id") == task_id
                    and row.get("auto_revoked_at") is None
                    and row.get("status") not in _TERMINAL_STATUSES
                ):
                    updated = copy.deepcopy(dict(row))
                    updated["auto_revoked_at"] = now
                    updated["auto_revoke_reason"] = reason or "auto_mode_disabled"
                    updated["lease"] = None
                    updated["lease_epoch"] = int(updated.get("lease_epoch", 0)) + 1
                    updated["updated_at"] = now
                    changes.append(_change("runtime_meta", updated))
                    revoked.append(str(row.get("handoff_id")))
        event = _event(
            "d.auto_mode.changed",
            {"task_id": task_id},
            {
                "task_id": task_id,
                "enabled": enabled,
                "generation": generation,
                "revoked_handoffs": sorted(revoked),
            },
            changes,
        )
        return [event], {
            "task_id": task_id,
            "enabled": enabled,
            "generation": generation,
            "revoked_handoffs": sorted(revoked),
            "auto_mode": copy.deepcopy(mode_row),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def revoke_handoff(
    runtime: Any,
    *,
    key: str,
    handoff_id: str,
    reason: str,
    actor: str | None = None,
) -> dict[str, Any]:
    """Immediately revoke the automatic right for one handoff."""

    key = _text(key, "key")
    handoff_id = _text(handoff_id, "handoff_id")
    reason = _text(reason, "reason")
    request = {
        "op": "d_revoke_handoff",
        "handoff_id": handoff_id,
        "reason": reason,
        "actor": actor,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _handoff_row_id(handoff_id))
        if not isinstance(row, Mapping):
            raise DHandoffError("unknown handoff", reason="handoff_missing")
        if row.get("auto_revoked_at") is not None:
            return [], {
                "handoff_id": handoff_id,
                "already": True,
                "handoff": copy.deepcopy(dict(row)),
            }
        updated = copy.deepcopy(dict(row))
        updated["auto_revoked_at"] = now
        updated["auto_revoke_reason"] = reason
        updated["auto_revoked_by"] = actor
        updated["lease"] = None
        updated["lease_epoch"] = int(updated.get("lease_epoch", 0)) + 1
        updated["updated_at"] = now
        event = _event(
            "d.handoff.revoked",
            {"handoff_id": handoff_id, "task_id": row.get("task_id")},
            {
                "handoff_id": handoff_id,
                "reason": reason,
                "actor": actor,
                "last_status": row.get("status"),
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "handoff_id": handoff_id,
            "already": False,
            "revoked": True,
            "handoff": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))
