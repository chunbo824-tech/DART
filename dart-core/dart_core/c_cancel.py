"""Cancellation closure for explicitly C-managed tasks.

The legacy ``confirm_cancel`` command refuses a C-managed task.  This module
owns the replacement path, in the order the C ledger requires:

1. ``revoke_c_cancel_authority`` records the already-committed
   ``cancel_requested`` as a source-bound C pause blocker and revokes the
   current C Attempt authority in that ledger transaction.
2. The scheduler obtains real stop evidence from the trusted adapter and
   records it through ``c_control.record_c_stop_proof``.  No proof means the
   task stays uncancelled.
3. ``complete_c_cancel`` ends the C round and confirms the task cancellation
   only after the ledger shows that the current Attempt is stopped (or that
   there is no Attempt).  Open scheduler rows are closed in the same
   transaction.  Unknown external impacts are preserved for reconciliation.

Everything is keyed and idempotent; callers never supply a proof or an
authority version.  A task cancelled before its first round has no execution
authority to revoke or prove, so that case settles directly.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any

from .c_control import (
    CPolicyError,
    _cevent,
    _load_state,
    _pending_impact_ids,
    _text,
    c_policy_enabled,
    read_c_state,
    request_c_pause,
)
from .tasks import _change


__all__ = [
    "cancel_source_event_id",
    "complete_c_cancel",
    "revoke_c_cancel_authority",
]


def cancel_source_event_id(task: Mapping[str, Any]) -> str:
    """Stable ledger identity for one committed cancellation request."""

    task_id = str(task.get("id") or task.get("task_id") or "")
    return "task-cancel:%s:%s" % (task_id, task.get("cancel_requested_at"))


def revoke_c_cancel_authority(
    runtime: Any, *, key: str, task_id: str
) -> dict[str, Any]:
    """Revoke the current C Attempt for a committed cancellation request."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    task = runtime.get("tasks", task_id)
    if not isinstance(task, Mapping):
        raise CPolicyError("unknown task", reason="task_missing")
    if not c_policy_enabled(runtime.store, task_id):
        raise CPolicyError("C policy is not enabled", reason="c_policy_not_enabled")
    if task.get("cancel_requested") is not True:
        raise CPolicyError("cancellation was not requested", reason="cancel_not_requested")
    state = read_c_state(runtime, task_id)
    round_row = state.get("round")
    if not isinstance(round_row, Mapping):
        return {"task_id": task_id, "outcome": "no_round", "revoked": False}
    if round_row.get("status") in {"expired", "ended", "held"}:
        return {
            "task_id": task_id,
            "outcome": "round_" + str(round_row.get("status")),
            "revoked": False,
        }
    attempt = state.get("attempt") or {}
    if attempt.get("authority_status") != "active":
        return {
            "task_id": task_id,
            "outcome": "already_inactive",
            "revoked": False,
            "authority_status": attempt.get("authority_status"),
        }
    return request_c_pause(
        runtime,
        key=key,
        task_id=task_id,
        source="cancel",
        reason="task cancellation requested",
        source_event_id=cancel_source_event_id(task),
    )


def complete_c_cancel(runtime: Any, *, key: str, task_id: str) -> dict[str, Any]:
    """End the C round and confirm cancellation only after a proven stop."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    request = {"op": "c_complete_cancel", "task_id": task_id}

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        task = tx.get("tasks", task_id)
        if not isinstance(task, Mapping):
            raise CPolicyError("unknown task", reason="task_missing")
        if not c_policy_enabled(tx, task_id):
            raise CPolicyError("C policy is not enabled", reason="c_policy_not_enabled")
        if task.get("status") == "completed":
            raise CPolicyError("a completed task cannot be cancelled", reason="task_completed")
        if task.get("cancel_requested") is not True:
            raise CPolicyError("cancellation was not requested", reason="cancel_not_requested")
        if task.get("status") == "cancelled":
            return [], {
                "task_id": task_id,
                "status": "cancelled",
                "outcome": "already_cancelled",
                "cancelled": True,
                "cancel_confirmed_at": task.get("cancel_confirmed_at"),
            }
        state = _load_state(tx, task_id)
        round_row = state.get("round")
        attempt = state.get("c_attempt")
        attempt_id = attempt.get("attempt_id") if isinstance(attempt, Mapping) else None
        round_id = round_row.get("round_id") if isinstance(round_row, Mapping) else None
        if isinstance(attempt, Mapping):
            if attempt.get("authority_status") == "active":
                raise CPolicyError(
                    "C Attempt authority is still active", reason="c_cancel_authority_active"
                )
            if attempt.get("stop_verified") is not True:
                raise CPolicyError(
                    "stop proof is required before C cancellation can settle",
                    reason="c_cancel_stop_proof_missing",
                )
        pending_impacts = _pending_impact_ids(tx, task_id)
        changes: list[dict[str, Any]] = []
        task_row = copy.deepcopy(dict(task))
        task_row.update(
            {
                "task_id": task_id,
                "status": "cancelled",
                "cancel_requested": True,
                "cancel_confirmed_at": now,
                "cancelled_at": now,
                "candidate_attempt_id": None,
                "candidate_id": None,
                "candidate_ready": False,
                "verifier_attempt_id": None,
                "retry_at": None,
                "blocked_reason": None,
                "updated_at": now,
            }
        )
        changes.append(_change("tasks", task_row))
        if isinstance(round_row, Mapping):
            updated_round = copy.deepcopy(dict(round_row))
            updated_round["status"] = "ended"
            updated_round["ended_at"] = updated_round.get("ended_at") or now
            updated_round["ended_reason"] = "cancelled"
            updated_round["updated_at"] = now
            timing = updated_round.get("timing")
            if isinstance(timing, Mapping):
                timing = copy.deepcopy(dict(timing))
                timing["running"] = False
                timing["frozen_at"] = timing.get("frozen_at") or now
                updated_round["timing"] = timing
            generation = updated_round.get("timer_generation")
            if isinstance(generation, int) and not isinstance(generation, bool):
                updated_round["timer_generation"] = generation + 1
            changes.append(_change("runtime_meta", updated_round))
        task_state = state.get("task_state")
        if isinstance(task_state, Mapping):
            updated_state = copy.deepcopy(dict(task_state))
            updated_state["updated_at"] = now
            changes.append(_change("runtime_meta", updated_state))
        for row in tx.items("activity_attempts"):
            if row.get("task_id") == task_id and row.get("status") == "started":
                updated = copy.deepcopy(dict(row))
                updated.update(
                    status="cancelled",
                    ended_at=now,
                    updated_at=now,
                    ended_reason="c_cancel_confirmed",
                )
                changes.append(_change("activity_attempts", updated))
        for row in tx.items("candidates"):
            if row.get("task_id") == task_id and row.get("status") in {
                "started",
                "submitted",
                "locked",
            }:
                updated = copy.deepcopy(dict(row))
                updated.update(status="cancelled", cancelled_at=now, updated_at=now)
                changes.append(_change("candidates", updated))
        # Retire D in this transaction too. A stopped quota attempt can have
        # a future wake even though its C timer has already been frozen.
        from .d_handoff import D_HANDOFF_KIND, _TERMINAL_STATUSES
        for row in tx.items("runtime_meta"):
            if (row.get("kind") == D_HANDOFF_KIND and row.get("task_id") == task_id
                    and row.get("status") not in _TERMINAL_STATUSES):
                changes.append(_change("runtime_meta", dict(
                    row, status="cancelled", cancelled_at=now, updated_at=now,
                    next_wake_at=None, lease=None, auto_revoked_at=now)))
        for row in tx.items("timers"):
            if row.get("task_id") == task_id and row.get("status") == "pending":
                updated = copy.deepcopy(dict(row))
                updated.update(status="cancelled", cancelled_at=now, updated_at=now)
                changes.append(_change("timers", updated))
        event = _cevent(
            "task.cancelled",
            task_id,
            {
                "cancelled_at": now,
                "c_cancel": True,
                "stop_proof_id": attempt.get("stop_proof_id")
                if isinstance(attempt, Mapping)
                else None,
                "pending_impacts": pending_impacts,
            },
            changes,
            attempt_id=attempt_id,
            round_id=round_id,
        )
        return [event], {
            "task_id": task_id,
            "status": "cancelled",
            "outcome": "cancelled",
            "cancelled": True,
            "cancel_confirmed_at": now,
            "cancelled_at": now,
            "round_id": round_id,
            "attempt_id": attempt_id,
            "pending_impacts": pending_impacts,
        }

    return copy.deepcopy(runtime._transact(key, request, decide))
