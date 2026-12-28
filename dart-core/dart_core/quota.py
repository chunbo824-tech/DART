"""Codex quota observations and conservative session selection."""

from __future__ import annotations

import math
from dataclasses import dataclass

from .tasks import _change, _event, _make_id


def _number(value):
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value) and value >= 0)


@dataclass(frozen=True)
class QuotaSnapshot:
    allowed: bool | None
    resets_at: float | None
    used_percent: tuple[float, ...]

    @classmethod
    def from_codex(cls, response: dict, *, limit_id: str = "codex") -> QuotaSnapshot:
        """Normalize the applicable account/rateLimits/read bucket."""
        buckets = response.get("rateLimitsByLimitId")
        limits = buckets.get(limit_id) if isinstance(buckets, dict) else None
        if limits is None:
            limits = response.get("rateLimits")
            if isinstance(limits, dict) and limits.get("limitId", "codex") != limit_id:
                limits = None
        if not isinstance(limits, dict):
            return cls(None, None, ())
        windows = [limits.get(name) for name in ("primary", "secondary")]
        windows = [w for w in windows if isinstance(w, dict) and _number(w.get("usedPercent"))]
        exhausted = [w for w in windows if w["usedPercent"] >= 100]
        resets = [w.get("resetsAt") for w in exhausted]
        denied = (response.get("ordinaryUsageAllowed") is False
                  or limits.get("rateLimitReachedType") is not None)
        return cls(
            False if exhausted or denied else (True if windows else None),
            max(resets) if resets and all(_number(value) for value in resets) else None,
            tuple(w["usedPercent"] for w in windows),
        )


class QuotaExhausted(Exception):
    """A worker observed Codex's structured usageLimitExceeded result."""


@dataclass(frozen=True)
class SessionTarget:
    thread_id: str | None = None
    status: str | None = None
    checkpoint_id: str | None = None
    force_new: bool = False

    @classmethod
    def from_codex(cls, response: dict, checkpoint_id: str) -> SessionTarget:
        thread = response.get("thread", {})
        return cls(thread.get("id"), thread.get("status", {}).get("type"), checkpoint_id)


def apply_observation(runtime, task_id: str, snapshot: QuotaSnapshot) -> dict:
    """Record a sanitized observation before changing dispatch controls."""
    row_id = f"quota:{task_id}"
    values = {
        "allowed": snapshot.allowed, "resets_at": snapshot.resets_at,
        "used_percent": list(snapshot.used_percent),
    }
    # The decision is tied to a newly acquired observation. Receipt replay
    # must never clear a subsequent operator pause.
    observed_at = runtime.clock()
    key = _make_id("quota", task_id, observed_at, values)

    def decide(tx):
        previous = tx.get("runtime_meta", row_id)
        if previous and previous["observed_at"] > observed_at:
            return [], {"current": False}
        row = dict(values, id=row_id, task_id=task_id, observed_at=observed_at, observation_key=key)
        return [_event("quota.observed", {"task_id": task_id}, values,
                       [_change("runtime_meta", row)])], {"current": True}

    receipt = runtime.store.transact(key, values, decide)
    if receipt["current"] and snapshot.allowed is False:
        runtime.pause(key + ":pause", task_id, source="quota", observation_key=key)
    elif receipt["current"] and snapshot.allowed is True:
        task = runtime.get("tasks", task_id)
        if task.get("pause_source") == "quota":
            runtime.resume(key + ":resume", task_id, source="quota", observation_key=key)
    return runtime.get("tasks", task_id)


def session_action(runtime, task_id: str, *, thread_id: str | None,
                   thread_status: str | None, checkpoint_id: str | None,
                   force_new: bool = False) -> str:
    """Choose wait, start or resume from DART evidence and a fresh thread probe."""
    task = runtime.get("tasks", task_id)
    if not task or task["status"] in {
        "reconciliation_required", "completed", "failed", "cancelled", "removed",
    } or task.get("pause_requested") or task.get("cancel_requested"):
        return "wait"
    try:
        runtime._require_open(None, task_id)
    except ValueError:
        return "wait"
    if force_new or not thread_id or thread_status == "unavailable":
        return "new"
    if thread_status not in {"idle", "notLoaded"}:
        return "wait"
    current = runtime.checkpoint_status()
    if current.get("status") != "valid" or current.get("checkpoint_id") != checkpoint_id:
        return "new"
    # A session must be associated with this task by the native event adapter.
    for event in runtime.store.events():
        subject = event.get("subject", {})
        if (event.get("type") == "codex.thread.started"
                and event["seq"] <= current["seq"]
                and subject.get("task_id") == task_id
                and event["data"].get("thread_id") == thread_id):
            attempt = runtime.get("activity_attempts", subject["attempt_id"])
            if (attempt and attempt.get("status") != "started"
                    and attempt.get("plan_version") == task.get("plan_version")
                    and attempt.get("spec_digest") == task.get("spec_digest")):
                return "resume"
    return "new"
