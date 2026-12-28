"""C phase: explicit 7,200,000 ms controlled execution and recovery domain.

This module is intentionally backend-neutral: every write runs through the
existing ``runtime._transact`` / ``Store.transact`` boundary, so the same
commands can be driven by the local runtime or by a Temporal activity.  It
adds an opt-in policy for one task at a time; legacy tasks keep their original
1,800 second deadline and worker-attempt semantics.

The C policy owns:

* a fixed budget per formal round (7,200,000 ms), shared by every Attempt in
  that round, with conservative UTC + monotonic accounting and clock rollback
  handling;
* an append-only-source pause set, time freezing only after a real stop proof
  (process tree stopped with zero active processes, executor receipt, in-flight
  request inventory and a checkpoint digest);
* bounded automatic continuations (3 per round), a valid-progress threshold,
  and one manual continuation that cannot refresh the automatic count;
* the three expired-round choices (review evidence, continue remaining work,
  end or hold) and late-evidence classification;
* a host-verified, project-owner-only, single-use grant for one extra round
  after attempt counts are exhausted;
* fail-closed compatibility guards for the legacy task APIs.

Trust boundary
--------------
The functions named ``install_c_*`` are host integration points, not model
tools.  Owner, progress, quota and stop claims require independently configured
host verifiers; an executor in-flight inventory is supplied by a trusted host
provider.  A plain name/boolean/model-authored record is never a grant,
progress receipt, quota denial or stop proof.  The module does not create
network connections, spawn processes, touch user configuration, or write to
any ledger other than the runtime supplied by the caller.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import os
import stat
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from .tasks import (
    _change,
    _digest,
    _effect_is_effective,
    _effect_retry_safe,
    _event,
    _make_id,
    _normalize_artifacts,
)

__all__ = [
    "C_POLICY_VERSION",
    "C_ROUND_BUDGET_MS",
    "C_MAX_AUTO_CONTINUATIONS",
    "C_CLEANUP_SECONDS",
    "C_LEGACY_DEADLINE_SECONDS",
    "CPolicyError",
    "assert_c_tool_allowed",
    "assert_legacy_dispatch_allowed",
    "adopt_c_expired_evidence",
    "authorize_c_pause",
    "c_policy_enabled",
    "c_tool_gate",
    "c_worker_budget",
    "c_worker_gate",
    "choose_c_expiry_path",
    "classify_late_evidence",
    "continue_c_round",
    "enable_c_policy",
    "expired_c_options",
    "fire_c_deadline_timer",
    "install_c_host_verifier",
    "install_c_in_flight_provider",
    "install_c_monotonic",
    "install_c_progress_verifier",
    "install_c_quota_verifier",
    "install_c_stop_verifier",
    "issue_c_owner_grant",
    "read_c_attempt",
    "read_c_round",
    "read_c_state",
    "record_c_candidate",
    "record_c_clock_evidence",
    "record_c_impact",
    "record_c_progress",
    "record_c_quota_observation",
    "record_c_stop_proof",
    "record_late_evidence",
    "resolve_c_impact",
    "resolve_c_pause",
    "retry_c_round_after_failure",
    "revoke_c_attempt",
    "revoke_c_owner_grant",
    "start_c_round",
    "settle_c_task",
    "trusted_c_in_flight_requests",
    "validate_c_owner_grant",
]


C_POLICY_VERSION = "c.v1"
C_ROUND_BUDGET_MS = 7_200_000
C_MAX_AUTO_CONTINUATIONS = 3
C_CLEANUP_SECONDS = 5.0
C_LEGACY_DEADLINE_SECONDS = 1_800.0

_POLICY_KIND = "dart.c.policy.v1"
_TASK_KIND = "dart.c.task.v1"
_ROUND_KIND = "dart.c.round.v1"
_ATTEMPT_KIND = "dart.c.attempt.v1"
_PAUSE_SET_KIND = "dart.c.pause_set.v1"
_STOP_KIND = "dart.c.stop_proof.v1"
_IMPACT_KIND = "dart.c.impact.v1"
_OWNER_GRANT_KIND = "dart.c.owner_grant.v1"
_PAUSE_AUTH_KIND = "dart.c.pause_authorization.v1"
_CONTINUATION_KIND = "dart.c.continuation.v1"
_LATE_EVIDENCE_KIND = "dart.c.late_evidence.v1"
_QUOTA_OBSERVATION_KIND = "dart.c.quota_observation.v1"

_PAUSE_SOURCES = frozenset({"quota", "operator", "dependency", "review", "cancel"})
_PROGRESS_KINDS = frozenset(
    {"artifact_digest", "verification_rule", "controlled_step_receipt"}
)
_PROGRESS_REJECTED = frozenset(
    {
        "cursor",
        "cursor_advance",
        "heartbeat",
        "checkpoint",
        "checkpoint_refresh",
        "poll",
        "keepalive",
    }
)
_OWNER_ACTIONS = frozenset(
    {"new_round", "adopt_evidence", "manual_continuation"}
)
_OWNER_ROLES = frozenset({"project_owner"})
_PAUSE_AUTH_ROLES = frozenset({"operator", "project_owner", "host_approver"})
_EPS = 1e-6


class CPolicyError(ValueError):
    """Fail-closed C policy error with a stable machine-readable reason."""

    def __init__(
        self,
        message: str,
        *,
        reason: str | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason or type(self).__name__
        self.details = dict(details) if details is not None else {}


# ---------------------------------------------------------------------------
# Identity, JSON and host-trust helpers
# ---------------------------------------------------------------------------


def _policy_row_id(task_id: str) -> str:
    return f"c:policy:{task_id}"


def _task_state_id(task_id: str) -> str:
    return f"c:task:{task_id}"


def _round_row_id(round_id: str) -> str:
    return f"c:round:{round_id}"


def _attempt_row_id(attempt_id: str) -> str:
    return f"c:attempt:{attempt_id}"


def _pause_set_id(task_id: str) -> str:
    return f"c:pause_set:{task_id}"


def _stop_row_id(attempt_id: str) -> str:
    return f"c:stop_proof:{attempt_id}"


def _impact_row_id(impact_id: str) -> str:
    return f"c:impact:{impact_id}"


def _grant_row_id(grant_id: str) -> str:
    return f"c:owner_grant:{grant_id}"


def _pause_auth_row_id(auth_id: str) -> str:
    return f"c:pause_authorization:{auth_id}"


def _late_row_id(evidence_id: str) -> str:
    return f"c:late_evidence:{evidence_id}"


def _canonical(value: Any) -> Any:
    """Validate JSON compatibility by round-tripping through canonical JSON."""

    try:
        return json.loads(
            json.dumps(
                value,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )
        )
    except (TypeError, ValueError) as exc:
        raise CPolicyError(f"value is not JSON-compatible: {exc}", reason="invalid_json") from exc


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise CPolicyError(f"{name} must be a non-empty string", reason=f"{name}_missing")
    return value


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise CPolicyError(f"{name} must be a finite number", reason=f"{name}_invalid")
    number = float(value)
    if not math.isfinite(number):
        raise CPolicyError(f"{name} must be a finite number", reason=f"{name}_invalid")
    return number


def _cevent(
    event_type: str,
    task_id: str,
    data: Mapping[str, Any],
    changes: list[dict[str, Any]],
    *,
    attempt_id: str | None = None,
    round_id: str | None = None,
) -> dict[str, Any]:
    subject = {"task_id": task_id}
    if attempt_id is not None:
        subject["attempt_id"] = attempt_id
    if round_id is not None:
        subject["round_id"] = round_id
    event = _event(event_type, subject, dict(data), changes)
    event["source"] = "c-policy"
    return event


def install_c_host_verifier(runtime: Any, verifier: Callable[[dict], Any] | None) -> None:
    """Install the host-only verifier used for owner/manual authorizations.

    This is an integration hook.  The model-facing tool layer must not expose
    it.  ``verifier(claim)`` must return a mapping with ``ok=True`` and the
    authenticated ``subject``, ``role``, ``issuer`` and ``receipt_id``.
    """

    if verifier is not None and not callable(verifier):
        raise TypeError("verifier must be callable or None")
    runtime._c_host_verifier = verifier


def install_c_monotonic(runtime: Any, monotonic: Callable[[], float] | None) -> None:
    """Install the host's monotonic clock source (default: time.monotonic)."""

    if monotonic is not None and not callable(monotonic):
        raise TypeError("monotonic must be callable or None")
    runtime._c_monotonic = monotonic


def _install_c_hook(runtime: Any, attribute: str, hook: Any) -> None:
    if hook is not None and not callable(hook):
        raise TypeError(f"{attribute} must be callable or None")
    setattr(runtime, attribute, hook)


def install_c_progress_verifier(runtime: Any, verifier: Callable[[dict], Any] | None) -> None:
    """Install the host verifier for claimed verifiable progress.

    The verifier receives the caller's ``claim`` and must return
    ``ok=True`` plus the matching ``task_id``, ``kind`` and ``digest``.
    """

    _install_c_hook(runtime, "_c_progress_verifier", verifier)


def install_c_quota_verifier(runtime: Any, verifier: Callable[[dict], Any] | None) -> None:
    """Install the host verifier for a structured quota observation."""

    _install_c_hook(runtime, "_c_quota_verifier", verifier)


def install_c_stop_verifier(runtime: Any, verifier: Callable[[dict], Any] | None) -> None:
    """Install the host verifier for a stop proof / executor receipt.

    The verifier receives the canonical stop-proof object and must return
    ``ok=True`` and ``proof_digest`` equal to the canonical proof digest.
    """

    _install_c_hook(runtime, "_c_stop_verifier", verifier)


def install_c_in_flight_provider(runtime: Any, provider: Callable[[dict], Any] | None) -> None:
    """Install the trusted executor in-flight-request inventory interface."""

    _install_c_hook(runtime, "_c_in_flight_provider", provider)


def _call_c_verifier(
    runtime: Any,
    attribute: str,
    payload: Any,
    *,
    unavailable_reason: str,
    rejected_reason: str,
) -> dict[str, Any]:
    verifier = getattr(runtime, attribute, None)
    if not callable(verifier):
        raise CPolicyError(
            "a trusted verifier is required for this C action",
            reason=unavailable_reason,
        )
    try:
        result = verifier(copy.deepcopy(payload))
    except Exception as exc:
        raise CPolicyError(
            "trusted verifier rejected this C action",
            reason=rejected_reason,
        ) from exc
    if not isinstance(result, Mapping) or result.get("ok") is not True:
        raise CPolicyError(
            "trusted verifier did not authenticate this C action",
            reason=rejected_reason,
        )
    return copy.deepcopy(dict(result))


def _monotonic_now(runtime: Any) -> float:
    source = getattr(runtime, "_c_monotonic", None)
    value = source() if callable(source) else time.monotonic()
    number = _finite(value, "monotonic")
    return number


def _verify_host_claim(
    runtime: Any,
    claim: Any,
    *,
    allowed_roles: frozenset[str],
    task_id: str,
    project_id: str,
    instance_id: str,
) -> dict[str, Any]:
    if not isinstance(claim, Mapping):
        raise CPolicyError("a host-verifiable authorization claim is required", reason="missing_authorization_claim")
    clean_claim = _canonical(dict(claim))
    verifier = getattr(runtime, "_c_host_verifier", None)
    if not callable(verifier):
        raise CPolicyError(
            "no host verifier is configured; authorization is not authenticated",
            reason="host_verifier_unavailable",
        )
    try:
        result = verifier(copy.deepcopy(clean_claim))
    except Exception as exc:  # a verifier failure is never authorization
        raise CPolicyError("host verifier rejected the authorization", reason="host_verification_failed") from exc
    if not isinstance(result, Mapping) or result.get("ok") is not True:
        raise CPolicyError("authorization was not verified by the host", reason="authorization_not_verified")
    subject = _text(result.get("subject"), "subject")
    role = _text(result.get("role"), "role")
    issuer = _text(result.get("issuer"), "issuer")
    receipt = _text(result.get("receipt_id"), "receipt_id")
    if role not in allowed_roles:
        raise CPolicyError(
            "authenticated role is not allowed for this action",
            reason="role_not_allowed",
            details={"role": role, "allowed_roles": sorted(allowed_roles)},
        )
    verified_project = result.get("project_id", clean_claim.get("project_id", project_id))
    verified_instance = result.get("instance_id", clean_claim.get("instance_id", instance_id))
    if verified_project != project_id:
        raise CPolicyError("authorization project does not match", reason="authorization_project_mismatch")
    if verified_instance != instance_id:
        raise CPolicyError("authorization instance does not match", reason="authorization_instance_mismatch")
    verified_task = result.get("task_id", clean_claim.get("task_id", task_id))
    if verified_task != task_id:
        raise CPolicyError("authorization task does not match", reason="authorization_task_mismatch")
    return {
        "subject": subject,
        "role": role,
        "issuer": issuer,
        "receipt_id": receipt,
        "verified_at": result.get("verified_at"),
        "claim_digest": hashlib.sha256(
            json.dumps(clean_claim, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
        ).hexdigest(),
        "verified": True,
    }


# ---------------------------------------------------------------------------
# Projection readers and row helpers
# ---------------------------------------------------------------------------


def c_policy_enabled(reader: Any, task_id: str) -> bool:
    row = reader.get("runtime_meta", _policy_row_id(task_id))
    return bool(
        isinstance(row, Mapping)
        and row.get("kind") == _POLICY_KIND
        and row.get("status") == "enabled"
    )


def assert_legacy_dispatch_allowed(reader: Any, task_id: str, operation: str) -> None:
    """Fail closed when an old dispatch path targets a C-managed task."""

    if c_policy_enabled(reader, task_id):
        raise CPolicyError(
            f"task {task_id!r} is managed by the explicit C policy; {operation} is disabled",
            reason="c_policy_managed",
            details={"task_id": task_id, "operation": operation},
        )


def _policy(reader: Any, task_id: str) -> dict[str, Any]:
    row = reader.get("runtime_meta", _policy_row_id(task_id))
    if not isinstance(row, Mapping) or row.get("kind") != _POLICY_KIND:
        raise CPolicyError(
            f"C policy is not explicitly enabled for task {task_id!r}",
            reason="c_policy_not_enabled",
            details={"task_id": task_id},
        )
    if row.get("status") != "enabled":
        raise CPolicyError("C policy is not enabled", reason="c_policy_not_enabled")
    return copy.deepcopy(dict(row))


def _ms_between(start: float, end: float) -> int:
    if end <= start:
        return 0
    value = (float(end) - float(start)) * 1000.0
    if not math.isfinite(value):
        return 0
    return max(0, int(math.floor(value + _EPS)))


def _load_state(tx: Any, task_id: str) -> dict[str, Any]:
    task = tx.get("tasks", task_id)
    task_state = tx.get("runtime_meta", _task_state_id(task_id))
    pause_set = tx.get("runtime_meta", _pause_set_id(task_id))
    policy = tx.get("runtime_meta", _policy_row_id(task_id))
    round_row = None
    c_attempt = None
    round_id = None
    if isinstance(task_state, Mapping) and isinstance(task_state.get("current_round_id"), str):
        round_id = task_state["current_round_id"]
        round_row = tx.get("runtime_meta", _round_row_id(round_id))
    if isinstance(round_row, Mapping) and isinstance(round_row.get("current_attempt_id"), str):
        c_attempt = tx.get("runtime_meta", _attempt_row_id(round_row["current_attempt_id"]))
    attempt_id = c_attempt.get("attempt_id") if isinstance(c_attempt, Mapping) else None
    activity_attempt = tx.get("activity_attempts", attempt_id) if attempt_id else None
    candidate_id = None
    if isinstance(c_attempt, Mapping) and isinstance(c_attempt.get("locked_candidate"), Mapping):
        candidate_id = c_attempt["locked_candidate"].get("candidate_id")
    if not candidate_id and isinstance(round_row, Mapping) and isinstance(round_row.get("last_candidate"), Mapping):
        candidate_id = round_row["last_candidate"].get("candidate_id")
    if not candidate_id and isinstance(task, Mapping):
        candidate_id = task.get("candidate_id")
    candidate_row = tx.get("candidates", candidate_id) if candidate_id else None
    timers = [
        copy.deepcopy(dict(row))
        for row in tx.items("timers")
        if row.get("task_id") == task_id
    ]
    return {
        "task_id": task_id,
        "task": copy.deepcopy(dict(task)) if isinstance(task, Mapping) else None,
        "policy": copy.deepcopy(dict(policy)) if isinstance(policy, Mapping) else None,
        "task_state": copy.deepcopy(dict(task_state)) if isinstance(task_state, Mapping) else None,
        "round": copy.deepcopy(dict(round_row)) if isinstance(round_row, Mapping) else None,
        "c_attempt": copy.deepcopy(dict(c_attempt)) if isinstance(c_attempt, Mapping) else None,
        "activity_attempt": copy.deepcopy(dict(activity_attempt)) if isinstance(activity_attempt, Mapping) else None,
        "candidate": copy.deepcopy(dict(candidate_row)) if isinstance(candidate_row, Mapping) else None,
        "pause_set": copy.deepcopy(dict(pause_set)) if isinstance(pause_set, Mapping) else None,
        "timers": timers,
        "round_id": round_id,
    }


def _ensure_pause_set(state: dict[str, Any]) -> dict[str, Any]:
    row = state.get("pause_set")
    if not isinstance(row, dict):
        row = {
            "id": _pause_set_id(state["task_id"]),
            "kind": _PAUSE_SET_KIND,
            "task_id": state["task_id"],
            "revision": 0,
            "blockers": [],
            "created_at": None,
            "updated_at": None,
        }
        state["pause_set"] = row
    return row


def _active_blockers(state: dict[str, Any]) -> list[dict[str, Any]]:
    row = state.get("pause_set")
    if not isinstance(row, Mapping):
        return []
    return [
        blocker
        for blocker in row.get("blockers", [])
        if isinstance(blocker, Mapping)
        and blocker.get("state") in {"requested", "stopped"}
    ]


def _state_changes(state: dict[str, Any], *, include_timers: bool = True) -> list[dict[str, Any]]:
    changes: list[dict[str, Any]] = []
    if state.get("task") is not None:
        changes.append(_change("tasks", state["task"]))
    for name in ("task_state", "round", "c_attempt", "pause_set"):
        row = state.get(name)
        if isinstance(row, Mapping):
            changes.append(_change("runtime_meta", row))
    if state.get("activity_attempt") is not None:
        changes.append(_change("activity_attempts", state["activity_attempt"]))
    if state.get("candidate") is not None:
        changes.append(_change("candidates", state["candidate"]))
    if include_timers:
        for timer in state.get("timers", []) or []:
            if isinstance(timer, Mapping):
                changes.append(_change("timers", timer))
    return changes


def _cancel_attempt_timers(state: dict[str, Any], now: float) -> None:
    attempt_id = state.get("c_attempt", {}).get("attempt_id") if state.get("c_attempt") else None
    for timer in state.get("timers", []) or []:
        if (
            timer.get("attempt_id") == attempt_id
            and timer.get("kind") == "attempt_timeout"
            and timer.get("status") == "pending"
        ):
            timer["status"] = "cancelled"
            timer["cancelled_at"] = now
            timer["updated_at"] = now


def _add_blocker_state(
    state: dict[str, Any],
    *,
    key: str,
    source: str,
    reason: str,
    source_event_id: str,
    attempt_id: str | None = None,
    now: float,
) -> dict[str, Any]:
    row = _ensure_pause_set(state)
    blockers = row.setdefault("blockers", [])
    for blocker in blockers:
        if (
            blocker.get("state") in {"requested", "stopped"}
            and blocker.get("source") == source
            and blocker.get("source_event_id") == source_event_id
        ):
            return blocker
    row["revision"] = int(row.get("revision", 0)) + 1
    blocker_id = _make_id(
        "cpause", state["task_id"], source, source_event_id, row["revision"], key
    )
    blocker = {
        "id": blocker_id,
        "blocker_id": blocker_id,
        "source": source,
        "reason": reason,
        "source_event_id": source_event_id,
        "attempt_id": attempt_id,
        "requested_at": now,
        "requested_by_key": key,
        "state": "requested",
        "stopped": False,
        "stopped_at": None,
        "stop_proof_id": None,
        "resolved_at": None,
        "resolved_by_key": None,
    }
    blockers.append(blocker)
    if row.get("created_at") is None:
        row["created_at"] = now
    row["updated_at"] = now
    return blocker


def _revoke_attempt_state(
    state: dict[str, Any],
    *,
    key: str,
    now: float,
    reason: str,
    source: str,
    source_event_id: str | None,
    continuation_class: str,
) -> dict[str, Any] | None:
    attempt = state.get("c_attempt")
    if not isinstance(attempt, dict) or attempt.get("authority_status") != "active":
        return attempt.get("revocation") if isinstance(attempt, Mapping) else None
    version = int(attempt.get("authority_version", 1)) + 1
    interruption_id = _make_id(
        "cint", state["task_id"], attempt.get("attempt_id"), version, key
    )
    revocation = {
        "version": version,
        "revoked_at": now,
        "reason": reason,
        "source": source,
        "source_event_id": source_event_id,
        "continuation_class": continuation_class,
        "interruption_id": interruption_id,
        "recorded_by_key": key,
    }
    attempt["authority_version"] = version
    attempt["authority_status"] = "revoked"
    attempt["revocation"] = copy.deepcopy(revocation)
    attempt["revoked_at"] = now
    attempt["updated_at"] = now
    return revocation


def _touch_blockers_stopped(state: dict[str, Any], *, proof_id: str, now: float) -> None:
    row = state.get("pause_set")
    if not isinstance(row, Mapping):
        return
    for blocker in row.get("blockers", []):
        if blocker.get("state") == "requested":
            blocker["state"] = "stopped"
            blocker["stopped"] = True
            blocker["stopped_at"] = now
            blocker["stop_proof_id"] = proof_id
    row["updated_at"] = now


def _pending_impact_ids(tx: Any, task_id: str) -> list[str]:
    pending: set[str] = set()
    for row in tx.items("runtime_meta"):
        if (
            row.get("kind") == _IMPACT_KIND
            and row.get("task_id") == task_id
            and row.get("status") == "unknown"
        ):
            pending.add(str(row.get("id")))
    for effect in tx.items("effects"):
        if effect.get("task_id") != task_id:
            continue
        if effect.get("resolved") is True:
            continue
        if _effect_is_effective(effect) or _effect_retry_safe(effect):
            continue
        pending.add("effect:" + str(effect.get("id")))
    return sorted(pending)


def _add_progress_state(
    state: dict[str, Any],
    *,
    kind: str,
    digest: str,
    source_event_id: str | None,
    now: float,
) -> tuple[bool, dict[str, Any] | None]:
    round_row = state.get("round")
    if not isinstance(round_row, dict):
        raise CPolicyError("no C execution round exists", reason="round_missing")
    if kind in _PROGRESS_REJECTED or kind not in _PROGRESS_KINDS:
        raise CPolicyError(
            f"progress kind {kind!r} is not verifiable progress",
            reason="invalid_progress_kind",
            details={"kind": kind},
        )
    digest_value = _text(digest, "digest")
    seen = round_row.setdefault("progress_digests", [])
    if digest_value in seen:
        return False, None
    seen.append(digest_value)
    round_row["progress_serial"] = int(round_row.get("progress_serial", 0)) + 1
    round_row["last_progress_at"] = now
    record = {
        "serial": round_row["progress_serial"],
        "kind": kind,
        "digest": digest_value,
        "source_event_id": source_event_id,
        "recorded_at": now,
    }
    round_row["last_progress"] = copy.deepcopy(record)
    return True, record


def _timing_started(round_row: dict[str, Any], *, now: float, mono: float, remaining_ms: int) -> None:
    round_row["remaining_ms"] = int(remaining_ms)
    timing = round_row.setdefault("timing", {})
    timing.update(
        {
            "segment_id": _make_id("cseg", round_row.get("round_id"), round_row.get("timer_generation", 0) + 1),
            "started_at": now,
            "started_mono": mono,
            "initial_remaining_ms": int(remaining_ms),
            "running": True,
            "frozen_at": None,
            "suspended_by_clock": False,
        }
    )
    round_row["timer_generation"] = int(round_row.get("timer_generation", 0)) + 1
    round_row["last_observed_at"] = now
    round_row["last_accounted_at"] = now
    round_row["last_mono"] = mono
    round_row["deadline_at"] = now + int(remaining_ms) / 1000.0
    round_row["clock_status"] = "trusted"


def _project_remaining(round_row: Mapping[str, Any], now: float, mono: float) -> tuple[int, str]:
    """Return (remaining_ms, status) without modifying or expiring the round."""

    if round_row.get("status") != "active":
        return int(round_row.get("remaining_ms", 0)), str(round_row.get("status"))
    if round_row.get("clock_status") != "trusted":
        return int(round_row.get("remaining_ms", 0)), "clock_unknown"
    timing = round_row.get("timing") or {}
    if not timing.get("running"):
        return int(round_row.get("remaining_ms", 0)), "frozen"
    last_observed = round_row.get("last_observed_at", timing.get("started_at"))
    if isinstance(last_observed, (int, float)) and now < float(last_observed) - _EPS:
        return int(round_row.get("remaining_ms", 0)), "clock_rollback"
    utc_elapsed = _ms_between(float(timing.get("started_at", now)), now)
    mono_elapsed = 0
    started_mono = timing.get("started_mono")
    if isinstance(started_mono, (int, float)) and mono >= float(started_mono):
        mono_elapsed = _ms_between(float(started_mono), mono)
    initial = int(timing.get("initial_remaining_ms", round_row.get("remaining_ms", 0)))
    candidate = max(0, initial - max(utc_elapsed, mono_elapsed))
    remaining = max(0, min(int(round_row.get("remaining_ms", 0)), candidate))
    return remaining, "active"


def _expire_state(state: dict[str, Any], *, now: float, key: str, reason: str) -> dict[str, Any]:
    """Seal one active round as expired and preserve its evidence."""

    round_row = state["round"]
    attempt = state.get("c_attempt")
    task = state.get("task")
    if round_row.get("status") == "expired":
        return round_row.get("expired") or {}
    if round_row.get("status") in {"ended", "held"}:
        return round_row.get("expired") or {}
    round_row["status"] = "expired"
    round_row["expired_at"] = now
    round_row["expiry_reason"] = reason
    round_row["expiry_choice"] = None
    timing = round_row.setdefault("timing", {})
    timing["running"] = False
    timing["frozen_at"] = now
    round_row["remaining_ms"] = 0
    round_row["timer_generation"] = int(round_row.get("timer_generation", 0)) + 1
    expired = {
        "round_id": round_row.get("round_id"),
        "attempt_id": attempt.get("attempt_id") if isinstance(attempt, Mapping) else None,
        "reason": reason,
        "expired_at": now,
        "candidate": copy.deepcopy(round_row.get("last_candidate")),
    }
    round_row["expired"] = copy.deepcopy(expired)
    if isinstance(attempt, dict):
        if attempt.get("authority_status") == "active":
            _revoke_attempt_state(
                state,
                key=key,
                now=now,
                reason="deadline",
                source="deadline",
                source_event_id=key,
                continuation_class="deadline",
            )
            if isinstance(attempt.get("revocation"), dict):
                attempt["revocation"]["revoked_at"] = float(round_row.get("deadline_at", now))
                attempt["revoked_at"] = float(round_row.get("deadline_at", now))
        attempt["authority_status"] = "expired"
        attempt["status"] = "expired"
        attempt["expired_at"] = now
        attempt["updated_at"] = now
    activity = state.get("activity_attempt")
    if isinstance(activity, dict) and activity.get("status") == "started":
        activity["status"] = "timed_out"
        activity["ended_at"] = now
        activity["updated_at"] = now
        activity["error"] = "c_round_expired"
    candidate = state.get("candidate")
    if isinstance(candidate, dict) and candidate.get("status") not in {"submitted", "completed"}:
        candidate["status"] = "timed_out"
        candidate["timed_out_at"] = now
        candidate["updated_at"] = now
    if isinstance(task, dict):
        task["candidate_attempt_id"] = None
        task["candidate_id"] = None
        task["candidate_ready"] = False
        task["verifier_attempt_id"] = None
        task["retry_at"] = None
        task["status"] = "failed"
        task["blocked_reason"] = "c_round_expired"
        task["last_candidate_attempt_id"] = (
            attempt.get("attempt_id") if isinstance(attempt, Mapping) else task.get("last_candidate_attempt_id")
        )
        task["updated_at"] = now
    _cancel_attempt_timers(state, now)
    return expired


def _advance_time_state(
    runtime: Any,
    state: dict[str, Any],
    *,
    key: str,
    now: float,
    mono: float,
) -> dict[str, Any]:
    """Conservatively account time and apply rollback or expiry transitions."""

    round_row = state.get("round")
    if not isinstance(round_row, dict):
        return {"changed": False, "remaining_ms": 0, "expired": False, "clock_unknown": False}
    if round_row.get("status") != "active":
        return {
            "changed": False,
            "remaining_ms": round_row.get("remaining_ms", 0),
            "expired": round_row.get("status") == "expired",
            "clock_unknown": round_row.get("clock_status") == "unverified",
        }
    if round_row.get("clock_status") != "trusted":
        return {
            "changed": False,
            "remaining_ms": round_row.get("remaining_ms", 0),
            "expired": False,
            "clock_unknown": True,
        }
    timing = round_row.get("timing") or {}
    if not timing.get("running"):
        return {
            "changed": False,
            "remaining_ms": round_row.get("remaining_ms", 0),
            "expired": False,
            "clock_unknown": False,
        }
    last_observed = round_row.get("last_observed_at", timing.get("started_at"))
    if isinstance(last_observed, (int, float)) and now < float(last_observed) - _EPS:
        round_row["clock_status"] = "unverified"
        round_row["clock_anomaly"] = {
            "detected_at": now,
            "last_trusted_at": last_observed,
            "observed_at": now,
            "reason": "clock_rollback",
            "detected_by_key": key,
        }
        timing["running"] = False
        timing["suspended_by_clock"] = True
        _add_blocker_state(
            state,
            key=key,
            source="clock",
            reason="clock_rollback",
            source_event_id=key,
            attempt_id=state["c_attempt"].get("attempt_id") if state.get("c_attempt") else None,
            now=now,
        )
        _revoke_attempt_state(
            state,
            key=key,
            now=now,
            reason="clock_unknown",
            source="clock",
            source_event_id=key,
            continuation_class="clock",
        )
        _cancel_attempt_timers(state, now)
        round_row["timer_generation"] = int(round_row.get("timer_generation", 0)) + 1
        return {
            "changed": True,
            "remaining_ms": round_row.get("remaining_ms", 0),
            "expired": False,
            "clock_unknown": True,
            "clock_anomaly": True,
        }
    remaining, _status = _project_remaining(round_row, now, mono)
    previous_remaining = int(round_row.get("remaining_ms", 0))
    round_row["remaining_ms"] = remaining
    round_row["last_observed_at"] = max(float(last_observed or now), now)
    round_row["last_accounted_at"] = now
    round_row["last_mono"] = mono
    changed = remaining != previous_remaining or now != last_observed
    if remaining == 0:
        _expire_state(state, now=now, key=key, reason="deadline")
        return {
            "changed": True,
            "remaining_ms": 0,
            "expired": True,
            "clock_unknown": False,
        }
    return {
        "changed": changed,
        "remaining_ms": remaining,
        "expired": False,
        "clock_unknown": False,
    }


# ---------------------------------------------------------------------------
# Explicit enablement and state views
# ---------------------------------------------------------------------------


def enable_c_policy(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    host_subject: str = "host",
    host_receipt: str = "explicit-confirmation",
    budget_ms: int = C_ROUND_BUDGET_MS,
    max_auto_continuations: int = C_MAX_AUTO_CONTINUATIONS,
    cleanup_seconds: float = C_CLEANUP_SECONDS,
) -> dict[str, Any]:
    """Explicitly opt one task into the C policy (never an automatic upgrade).

    Only tasks that have never started a worker may be enabled.  All old task
    facts, progress and projections are left untouched; the policy and its
    task counter are additive ``runtime_meta`` rows.
    """

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    host_subject = _text(host_subject, "host_subject")
    host_receipt = _text(host_receipt, "host_receipt")
    if budget_ms != C_ROUND_BUDGET_MS:
        raise CPolicyError("C round budget is fixed at 7,200,000 ms", reason="budget_not_allowed")
    if max_auto_continuations != C_MAX_AUTO_CONTINUATIONS:
        raise CPolicyError("C automatic continuation limit is fixed at 3", reason="limit_not_allowed")
    if float(cleanup_seconds) != float(C_CLEANUP_SECONDS):
        raise CPolicyError("C cleanup window is fixed at 5 seconds", reason="cleanup_not_allowed")
    request = {
        "op": "c_enable_policy",
        "task_id": task_id,
        "budget_ms": budget_ms,
        "max_auto_continuations": max_auto_continuations,
        "cleanup_seconds": float(cleanup_seconds),
        "host_subject": host_subject,
        "host_receipt": host_receipt,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        task = tx.get("tasks", task_id)
        if not isinstance(task, dict):
            raise CPolicyError(f"unknown task {task_id!r}", reason="task_missing")
        existing = tx.get("runtime_meta", _policy_row_id(task_id))
        if existing is not None:
            raise CPolicyError("C policy is already enabled for this task", reason="already_enabled")
        workers = [
            row
            for row in tx.items("activity_attempts")
            if row.get("task_id") == task_id and row.get("kind") == "worker"
        ]
        if workers:
            raise CPolicyError(
                "C policy must be enabled before a task has any formal worker attempt",
                reason="task_has_history",
            )
        if task.get("pause_requested") or task.get("cancel_requested"):
            raise CPolicyError("task control state blocks explicit enablement", reason="task_control_blocked")
        policy = {
            "id": _policy_row_id(task_id),
            "kind": _POLICY_KIND,
            "policy_version": C_POLICY_VERSION,
            "status": "enabled",
            "task_id": task_id,
            "project_id": task.get("project_id"),
            "budget_ms": C_ROUND_BUDGET_MS,
            "max_auto_continuations": C_MAX_AUTO_CONTINUATIONS,
            "cleanup_seconds": C_CLEANUP_SECONDS,
            "legacy_deadline_seconds": C_LEGACY_DEADLINE_SECONDS,
            "enabled_at": now,
            "enabled_by_key": key,
            "host_subject": host_subject,
            "host_receipt": host_receipt,
        }
        state = {
            "id": _task_state_id(task_id),
            "kind": _TASK_KIND,
            "task_id": task_id,
            "project_id": task.get("project_id"),
            "policy_version": C_POLICY_VERSION,
            "total_dispatches": 0,
            "regular_rounds_started": 0,
            "extra_rounds": 0,
            "count_exceptions_used": 0,
            "attempt_sequence": 0,
            "authorization_revision": 0,
            "current_round_id": None,
            "last_round_id": None,
            "last_attempt_id": None,
            "created_at": now,
            "updated_at": now,
        }
        event = _cevent(
            "c.policy.enabled",
            task_id,
            {"policy_version": C_POLICY_VERSION, "budget_ms": C_ROUND_BUDGET_MS},
            [_change("runtime_meta", policy), _change("runtime_meta", state)],
        )
        return [event], {
            "enabled": True,
            "policy": copy.deepcopy(policy),
            "task_state": copy.deepcopy(state),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def _state_view(
    policy: Mapping[str, Any] | None,
    task_state: Mapping[str, Any] | None,
    round_row: Mapping[str, Any] | None,
    c_attempt: Mapping[str, Any] | None,
    pause_set: Mapping[str, Any] | None,
    *,
    now: float,
    mono: float,
) -> dict[str, Any]:
    view: dict[str, Any] = {
        "policy": copy.deepcopy(dict(policy)) if isinstance(policy, Mapping) else None,
        "task_state": copy.deepcopy(dict(task_state)) if isinstance(task_state, Mapping) else None,
        "round": copy.deepcopy(dict(round_row)) if isinstance(round_row, Mapping) else None,
        "attempt": copy.deepcopy(dict(c_attempt)) if isinstance(c_attempt, Mapping) else None,
        "pause_set": copy.deepcopy(dict(pause_set)) if isinstance(pause_set, Mapping) else None,
        "now": now,
        "monotonic": mono,
    }
    if isinstance(round_row, Mapping):
        remaining, projected_status = _project_remaining(round_row, now, mono)
        if projected_status == "active" and remaining == 0:
            projected_status = "expired_pending_settlement"
        view["remaining_ms"] = remaining
        view["projected_status"] = projected_status
    else:
        view["remaining_ms"] = 0
        view["projected_status"] = "no_round"
    if isinstance(pause_set, Mapping):
        view["active_blockers"] = [
            copy.deepcopy(dict(row))
            for row in pause_set.get("blockers", [])
            if isinstance(row, Mapping)
            and row.get("state") in {"requested", "stopped"}
        ]
    else:
        view["active_blockers"] = []
    return view


def read_c_state(runtime: Any, task_id: str) -> dict[str, Any]:
    """Read-only projection including a non-mutating deadline projection."""

    task_id = _text(task_id, "task_id")
    now = float(runtime.clock())
    mono = _monotonic_now(runtime)
    policy = runtime.get("runtime_meta", _policy_row_id(task_id))
    task_state = runtime.get("runtime_meta", _task_state_id(task_id))
    round_row = None
    c_attempt = None
    if isinstance(task_state, Mapping) and task_state.get("current_round_id"):
        round_row = runtime.get("runtime_meta", _round_row_id(task_state["current_round_id"]))
    if isinstance(round_row, Mapping) and round_row.get("current_attempt_id"):
        c_attempt = runtime.get("runtime_meta", _attempt_row_id(round_row["current_attempt_id"]))
    pause_set = runtime.get("runtime_meta", _pause_set_id(task_id))
    view = _state_view(policy, task_state, round_row, c_attempt, pause_set, now=now, mono=mono)
    view["task_id"] = task_id
    view["task"] = runtime.get("tasks", task_id)
    view["pending_impacts"] = _pending_impact_ids(runtime.store, task_id)
    view["c_policy_enabled"] = c_policy_enabled(runtime.store, task_id)
    return view


def read_c_round(runtime: Any, round_id: str) -> dict[str, Any] | None:
    row = runtime.get("runtime_meta", _round_row_id(_text(round_id, "round_id")))
    return copy.deepcopy(row) if isinstance(row, Mapping) else None


def read_c_attempt(runtime: Any, attempt_id: str) -> dict[str, Any] | None:
    row = runtime.get("runtime_meta", _attempt_row_id(_text(attempt_id, "attempt_id")))
    return copy.deepcopy(row) if isinstance(row, Mapping) else None


# ---------------------------------------------------------------------------
# Pause set, authorizations and tool/worker gates
# ---------------------------------------------------------------------------


def record_c_quota_observation(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    observation_key: str,
    allowed: bool,
    resets_at: float | None = None,
    used_percent: list[float] | tuple[float, ...] | None = None,
    claim: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Persist a host-verified structured quota observation for a C pause.

    This is a domain primitive for an upstream structured denial/allow event,
    not a percentage heuristic or a D-phase wakeup record.  A caller-authored
    observation alone is never accepted as a quota continuation trigger.
    """

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    observation_key = _text(observation_key, "observation_key")
    if not isinstance(allowed, bool):
        raise CPolicyError("allowed must be a bool", reason="quota_observation_invalid")
    if resets_at is not None:
        resets_at = _finite(resets_at, "resets_at")
    values: list[float] = []
    for value in used_percent or []:
        number = _finite(value, "used_percent")
        if number < 0:
            raise CPolicyError("used_percent must be non-negative", reason="quota_observation_invalid")
        values.append(number)
    if not isinstance(claim, Mapping):
        raise CPolicyError(
            "a trusted quota observation claim is required",
            reason="quota_claim_missing",
        )
    claim_doc = _canonical(dict(claim))
    request = {
        "op": "c_record_quota_observation",
        "task_id": task_id,
        "observation_key": observation_key,
        "allowed": allowed,
        "resets_at": resets_at,
        "used_percent": values,
        "claim": claim_doc,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        if tx.get("tasks", task_id) is None:
            raise CPolicyError("unknown task", reason="task_missing")
        verified = _call_c_verifier(
            runtime,
            "_c_quota_verifier",
            claim_doc,
            unavailable_reason="quota_verifier_unavailable",
            rejected_reason="quota_not_verified",
        )
        if (
            verified.get("task_id") != task_id
            or verified.get("observation_key") != observation_key
            or verified.get("allowed") is not allowed
        ):
            raise CPolicyError(
                "trusted quota verification does not match the observation",
                reason="quota_verification_mismatch",
            )
        if verified.get("resets_at") != resets_at or verified.get("used_percent") != values:
            raise CPolicyError(
                "trusted quota verification does not match resets/percent values",
                reason="quota_verification_mismatch",
            )
        row = {
            "id": f"quota:{task_id}",
            "kind": _QUOTA_OBSERVATION_KIND,
            "task_id": task_id,
            "observation_key": observation_key,
            "allowed": allowed,
            "resets_at": resets_at,
            "used_percent": values,
            "observed_at": now,
            "verified": True,
            "verifier_receipt_id": verified.get("receipt_id"),
        }
        event = _cevent(
            "c.quota.observed",
            task_id,
            {"allowed": allowed, "observation_key": observation_key},
            [_change("runtime_meta", row)],
        )
        return [event], copy.deepcopy(row)

    return copy.deepcopy(runtime._transact(key, request, decide))


def authorize_c_pause(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    attempt_id: str,
    reason: str,
    host_claim: Mapping[str, Any],
    valid_until: float | None = None,
) -> dict[str, Any]:
    """Host-authenticate a manual pause that may enter a continuation path."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    attempt_id = _text(attempt_id, "attempt_id")
    reason = _text(reason, "reason")
    request = {
        "op": "c_authorize_pause",
        "task_id": task_id,
        "attempt_id": attempt_id,
        "reason": reason,
        "valid_until": valid_until,
        "host_claim": _canonical(dict(host_claim)) if isinstance(host_claim, Mapping) else None,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        task = tx.get("tasks", task_id)
        if not isinstance(task, dict):
            raise CPolicyError("unknown task", reason="task_missing")
        instance = tx.get("runtime_meta", "ledger_instance")
        if not isinstance(instance, Mapping):
            raise CPolicyError("B ledger instance is required", reason="ledger_instance_missing")
        _policy(tx, task_id)
        attempt = tx.get("runtime_meta", _attempt_row_id(attempt_id))
        if not isinstance(attempt, Mapping) or attempt.get("task_id") != task_id:
            raise CPolicyError("pause authorization targets an unknown attempt", reason="attempt_missing")
        until = now + 3600.0 if valid_until is None else _finite(valid_until, "valid_until")
        if until <= now:
            raise CPolicyError("pause authorization is already expired", reason="authorization_expired")
        identity = _verify_host_claim(
            runtime,
            host_claim,
            allowed_roles=_PAUSE_AUTH_ROLES,
            task_id=task_id,
            project_id=task.get("project_id"),
            instance_id=instance.get("instance_id"),
        )
        auth_id = _make_id("cpa", task_id, attempt_id, key)
        row = {
            "id": _pause_auth_row_id(auth_id),
            "kind": _PAUSE_AUTH_KIND,
            "auth_id": auth_id,
            "action": "authorized_pause",
            "status": "issued",
            "task_id": task_id,
            "attempt_id": attempt_id,
            "reason": reason,
            "issued_at": now,
            "valid_until": until,
            "revoked": False,
            **identity,
        }
        event = _cevent(
            "c.pause.authorization_issued",
            task_id,
            {"auth_id": auth_id, "action": "authorized_pause"},
            [_change("runtime_meta", row)],
            attempt_id=attempt_id,
        )
        return [event], copy.deepcopy(row)

    return copy.deepcopy(runtime._transact(key, request, decide))


def request_c_pause(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    source: str,
    reason: str,
    source_event_id: str,
) -> dict[str, Any]:
    """Add one source-bound blocker and revoke any active execution authority."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    source = _text(source, "source")
    reason = _text(reason, "reason")
    source_event_id = _text(source_event_id, "source_event_id")
    if source not in _PAUSE_SOURCES:
        raise CPolicyError(f"unsupported pause source {source!r}", reason="pause_source_not_allowed")
    request = {
        "op": "c_request_pause",
        "task_id": task_id,
        "source": source,
        "reason": reason,
        "source_event_id": source_event_id,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        mono = _monotonic_now(runtime)
        state = _load_state(tx, task_id)
        if not isinstance(state.get("policy"), Mapping):
            raise CPolicyError("C policy is not explicitly enabled", reason="c_policy_not_enabled")
        if not isinstance(state.get("round"), dict):
            raise CPolicyError("no C round exists", reason="round_missing")
        if state["round"].get("status") in {"expired", "ended", "held"}:
            raise CPolicyError("C round is already sealed", reason="round_not_active")
        time_info = _advance_time_state(runtime, state, key=key, now=now, mono=mono)
        if time_info.get("expired"):
            event = _cevent(
                "c.round.expired",
                task_id,
                {"reason": "deadline", "expired_at": now},
                _state_changes(state),
                round_id=state["round"].get("round_id"),
                attempt_id=state.get("c_attempt", {}).get("attempt_id") if state.get("c_attempt") else None,
            )
            return [event], {
                "outcome": "expired",
                "task_id": task_id,
                "remaining_ms": 0,
                "expired": True,
            }
        if time_info.get("clock_unknown"):
            # Add the source-bound blocker anyway; dispatch stays closed.
            pass
        continuation_class = "blocked"
        attempt = state.get("c_attempt")
        attempt_id = attempt.get("attempt_id") if isinstance(attempt, Mapping) else None
        if source == "quota":
            observation = tx.get("runtime_meta", f"quota:{task_id}")
            if not (
                isinstance(observation, Mapping)
                and observation.get("kind") == _QUOTA_OBSERVATION_KIND
                and observation.get("verified") is True
                and observation.get("allowed") is False
                and observation.get("observation_key") == source_event_id
            ):
                raise CPolicyError(
                    "quota continuation requires a matching structured denial observation",
                    reason="quota_observation_mismatch",
                )
            continuation_class = "quota"
        elif source == "operator":
            authorization = tx.get("runtime_meta", _pause_auth_row_id(source_event_id))
            if not (
                isinstance(authorization, Mapping)
                and authorization.get("kind") == _PAUSE_AUTH_KIND
                and authorization.get("status") == "issued"
                and not authorization.get("revoked")
                and authorization.get("task_id") == task_id
                and authorization.get("attempt_id") == attempt_id
                and now <= float(authorization.get("valid_until", 0))
            ):
                raise CPolicyError(
                    "operator continuation requires a current host-authenticated pause",
                    reason="pause_authorization_invalid",
                )
            continuation_class = "authorized_pause"
        blocker = _add_blocker_state(
            state,
            key=key,
            source=source,
            reason=reason,
            source_event_id=source_event_id,
            attempt_id=attempt_id,
            now=now,
        )
        revocation = attempt.get("revocation") if isinstance(attempt, Mapping) else None
        if isinstance(attempt, dict) and attempt.get("authority_status") == "active":
            revocation = _revoke_attempt_state(
                state,
                key=key,
                now=now,
                reason=reason,
                source=source,
                source_event_id=source_event_id,
                continuation_class=continuation_class,
            )
        event = _cevent(
            "c.pause.requested",
            task_id,
            {
                "blocker_id": blocker["blocker_id"],
                "source": source,
                "continuation_class": continuation_class,
                "revoked": bool(
                    isinstance(attempt, Mapping) and attempt.get("authority_status") == "revoked"
                ),
            },
            _state_changes(state),
            attempt_id=attempt_id,
            round_id=state["round"].get("round_id"),
        )
        return [event], {
            "task_id": task_id,
            "blocker_id": blocker["blocker_id"],
            "source": source,
            "continuation_class": continuation_class,
            "interruption_id": revocation.get("interruption_id") if isinstance(revocation, Mapping) else None,
            "authority_version": attempt.get("authority_version") if isinstance(attempt, Mapping) else None,
            "remaining_ms": time_info.get("remaining_ms"),
            "active_blockers": len(_active_blockers(state)),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def resolve_c_pause(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    blocker_id: str,
    source: str,
) -> dict[str, Any]:
    """Resolve exactly one current blocker; stale receipts cannot clear a new one."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    blocker_id = _text(blocker_id, "blocker_id")
    source = _text(source, "source")
    request = {
        "op": "c_resolve_pause",
        "task_id": task_id,
        "blocker_id": blocker_id,
        "source": source,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        state = _load_state(tx, task_id)
        pause_set = state.get("pause_set")
        if not isinstance(pause_set, Mapping):
            raise CPolicyError("no pause set exists", reason="pause_set_missing")
        match = None
        for blocker in pause_set.get("blockers", []):
            if blocker.get("blocker_id") == blocker_id or blocker.get("id") == blocker_id:
                match = blocker
                break
        if match is None:
            raise CPolicyError("unknown pause blocker", reason="blocker_missing")
        if match.get("source") != source:
            raise CPolicyError("pause blocker source does not match", reason="blocker_source_mismatch")
        if match.get("state") not in {"requested", "stopped"}:
            raise CPolicyError("pause blocker is not current", reason="blocker_not_current")
        match["state"] = "resolved"
        match["stopped"] = bool(match.get("stopped", True))
        match["resolved_at"] = now
        match["resolved_by_key"] = key
        pause_set["updated_at"] = now
        event = _cevent(
            "c.pause.resolved",
            task_id,
            {"blocker_id": blocker_id, "source": source, "active_blockers": len(_active_blockers(state))},
            _state_changes(state),
            round_id=state["round"].get("round_id") if state.get("round") else None,
        )
        return [event], {
            "task_id": task_id,
            "blocker_id": blocker_id,
            "resolved": True,
            "active_blockers": len(_active_blockers(state)),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def c_tool_gate(
    runtime: Any,
    attempt_id: str,
    *,
    authority_version: int | None = None,
    now: float | None = None,
    monotonic: float | None = None,
) -> dict[str, Any]:
    """Read-only gate for every tool request belonging to a C Attempt."""

    attempt_id = _text(attempt_id, "attempt_id")
    attempt = runtime.get("runtime_meta", _attempt_row_id(attempt_id))
    if not isinstance(attempt, Mapping):
        return {"allowed": False, "reason": "attempt_missing", "attempt_id": attempt_id, "remaining_ms": 0}
    task_id = attempt.get("task_id")
    task_state = runtime.get("runtime_meta", _task_state_id(task_id))
    round_row = None
    if isinstance(task_state, Mapping) and task_state.get("current_round_id"):
        round_row = runtime.get("runtime_meta", _round_row_id(task_state["current_round_id"]))
    if not isinstance(round_row, Mapping):
        return {"allowed": False, "reason": "round_missing", "attempt_id": attempt_id, "remaining_ms": 0}
    now_value = float(runtime.clock()) if now is None else _finite(now, "now")
    mono_value = _monotonic_now(runtime) if monotonic is None else _finite(monotonic, "monotonic")
    remaining, status = _project_remaining(round_row, now_value, mono_value)
    pause_set = runtime.get("runtime_meta", _pause_set_id(task_id))
    active = []
    if isinstance(pause_set, Mapping):
        active = [
            row for row in pause_set.get("blockers", [])
            if isinstance(row, Mapping) and row.get("state") in {"requested", "stopped"}
        ]
    reason = None
    task = runtime.get("tasks", task_id)
    if not task:
        reason = "task_missing"
    elif task.get("cancel_requested"):
        reason = "cancel_requested"
    elif round_row.get("current_attempt_id") != attempt_id:
        reason = "attempt_superseded"
    elif round_row.get("status") != "active":
        reason = f"round_{round_row.get('status')}"
    elif round_row.get("clock_status") != "trusted":
        reason = "clock_unknown"
    elif status == "clock_rollback":
        reason = "clock_unknown"
    elif attempt.get("authority_status") != "active":
        reason = "authority_" + str(attempt.get("authority_status"))
    elif attempt.get("tools_locked"):
        reason = "candidate_locked"
    elif active:
        reason = "pause_blocked"
    elif remaining <= 0:
        reason = "deadline"
    elif authority_version is not None and int(attempt.get("authority_version", 0)) != int(authority_version):
        reason = "authority_version_mismatch"
    if reason is None:
        from .e_review import e_authority_gate

        e_gate = e_authority_gate(
            runtime, str(task_id), attempt_id=attempt_id
        )
        if not e_gate.get("allowed"):
            reason = str(e_gate.get("reason") or "e_authority_closed")
    return {
        "allowed": reason is None,
        "reason": reason or "allowed",
        "attempt_id": attempt_id,
        "task_id": task_id,
        "round_id": round_row.get("round_id"),
        "authority_version": attempt.get("authority_version"),
        "remaining_ms": remaining,
    }


def assert_c_tool_allowed(
    runtime: Any,
    attempt_id: str,
    *,
    authority_version: int | None = None,
    now: float | None = None,
    monotonic: float | None = None,
) -> dict[str, Any]:
    gate = c_tool_gate(
        runtime,
        attempt_id,
        authority_version=authority_version,
        now=now,
        monotonic=monotonic,
    )
    if not gate["allowed"]:
        raise CPolicyError(
            f"C tool authority is closed: {gate['reason']}",
            reason="c_tool_denied",
            details=gate,
        )
    return gate


def c_worker_gate(runtime: Any, attempt_id: str) -> dict[str, Any]:
    """Read-only gate used by CWorker before launch and while polling."""

    return c_tool_gate(runtime, attempt_id)


def c_worker_budget(runtime: Any, attempt_id: str, configured_seconds: float | None = None) -> float:
    """Return the C budget in seconds; a default 60-second worker cap is not applied."""

    gate = c_tool_gate(runtime, attempt_id)
    return max(0.0, float(gate.get("remaining_ms", 0)) / 1000.0)


def trusted_c_in_flight_requests(runtime: Any, attempt_id: str) -> dict[str, Any]:
    """Return the trusted executor's in-flight inventory for one Attempt.

    An empty inventory is accepted only when the trusted executor explicitly
    attests that this was an isolated probe with no external tools.  A missing
    provider, an unverified response, or an unlabelled empty list fails closed.
    """

    attempt_id = _text(attempt_id, "attempt_id")
    attempt = runtime.get("runtime_meta", _attempt_row_id(attempt_id))
    if not isinstance(attempt, Mapping):
        raise CPolicyError("unknown C attempt", reason="attempt_missing")
    provider = getattr(runtime, "_c_in_flight_provider", None)
    if not callable(provider):
        raise CPolicyError(
            "no trusted executor in-flight inventory provider is configured",
            reason="in_flight_attestation_unavailable",
        )
    context = {
        "attempt_id": attempt_id,
        "task_id": attempt.get("task_id"),
        "round_id": attempt.get("round_id"),
        "executor": "controlled_tree",
    }
    try:
        result = provider(copy.deepcopy(context))
    except Exception as exc:
        raise CPolicyError(
            "trusted executor in-flight inventory failed",
            reason="in_flight_attestation_rejected",
        ) from exc
    if not isinstance(result, Mapping) or result.get("verified") is not True:
        raise CPolicyError(
            "executor in-flight inventory was not verified",
            reason="in_flight_attestation_not_verified",
        )
    requests = result.get("in_flight_requests")
    if not isinstance(requests, list):
        raise CPolicyError(
            "executor in-flight inventory is missing",
            reason="in_flight_attestation_invalid",
        )
    no_external_tools = result.get("no_external_tools")
    if not isinstance(no_external_tools, bool):
        raise CPolicyError(
            "executor must state whether the probe had no external tools",
            reason="in_flight_attestation_invalid",
        )
    if requests and no_external_tools:
        raise CPolicyError(
            "executor in-flight inventory contradicts its no-external-tools attestation",
            reason="in_flight_attestation_conflict",
        )
    if not requests and not no_external_tools:
        raise CPolicyError(
            "an empty in-flight inventory requires an explicitly isolated no-external-tools probe",
            reason="in_flight_empty_unverified",
        )
    attestation_id = result.get("attestation_id") or result.get("receipt_id")
    if not isinstance(attestation_id, str) or not attestation_id.strip():
        raise CPolicyError(
            "executor in-flight attestation has no receipt id",
            reason="in_flight_attestation_invalid",
        )
    clean_requests = _canonical(requests)
    return {
        "verified": True,
        "in_flight_requests": clean_requests,
        "no_external_tools": no_external_tools,
        "attestation_id": attestation_id,
        "executor": context["executor"],
    }


# ---------------------------------------------------------------------------
# Time settlement, rollback evidence and deadline timers
# ---------------------------------------------------------------------------


def settle_c_task(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    timer_generation: int | None = None,
) -> dict[str, Any]:
    """Account elapsed time and expire exactly once at the trusted cutoff."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    request = {
        "op": "c_settle_task",
        "task_id": task_id,
        "timer_generation": timer_generation,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        mono = _monotonic_now(runtime)
        state = _load_state(tx, task_id)
        round_row = state.get("round")
        if not isinstance(round_row, dict):
            raise CPolicyError("no C round exists", reason="round_missing")
        if (
            timer_generation is not None
            and int(timer_generation) != int(round_row.get("timer_generation", 0))
        ):
            return [], {
                "task_id": task_id,
                "outcome": "stale_timer",
                "stale_timer": True,
                "remaining_ms": round_row.get("remaining_ms", 0),
                "round_status": round_row.get("status"),
            }
        if round_row.get("status") == "expired":
            return [], {
                "task_id": task_id,
                "outcome": "already_expired",
                "remaining_ms": 0,
                "round_status": "expired",
                "expired": True,
            }
        time_info = _advance_time_state(runtime, state, key=key, now=now, mono=mono)
        if time_info.get("expired"):
            event = _cevent(
                "c.round.expired",
                task_id,
                {"reason": "deadline", "expired_at": now, "remaining_ms": 0},
                _state_changes(state),
                round_id=round_row.get("round_id"),
                attempt_id=state.get("c_attempt", {}).get("attempt_id") if state.get("c_attempt") else None,
            )
            return [event], {
                "task_id": task_id,
                "outcome": "expired",
                "remaining_ms": 0,
                "round_status": "expired",
                "expired": True,
            }
        if time_info.get("clock_unknown"):
            event = _cevent(
                "c.clock.unverified",
                task_id,
                {"reason": "clock_rollback", "clock_anomaly": round_row.get("clock_anomaly")},
                _state_changes(state),
                round_id=round_row.get("round_id"),
                attempt_id=state.get("c_attempt", {}).get("attempt_id") if state.get("c_attempt") else None,
            )
            return [event], {
                "task_id": task_id,
                "outcome": "clock_unknown",
                "clock_unknown": True,
                "remaining_ms": round_row.get("remaining_ms", 0),
                "round_status": round_row.get("status"),
            }
        event = _cevent(
            "c.time.settled",
            task_id,
            {"remaining_ms": round_row.get("remaining_ms", 0), "now": now},
            _state_changes(state),
            round_id=round_row.get("round_id"),
            attempt_id=state.get("c_attempt", {}).get("attempt_id") if state.get("c_attempt") else None,
        )
        return [event], {
            "task_id": task_id,
            "outcome": "settled",
            "remaining_ms": round_row.get("remaining_ms", 0),
            "round_status": round_row.get("status"),
            "changed": bool(time_info.get("changed")),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def fire_c_deadline_timer(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    timer_generation: int,
) -> dict[str, Any]:
    """Settle only when the generation still names the current timing segment."""

    if isinstance(timer_generation, bool) or not isinstance(timer_generation, int):
        raise CPolicyError("timer_generation must be an integer", reason="timer_generation_invalid")
    return settle_c_task(
        runtime, key=key, task_id=task_id, timer_generation=timer_generation
    )


def record_c_clock_evidence(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    trusted_at: float,
    source: str,
    receipt_id: str,
) -> dict[str, Any]:
    """Recompute a clock-anomalous balance from explicit trusted time evidence."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    trusted_at = _finite(trusted_at, "trusted_at")
    source = _text(source, "source")
    receipt_id = _text(receipt_id, "receipt_id")
    request = {
        "op": "c_record_clock_evidence",
        "task_id": task_id,
        "trusted_at": trusted_at,
        "source": source,
        "receipt_id": receipt_id,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        mono = _monotonic_now(runtime)
        state = _load_state(tx, task_id)
        round_row = state.get("round")
        if not isinstance(round_row, dict):
            raise CPolicyError("no C round exists", reason="round_missing")
        if round_row.get("clock_status") != "unverified":
            raise CPolicyError("round is not clock-blocked", reason="clock_not_unverified")
        last_trusted = _finite(round_row.get("last_observed_at"), "last_observed_at")
        if trusted_at < last_trusted - _EPS:
            raise CPolicyError("trusted time evidence is older than the last trusted time", reason="clock_evidence_stale")
        deducted = _ms_between(last_trusted, trusted_at)
        new_remaining = max(0, int(round_row.get("remaining_ms", 0)) - deducted)
        round_row["remaining_ms"] = new_remaining
        round_row["last_observed_at"] = trusted_at
        round_row["last_accounted_at"] = trusted_at
        round_row["last_mono"] = mono
        round_row["clock_evidence"] = {
            "trusted_at": trusted_at,
            "source": source,
            "receipt_id": receipt_id,
            "recorded_at": now,
            "deducted_ms": deducted,
        }
        round_row["clock_status"] = "trusted"
        if new_remaining == 0:
            _expire_state(state, now=max(now, trusted_at), key=key, reason="clock_evidence_exhausted")
            event = _cevent(
                "c.round.expired",
                task_id,
                {"reason": "clock_evidence_exhausted", "trusted_at": trusted_at},
                _state_changes(state),
                round_id=round_row.get("round_id"),
                attempt_id=state.get("c_attempt", {}).get("attempt_id") if state.get("c_attempt") else None,
            )
            return [event], {
                "task_id": task_id,
                "updated": True,
                "remaining_ms": 0,
                "expired": True,
                "clock_status": "trusted",
            }
        timing = round_row.setdefault("timing", {})
        timing.update(
            {
                "segment_id": _make_id("cseg", round_row.get("round_id"), int(round_row.get("timer_generation", 0)) + 1),
                "started_at": trusted_at,
                "started_mono": mono,
                "initial_remaining_ms": new_remaining,
                "running": True,
                "frozen_at": None,
                "suspended_by_clock": False,
            }
        )
        round_row["timer_generation"] = int(round_row.get("timer_generation", 0)) + 1
        round_row["deadline_at"] = trusted_at + new_remaining / 1000.0
        event = _cevent(
            "c.clock.evidence_recorded",
            task_id,
            {
                "trusted_at": trusted_at,
                "source": source,
                "receipt_id": receipt_id,
                "remaining_ms": new_remaining,
            },
            _state_changes(state),
            round_id=round_row.get("round_id"),
            attempt_id=state.get("c_attempt", {}).get("attempt_id") if state.get("c_attempt") else None,
        )
        return [event], {
            "task_id": task_id,
            "updated": True,
            "remaining_ms": new_remaining,
            "expired": False,
            "clock_status": "trusted",
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


# ---------------------------------------------------------------------------
# C Worker dispatch APIs (reusing B's controlled launch transaction)
# ---------------------------------------------------------------------------


def _c_start_extension(
    runtime: Any,
    *,
    kind: str,
    task_id: str,
    round_id: str | None,
    prior_round_id: str | None = None,
    owner_grant_id: str | None,
    continuation_spec: Mapping[str, Any] | None,
    key: str,
):
    """Build the C extension executed inside B's single launch transaction."""

    def extension(tx: Any, now: float, context: Mapping[str, Any]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        mono = _monotonic_now(runtime)
        policy = _policy(tx, task_id).get("policy_version")
        task_state = tx.get("runtime_meta", _task_state_id(task_id))
        if not isinstance(task_state, dict):
            raise CPolicyError("C task state is missing", reason="task_state_missing")
        task_state = copy.deepcopy(dict(task_state))
        task = tx.get("tasks", task_id)
        if not isinstance(task, Mapping):
            raise CPolicyError("unknown task", reason="task_missing")
        result = context["result"]
        attempt_id = result["attempt_id"]
        generation = result["candidate_generation"]
        task_row = context["task_row"]
        ticket = context["ticket"]

        old_round_change = None
        if kind in {"start_round", "retry_round"}:
            old_round = None
            if task_state.get("current_round_id"):
                old_round = tx.get("runtime_meta", _round_row_id(task_state["current_round_id"]))
            is_new_round = isinstance(old_round, Mapping)
            if kind == "retry_round":
                if not is_new_round or old_round.get("status") != "waiting":
                    raise CPolicyError(
                        "ordinary failure retry requires a waiting round",
                        reason="round_not_waiting",
                    )
                if owner_grant_id is not None:
                    raise CPolicyError(
                        "ordinary failure retry is a regular round and takes no owner grant",
                        reason="owner_grant_not_applicable",
                    )
                previous_attempt = tx.get(
                    "runtime_meta",
                    _attempt_row_id(old_round.get("current_attempt_id") or ""),
                )
                if not (
                    isinstance(previous_attempt, Mapping)
                    and previous_attempt.get("stop_verified") is True
                ):
                    raise CPolicyError("old execution stop is not confirmed", reason="stop_unconfirmed")
                if _pending_impact_ids(tx, task_id):
                    raise CPolicyError(
                        "unknown external impacts require reconciliation before retrying",
                        reason="unknown_impacts",
                    )
                pause_set = tx.get("runtime_meta", _pause_set_id(task_id))
                if _active_blockers({"pause_set": pause_set}):
                    raise CPolicyError("active pause blockers remain", reason="pause_blocked")
                max_attempts = int(task.get("spec", {}).get("max_attempts", 1))
                if int(task_state.get("regular_rounds_started", 0)) >= max_attempts:
                    raise CPolicyError(
                        "worker attempt count is exhausted; owner authorization is required",
                        reason="counts_exhausted",
                    )
                continuation_class = (
                    previous_attempt.get("revocation", {}).get("continuation_class")
                    if isinstance(previous_attempt.get("revocation"), Mapping)
                    else None
                )
                if continuation_class in {"quota", "authorized_pause"}:
                    raise CPolicyError(
                        "a paused/quota interruption must continue within its remaining round",
                        reason="continuation_required",
                    )
                retired = copy.deepcopy(dict(old_round))
                retired["status"] = "retired"
                retired["retired_reason"] = "ordinary_failure_retry"
                retired["retired_at"] = now
                retired["updated_at"] = now
                old_round_change = _change("runtime_meta", retired)
            elif is_new_round:
                if old_round.get("status") != "expired":
                    raise CPolicyError(
                        "a new C round is only allowed after an expired round",
                        reason="round_not_expired",
                    )
                if old_round.get("expiry_choice") != "continue_remaining":
                    raise CPolicyError(
                        "expired round requires an explicit continue_remaining choice",
                        reason="recovery_decision_required",
                    )
                if prior_round_id not in (None, old_round.get("round_id")):
                    raise CPolicyError("prior round mismatch", reason="round_mismatch")
                previous_attempt = tx.get("runtime_meta", _attempt_row_id(old_round.get("current_attempt_id") or ""))
                if not (isinstance(previous_attempt, Mapping) and previous_attempt.get("stop_verified") is True):
                    raise CPolicyError("old execution stop is not confirmed", reason="stop_unconfirmed")
                if _pending_impact_ids(tx, task_id):
                    raise CPolicyError(
                        "unknown external impacts require reconciliation before continuing",
                        reason="unknown_impacts",
                        details={"impacts": _pending_impact_ids(tx, task_id)},
                    )
                max_attempts = int(task.get("spec", {}).get("max_attempts", 1))
                exhausted = int(task_state.get("regular_rounds_started", 0)) >= max_attempts
                grant = None
                if owner_grant_id is not None:
                    grant = _validate_owner_grant_in_tx(
                        runtime, tx, owner_grant_id, now=now, action="new_round", task_id=task_id
                    )
                if exhausted:
                    if grant is None or not grant.get("count_exception"):
                        raise CPolicyError(
                            "worker attempt count is exhausted; only a project-owner count exception may open one round",
                            reason="counts_exhausted",
                        )
                    if int(task_state.get("count_exceptions_used", 0)) >= 1:
                        raise CPolicyError("the one owner count exception was already used", reason="count_exception_exhausted")
                elif grant is not None and grant.get("count_exception"):
                    raise CPolicyError("count exception is not applicable while regular rounds remain", reason="count_exception_not_applicable")
            else:
                if task_state.get("total_dispatches", 0) or task_state.get("regular_rounds_started", 0):
                    raise CPolicyError("first round state is inconsistent", reason="task_has_dispatch_history")
            new_round_id = round_id or _make_id("cround", task_id, key)
            if tx.get("runtime_meta", _round_row_id(new_round_id)) is not None:
                raise CPolicyError("C round id already exists", reason="round_already_exists")
            round_row = {
                "id": _round_row_id(new_round_id),
                "kind": _ROUND_KIND,
                "round_id": new_round_id,
                "task_id": task_id,
                "project_id": task.get("project_id"),
                "policy_version": policy,
                "budget_ms": C_ROUND_BUDGET_MS,
                "status": "active",
                "created_at": now,
                "created_by_key": key,
                "current_attempt_id": attempt_id,
                "attempt_ids": [attempt_id],
                "attempt_count": 1,
                "auto_continuations_used": 0,
                "manual_continuations_used": 0,
                "max_auto_continuations": C_MAX_AUTO_CONTINUATIONS,
                "remaining_ms": C_ROUND_BUDGET_MS,
                "timing": {},
                "timer_generation": 0,
                "timer_id": result.get("timeout_timer_id"),
                "progress_serial": 0,
                "progress_digests": [],
                "last_auto_progress_serial": None,
                "last_candidate": {
                    "attempt_id": attempt_id,
                    "candidate_id": result.get("candidate_id"),
                    "candidate_generation": generation,
                    "artifacts_digest": None,
                },
                "regular_round_number": (
                    int(task_state.get("regular_rounds_started", 0)) + 1
                    if not (owner_grant_id is not None and task_state.get("regular_rounds_started", 0) >= int(task.get("spec", {}).get("max_attempts", 1)))
                    else None
                ),
                "extra_round": bool(
                    owner_grant_id is not None
                    and task_state.get("regular_rounds_started", 0) >= int(task.get("spec", {}).get("max_attempts", 1))
                ),
                "expired": None,
                "expiry_choice": None,
                "expired_at": None,
                "expiry_reason": None,
                "clock_status": "trusted",
                "clock_anomaly": None,
                "created_at": now,
                "updated_at": now,
            }
            _timing_started(round_row, now=now, mono=mono, remaining_ms=C_ROUND_BUDGET_MS)
            c_attempt = {
                "id": _attempt_row_id(attempt_id),
                "kind": _ATTEMPT_KIND,
                "attempt_id": attempt_id,
                "task_id": task_id,
                "round_id": new_round_id,
                "project_id": task.get("project_id"),
                "policy_version": policy,
                "dispatch_seq": int(task_state.get("attempt_sequence", 0)) + 1,
                "round_dispatch_seq": 1,
                "continuation_seq": 0,
                "source_interruption_id": None,
                "authority_version": 1,
                "authority_status": "active",
                "issued_at": now,
                "issued_remaining_ms": C_ROUND_BUDGET_MS,
                "remaining_ms": C_ROUND_BUDGET_MS,
                "deadline_at": now + C_ROUND_BUDGET_MS / 1000.0,
                "started_at": now,
                "revocation": None,
                "revoked_at": None,
                "stop_proof_id": None,
                "stop_verified": False,
                "stopped_at": None,
                "locked_candidate": None,
                "tools_locked": False,
                "candidate_generation": generation,
                "candidate_id": result.get("candidate_id"),
                "ticket_id": ticket.get("ticket_id"),
                "binding_id": result.get("binding_id"),
                "created_at": now,
                "updated_at": now,
            }
            if context.get("task_row") is not None:
                task_row["c_policy_version"] = policy
                task_row["c_round_id"] = new_round_id
                task_row["c_attempt_id"] = attempt_id
            task_state["current_round_id"] = new_round_id
            task_state["last_round_id"] = new_round_id
            task_state["last_attempt_id"] = attempt_id
            task_state["total_dispatches"] = int(task_state.get("total_dispatches", 0)) + 1
            task_state["attempt_sequence"] = int(task_state.get("attempt_sequence", 0)) + 1
            if round_row["extra_round"]:
                task_state["extra_rounds"] = int(task_state.get("extra_rounds", 0)) + 1
                task_state["count_exceptions_used"] = int(task_state.get("count_exceptions_used", 0)) + 1
            else:
                task_state["regular_rounds_started"] = int(task_state.get("regular_rounds_started", 0)) + 1
            task_state["updated_at"] = now
            extra_changes = [
                _change("runtime_meta", round_row),
                _change("runtime_meta", c_attempt),
                _change("runtime_meta", task_state),
                _change("tasks", task_row),
            ]
            if old_round_change is not None:
                extra_changes.insert(0, old_round_change)
            extra_result = {
                "c_round_id": new_round_id,
                "c_policy_version": policy,
                "c_attempt_id": attempt_id,
                "c_budget_ms": C_ROUND_BUDGET_MS,
                "c_remaining_ms": C_ROUND_BUDGET_MS,
                "c_deadline_at": now + C_ROUND_BUDGET_MS / 1000.0,
                "c_round_status": "active",
            }
            events = [
                _cevent(
                    "c.round.started",
                    task_id,
                    {"round_id": new_round_id, "attempt_id": attempt_id, "budget_ms": C_ROUND_BUDGET_MS},
                    extra_changes,
                    attempt_id=attempt_id,
                    round_id=new_round_id,
                )
            ]
            if owner_grant_id is not None:
                grant = _validate_owner_grant_in_tx(
                    runtime, tx, owner_grant_id, now=now, action="new_round", task_id=task_id
                )
                _consume_owner_grant_in_tx(
                    grant,
                    now=now,
                    key=key,
                    task_state=task_state,
                    attempt_id=attempt_id,
                    round_id=new_round_id,
                    ticket_id=ticket.get("ticket_id"),
                    extra_changes=extra_changes,
                    extra_result=extra_result,
                )
                # ``_event`` copies its change list; append a separate event
                # after the consumption so the grant row is applied.
                events.append(
                    _cevent(
                        "c.owner_grant.consumed",
                        task_id,
                        {"grant_id": owner_grant_id, "attempt_id": attempt_id},
                        [extra_changes[-1]],
                        attempt_id=attempt_id,
                        round_id=new_round_id,
                    )
                )
            return events, extra_result

        # continuation of the same formal round
        if not isinstance(tx.get("runtime_meta", _task_state_id(task_id)), Mapping):
            raise CPolicyError("C task state is missing", reason="task_state_missing")
        existing_round_id = task_state.get("current_round_id")
        if existing_round_id:
            round_row = tx.get("runtime_meta", _round_row_id(existing_round_id))
        else:
            round_row = None
        if not isinstance(round_row, Mapping):
            raise CPolicyError("no C round to continue", reason="round_missing")
        round_row = copy.deepcopy(dict(round_row))
        if round_row.get("status") != "waiting":
            raise CPolicyError(
                "only a waiting round can issue a continuation",
                reason="round_not_waiting",
                details={"status": round_row.get("status")},
            )
        if _active_blockers({"pause_set": tx.get("runtime_meta", _pause_set_id(task_id))}):
            raise CPolicyError("active pause blockers remain", reason="pause_blocked")
        previous_attempt = tx.get("runtime_meta", _attempt_row_id(round_row.get("current_attempt_id") or ""))
        if not isinstance(previous_attempt, Mapping) or previous_attempt.get("stop_verified") is not True:
            raise CPolicyError("previous execution stop is not confirmed", reason="stop_unconfirmed")
        if _pending_impact_ids(tx, task_id):
            raise CPolicyError(
                "unknown external impacts require reconciliation before continuing",
                reason="unknown_impacts",
                details={"impacts": _pending_impact_ids(tx, task_id)},
            )
        if round_row.get("clock_status") != "trusted":
            raise CPolicyError("clock is not trusted", reason="clock_unknown")
        if int(round_row.get("remaining_ms", 0)) <= 0:
            raise CPolicyError("C round has no remaining budget", reason="budget_exhausted")
        if int(round_row.get("attempt_count", 0)) >= 1:
            if int(round_row["attempt_count"]) != len(round_row.get("attempt_ids", [])):
                raise CPolicyError("C round attempt history is inconsistent", reason="round_state_invalid")
        continuation_spec_local = dict(continuation_spec or {})
        mode = continuation_spec_local.get("mode", "auto")
        interruption_id = previous_attempt.get("revocation", {}).get("interruption_id")
        continuation_class = previous_attempt.get("revocation", {}).get("continuation_class")
        if continuation_class not in {"quota", "authorized_pause"}:
            raise CPolicyError(
                "only a real quota denial or a host-authorized pause may continue within the round",
                reason="continuation_trigger_not_allowed",
                details={"continuation_class": continuation_class},
            )
        if not interruption_id:
            raise CPolicyError("previous attempt has no interruption identity", reason="interruption_missing")
        if tx.get("runtime_meta", f"c:continuation:{interruption_id}") is not None:
            raise CPolicyError("this interruption already issued its one continuation right", reason="continuation_already_issued")
        if mode == "auto":
            used = int(round_row.get("auto_continuations_used", 0))
            if used >= int(round_row.get("max_auto_continuations", C_MAX_AUTO_CONTINUATIONS)):
                raise CPolicyError("automatic continuation limit reached", reason="auto_continuation_limit")
            last_auto_progress = round_row.get("last_auto_progress_serial")
            if used > 0 and last_auto_progress is not None and int(round_row.get("progress_serial", 0)) <= int(last_auto_progress):
                raise CPolicyError(
                    "no new verifiable progress since the last automatic continuation; manual review is required",
                    reason="no_progress_since_last_auto",
                )
            round_row["auto_continuations_used"] = used + 1
            round_row["last_auto_progress_serial"] = int(round_row.get("progress_serial", 0))
        elif mode == "manual":
            if owner_grant_id is None:
                raise CPolicyError("manual continuation requires a verified owner grant", reason="manual_grant_required")
            grant = _validate_owner_grant_in_tx(
                runtime, tx, owner_grant_id, now=now, action="manual_continuation", task_id=task_id
            )
            round_row["manual_continuations_used"] = int(round_row.get("manual_continuations_used", 0)) + 1
        else:
            raise CPolicyError("continuation mode must be auto or manual", reason="continuation_mode_invalid")
        new_seq = int(round_row.get("attempt_count", 0)) + 1
        remaining = int(round_row.get("remaining_ms", 0))
        round_row["status"] = "active"
        round_row["current_attempt_id"] = attempt_id
        round_row["attempt_ids"] = list(round_row.get("attempt_ids", [])) + [attempt_id]
        round_row["attempt_count"] = new_seq
        round_row["timer_id"] = result.get("timeout_timer_id")
        round_row["last_candidate"] = {
            "attempt_id": attempt_id,
            "candidate_id": result.get("candidate_id"),
            "candidate_generation": generation,
            "artifacts_digest": None,
        }
        round_row["updated_at"] = now
        _timing_started(round_row, now=now, mono=mono, remaining_ms=remaining)
        c_attempt = {
            "id": _attempt_row_id(attempt_id),
            "kind": _ATTEMPT_KIND,
            "attempt_id": attempt_id,
            "task_id": task_id,
            "round_id": round_row.get("round_id"),
            "project_id": task.get("project_id"),
            "policy_version": policy,
            "dispatch_seq": int(task_state.get("attempt_sequence", 0)) + 1,
            "round_dispatch_seq": new_seq,
            "continuation_seq": new_seq - 1,
            "source_interruption_id": interruption_id,
            "authority_version": 1,
            "authority_status": "active",
            "issued_at": now,
            "issued_remaining_ms": remaining,
            "remaining_ms": remaining,
            "deadline_at": now + remaining / 1000.0,
            "started_at": now,
            "revocation": None,
            "revoked_at": None,
            "stop_proof_id": None,
            "stop_verified": False,
            "stopped_at": None,
            "locked_candidate": None,
            "tools_locked": False,
            "candidate_generation": generation,
            "candidate_id": result.get("candidate_id"),
            "ticket_id": ticket.get("ticket_id"),
            "binding_id": result.get("binding_id"),
            "created_at": now,
            "updated_at": now,
        }
        continuation_row = {
            "id": f"c:continuation:{interruption_id}",
            "kind": _CONTINUATION_KIND,
            "interruption_id": interruption_id,
            "task_id": task_id,
            "round_id": round_row["round_id"],
            "attempt_id": attempt_id,
            "previous_attempt_id": previous_attempt.get("attempt_id"),
            "mode": mode,
            "status": "consumed",
            "issued_at": now,
            "issued_by_key": key,
            "owner_grant_id": owner_grant_id,
        }
        if context.get("task_row") is not None:
            task_row["c_policy_version"] = policy
            task_row["c_round_id"] = round_row["round_id"]
            task_row["c_attempt_id"] = attempt_id
        task_state["total_dispatches"] = int(task_state.get("total_dispatches", 0)) + 1
        task_state["attempt_sequence"] = int(task_state.get("attempt_sequence", 0)) + 1
        task_state["last_attempt_id"] = attempt_id
        task_state["updated_at"] = now
        extra_changes = [
            _change("runtime_meta", round_row),
            _change("runtime_meta", c_attempt),
            _change("runtime_meta", continuation_row),
            _change("runtime_meta", task_state),
            _change("tasks", task_row),
        ]
        extra_result = {
            "c_round_id": round_row["round_id"],
            "c_policy_version": policy,
            "c_attempt_id": attempt_id,
            "c_remaining_ms": remaining,
            "c_deadline_at": now + remaining / 1000.0,
            "c_round_status": "active",
            "c_continuation_id": continuation_row["id"],
            "c_continuation_mode": mode,
            "c_auto_continuations_used": round_row.get("auto_continuations_used", 0),
            "c_manual_continuations_used": round_row.get("manual_continuations_used", 0),
        }
        events = [
            _cevent(
                "c.continuation.started",
                task_id,
                {
                    "round_id": round_row["round_id"],
                    "attempt_id": attempt_id,
                    "mode": mode,
                    "interruption_id": interruption_id,
                    "remaining_ms": remaining,
                },
                extra_changes,
                attempt_id=attempt_id,
                round_id=round_row["round_id"],
            )
        ]
        if mode == "manual":
            grant = _validate_owner_grant_in_tx(
                runtime, tx, owner_grant_id, now=now, action="manual_continuation", task_id=task_id
            )
            _consume_owner_grant_in_tx(
                grant,
                now=now,
                key=key,
                task_state=task_state,
                attempt_id=attempt_id,
                round_id=round_row["round_id"],
                ticket_id=ticket.get("ticket_id"),
                extra_changes=extra_changes,
                extra_result=extra_result,
            )
            events.append(
                _cevent(
                    "c.owner_grant.consumed",
                    task_id,
                    {"grant_id": owner_grant_id, "attempt_id": attempt_id},
                    [extra_changes[-1]],
                    attempt_id=attempt_id,
                    round_id=round_row["round_id"],
                )
            )
        return events, extra_result

    return extension


def _task_start_override(runtime: Any, task_id: str) -> dict[str, Any] | None:
    """Build the view used for a post-expiry new round, before B's checks."""

    state = read_c_state(runtime, task_id)
    round_row = state.get("round")
    task = runtime.get("tasks", task_id)
    if not isinstance(task, Mapping) or not isinstance(round_row, Mapping):
        return None
    if round_row.get("status") != "expired":
        return None
    override = copy.deepcopy(dict(task))
    override["status"] = "ready"
    override["retry_at"] = None
    override["blocked_reason"] = None
    override["candidate_attempt_id"] = None
    override["candidate_id"] = None
    override["candidate_ready"] = False
    override["verifier_attempt_id"] = None
    override["pause_requested"] = False
    override["pause_requested_at"] = None
    override.pop("pause_source", None)
    override["updated_at"] = float(runtime.clock())
    return override


def start_c_round(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    thread_id: str,
    turn_id: str,
    target_session_id: str,
    writer_id: str,
    source: str = "dsh",
    invocation: Mapping[str, Any] | None = None,
    owner_grant_id: str | None = None,
    round_id: str | None = None,
    prior_round_id: str | None = None,
) -> dict[str, Any]:
    """Create a formal C round and its first Attempt via B's atomic first dispatch."""

    from .b_pilot import start_controlled_worker

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    extra_request = {
        "kind": "start_round",
        "task_id": task_id,
        "round_id": round_id,
        "owner_grant_id": owner_grant_id,
        "prior_round_id": prior_round_id,
    }
    replay_key = "b-controlled-start:c-round:" + key
    if runtime.store.has_receipt(replay_key):
        replay = start_controlled_worker(
            runtime,
            key="c-round:" + key,
            task_id=task_id,
            thread_id=thread_id,
            turn_id=turn_id,
            target_session_id=target_session_id,
            writer_id=writer_id,
            source=source,
            invocation=invocation,
            _c_internal=True,
            _task_for_start=None,
            _deadline_override=None,
            _enforce_max_attempts=False,
            _round_id=None,
            _dispatch_kind="first",
            _extension=None,
            _request_extra=extra_request,
        )
        replay["c_command_key"] = replay_key
        return copy.deepcopy(replay)
    policy = _policy(runtime.store, task_id)
    task_state = runtime.get("runtime_meta", _task_state_id(task_id))
    if not isinstance(task_state, Mapping):
        raise CPolicyError("C task state is missing", reason="task_state_missing")
    task = runtime.get("tasks", task_id)
    if not isinstance(task, Mapping):
        raise CPolicyError("unknown task", reason="task_missing")
    old_round = None
    if task_state.get("current_round_id"):
        old_round = runtime.get("runtime_meta", _round_row_id(task_state["current_round_id"]))
    override = None
    if old_round is not None:
        if old_round.get("status") != "expired":
            raise CPolicyError("a C round is already active; use continuation API", reason="round_already_active")
        if old_round.get("expiry_choice") != "continue_remaining":
            raise CPolicyError("expired round requires an explicit continue_remaining choice", reason="recovery_decision_required")
        if prior_round_id is not None and prior_round_id != old_round.get("round_id"):
            raise CPolicyError("prior round mismatch", reason="round_mismatch")
        override = _task_start_override(runtime, task_id)
    elif task_state.get("total_dispatches", 0):
        raise CPolicyError("C task dispatch history is inconsistent", reason="round_missing")
    else:
        if task.get("status") != "ready":
            raise CPolicyError("first C dispatch requires a ready task", reason="task_not_ready")

    extension = _c_start_extension(
        runtime,
        kind="start_round",
        task_id=task_id,
        round_id=round_id,
        prior_round_id=prior_round_id,
        owner_grant_id=owner_grant_id,
        continuation_spec=None,
        key=key,
    )
    result = start_controlled_worker(
        runtime,
        key="c-round:" + key,
        task_id=task_id,
        thread_id=thread_id,
        turn_id=turn_id,
        target_session_id=target_session_id,
        writer_id=writer_id,
        source=source,
        invocation=invocation,
        _c_internal=True,
        _task_for_start=override,
        _deadline_override=float(runtime.clock()) + C_ROUND_BUDGET_MS / 1000.0,
        _enforce_max_attempts=False,
        _round_id=None,
        _dispatch_kind="first",
        _extension=extension,
        _request_extra=extra_request,
    )
    result["c_command_key"] = replay_key
    return copy.deepcopy(result)


def continue_c_round(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    thread_id: str,
    turn_id: str,
    target_session_id: str,
    writer_id: str,
    source: str = "c-policy",
    invocation: Mapping[str, Any] | None = None,
    mode: str = "auto",
    owner_grant_id: str | None = None,
    _extra_extension: Any = None,
    _d_handoff_id: str | None = None,
) -> dict[str, Any]:
    """Issue and consume the one continuation right for the current interruption.

    ``_extra_extension`` is an internal same-transaction hook used by the D
    handoff domain: it runs after C's own extension with the same ``tx`` and
    ``context`` before the launch event.  Its events/result join the same
    ``Store.transact`` decision, so a failure in either side rolls both back.
    If a D handoff owns the current interruption, the in-transaction guard
    refuses a direct call; only the matching ``_d_handoff_id`` with its
    consuming extension may proceed.  Interruptions without a D handoff keep
    the original C path.
    """

    from .b_pilot import start_controlled_worker

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    if _extra_extension is not None and not callable(_extra_extension):
        raise TypeError("_extra_extension must be callable or None")
    if _d_handoff_id is not None:
        _text(_d_handoff_id, "_d_handoff_id")
        if _extra_extension is None:
            raise CPolicyError(
                "a D handoff continuation must consume its right in the same transaction",
                reason="d_handoff_required",
            )
    if mode not in {"auto", "manual"}:
        raise CPolicyError("continuation mode must be auto or manual", reason="continuation_mode_invalid")
    state = read_c_state(runtime, task_id)
    round_row = state.get("round")
    if not isinstance(round_row, Mapping):
        raise CPolicyError("no C round exists", reason="round_missing")
    extra_request = {
        "kind": "continue",
        "task_id": task_id,
        "mode": mode,
        "owner_grant_id": owner_grant_id,
        "prior_round_id": round_row.get("round_id"),
    }
    replay_key = "b-controlled-start:c-continue:" + key
    if runtime.store.has_receipt(replay_key):
        replay = start_controlled_worker(
            runtime,
            key="c-continue:" + key,
            task_id=task_id,
            thread_id=thread_id,
            turn_id=turn_id,
            target_session_id=target_session_id,
            writer_id=writer_id,
            source=source,
            invocation=invocation,
            _c_internal=True,
            _task_for_start=None,
            _deadline_override=None,
            _enforce_max_attempts=False,
            _round_id=round_row.get("round_id"),
            _dispatch_kind="continuation",
            _extension=None,
            _request_extra=extra_request,
        )
        replay["c_command_key"] = replay_key
        return copy.deepcopy(replay)
    policy = _policy(runtime.store, task_id)
    if round_row.get("status") != "waiting":
        raise CPolicyError("only a waiting round can continue", reason="round_not_waiting")
    override = copy.deepcopy(dict(runtime.get("tasks", task_id)))
    override["status"] = "ready"
    override["retry_at"] = None
    override["blocked_reason"] = None
    override["candidate_attempt_id"] = None
    override["candidate_id"] = None
    override["candidate_ready"] = False
    override["verifier_attempt_id"] = None
    override["pause_requested"] = False
    override["pause_requested_at"] = None
    override.pop("pause_source", None)
    override["updated_at"] = float(runtime.clock())
    core_extension = _c_start_extension(
        runtime,
        kind="continue",
        task_id=task_id,
        round_id=None,
        prior_round_id=round_row.get("round_id"),
        owner_grant_id=owner_grant_id,
        continuation_spec={"mode": mode},
        key=key,
    )

    def guarded_extension(tx, now, context):
        from .d_handoff import c_continue_guard

        verdict = c_continue_guard(
            tx, task_id=task_id, handoff_id=_d_handoff_id
        )
        if verdict.get("required") and not verdict.get("allowed"):
            raise CPolicyError(
                "this continuation is owned by a D handoff",
                reason=str(verdict.get("reason") or "d_handoff_required"),
                details={"handoff_id": verdict.get("handoff_id")},
            )
        if verdict.get("required") and verdict.get("allowed"):
            if getattr(_extra_extension, "_d_handoff_consumes", None) != _d_handoff_id:
                raise CPolicyError(
                    "a D handoff continuation requires its consuming extension",
                    reason="d_handoff_required",
                    details={"handoff_id": verdict.get("handoff_id")},
                )
        return core_extension(tx, now, context)

    extension = guarded_extension
    if _extra_extension is not None:
        base_extension = extension

        def extension(tx, now, context):
            events, extra_result = base_extension(tx, now, context)
            if isinstance(extra_result, Mapping):
                context["result"].update(extra_result)
            more = _extra_extension(tx, now, context)
            if not isinstance(more, (tuple, list)) or len(more) != 2:
                raise TypeError(
                    "_extra_extension must return (events, result)"
                )
            more_events, more_result = more
            if more_events:
                if not isinstance(more_events, list):
                    raise TypeError("_extra_extension events must be a list")
                events = list(events) + list(more_events)
            if more_result:
                if not isinstance(more_result, Mapping):
                    raise TypeError("_extra_extension result must be a mapping")
                merged = dict(extra_result or {})
                merged.update(more_result)
                extra_result = merged
            if _d_handoff_id is not None:
                from .d_handoff import c_continue_consumption_recorded

                if not c_continue_consumption_recorded(events, _d_handoff_id):
                    raise CPolicyError(
                        "the D continuation did not persist its single-use consumption",
                        reason="d_handoff_consumption_missing",
                    )
                consumed = (
                    isinstance(extra_result, Mapping)
                    and extra_result.get("d_handoff_id") == _d_handoff_id
                    and extra_result.get("d_handoff_status") == "continued"
                )
                if not consumed:
                    raise CPolicyError(
                        "the D continuation result is missing its consumption record",
                        reason="d_handoff_consumption_missing",
                    )
            return events, extra_result

    result = start_controlled_worker(
        runtime,
        key="c-continue:" + key,
        task_id=task_id,
        thread_id=thread_id,
        turn_id=turn_id,
        target_session_id=target_session_id,
        writer_id=writer_id,
        source=source,
        invocation=invocation,
        _c_internal=True,
        _task_for_start=override,
        _deadline_override=float(runtime.clock()) + float(round_row.get("remaining_ms", 0)) / 1000.0,
        _enforce_max_attempts=False,
        _round_id=round_row.get("round_id"),
        _dispatch_kind="continuation",
        _auto_quota_resume=mode == "auto",
        _extension=extension,
        _request_extra=extra_request,
    )
    result["c_command_key"] = replay_key
    return copy.deepcopy(result)


def retry_c_round_after_failure(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    thread_id: str,
    turn_id: str,
    target_session_id: str,
    writer_id: str,
    source: str = "c-policy",
    invocation: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Start one new regular round after an ordinary C worker failure.

    The failed attempt must already have a verified stop proof and all pause
    blockers must be cleared.  This consumes one new regular round against
    ``max_attempts`` and grants a fresh 7,200,000 ms budget; quota and
    host-authorized pauses must instead use ``continue_c_round`` so they can
    only share the original round's remaining balance.
    """

    from .b_pilot import start_controlled_worker

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    state = read_c_state(runtime, task_id)
    round_row = state.get("round")
    if not isinstance(round_row, Mapping):
        raise CPolicyError("no C round exists", reason="round_missing")
    if round_row.get("status") != "waiting":
        raise CPolicyError("only a waiting round can be retried", reason="round_not_waiting")
    extra_request = {
        "kind": "retry_round",
        "task_id": task_id,
        "prior_round_id": round_row.get("round_id"),
    }
    replay_key = "b-controlled-start:c-retry:" + key
    if runtime.store.has_receipt(replay_key):
        replay = start_controlled_worker(
            runtime,
            key="c-retry:" + key,
            task_id=task_id,
            thread_id=thread_id,
            turn_id=turn_id,
            target_session_id=target_session_id,
            writer_id=writer_id,
            source=source,
            invocation=invocation,
            _c_internal=True,
            _task_for_start=None,
            _deadline_override=None,
            _enforce_max_attempts=False,
            _round_id=None,
            _dispatch_kind="retry",
            _extension=None,
            _request_extra=extra_request,
        )
        replay["c_command_key"] = replay_key
        return copy.deepcopy(replay)
    task = runtime.get("tasks", task_id)
    if not isinstance(task, Mapping):
        raise CPolicyError("unknown task", reason="task_missing")
    task_state = runtime.get("runtime_meta", _task_state_id(task_id))
    if not isinstance(task_state, Mapping):
        raise CPolicyError("C task state is missing", reason="task_state_missing")
    max_attempts = int(task.get("spec", {}).get("max_attempts", 1))
    if int(task_state.get("regular_rounds_started", 0)) >= max_attempts:
        raise CPolicyError(
            "worker attempt count is exhausted; owner authorization is required",
            reason="counts_exhausted",
        )
    override = copy.deepcopy(dict(task))
    override["status"] = "ready"
    override["retry_at"] = None
    override["blocked_reason"] = None
    override["candidate_attempt_id"] = None
    override["candidate_id"] = None
    override["candidate_ready"] = False
    override["verifier_attempt_id"] = None
    override["pause_requested"] = False
    override["pause_requested_at"] = None
    override.pop("pause_source", None)
    override["updated_at"] = float(runtime.clock())
    extension = _c_start_extension(
        runtime,
        kind="retry_round",
        task_id=task_id,
        round_id=None,
        prior_round_id=round_row.get("round_id"),
        owner_grant_id=None,
        continuation_spec=None,
        key=key,
    )
    result = start_controlled_worker(
        runtime,
        key="c-retry:" + key,
        task_id=task_id,
        thread_id=thread_id,
        turn_id=turn_id,
        target_session_id=target_session_id,
        writer_id=writer_id,
        source=source,
        invocation=invocation,
        _c_internal=True,
        _task_for_start=override,
        _deadline_override=float(runtime.clock()) + C_ROUND_BUDGET_MS / 1000.0,
        _enforce_max_attempts=False,
        _round_id=None,
        _dispatch_kind="retry",
        _extension=extension,
        _request_extra=extra_request,
    )
    result["c_command_key"] = replay_key
    return copy.deepcopy(result)


# ---------------------------------------------------------------------------
# Candidate lock, stop proof, progress and unknown impacts
# ---------------------------------------------------------------------------


def _workspace_root(runtime: Any) -> Path:
    raw = getattr(runtime, "workspace", None)
    if raw is None:
        raise CPolicyError("runtime workspace is missing", reason="workspace_missing")
    try:
        root = Path(os.fspath(raw)).resolve(strict=True)
    except (OSError, TypeError, ValueError) as exc:
        raise CPolicyError("runtime workspace is not accessible", reason="workspace_missing") from exc
    if not root.is_dir():
        raise CPolicyError("runtime workspace is not a directory", reason="workspace_missing")
    return root


def _sha256_workspace_file(root: Path, raw_path: Any) -> str:
    """Read one regular, non-link file confined to the workspace and hash bytes."""

    if not isinstance(raw_path, str) or not raw_path.strip():
        raise CPolicyError("artifact path is missing", reason="artifact_path_missing")
    original = Path(raw_path)
    if original.is_absolute() or getattr(original, "drive", ""):
        raise CPolicyError(
            "artifact path must stay inside the workspace",
            reason="artifact_path_escape",
        )
    parts = [part for part in original.parts if part not in ("", ".")]
    if not parts or any(part == ".." for part in parts):
        raise CPolicyError(
            "artifact path escapes the workspace",
            reason="artifact_path_escape",
        )
    current = root
    file_stat = None
    for index, part in enumerate(parts):
        current = current / part
        try:
            file_stat = os.lstat(current)
        except FileNotFoundError as exc:
            raise CPolicyError(
                f"artifact file is missing: {raw_path}",
                reason="artifact_missing",
            ) from exc
        except OSError as exc:
            raise CPolicyError(
                f"artifact file cannot be inspected: {raw_path}",
                reason="artifact_read_failed",
            ) from exc
        reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
        is_junction = getattr(current, "is_junction", None)
        if (
            stat.S_ISLNK(file_stat.st_mode)
            or current.is_symlink()
            or (callable(is_junction) and is_junction())
            or (reparse and getattr(file_stat, "st_file_attributes", 0) & reparse)
        ):
            raise CPolicyError(
                f"artifact path contains a link: {raw_path}",
                reason="artifact_path_link",
            )
        if index < len(parts) - 1 and not stat.S_ISDIR(file_stat.st_mode):
            raise CPolicyError(
                f"artifact path component is not a directory: {raw_path}",
                reason="artifact_path_invalid",
            )
    assert file_stat is not None
    if not stat.S_ISREG(file_stat.st_mode):
        raise CPolicyError(
            f"artifact path is not a regular file: {raw_path}",
            reason="artifact_not_file",
        )
    try:
        resolved = current.resolve(strict=True)
        if os.path.commonpath([str(root), str(resolved)]) != str(root):
            raise CPolicyError(
                "artifact path escapes the workspace",
                reason="artifact_path_escape",
            )
        hasher = hashlib.sha256()
        with open(current, "rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                hasher.update(chunk)
    except CPolicyError:
        raise
    except (OSError, ValueError) as exc:
        raise CPolicyError(
            f"artifact file cannot be read: {raw_path}",
            reason="artifact_read_failed",
        ) from exc
    return hasher.hexdigest()


def _verify_candidate_files(runtime: Any, artifacts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    root = _workspace_root(runtime)
    verified: list[dict[str, Any]] = []
    for index, item in enumerate(artifacts):
        if not isinstance(item, Mapping):
            raise CPolicyError("normalized artifact must be an object", reason="artifact_invalid")
        claimed = item.get("sha256")
        if (
            not isinstance(claimed, str)
            or len(claimed) != 64
            or any(ch not in "0123456789abcdefABCDEF" for ch in claimed)
        ):
            raise CPolicyError(
                f"artifact {index} has an invalid sha256 digest",
                reason="artifact_digest_invalid",
            )
        actual = _sha256_workspace_file(root, item.get("path"))
        if actual != claimed.lower():
            raise CPolicyError(
                f"artifact {index} bytes do not match the claimed sha256",
                reason="artifact_digest_mismatch",
                details={"path": item.get("path"), "claimed": claimed, "actual": actual},
            )
        verified.append(copy.deepcopy(dict(item)))
    return verified


def record_c_candidate(
    runtime: Any,
    *,
    key: str,
    attempt_id: str,
    artifacts: Any,
) -> dict[str, Any]:
    """Lock candidate content+digest, revoke tools, and keep the timer running."""

    key = _text(key, "key")
    attempt_id = _text(attempt_id, "attempt_id")
    normalized = _normalize_artifacts(artifacts)
    artifacts_digest = _digest(normalized)
    request = {
        "op": "c_record_candidate",
        "attempt_id": attempt_id,
        "artifacts": normalized,
        "artifacts_digest": artifacts_digest,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        mono = _monotonic_now(runtime)
        attempt = tx.get("runtime_meta", _attempt_row_id(attempt_id))
        if not isinstance(attempt, Mapping):
            raise CPolicyError("unknown C attempt", reason="attempt_missing")
        task_id = attempt.get("task_id")
        state = _load_state(tx, task_id)
        if state.get("c_attempt", {}).get("attempt_id") != attempt_id:
            raise CPolicyError("C attempt is not current", reason="attempt_superseded")
        if state["round"].get("status") == "expired":
            return [], {
                "locked": False,
                "outcome": "expired",
                "remaining_ms": 0,
                "attempt_id": attempt_id,
            }
        if state["round"].get("status") != "active":
            raise CPolicyError("C round is not active", reason="round_not_active")
        time_info = _advance_time_state(runtime, state, key=key, now=now, mono=mono)
        if time_info.get("expired"):
            event = _cevent(
                "c.round.expired",
                task_id,
                {"reason": "deadline", "expired_at": now},
                _state_changes(state),
                attempt_id=attempt_id,
                round_id=state["round"].get("round_id"),
            )
            return [event], {
                "locked": False,
                "outcome": "expired",
                "remaining_ms": 0,
                "attempt_id": attempt_id,
            }
        if time_info.get("clock_unknown"):
            raise CPolicyError("clock is not trusted", reason="clock_unknown")
        attempt = state["c_attempt"]
        from .e_review import assert_e_tool_authority_in_reader

        assert_e_tool_authority_in_reader(
            tx, str(task_id), "record_c_candidate", attempt_id=attempt_id
        )
        if attempt.get("locked_candidate"):
            raise CPolicyError("candidate is already locked for this attempt", reason="candidate_already_locked")
        if attempt.get("authority_status") != "active":
            raise CPolicyError("execution authority is already revoked", reason="authority_revoked")
        if int(state["round"].get("remaining_ms", 0)) <= 0:
            raise CPolicyError("no remaining C budget", reason="budget_exhausted")
        candidate_id = state["task"].get("candidate_id") or state["candidate"].get("id")
        candidate = state.get("candidate")
        if not isinstance(candidate, dict) or candidate.get("origin_activity_attempt_id") != attempt_id:
            raise CPolicyError("current candidate is missing or has another origin", reason="candidate_missing")
        verified_artifacts = _verify_candidate_files(runtime, normalized)
        if not verified_artifacts:
            raise CPolicyError(
                "C candidate requires at least one workspace file artifact",
                reason="candidate_artifacts_missing",
            )
        verified_digest = _digest(verified_artifacts)
        candidate["status"] = "locked"
        candidate["artifacts"] = copy.deepcopy(verified_artifacts)
        candidate["artifact_refs"] = copy.deepcopy(verified_artifacts)
        candidate["artifacts_digest"] = verified_digest
        candidate["updated_at"] = now
        candidate["c_locked_at"] = now
        candidate["c_locked_digest"] = verified_digest
        locked = {
            "candidate_id": candidate_id or candidate.get("id"),
            "artifacts": copy.deepcopy(verified_artifacts),
            "artifact_refs": copy.deepcopy(verified_artifacts),
            "artifacts_digest": verified_digest,
            "recorded_at": now,
            "recorded_by_key": key,
        }
        attempt["locked_candidate"] = copy.deepcopy(locked)
        attempt["tools_locked"] = True
        attempt["updated_at"] = now
        round_row = state["round"]
        round_row["last_candidate"] = {
            "attempt_id": attempt_id,
            "candidate_id": locked["candidate_id"],
            "candidate_generation": attempt.get("candidate_generation"),
            "artifacts_digest": verified_digest,
            "locked_at": now,
        }
        round_row["updated_at"] = now
        _add_progress_state(
            state,
            kind="artifact_digest",
            digest=verified_digest,
            source_event_id=key,
            now=now,
        )
        revocation = _revoke_attempt_state(
            state,
            key=key,
            now=now,
            reason="candidate_locked",
            source="candidate",
            source_event_id=key,
            continuation_class="candidate",
        )
        event = _cevent(
            "c.candidate.locked",
            task_id,
            {
                "candidate_id": candidate_id,
                "artifacts_digest": verified_digest,
                "authority_version": attempt.get("authority_version"),
                "remaining_ms": round_row.get("remaining_ms"),
            },
            _state_changes(state),
            attempt_id=attempt_id,
            round_id=round_row.get("round_id"),
        )
        return [event], {
            "locked": True,
            "outcome": "locked",
            "task_id": task_id,
            "attempt_id": attempt_id,
            "candidate_id": locked["candidate_id"],
            "artifacts_digest": verified_digest,
            "remaining_ms": round_row.get("remaining_ms"),
            "authority_version": attempt.get("authority_version"),
            "interruption_id": revocation.get("interruption_id") if isinstance(revocation, Mapping) else None,
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def revoke_c_attempt(
    runtime: Any,
    *,
    key: str,
    attempt_id: str,
    reason: str,
    source: str = "worker",
    source_event_id: str | None = None,
) -> dict[str, Any]:
    """Revoke one active C Attempt without pretending it has stopped."""

    key = _text(key, "key")
    attempt_id = _text(attempt_id, "attempt_id")
    reason = _text(reason, "reason")
    request = {
        "op": "c_revoke_attempt",
        "attempt_id": attempt_id,
        "reason": reason,
        "source": source,
        "source_event_id": source_event_id,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        mono = _monotonic_now(runtime)
        attempt_row = tx.get("runtime_meta", _attempt_row_id(attempt_id))
        if not isinstance(attempt_row, Mapping):
            raise CPolicyError("unknown C attempt", reason="attempt_missing")
        state = _load_state(tx, attempt_row.get("task_id"))
        if not isinstance(state.get("round"), dict):
            raise CPolicyError("no C round exists", reason="round_missing")
        if state.get("c_attempt", {}).get("attempt_id") != attempt_id:
            raise CPolicyError("C attempt is not current", reason="attempt_superseded")
        if state["round"].get("status") in {"expired", "ended", "held"}:
            return [], {
                "attempt_id": attempt_id,
                "outcome": "already_sealed",
                "revoked": False,
                "remaining_ms": state["round"].get("remaining_ms", 0),
            }
        time_info = _advance_time_state(runtime, state, key=key, now=now, mono=mono)
        if time_info.get("expired"):
            event = _cevent(
                "c.round.expired",
                state["task_id"],
                {"reason": "deadline", "expired_at": now},
                _state_changes(state),
                attempt_id=attempt_id,
                round_id=state["round"].get("round_id"),
            )
            return [event], {
                "attempt_id": attempt_id,
                "outcome": "expired",
                "revoked": False,
                "remaining_ms": 0,
                "round_status": "expired",
            }
        if time_info.get("clock_unknown"):
            event = _cevent(
                "c.clock.unverified",
                state["task_id"],
                {"reason": "clock_rollback"},
                _state_changes(state),
                attempt_id=attempt_id,
                round_id=state["round"].get("round_id"),
            )
            return [event], {
                "attempt_id": attempt_id,
                "outcome": "clock_unknown",
                "revoked": False,
                "remaining_ms": state["round"].get("remaining_ms", 0),
                "round_status": state["round"].get("status"),
            }
        attempt = state["c_attempt"]
        fresh = False
        if attempt.get("authority_status") == "active":
            _revoke_attempt_state(
                state,
                key=key,
                now=now,
                reason=reason,
                source=source,
                source_event_id=source_event_id,
                continuation_class="blocked",
            )
            fresh = True
        attempt["updated_at"] = now
        event = _cevent(
            "c.attempt.authority_revoked" if fresh else "c.attempt.revoke_replayed",
            state["task_id"],
            {
                "attempt_id": attempt_id,
                "reason": reason,
                "fresh": fresh,
                "authority_version": attempt.get("authority_version"),
                "remaining_ms": state["round"].get("remaining_ms", 0),
            },
            _state_changes(state),
            attempt_id=attempt_id,
            round_id=state["round"].get("round_id"),
        )
        return [event], {
            "attempt_id": attempt_id,
            "outcome": "revoked" if fresh else "already_revoked",
            "revoked": fresh,
            "authority_version": attempt.get("authority_version"),
            "revocation": copy.deepcopy(attempt.get("revocation")),
            "remaining_ms": state["round"].get("remaining_ms", 0),
            "round_status": state["round"].get("status"),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def _validate_stop_proof(
    proof: Any,
    *,
    attempt: Mapping[str, Any],
    instance: Mapping[str, Any],
    now: float,
) -> dict[str, Any]:
    if not isinstance(proof, Mapping):
        raise CPolicyError("stop proof must be a mapping", reason="stop_proof_invalid")
    clean = _canonical(dict(proof))
    if clean.get("instance_id") != instance.get("instance_id"):
        raise CPolicyError("stop proof instance does not match", reason="stop_proof_instance_mismatch")
    if clean.get("attempt_id") != attempt.get("attempt_id"):
        raise CPolicyError("stop proof attempt does not match", reason="stop_proof_attempt_mismatch")
    if clean.get("task_id") not in (None, attempt.get("task_id")):
        raise CPolicyError("stop proof task does not match", reason="stop_proof_task_mismatch")
    version = clean.get("authority_version")
    if isinstance(version, bool) or not isinstance(version, int) or version != attempt.get("authority_version"):
        raise CPolicyError("stop proof authority version is stale", reason="stop_proof_version_mismatch")
    revocation = attempt.get("revocation")
    if not isinstance(revocation, Mapping):
        raise CPolicyError("stop proof requires a recorded revocation", reason="stop_proof_without_revocation")
    revoked_at = _finite(clean.get("revoked_at"), "revoked_at")
    if abs(revoked_at - float(revocation.get("revoked_at", -1))) > 1e-3:
        raise CPolicyError("stop proof revocation time does not match", reason="stop_proof_revocation_mismatch")
    tree = clean.get("process_tree")
    if not isinstance(tree, Mapping):
        raise CPolicyError("stop proof requires process_tree disposition", reason="stop_proof_tree_missing")
    if tree.get("stopped") is not True:
        raise CPolicyError("process tree is not proven stopped", reason="process_tree_not_stopped")
    active = tree.get("active_processes")
    if isinstance(active, bool) or not isinstance(active, int) or active != 0:
        raise CPolicyError("process tree still has active processes", reason="process_tree_active")
    if not isinstance(tree.get("receipt_id"), str) or not tree["receipt_id"].strip():
        raise CPolicyError("process tree stop has no executor receipt", reason="process_tree_receipt_missing")
    if "in_flight_requests" not in clean or not isinstance(clean.get("in_flight_requests"), list):
        raise CPolicyError("stop proof requires an in-flight request inventory", reason="in_flight_requests_missing")
    executor_receipt = clean.get("executor_receipt_id")
    if not (isinstance(executor_receipt, str) and executor_receipt.strip()):
        mapping_receipt = clean.get("executor_receipt")
        if not (
            isinstance(mapping_receipt, Mapping)
            and isinstance(mapping_receipt.get("receipt_id"), str)
            and mapping_receipt["receipt_id"].strip()
        ):
            raise CPolicyError("stop proof requires an executor receipt", reason="executor_receipt_missing")
    if clean.get("checkpoint_valid") is not True:
        raise CPolicyError("stop proof requires a valid checkpoint", reason="checkpoint_invalid")
    if not isinstance(clean.get("checkpoint_digest"), str) or not clean["checkpoint_digest"].strip():
        raise CPolicyError("stop proof checkpoint digest is missing", reason="checkpoint_digest_missing")
    _finite(clean.get("observed_at"), "observed_at")
    locked = attempt.get("locked_candidate")
    if isinstance(locked, Mapping):
        if clean.get("candidate_digest") != locked.get("artifacts_digest"):
            raise CPolicyError(
                "stop proof candidate digest does not match locked content",
                reason="stop_proof_candidate_digest_mismatch",
            )
    return clean


def _add_in_flight_impacts(
    tx: Any,
    *,
    state: dict[str, Any],
    in_flight: list[Any],
    now: float,
    proof_id: str,
    extra_changes: list[dict[str, Any]],
) -> None:
    for index, item in enumerate(in_flight):
        if isinstance(item, Mapping):
            item_id = item.get("id") or item.get("request_id") or _make_id("creq", state["task_id"], proof_id, index)
            status = item.get("status", "unknown")
            summary = item.get("summary")
            digest = item.get("digest")
        else:
            item_id = str(item)
            status = "unknown"
            summary = None
            digest = None
        if not isinstance(item_id, str) or not item_id.strip():
            item_id = _make_id("creq", state["task_id"], proof_id, index)
        if status in {"effective", "ineffective", "resolved"}:
            continue
        row_id = _impact_row_id(item_id)
        if tx.get("runtime_meta", row_id) is not None:
            continue
        row = {
            "id": row_id,
            "kind": _IMPACT_KIND,
            "impact_id": item_id,
            "task_id": state["task_id"],
            "attempt_id": state.get("c_attempt", {}).get("attempt_id") if state.get("c_attempt") else None,
            "round_id": state.get("round", {}).get("round_id") if state.get("round") else None,
            "status": "unknown",
            "source": "stop_proof_in_flight",
            "summary": summary,
            "digest": digest,
            "proof_id": proof_id,
            "recorded_at": now,
        }
        extra_changes.append(_change("runtime_meta", row))


def _close_c_run_exposures(
    tx: Any, *, attempt_id: str, now: float, proof_id: str
) -> list[dict[str, Any]]:
    """Close only the B run-level exposure once the whole tree is proven stopped.

    Arbitrary tool exposure rows are left untouched: their unresolved external
    effects must still go through reconciliation.  B's single ``codex-turn``
    exposure is the run envelope; its in-flight inventory has already been
    copied into C impact rows by the caller.
    """

    changes: list[dict[str, Any]] = []
    for exposure in tx.items("side_effect_exposures"):
        if exposure.get("attempt_id") != attempt_id:
            continue
        if not str(exposure.get("exposure_key", "")).startswith("codex-turn:"):
            continue
        if exposure.get("closed") is True or exposure.get("status") == "closed":
            continue
        updated = copy.deepcopy(dict(exposure))
        evidence = list(updated.get("evidence") or [])
        evidence.append(
            {
                "attempt_id": attempt_id,
                "outcome": "unknown",
                "resolution": "c_stop_proof_contained",
                "stop_proof_id": proof_id,
                "recorded_at": now,
                "data": {"stop_proof_id": proof_id, "contained": True},
            }
        )
        updated.update(
            {
                "status": "closed",
                "closed": True,
                "open": False,
                "resolved": True,
                "reconciled": True,
                "closed_at": updated.get("closed_at") or now,
                "resolution": "c_stop_proof_contained",
                "reconciliation_required": False,
                "last_receipt_at": now,
                "updated_at": now,
                "evidence": evidence,
                "evidence_count": int(updated.get("evidence_count", 0)) + 1,
                "c_stop_proof_id": proof_id,
            }
        )
        changes.append(_change("side_effect_exposures", updated))
    return changes


def record_c_stop_proof(
    runtime: Any,
    *,
    key: str,
    attempt_id: str,
    proof: Mapping[str, Any],
) -> dict[str, Any]:
    """Validate real stop evidence and only then freeze/admit the candidate."""

    key = _text(key, "key")
    attempt_id = _text(attempt_id, "attempt_id")
    request = {
        "op": "c_record_stop_proof",
        "attempt_id": attempt_id,
        "proof": _canonical(dict(proof)) if isinstance(proof, Mapping) else None,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        mono = _monotonic_now(runtime)
        attempt_row = tx.get("runtime_meta", _attempt_row_id(attempt_id))
        if not isinstance(attempt_row, Mapping):
            raise CPolicyError("unknown C attempt", reason="attempt_missing")
        task_id = attempt_row.get("task_id")
        state = _load_state(tx, task_id)
        from .e_review import e_authority_gate

        e_gate = e_authority_gate(tx, str(task_id), attempt_id=attempt_id)
        instance = tx.get("runtime_meta", "ledger_instance")
        if not isinstance(instance, Mapping):
            raise CPolicyError("B ledger instance is required", reason="ledger_instance_missing")
        existing = tx.get("runtime_meta", _stop_row_id(attempt_id))
        if isinstance(existing, Mapping):
            return [], copy.deepcopy(dict(existing.get("result") or existing))
        clean = _validate_stop_proof(proof, attempt=state["c_attempt"], instance=instance, now=now)
        stop_attestation = _call_c_verifier(
            runtime,
            "_c_stop_verifier",
            clean,
            unavailable_reason="stop_verifier_unavailable",
            rejected_reason="stop_proof_not_verified",
        )
        if stop_attestation.get("proof_digest") != _digest(clean):
            raise CPolicyError(
                "trusted stop verifier did not bind the exact proof",
                reason="stop_proof_verification_mismatch",
            )
        in_flight_attestation = trusted_c_in_flight_requests(runtime, attempt_id)
        if _canonical(clean.get("in_flight_requests", [])) != in_flight_attestation.get(
            "in_flight_requests"
        ):
            raise CPolicyError(
                "stop proof in-flight inventory does not match the trusted executor",
                reason="in_flight_requests_mismatch",
            )
        round_row = state["round"]
        was_expired_before = round_row.get("status") == "expired"
        time_info = _advance_time_state(runtime, state, key=key, now=now, mono=mono)
        expired_now = bool(time_info.get("expired")) or was_expired_before or round_row.get("status") == "expired"
        attempt = state["c_attempt"]
        proof_id = _make_id("cstop", attempt_id, clean.get("authority_version"))
        extra_changes: list[dict[str, Any]] = []
        _add_in_flight_impacts(
            tx,
            state=state,
            in_flight=list(in_flight_attestation.get("in_flight_requests", [])),
            now=now,
            proof_id=proof_id,
            extra_changes=extra_changes,
        )
        attempt["stop_proof_id"] = proof_id
        attempt["stop_verified"] = True
        attempt["stopped_at"] = now
        attempt["updated_at"] = now
        _touch_blockers_stopped(state, proof_id=proof_id, now=now)
        _cancel_attempt_timers(state, now)
        exposure_changes = _close_c_run_exposures(
            tx, attempt_id=attempt_id, now=now, proof_id=proof_id
        )
        admitted = False
        outcome = "expired" if expired_now else "waiting"
        e_allowed = bool(e_gate.get("allowed"))
        if not expired_now:
            round_row["timing"]["running"] = False
            round_row["timing"]["frozen_at"] = now
            round_row["timer_generation"] = int(round_row.get("timer_generation", 0)) + 1
            locked = attempt.get("locked_candidate")
            if isinstance(locked, Mapping) and e_allowed:
                try:
                    verified_artifacts = _verify_candidate_files(
                        runtime,
                        list(locked.get("artifacts") or locked.get("artifact_refs") or []),
                    )
                except CPolicyError as exc:
                    if exc.reason == "artifact_digest_mismatch":
                        raise CPolicyError(
                            "candidate file bytes changed after the lock",
                            reason="candidate_file_changed",
                        ) from exc
                    raise
                if _digest(verified_artifacts) != locked.get("artifacts_digest"):
                    raise CPolicyError(
                        "candidate file set changed after the lock",
                        reason="candidate_file_changed",
                    )
                if not verified_artifacts:
                    raise CPolicyError(
                        "locked C candidate has no workspace file artifact",
                        reason="candidate_artifacts_missing",
                    )
                candidate = state.get("candidate")
                if not isinstance(candidate, dict):
                    raise CPolicyError("locked candidate row is missing", reason="candidate_missing")
                if candidate.get("artifacts_digest") != locked.get("artifacts_digest"):
                    raise CPolicyError("locked candidate content changed", reason="candidate_digest_mismatch")
                candidate["status"] = "submitted"
                candidate["artifacts"] = copy.deepcopy(locked.get("artifacts", []))
                candidate["artifact_refs"] = copy.deepcopy(locked.get("artifact_refs", []))
                candidate["artifacts_digest"] = locked.get("artifacts_digest")
                candidate["submitted_at"] = now
                candidate["updated_at"] = now
                activity = state.get("activity_attempt")
                if isinstance(activity, dict):
                    activity["status"] = "succeeded"
                    activity["ended_at"] = now
                    activity["updated_at"] = now
                    activity["artifacts"] = copy.deepcopy(locked.get("artifacts", []))
                    activity["artifacts_digest"] = locked.get("artifacts_digest")
                task = state.get("task")
                if isinstance(task, dict):
                    task["status"] = "verifying"
                    task["candidate_attempt_id"] = attempt_id
                    task["candidate_id"] = locked.get("candidate_id")
                    task["candidate_ready"] = False
                    task["verifier_attempt_id"] = None
                    task["retry_at"] = None
                    task["blocked_reason"] = None
                    task["updated_at"] = now
                round_row["status"] = "verifying"
                round_row["updated_at"] = now
                admitted = True
                outcome = "verifying"
            else:
                round_row["status"] = "waiting"
                round_row["updated_at"] = now
                activity = state.get("activity_attempt")
                if isinstance(activity, dict) and activity.get("status") == "started":
                    activity["status"] = "cancelled"
                    activity["ended_at"] = now
                    activity["updated_at"] = now
                    activity["reason"] = "c_stopped"
                task = state.get("task")
                if isinstance(task, dict):
                    task["status"] = "blocked"
                    task["candidate_attempt_id"] = None
                    task["candidate_id"] = None
                    task["candidate_ready"] = False
                    task["blocked_reason"] = (
                        "c_waiting_continuation" if e_allowed else "e_authority_closed"
                    )
                    task["last_candidate_attempt_id"] = attempt_id
                    task["updated_at"] = now
                outcome = "waiting"
            if attempt.get("authority_status") not in {"expired"}:
                attempt["authority_status"] = "stopped"
            attempt["admitted"] = admitted
        result = {
            "task_id": task_id,
            "attempt_id": attempt_id,
            "accepted": True,
            "admitted": admitted,
            "outcome": outcome,
            "stop_proof_id": proof_id,
            "authority_version": attempt.get("authority_version"),
            "remaining_ms": round_row.get("remaining_ms", 0),
            "round_status": round_row.get("status"),
            "candidate_id": attempt.get("locked_candidate", {}).get("candidate_id")
            if isinstance(attempt.get("locked_candidate"), Mapping)
            else None,
            "artifacts_digest": attempt.get("locked_candidate", {}).get("artifacts_digest")
            if isinstance(attempt.get("locked_candidate"), Mapping)
            else None,
            "e_authority_blocked": bool(not expired_now and not e_allowed),
        }
        proof_row = {
            "id": _stop_row_id(attempt_id),
            "kind": _STOP_KIND,
            "attempt_id": attempt_id,
            "task_id": task_id,
            "round_id": round_row.get("round_id"),
            "proof_id": proof_id,
            "authority_version": clean.get("authority_version"),
            "revoked_at": clean.get("revoked_at"),
            "process_tree": copy.deepcopy(clean.get("process_tree")),
            "in_flight_requests": copy.deepcopy(clean.get("in_flight_requests", [])),
            "in_flight_attestation_id": in_flight_attestation.get("attestation_id"),
            "no_external_tools": bool(in_flight_attestation.get("no_external_tools")),
            "executor_receipt_id": clean.get("executor_receipt_id")
            or (clean.get("executor_receipt") or {}).get("receipt_id"),
            "checkpoint_valid": True,
            "checkpoint_digest": clean.get("checkpoint_digest"),
            "observed_at": clean.get("observed_at"),
            "recorded_at": now,
            "admitted": admitted,
            "outcome": outcome,
            "result": copy.deepcopy(result),
            "raw": copy.deepcopy(clean),
        }
        changes = (
            _state_changes(state)
            + extra_changes
            + exposure_changes
            + [_change("runtime_meta", proof_row)]
        )
        event = _cevent(
            "c.stop_proof.recorded",
            task_id,
            {
                "proof_id": proof_id,
                "admitted": admitted,
                "outcome": outcome,
                "remaining_ms": round_row.get("remaining_ms", 0),
            },
            changes,
            attempt_id=attempt_id,
            round_id=round_row.get("round_id"),
        )
        if expired_now:
            events = [event, _cevent("c.round.expired", task_id, {"reason": "deadline", "expired_at": now}, [], attempt_id=attempt_id, round_id=round_row.get("round_id"))]
        else:
            events = [event]
        return events, result

    return copy.deepcopy(runtime._transact(key, request, decide))


def record_c_progress(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    kind: str,
    digest: str,
    source_event_id: str | None = None,
    claim: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Record only host-verified progress; self-authored digests are rejected."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    kind = _text(kind, "kind")
    digest = _text(digest, "digest")
    if kind in _PROGRESS_REJECTED or kind not in _PROGRESS_KINDS:
        raise CPolicyError(
            f"progress kind {kind!r} is not verifiable progress",
            reason="invalid_progress_kind",
            details={"kind": kind},
        )
    if not isinstance(claim, Mapping):
        raise CPolicyError(
            "a trusted progress claim is required",
            reason="progress_claim_missing",
        )
    claim_doc = _canonical(dict(claim))
    request = {
        "op": "c_record_progress",
        "task_id": task_id,
        "kind": kind,
        "digest": digest,
        "source_event_id": source_event_id,
        "claim": claim_doc,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        state = _load_state(tx, task_id)
        round_row = state.get("round")
        if not isinstance(round_row, dict):
            raise CPolicyError("no C round exists", reason="round_missing")
        if round_row.get("status") in {"expired", "ended", "held"}:
            raise CPolicyError("C round is sealed", reason="round_sealed")
        verified = _call_c_verifier(
            runtime,
            "_c_progress_verifier",
            claim_doc,
            unavailable_reason="progress_verifier_unavailable",
            rejected_reason="progress_not_verified",
        )
        if (
            verified.get("task_id") != task_id
            or verified.get("kind") != kind
            or verified.get("digest") != digest
        ):
            raise CPolicyError(
                "trusted progress verification does not match the recorded progress",
                reason="progress_verification_mismatch",
            )
        added, record = _add_progress_state(
            state, kind=kind, digest=digest, source_event_id=source_event_id, now=now
        )
        round_row["updated_at"] = now
        event = _cevent(
            "c.progress.recorded",
            task_id,
            {"recorded": added, "progress": record, "progress_serial": round_row.get("progress_serial")},
            _state_changes(state) if added else [],
            round_id=round_row.get("round_id"),
        )
        return [event], {
            "task_id": task_id,
            "recorded": added,
            "already_seen": not added,
            "progress_serial": round_row.get("progress_serial", 0),
            "digest": digest,
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def record_c_impact(
    runtime: Any,
    *,
    key: str,
    attempt_id: str,
    impact_id: str,
    summary: str | None = None,
    digest: str | None = None,
) -> dict[str, Any]:
    """Register one external operation whose result is not known yet."""

    key = _text(key, "key")
    attempt_id = _text(attempt_id, "attempt_id")
    impact_id = _text(impact_id, "impact_id")
    request = {
        "op": "c_record_impact",
        "attempt_id": attempt_id,
        "impact_id": impact_id,
        "summary": summary,
        "digest": digest,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        attempt = tx.get("runtime_meta", _attempt_row_id(attempt_id))
        if not isinstance(attempt, Mapping):
            raise CPolicyError("unknown C attempt", reason="attempt_missing")
        row_id = _impact_row_id(impact_id)
        existing = tx.get("runtime_meta", row_id)
        if isinstance(existing, Mapping):
            return [], copy.deepcopy(dict(existing))
        row = {
            "id": row_id,
            "kind": _IMPACT_KIND,
            "impact_id": impact_id,
            "task_id": attempt.get("task_id"),
            "attempt_id": attempt_id,
            "round_id": attempt.get("round_id"),
            "status": "unknown",
            "source": "reported",
            "summary": summary,
            "digest": digest,
            "recorded_at": now,
        }
        event = _cevent(
            "c.impact.recorded",
            attempt.get("task_id"),
            {"impact_id": impact_id, "status": "unknown"},
            [_change("runtime_meta", row)],
            attempt_id=attempt_id,
            round_id=attempt.get("round_id"),
        )
        return [event], copy.deepcopy(row)

    return copy.deepcopy(runtime._transact(key, request, decide))


def resolve_c_impact(
    runtime: Any,
    *,
    key: str,
    impact_id: str,
    outcome: str,
    evidence_digest: str,
) -> dict[str, Any]:
    """Reconcile an impact as effective or ineffective with explicit evidence."""

    key = _text(key, "key")
    impact_id = _text(impact_id, "impact_id")
    outcome = _text(outcome, "outcome")
    evidence_digest = _text(evidence_digest, "evidence_digest")
    if outcome not in {"effective", "ineffective"}:
        raise CPolicyError("outcome must be effective or ineffective", reason="impact_outcome_invalid")
    request = {
        "op": "c_resolve_impact",
        "impact_id": impact_id,
        "outcome": outcome,
        "evidence_digest": evidence_digest,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _impact_row_id(impact_id))
        if not isinstance(row, Mapping):
            raise CPolicyError("unknown impact", reason="impact_missing")
        if row.get("status") != "unknown":
            if row.get("status") == outcome and row.get("evidence_digest") == evidence_digest:
                return [], copy.deepcopy(dict(row))
            raise CPolicyError("impact was already reconciled differently", reason="impact_already_resolved")
        updated = copy.deepcopy(dict(row))
        updated["status"] = outcome
        updated["resolved_at"] = now
        updated["evidence_digest"] = evidence_digest
        updated["resolution_by_key"] = key
        event = _cevent(
            "c.impact.reconciled",
            row.get("task_id"),
            {"impact_id": impact_id, "outcome": outcome, "evidence_digest": evidence_digest},
            [_change("runtime_meta", updated)],
            attempt_id=row.get("attempt_id"),
            round_id=row.get("round_id"),
        )
        return [event], copy.deepcopy(updated)

    return copy.deepcopy(runtime._transact(key, request, decide))


# ---------------------------------------------------------------------------
# Expiry channels and late evidence
# ---------------------------------------------------------------------------


def expired_c_options(runtime: Any, task_id: str) -> dict[str, Any]:
    """Read-only three-channel view for an expired round."""

    task_id = _text(task_id, "task_id")
    state = read_c_state(runtime, task_id)
    round_row = state.get("round") or {}
    task = runtime.get("tasks", task_id) or {}
    task_state = runtime.get("runtime_meta", _task_state_id(task_id)) or {}
    attempt = state.get("attempt") or {}
    max_attempts = int(task.get("spec", {}).get("max_attempts", 1))
    exhausted = int(task_state.get("regular_rounds_started", 0)) >= max_attempts
    stop_verified = bool(attempt.get("stop_verified"))
    impacts = state.get("pending_impacts", [])
    expired = round_row.get("status") == "expired"
    choice = round_row.get("expiry_choice")
    return {
        "task_id": task_id,
        "round_id": round_row.get("round_id"),
        "status": "expired" if expired else round_row.get("status"),
        "expiry_choice": choice,
        "counts_exhausted": exhausted,
        "count_exceptions_used": int(task_state.get("count_exceptions_used", 0)),
        "stop_verified": stop_verified,
        "pending_impacts": list(impacts),
        "candidate": copy.deepcopy(round_row.get("expired", {}).get("candidate") if isinstance(round_row.get("expired"), Mapping) else round_row.get("last_candidate")),
        "channels": {
            "review_existing": {
                "available": bool(expired),
                "requires": ["evidence_review"],
                "grants_tools": False,
            },
            "continue_remaining": {
                "available": bool(expired and stop_verified and not impacts),
                "requires": (
                    ["owner_new_round_count_exception"] if exhausted
                    else ["explicit_expiry_choice"]
                ),
                "counts_exhausted": exhausted,
                "grants_tools": False,
            },
            "end_or_hold": {
                "available": bool(expired),
                "grants_tools": False,
            },
        },
    }


def choose_c_expiry_path(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    path: str,
    final: str | None = None,
    owner_grant_id: str | None = None,
) -> dict[str, Any]:
    """Record one of the three explicit expiry choices; grants no tool authority."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    path = _text(path, "path")
    if path not in {"review_existing", "continue_remaining", "end_or_hold"}:
        raise CPolicyError("unknown expiry path", reason="expiry_path_invalid")
    request = {
        "op": "c_choose_expiry_path",
        "task_id": task_id,
        "path": path,
        "final": final,
        "owner_grant_id": owner_grant_id,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        state = _load_state(tx, task_id)
        round_row = state.get("round")
        if not isinstance(round_row, dict):
            raise CPolicyError("no C round exists", reason="round_missing")
        if round_row.get("status") != "expired":
            raise CPolicyError("round is not expired", reason="round_not_expired")
        if round_row.get("expiry_choice") is not None:
            if round_row.get("expiry_choice") == path:
                return [], {
                    "task_id": task_id,
                    "path": path,
                    "already_choice": True,
                    "round_id": round_row.get("round_id"),
                }
            raise CPolicyError("an expiry path was already chosen", reason="expiry_choice_conflict")
        if path == "continue_remaining":
            attempt = state.get("c_attempt") or {}
            if attempt.get("stop_verified") is not True:
                raise CPolicyError(
                    "old execution stop must be proven before continuing",
                    reason="stop_unconfirmed",
                )
            if _pending_impact_ids(tx, task_id):
                raise CPolicyError("unknown external impacts must be reconciled", reason="unknown_impacts")
            task_state = state["task_state"]
            max_attempts = int(state["task"].get("spec", {}).get("max_attempts", 1))
            exhausted = int(task_state.get("regular_rounds_started", 0)) >= max_attempts
            if owner_grant_id is not None:
                grant = _validate_owner_grant_in_tx(
                    runtime, tx, owner_grant_id, now=now, action="new_round", task_id=task_id
                )
                if exhausted and not grant.get("count_exception"):
                    raise CPolicyError("count exception must be explicit", reason="count_exception_required")
                if int(task_state.get("count_exceptions_used", 0)) >= 1 and grant.get("count_exception"):
                    raise CPolicyError("the one count exception was already used", reason="count_exception_exhausted")
                if not exhausted and grant.get("count_exception"):
                    raise CPolicyError("count exception is not applicable", reason="count_exception_not_applicable")
            elif exhausted:
                raise CPolicyError(
                    "counts are exhausted; a project-owner count exception is required",
                    reason="counts_exhausted",
                )
            round_row["expiry_choice"] = path
            round_row["expiry_authorization"] = owner_grant_id
            round_row["updated_at"] = now
            outcome = "continue_remaining"
        elif path == "review_existing":
            round_row["expiry_choice"] = path
            round_row["review_status"] = "pending_review"
            round_row["updated_at"] = now
            outcome = "review_existing"
        else:
            if final not in {"hold", "end"}:
                raise CPolicyError("end_or_hold requires final=hold or end", reason="expiry_final_required")
            round_row["expiry_choice"] = path
            if final == "hold":
                round_row["status"] = "held"
                round_row["held_at"] = now
                outcome = "held"
            else:
                round_row["status"] = "ended"
                round_row["ended_at"] = now
                task = state.get("task")
                if isinstance(task, dict):
                    task["status"] = "cancelled"
                    task["cancel_requested"] = True
                    task["cancel_confirmed_at"] = now
                    task["cancelled_at"] = now
                    task["updated_at"] = now
                outcome = "ended"
            round_row["updated_at"] = now
        event = _cevent(
            "c.expiry.choice_recorded",
            task_id,
            {"path": path, "outcome": outcome, "owner_grant_id": owner_grant_id},
            _state_changes(state),
            round_id=round_row.get("round_id"),
            attempt_id=state.get("c_attempt", {}).get("attempt_id") if state.get("c_attempt") else None,
        )
        return [event], {
            "task_id": task_id,
            "round_id": round_row.get("round_id"),
            "path": path,
            "outcome": outcome,
            "expiry_choice": path,
            "tools_granted": False,
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def adopt_c_expired_evidence(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    grant_id: str,
    artifacts: Any = None,
    evidence_id: str | None = None,
) -> dict[str, Any]:
    """Consume an owner evidence grant into a new candidate generation.

    The new candidate is registered in the same transaction as grant
    consumption and enters verification.  No new round, Attempt, process or
    tool authority is created.
    """

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    grant_id = _text(grant_id, "grant_id")
    normalized_preview = None
    if artifacts is not None:
        normalized_preview = _normalize_artifacts(artifacts)
    request = {
        "op": "c_adopt_expired_evidence",
        "task_id": task_id,
        "grant_id": grant_id,
        "artifacts": normalized_preview,
        "evidence_id": evidence_id,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        state = _load_state(tx, task_id)
        round_row = state.get("round")
        if not isinstance(round_row, dict):
            raise CPolicyError("no C round exists", reason="round_missing")
        if round_row.get("status") != "expired":
            raise CPolicyError("only an expired round can adopt evidence", reason="round_not_expired")
        if round_row.get("expiry_choice") != "review_existing":
            raise CPolicyError(
                "review_existing expiry channel must be chosen first",
                reason="review_choice_required",
            )
        grant = _validate_owner_grant_in_tx(
            runtime,
            tx,
            grant_id,
            now=now,
            action="adopt_evidence",
            task_id=task_id,
        )
        task = state.get("task")
        candidate = state.get("candidate")
        c_attempt = state.get("c_attempt")
        if not isinstance(task, dict) or not isinstance(candidate, dict):
            raise CPolicyError("expired evidence candidate is missing", reason="candidate_missing")
        if not isinstance(c_attempt, Mapping):
            raise CPolicyError("source Attempt is missing", reason="attempt_missing")
        source_attempt_id = c_attempt.get("attempt_id")
        attempt_row = tx.get("activity_attempts", source_attempt_id or "")
        if (
            not isinstance(attempt_row, Mapping)
            or attempt_row.get("status") not in {"succeeded", "failed", "timed_out", "cancelled"}
        ):
            raise CPolicyError("source Attempt is not closed", reason="source_attempt_still_open")
        from .e_review import assert_e_tool_authority_in_reader

        assert_e_tool_authority_in_reader(
            tx, task_id, "adopt_expired_evidence", attempt_id=source_attempt_id
        )
        if normalized_preview is not None:
            normalized = copy.deepcopy(normalized_preview)
        else:
            raw = candidate.get("artifacts")
            if not raw:
                raw = candidate.get("artifact_refs") or []
            normalized = _normalize_artifacts(raw)
        normalized = _verify_candidate_files(runtime, normalized)
        if not normalized:
            raise CPolicyError(
                "adopted C candidate requires at least one workspace file artifact",
                reason="candidate_artifacts_missing",
            )
        artifacts_digest = _digest(normalized)
        if artifacts_digest != grant.get("candidate_digest"):
            raise CPolicyError(
                "adopted artifact digest does not match the owner grant",
                reason="evidence_digest_mismatch",
            )
        origin_generation = int(attempt_row.get("candidate_generation", -1))
        current_generation = int(task.get("candidate_generation", 0))
        if origin_generation != current_generation:
            raise CPolicyError("candidate generation chain is inconsistent", reason="candidate_generation_mismatch")
        new_generation = current_generation + 1
        new_candidate_id = _make_id("cand", key, "c-adopted", task_id, new_generation)
        if tx.get("candidates", new_candidate_id) is not None:
            raise CPolicyError("adopted candidate id already exists", reason="candidate_already_exists")
        adoption_event_id = _make_id("evt", key, "c.evidence.adopted", task_id)
        new_candidate = {
            "id": new_candidate_id,
            "candidate_id": new_candidate_id,
            "task_id": task_id,
            "candidate_generation": new_generation,
            "origin_activity_attempt_id": source_attempt_id,
            "plan_version": task.get("plan_version"),
            "spec_digest": task.get("spec_digest"),
            "rule_set_version": task.get("rule_set_version"),
            "verifier_version": task.get("verifier_version"),
            "status": "submitted",
            "artifacts": copy.deepcopy(normalized),
            "artifact_refs": copy.deepcopy(normalized),
            "artifacts_digest": artifacts_digest,
            "adopted": True,
            "adopted_by_event": adoption_event_id,
            "adopted_at": now,
            "adopted_evidence_id": evidence_id,
            "created_at": now,
            "updated_at": now,
            "submitted_at": now,
        }
        task["status"] = "verifying"
        task["candidate_generation"] = new_generation
        task["candidate_attempt_id"] = source_attempt_id
        task["candidate_id"] = new_candidate_id
        task["candidate_ready"] = False
        task["verifier_attempt_id"] = None
        task["blocked_reason"] = None
        task["retry_at"] = None
        task["updated_at"] = now
        round_row["status"] = "verifying"
        round_row["review_status"] = "adopted"
        round_row["adopted_candidate"] = {
            "candidate_id": new_candidate_id,
            "candidate_generation": new_generation,
            "artifacts_digest": artifacts_digest,
            "evidence_id": evidence_id,
            "adopted_at": now,
        }
        round_row["last_candidate"] = {
            "attempt_id": source_attempt_id,
            "candidate_id": new_candidate_id,
            "candidate_generation": new_generation,
            "artifacts_digest": artifacts_digest,
        }
        round_row["updated_at"] = now
        consumed = copy.deepcopy(dict(grant))
        consumed.update(
            {
                "status": "consumed",
                "consumed_at": now,
                "consumed_by_key": key,
                "consumed_round_id": round_row.get("round_id"),
                "consumed_attempt_id": source_attempt_id,
                "pending_dispatch_id": None,
                "consumption_kind": "adopt_evidence",
            }
        )
        changes = _state_changes(state) + [
            _change("candidates", new_candidate),
            _change("runtime_meta", consumed),
        ]
        event = _cevent(
            "c.evidence.adopted",
            task_id,
            {
                "candidate_id": new_candidate_id,
                "candidate_generation": new_generation,
                "artifacts_digest": artifacts_digest,
                "source_attempt_id": source_attempt_id,
                "grant_id": grant_id,
                "requires_verification": True,
                "tool_authority": False,
            },
            changes,
            attempt_id=source_attempt_id,
            round_id=round_row.get("round_id"),
        )
        return [event], {
            "task_id": task_id,
            "round_id": round_row.get("round_id"),
            "candidate_id": new_candidate_id,
            "candidate_generation": new_generation,
            "artifacts_digest": artifacts_digest,
            "status": "verifying",
            "task_status": "verifying",
            "requires_verification": True,
            "tool_authority": False,
            "grant_id": grant_id,
            "source_attempt_id": source_attempt_id,
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def record_late_evidence(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    attempt_id: str,
    obtained_at: float,
    source_version: str,
    environment: str,
    digest: str,
    test_scope: str,
    dependencies_digest: str | None = None,
    summary: str | None = None,
) -> dict[str, Any]:
    """Store a late report in its own evidence area; never revives an old Attempt."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    attempt_id = _text(attempt_id, "attempt_id")
    obtained_at = _finite(obtained_at, "obtained_at")
    source_version = _text(source_version, "source_version")
    environment = _text(environment, "environment")
    digest = _text(digest, "digest")
    test_scope = _text(test_scope, "test_scope")
    request = {
        "op": "c_record_late_evidence",
        "task_id": task_id,
        "attempt_id": attempt_id,
        "obtained_at": obtained_at,
        "source_version": source_version,
        "environment": environment,
        "digest": digest,
        "test_scope": test_scope,
        "dependencies_digest": dependencies_digest,
        "summary": summary,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        attempt = tx.get("activity_attempts", attempt_id)
        if not isinstance(attempt, Mapping) or attempt.get("task_id") != task_id:
            raise CPolicyError("unknown source attempt", reason="attempt_missing")
        if attempt.get("status") not in {"succeeded", "failed", "timed_out", "cancelled"}:
            raise CPolicyError("source attempt is not closed", reason="source_attempt_still_open")
        evidence_id = _make_id("clate", task_id, attempt_id, key)
        row = {
            "id": _late_row_id(evidence_id),
            "kind": _LATE_EVIDENCE_KIND,
            "evidence_id": evidence_id,
            "task_id": task_id,
            "source_attempt_id": attempt_id,
            "obtained_at": obtained_at,
            "recorded_at": now,
            "source_version": source_version,
            "environment": environment,
            "digest": digest,
            "test_scope": test_scope,
            "dependencies_digest": dependencies_digest,
            "summary": summary,
            "status": "late_evidence",
        }
        event = _cevent(
            "c.late_evidence.recorded",
            task_id,
            {
                "evidence_id": evidence_id,
                "source_attempt_id": attempt_id,
                "obtained_at": obtained_at,
                "digest": digest,
            },
            [_change("runtime_meta", row)],
            attempt_id=attempt_id,
        )
        return [event], copy.deepcopy(row)

    return copy.deepcopy(runtime._transact(key, request, decide))


def classify_late_evidence(
    runtime: Any,
    evidence_id: str,
    *,
    current_source_version: str | None = None,
    current_environment: str | None = None,
    current_dependencies_digest: str | None = None,
    current_digest: str | None = None,
) -> dict[str, Any]:
    """Classify a late report into review, retest or reconciliation only."""

    row = runtime.get("runtime_meta", _late_row_id(_text(evidence_id, "evidence_id")))
    if not isinstance(row, Mapping):
        raise CPolicyError("unknown late evidence", reason="late_evidence_missing")
    task_id = row.get("task_id")
    pending = _pending_impact_ids(runtime.store, task_id)
    source_attempt = row.get("source_attempt_id")
    related_impacts = [
        impact_id
        for impact_id in pending
        if (runtime.get("runtime_meta", impact_id) or {}).get("attempt_id") == source_attempt
        or impact_id.startswith("effect:")
    ]
    if related_impacts:
        return {
            "evidence_id": evidence_id,
            "decision": "reconcile",
            "reason": "unknown_external_impact",
            "pending_impacts": related_impacts,
            "auto_accepted": False,
        }
    changed: list[str] = []
    if current_source_version is not None and current_source_version != row.get("source_version"):
        changed.append("source_version")
    if current_environment is not None and current_environment != row.get("environment"):
        changed.append("environment")
    if (
        current_dependencies_digest is not None
        and row.get("dependencies_digest") is not None
        and current_dependencies_digest != row.get("dependencies_digest")
    ):
        changed.append("dependencies_digest")
    if current_digest is not None and current_digest != row.get("digest"):
        changed.append("digest")
    if changed:
        return {
            "evidence_id": evidence_id,
            "decision": "retest",
            "reason": "current_context_changed",
            "changed": changed,
            "retest_items": list(changed),
            "auto_accepted": False,
        }
    return {
        "evidence_id": evidence_id,
        "decision": "review",
        "reason": "reusable_for_manual_review",
        "auto_accepted": False,
    }


# ---------------------------------------------------------------------------
# Project-owner single-use grant
# ---------------------------------------------------------------------------


def _candidate_binding(tx: Any, task: Mapping[str, Any], round_row: Mapping[str, Any] | None) -> dict[str, Any]:
    candidate_id = task.get("candidate_id")
    if not candidate_id and isinstance(round_row, Mapping):
        last = round_row.get("last_candidate")
        if isinstance(last, Mapping):
            candidate_id = last.get("candidate_id")
    candidate = tx.get("candidates", candidate_id) if candidate_id else None
    if isinstance(candidate, Mapping):
        return {
            "candidate_id": candidate.get("id") or candidate.get("candidate_id"),
            "candidate_generation": candidate.get("candidate_generation"),
            "candidate_digest": candidate.get("artifacts_digest"),
        }
    if isinstance(round_row, Mapping) and isinstance(round_row.get("last_candidate"), Mapping):
        last = round_row["last_candidate"]
        return {
            "candidate_id": last.get("candidate_id"),
            "candidate_generation": last.get("candidate_generation"),
            "candidate_digest": last.get("artifacts_digest"),
        }
    return {
        "candidate_id": None,
        "candidate_generation": task.get("candidate_generation"),
        "candidate_digest": None,
    }


def _snapshot_task_binding(
    tx: Any,
    task: Mapping[str, Any],
    round_row: Mapping[str, Any] | None,
    instance: Mapping[str, Any],
) -> dict[str, Any]:
    spec = task.get("spec") if isinstance(task.get("spec"), Mapping) else {}
    candidate = _candidate_binding(tx, task, round_row)
    return {
        "project_id": task.get("project_id"),
        "instance_id": instance.get("instance_id"),
        "task_id": task.get("id") or task.get("task_id"),
        "original_round_id": round_row.get("round_id") if isinstance(round_row, Mapping) else None,
        "original_attempt_id": round_row.get("current_attempt_id") if isinstance(round_row, Mapping) else None,
        "plan_version": task.get("plan_version"),
        "spec_digest": task.get("spec_digest"),
        "dependencies_digest": _digest(list(spec.get("depends_on", []))),
        "acceptance_digest": _digest(list(spec.get("acceptance", []))),
        "rule_set_version": task.get("rule_set_version"),
        "verifier_version": task.get("verifier_version"),
        "candidate_generation": candidate.get("candidate_generation"),
        "candidate_id": candidate.get("candidate_id"),
        "candidate_digest": candidate.get("candidate_digest"),
        "budget_policy": {
            "policy_version": C_POLICY_VERSION,
            "budget_ms": C_ROUND_BUDGET_MS,
        },
    }


def issue_c_owner_grant(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    action: str,
    host_claim: Mapping[str, Any],
    valid_until: float,
    count_exception: bool = False,
) -> dict[str, Any]:
    """Issue one host-authenticated, scope-bound project-owner grant."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    action = _text(action, "action")
    valid_until = _finite(valid_until, "valid_until")
    if action not in _OWNER_ACTIONS:
        raise CPolicyError("unsupported owner grant action", reason="owner_action_invalid")
    if not isinstance(count_exception, bool):
        raise CPolicyError("count_exception must be a bool", reason="count_exception_invalid")
    if count_exception and action != "new_round":
        raise CPolicyError("count_exception is only valid for new_round", reason="count_exception_invalid")
    request = {
        "op": "c_issue_owner_grant",
        "task_id": task_id,
        "action": action,
        "valid_until": valid_until,
        "count_exception": count_exception,
        "host_claim": _canonical(dict(host_claim)) if isinstance(host_claim, Mapping) else None,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        _policy(tx, task_id)
        task = tx.get("tasks", task_id)
        if not isinstance(task, dict):
            raise CPolicyError("unknown task", reason="task_missing")
        instance = tx.get("runtime_meta", "ledger_instance")
        if not isinstance(instance, Mapping):
            raise CPolicyError("B ledger instance is required", reason="ledger_instance_missing")
        if valid_until <= now:
            raise CPolicyError("owner grant validity must be in the future", reason="authorization_expired")
        task_state = tx.get("runtime_meta", _task_state_id(task_id))
        if not isinstance(task_state, Mapping) or not task_state.get("current_round_id"):
            raise CPolicyError("no C round is available for a grant", reason="round_missing")
        round_row = tx.get("runtime_meta", _round_row_id(task_state["current_round_id"]))
        if not isinstance(round_row, Mapping):
            raise CPolicyError("current C round is missing", reason="round_missing")
        if action in {"new_round", "adopt_evidence"} and round_row.get("status") != "expired":
            raise CPolicyError("this owner action requires an expired round", reason="round_not_expired")
        if action == "manual_continuation" and round_row.get("status") != "waiting":
            raise CPolicyError("manual continuation requires a waiting round", reason="round_not_waiting")
        identity = _verify_host_claim(
            runtime,
            host_claim,
            allowed_roles=_OWNER_ROLES,
            task_id=task_id,
            project_id=task.get("project_id"),
            instance_id=instance.get("instance_id"),
        )
        binding = _snapshot_task_binding(tx, task, round_row, instance)
        grant_id = _make_id("cog", task_id, action, key)
        row = {
            "id": _grant_row_id(grant_id),
            "kind": _OWNER_GRANT_KIND,
            "grant_id": grant_id,
            "action": action,
            "status": "issued",
            "count_exception": count_exception,
            "issued_at": now,
            "issued_by_key": key,
            "valid_until": valid_until,
            "revocation_version": int(task_state.get("authorization_revision", 0)),
            "revoked": False,
            "revoked_at": None,
            "consumed_at": None,
            "consumed_by_key": None,
            "consumed_round_id": None,
            "consumed_attempt_id": None,
            "pending_dispatch_id": None,
            **binding,
            **identity,
        }
        event = _cevent(
            "c.owner_grant.issued",
            task_id,
            {"grant_id": grant_id, "action": action, "count_exception": count_exception},
            [_change("runtime_meta", row)],
            round_id=round_row.get("round_id"),
        )
        return [event], copy.deepcopy(row)

    return copy.deepcopy(runtime._transact(key, request, decide))


def _validate_owner_grant_in_tx(
    runtime: Any,
    tx: Any,
    grant_id: str,
    *,
    now: float,
    action: str,
    task_id: str,
) -> dict[str, Any]:
    row = tx.get("runtime_meta", _grant_row_id(grant_id))
    if not isinstance(row, Mapping) or row.get("kind") != _OWNER_GRANT_KIND:
        raise CPolicyError("owner grant is missing", reason="owner_grant_missing")
    if row.get("status") != "issued" or row.get("revoked"):
        raise CPolicyError("owner grant is not current", reason="owner_grant_not_current")
    if row.get("action") != action:
        raise CPolicyError(
            "owner grant action does not match this operation",
            reason="owner_grant_action_mismatch",
            details={"grant_action": row.get("action"), "requested_action": action},
        )
    if row.get("task_id") != task_id:
        raise CPolicyError("owner grant task does not match", reason="owner_grant_task_mismatch")
    if now > float(row.get("valid_until", 0)) + _EPS:
        raise CPolicyError("owner grant is expired", reason="owner_grant_expired")
    task = tx.get("tasks", task_id)
    if not isinstance(task, Mapping):
        raise CPolicyError("task is missing", reason="task_missing")
    instance = tx.get("runtime_meta", "ledger_instance")
    if not isinstance(instance, Mapping):
        raise CPolicyError("ledger instance is missing", reason="ledger_instance_missing")
    task_state = tx.get("runtime_meta", _task_state_id(task_id))
    if not isinstance(task_state, Mapping):
        raise CPolicyError("C task state is missing", reason="task_state_missing")
    if int(row.get("revocation_version", -1)) != int(task_state.get("authorization_revision", 0)):
        raise CPolicyError("owner grant revocation version is stale", reason="owner_grant_revoked_version")
    round_row = tx.get("runtime_meta", _round_row_id(task_state.get("current_round_id") or ""))
    if not isinstance(round_row, Mapping):
        raise CPolicyError("current round is missing", reason="round_missing")
    current = _snapshot_task_binding(tx, task, round_row, instance)
    for field in (
        "project_id",
        "instance_id",
        "task_id",
        "original_round_id",
        "original_attempt_id",
        "plan_version",
        "spec_digest",
        "dependencies_digest",
        "acceptance_digest",
        "rule_set_version",
        "verifier_version",
        "candidate_generation",
        "candidate_id",
        "candidate_digest",
        "budget_policy",
    ):
        if row.get(field) != current.get(field):
            raise CPolicyError(
                f"owner grant binding changed: {field}",
                reason="owner_grant_binding_changed",
                details={"field": field, "grant": row.get(field), "current": current.get(field)},
            )
    return copy.deepcopy(dict(row))


def validate_c_owner_grant(runtime: Any, grant_id: str) -> dict[str, Any]:
    """Read-only validation used by callers and tests."""

    grant_id = _text(grant_id, "grant_id")
    row = runtime.get("runtime_meta", _grant_row_id(grant_id))
    if not isinstance(row, Mapping):
        raise CPolicyError("owner grant is missing", reason="owner_grant_missing")
    try:
        validated = _validate_owner_grant_in_tx(
            runtime, runtime.store, grant_id, now=float(runtime.clock()), action=row.get("action"), task_id=row.get("task_id")
        )
    except CPolicyError as exc:
        return {"ok": False, "reason": exc.reason, "details": exc.details, "grant_id": grant_id}
    return {"ok": True, "grant": validated}


def _consume_owner_grant_in_tx(
    grant: dict[str, Any],
    *,
    now: float,
    key: str,
    task_state: dict[str, Any],
    attempt_id: str,
    round_id: str,
    ticket_id: str | None,
    extra_changes: list[dict[str, Any]],
    extra_result: dict[str, Any],
) -> None:
    """Consume grant + round + first Attempt in the caller's one transaction."""

    updated = copy.deepcopy(dict(grant))
    if updated.get("status") != "issued" or updated.get("revoked"):
        raise CPolicyError("owner grant is no longer consumable", reason="owner_grant_not_current")
    updated["status"] = "consumed"
    updated["consumed_at"] = now
    updated["consumed_by_key"] = key
    updated["consumed_round_id"] = round_id
    updated["consumed_attempt_id"] = attempt_id
    updated["pending_dispatch_id"] = ticket_id
    extra_changes.append(_change("runtime_meta", updated))
    extra_result["c_owner_grant_consumed"] = updated.get("grant_id")
    extra_result["c_owner_grant_id"] = updated.get("grant_id")
    extra_result["c_pending_dispatch_id"] = ticket_id


def revoke_c_owner_grant(
    runtime: Any,
    *,
    key: str,
    grant_id: str,
    reason: str,
) -> dict[str, Any]:
    """Revoke a grant; if already consumed, also revoke the started Attempt."""

    key = _text(key, "key")
    grant_id = _text(grant_id, "grant_id")
    reason = _text(reason, "reason")
    request = {"op": "c_revoke_owner_grant", "grant_id": grant_id, "reason": reason}

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _grant_row_id(grant_id))
        if not isinstance(row, Mapping) or row.get("kind") != _OWNER_GRANT_KIND:
            raise CPolicyError("owner grant is missing", reason="owner_grant_missing")
        updated = copy.deepcopy(dict(row))
        if updated.get("status") == "revoked":
            return [], {"grant_id": grant_id, "status": "revoked", "already_revoked": True}
        was_consumed = updated.get("status") == "consumed"
        updated["status"] = "revoked"
        updated["revoked"] = True
        updated["revoked_at"] = now
        updated["revoked_by_key"] = key
        updated["revocation_reason"] = reason
        task_id = updated.get("task_id")
        task_state = tx.get("runtime_meta", _task_state_id(task_id))
        if isinstance(task_state, Mapping):
            task_state = copy.deepcopy(dict(task_state))
            task_state["authorization_revision"] = int(task_state.get("authorization_revision", 0)) + 1
            task_state["updated_at"] = now
        changes = [_change("runtime_meta", updated)]
        if isinstance(task_state, dict):
            changes.append(_change("runtime_meta", task_state))
        revoked_attempt = None
        if was_consumed and updated.get("consumed_attempt_id"):
            state = _load_state(tx, task_id)
            if state.get("c_attempt") and state["c_attempt"].get("attempt_id") == updated["consumed_attempt_id"]:
                if state["c_attempt"].get("authority_status") == "active":
                    _add_blocker_state(
                        state,
                        key=key,
                        source="operator",
                        reason="owner_grant_revoked",
                        source_event_id=grant_id,
                        attempt_id=updated["consumed_attempt_id"],
                        now=now,
                    )
                    _revoke_attempt_state(
                        state,
                        key=key,
                        now=now,
                        reason="owner_grant_revoked",
                        source="owner_revoked",
                        source_event_id=grant_id,
                        continuation_class="blocked",
                    )
                    revoked_attempt = updated["consumed_attempt_id"]
                    changes.extend(_state_changes(state))
        event = _cevent(
            "c.owner_grant.revoked",
            task_id,
            {"grant_id": grant_id, "revoked_attempt_id": revoked_attempt, "was_consumed": was_consumed},
            changes,
        )
        return [event], {
            "grant_id": grant_id,
            "status": "revoked",
            "was_consumed": was_consumed,
            "revoked_attempt_id": revoked_attempt,
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


# ---------------------------------------------------------------------------
# TasksMixin timeout adapter
# ---------------------------------------------------------------------------


def c_timeout_attempt_in_tx(
    runtime: Any,
    tx: Any,
    attempt: Mapping[str, Any],
    *,
    key: str,
    now: float,
    error_code: str | None = None,
    retry_exhausted: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Called by TasksMixin.timeout only for a C-policy worker attempt.

    A C attempt cannot be manually timed out early; at the trusted cutoff the
    round is sealed once and a replay returns a non-expiring receipt.
    """

    attempt_id = attempt.get("id") or attempt.get("attempt_id")
    c_attempt = tx.get("runtime_meta", _attempt_row_id(str(attempt_id)))
    if not isinstance(c_attempt, Mapping):
        raise CPolicyError("C attempt record is missing", reason="attempt_missing")
    task_id = c_attempt.get("task_id")
    state = _load_state(tx, task_id)
    mono = _monotonic_now(runtime)
    time_info = _advance_time_state(runtime, state, key=key, now=now, mono=mono)
    if time_info.get("expired"):
        event = _cevent(
            "c.round.expired",
            task_id,
            {"reason": "deadline", "expired_at": now, "remaining_ms": 0},
            _state_changes(state),
            attempt_id=str(attempt_id),
            round_id=state["round"].get("round_id"),
        )
        return [event], {
            "task_id": task_id,
            "attempt_id": attempt_id,
            "status": "timed_out",
            "outcome": "expired",
            "timed_out": True,
            "task_status": state["task"].get("status"),
        }
    if time_info.get("clock_unknown"):
        event = _cevent(
            "c.clock.unverified",
            task_id,
            {"reason": "clock_rollback"},
            _state_changes(state),
            attempt_id=str(attempt_id),
            round_id=state["round"].get("round_id"),
        )
        return [event], {
            "task_id": task_id,
            "attempt_id": attempt_id,
            "status": "blocked",
            "outcome": "clock_unknown",
            "timed_out": False,
            "task_status": state["task"].get("status"),
        }
    raise CPolicyError(
        "C attempt budget is not exhausted at the transaction cutoff",
        reason="c_deadline_not_reached",
    )
