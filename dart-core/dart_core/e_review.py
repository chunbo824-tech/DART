"""DART E: item-by-item review, frozen batches and dependency withdrawal.

This module adds an *explicitly enabled* review domain on top of the existing
SQLite ledger.  A ledger that never calls :func:`enable_e_review` keeps its
existing task, verification, B and C behaviour: every integration hook checks
for a ``dart.e.policy.v1`` row first.  Enabling is only allowed before the
project has any formal worker attempt.

The E domain deliberately keeps three decisions separate:

* an opening authorization (bounded scope and start count);
* a human clause approval bound to a task/clause/candidate/spec/artifacts;
* a task-wide acceptance bound to the current verification report.

Frozen batches contain immutable snapshots.  Every selected item is decided in
its own transaction with a deterministic receipt key.  Host authentication is
an injected callable; a model-supplied role or signature is never accepted as
proof by itself.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import os
import uuid
from collections import deque
from collections.abc import Mapping
from typing import Any

__all__ = [
    "EReviewError",
    "E_POLICY_KIND",
    "E_HOST_ROLE",
    "enable_e_review",
    "install_e_host_verifier",
    "install_e_host_signer",
    "install_e_impact_verifier",
    "install_e_review_provider",
    "make_e_batch_decision_claim",
    "make_e_action_claim",
    "freeze_review_batch",
    "get_review_batch",
    "prepare_review_batch",
    "resume_review_batch",
    "submit_review_batch",
    "revoke_opening_authorization",
    "reconcile_e_revocation_impact",
    "withdraw_clause_approval",
    "withdraw_overall_acceptance",
    "revalidate_e_review",
    "read_e_review_state",
]

E_POLICY_VERSION = "e.v1"
E_HOST_ROLE = "project_owner"
E_POLICY_KIND = "dart.e.policy.v1"
E_OPENING_KIND = "dart.e.opening_authorization.v1"
E_CLAUSE_KIND = "dart.e.clause.v1"
E_OVERALL_KIND = "dart.e.overall_acceptance.v1"
E_BATCH_KIND = "dart.e.batch.v1"
E_DECISION_CLAIM_KIND = "dart.e.decision.v1"
E_ACTION_CLAIM_KIND = "dart.e.action.v1"
E_IMPACT_EVIDENCE_KIND = "dart.e.revocation_impact.v1"
_E_SOURCE = "e-review"
_CLOSED_ATTEMPTS = frozenset({"succeeded", "failed", "timed_out", "cancelled"})
_OPEN_ATTEMPT = "started"
_OPEN_CANDIDATES = frozenset({"started", "submitted", "active", "adopted"})
_DECISIONS = {"approve": "approve", "approved": "approve", "reject": "reject", "rejected": "reject"}


class EReviewError(ValueError):
    """Fail-closed review error with a stable machine-readable reason."""

    def __init__(
        self,
        message: str,
        *,
        reason: str | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason or type(self).__name__
        self.details = copy.deepcopy(dict(details)) if details is not None else {}


# ---------------------------------------------------------------------------
# Small JSON / identifier helpers
# ---------------------------------------------------------------------------


def _canonical(value: Any) -> str:
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise EReviewError(
            f"value is not JSON-compatible: {exc}", reason="invalid_json"
        ) from exc


def _json(value: Any) -> Any:
    return json.loads(_canonical(value))


def _digest(value: Any) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise EReviewError(f"{name} must be a non-empty string", reason=f"{name}_missing")
    return value


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise EReviewError(f"{name} must be a finite number", reason=f"{name}_invalid")
    number = float(value)
    if not math.isfinite(number):
        raise EReviewError(f"{name} must be a finite number", reason=f"{name}_invalid")
    return number


def _change(table: str, row: Mapping[str, Any]) -> dict[str, Any]:
    value = copy.deepcopy(dict(row))
    return {"table": table, "id": value["id"], "value": value}


def _event(
    event_type: str,
    subject: Mapping[str, Any],
    data: Mapping[str, Any],
    changes: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "type": event_type,
        "source": _E_SOURCE,
        "subject": copy.deepcopy(dict(subject)),
        "data": copy.deepcopy(dict(data)),
        "changes": copy.deepcopy(changes),
    }


def _policy_id(project_id: str) -> str:
    return "e:policy:" + project_id


def _opening_id(auth_id: str) -> str:
    return "e:opening:" + auth_id


def _clause_id(task_id: str, rule_id: str) -> str:
    return f"e:clause:{task_id}:{rule_id}"


def _overall_id(task_id: str) -> str:
    return "e:overall:" + task_id


def _batch_id(batch_id: str) -> str:
    return "e:batch:" + batch_id


def _make_id(prefix: str, *parts: Any) -> str:
    return f"{prefix}_{_digest([prefix, *parts])[:24]}"


def _task_id_of(task: Mapping[str, Any]) -> str:
    return str(task.get("task_id") or task.get("id"))


def _policy(reader: Any, project_id: str | None) -> dict[str, Any] | None:
    if not isinstance(project_id, str) or not project_id:
        return None
    row = reader.get("runtime_meta", _policy_id(project_id))
    if (
        isinstance(row, Mapping)
        and row.get("kind") == E_POLICY_KIND
        and row.get("status") == "enabled"
    ):
        return copy.deepcopy(dict(row))
    return None


def _policy_for_task(reader: Any, task_id: str) -> dict[str, Any] | None:
    task = reader.get("tasks", task_id)
    if not isinstance(task, Mapping):
        return None
    return _policy(reader, task.get("project_id"))


def e_review_enabled(reader: Any, project_id: str) -> bool:
    """True only for an explicitly enabled E project policy."""

    policy = _policy(reader, project_id)
    return policy is not None and _policy_ledger_current(reader, policy)


def _normalized_location(value: Any) -> str | None:
    if not isinstance(value, str) or not value or value == ":memory:":
        return None
    try:
        return os.path.normcase(os.path.realpath(os.path.abspath(value)))
    except (OSError, ValueError):
        return os.path.normcase(os.path.abspath(value))


def _storage_location(runtime: Any, reader: Any) -> str | None:
    """Return the actual physical ledger path visible to this reader."""

    for source in (reader, runtime):
        if source is None:
            continue
        for attribute in ("db_path", "path"):
            normalized = _normalized_location(getattr(source, attribute, None))
            if normalized:
                return normalized
        store = getattr(source, "store", None)
        if store is not None:
            normalized = _normalized_location(getattr(store, "path", None))
            if normalized:
                return normalized
    return None


def _ledger_identity(runtime: Any, reader: Any) -> str:
    """Bind an E row to the registered instance *and* its actual location.

    B's instance id alone is copied together with a ledger file.  Including
    the physical path observed by the current reader means both an unregistered
    copy and a copy re-registered under a new B instance id fail every E gate.
    The transaction view carries this path so in-transaction checks see the
    same physical location as a read-only Store reader.
    """

    location = _storage_location(runtime, reader)
    try:
        row = reader.get("runtime_meta", "ledger_instance")
    except Exception:
        row = None
    has_b_instance = (
        isinstance(row, Mapping)
        and row.get("kind") == "dart.b.ledger_instance.v1"
        and isinstance(row.get("instance_id"), str)
        and bool(row.get("instance_id"))
    )
    material: dict[str, Any] = {"location": location}
    if has_b_instance:
        material.update(
            {
                "instance_id": row.get("instance_id"),
                "root": row.get("root"),
                "storage_path": row.get("storage_path"),
                "clone_of": row.get("clone_of"),
            }
        )
    digest = hashlib.sha256(_canonical(material).encode("utf-8")).hexdigest()[:32]
    return ("b:" if has_b_instance else "e-path:") + digest


def _policy_ledger_current(reader: Any, policy: Mapping[str, Any] | None) -> bool:
    if policy is None:
        return True
    stored = policy.get("ledger_id")
    return (
        isinstance(stored, str)
        and bool(stored)
        and stored == _ledger_identity(None, reader)
    )


def _require_current_policy(reader: Any, project_id: Any) -> dict[str, Any] | None:
    """Return the enabled policy or fail closed if it belongs elsewhere."""

    policy = _policy(reader, project_id if isinstance(project_id, str) else None)
    if policy is None:
        return None
    if not _policy_ledger_current(reader, policy):
        raise EReviewError(
            "the E policy belongs to another ledger instance or storage location",
            reason="ledger_identity_changed",
        )
    return policy


# ---------------------------------------------------------------------------
# Host authentication injection
# ---------------------------------------------------------------------------


def _require_controlled_pilot(flag: Any, name: str) -> None:
    if flag is not True:
        raise EReviewError(
            f"{name} injection is only allowed for an explicitly controlled pilot",
            reason="host_injection_pilot_required",
        )


def install_e_host_verifier(
    runtime: Any, verifier: Any, *, controlled_pilot: bool = False
) -> None:
    """Install the host-only authenticator for E decisions.

    ``verifier(claim)`` receives the complete canonical claim and must return
    an object with ``ok=True``, ``subject``, ``role``, ``issuer``,
    ``receipt_id``, a validity period and the authorized project.  The role
    must be ``project_owner`` and the host may echo binding fields; any echoed
    field is checked against the claim.  Installation requires the explicit
    ``controlled_pilot=True`` opt-in; the terminal CLI never imports arbitrary
    callables to manufacture a verifier.
    """

    if verifier is not None and not callable(verifier):
        raise TypeError("verifier must be callable or None")
    if verifier is not None:
        _require_controlled_pilot(controlled_pilot, "host verifier")
    runtime._e_host_verifier = verifier


def install_e_host_signer(
    runtime: Any, signer: Any, *, controlled_pilot: bool = False
) -> None:
    """Install an optional host-side signer used by the terminal UI.

    The signer only turns an unsigned draft claim into a proof-bearing claim.
    It is never trusted as a verifier: :func:`submit_review_batch` still runs
    the independently installed host verifier on every item.
    """

    if signer is not None and not callable(signer):
        raise TypeError("signer must be callable or None")
    if signer is not None:
        _require_controlled_pilot(controlled_pilot, "host signer")
    runtime._e_host_signer = signer


def install_e_impact_verifier(
    runtime: Any, verifier: Any, *, controlled_pilot: bool = False
) -> None:
    """Install the trusted executor attestor for consumed-revocation impacts.

    ``verifier(context)`` must confirm that every consumed Attempt is stopped
    with an executor receipt and that all of its external impacts are
    reconciled.  The returned mapping proves the exact evidence digest, ledger
    identity, authorization, and complete attempt list.  Without a trusted
    verifier the pending impact remains a dispatch block.
    """

    if verifier is not None and not callable(verifier):
        raise TypeError("verifier must be callable or None")
    if verifier is not None:
        _require_controlled_pilot(controlled_pilot, "impact verifier")
    runtime._e_impact_verifier = verifier


def _authenticate_claim(
    runtime: Any,
    claim: Any,
    expected: Mapping[str, Any],
) -> dict[str, Any]:
    if not isinstance(claim, Mapping):
        raise EReviewError(
            "a host-verifiable authorization claim is required",
            reason="missing_authorization_claim",
        )
    clean_claim = _json(dict(claim))
    expected_clean = _json(dict(expected))
    for field, value in expected_clean.items():
        if clean_claim.get(field) != value:
            raise EReviewError(
                f"authorization claim does not bind {field}",
                reason="authorization_claim_mismatch",
                details={"field": field},
            )
    verifier = getattr(runtime, "_e_host_verifier", None)
    if not callable(verifier):
        raise EReviewError(
            "no host verifier is configured; authorization is not authenticated",
            reason="host_verifier_unavailable",
        )
    try:
        result = verifier(copy.deepcopy(clean_claim))
    except Exception as exc:  # a verifier failure is never authorization
        raise EReviewError(
            "host verifier rejected the authorization",
            reason="host_verification_failed",
        ) from exc
    if not isinstance(result, Mapping) or result.get("ok") is not True:
        raise EReviewError(
            "authorization was not verified by the host",
            reason="authorization_not_verified",
        )
    subject = _text(result.get("subject"), "subject")
    role = _text(result.get("role"), "role")
    issuer = _text(result.get("issuer"), "issuer")
    receipt = _text(result.get("receipt_id"), "receipt_id")
    if role != E_HOST_ROLE:
        raise EReviewError(
            "authenticated role is not allowed for E review",
            reason="role_not_allowed",
            details={"role": role, "allowed_role": E_HOST_ROLE},
        )
    for field, value in expected_clean.items():
        if field in result and result.get(field) != value:
            raise EReviewError(
                f"host verified a different {field}",
                reason="authorization_binding_mismatch",
                details={"field": field},
            )
    now = _finite(runtime.clock(), "now")
    expires = result.get("expires_at", result.get("valid_until"))
    if expires is None:
        raise EReviewError(
            "host identity validity is missing",
            reason="identity_validity_missing",
        )
    expires_at = _finite(expires, "expires_at")
    if expires_at <= now:
        raise EReviewError(
            "host identity authorization has expired",
            reason="identity_expired",
            details={"expires_at": expires_at, "now": now},
        )
    for validity_field in ("not_before", "issued_at"):
        moment = result.get(validity_field)
        if moment is not None and _finite(moment, validity_field) > now + 1e-6:
            raise EReviewError(
                "host identity authorization is not yet valid",
                reason="identity_not_yet_valid",
                details={"field": validity_field, "now": now},
            )
    if result.get("verified_at") is not None:
        if _finite(result.get("verified_at"), "verified_at") > now + 1e-6:
            raise EReviewError(
                "host verification time is in the future",
                reason="identity_verified_in_future",
                details={"verified_at": result.get("verified_at"), "now": now},
            )
    expected_project = expected_clean.get("project_id") or clean_claim.get("project_id")
    if not isinstance(expected_project, str) or not expected_project:
        raise EReviewError(
            "authorization claim is not bound to a project",
            reason="project_authorization_missing",
        )
    project_ids = result.get("project_ids", result.get("authorized_projects"))
    if result.get("project_id") is not None:
        if result.get("project_id") != expected_project:
            raise EReviewError(
                "host identity is not authorized for this project",
                reason="project_not_authorized",
                details={"expected": expected_project, "verified": result.get("project_id")},
            )
    elif isinstance(project_ids, (list, tuple, set)):
        if expected_project not in project_ids:
            raise EReviewError(
                "host identity is not authorized for this project",
                reason="project_not_authorized",
                details={"expected": expected_project},
            )
    else:
        raise EReviewError(
            "host identity has no project authorization",
            reason="project_authorization_missing",
        )
    policy = _policy(runtime, expected_project)
    if policy is None:
        raise EReviewError(
            "E review is not enabled for this project",
            reason="e_policy_not_enabled",
        )
    if not _policy_ledger_current(runtime, policy):
        raise EReviewError(
            "the E policy belongs to another ledger instance or storage location",
            reason="ledger_identity_changed",
        )
    return {
        "subject": subject,
        "role": role,
        "issuer": issuer,
        "receipt_id": receipt,
        "verified_at": result.get("verified_at"),
        "expires_at": expires_at,
        "project_id": expected_project,
        "claim_digest": _digest(clean_claim),
        "verified": True,
    }


# ---------------------------------------------------------------------------
# Task graph, bindings and acceptance validity
# ---------------------------------------------------------------------------


def _task_rows(tx: Any) -> dict[str, dict[str, Any]]:
    return {str(row["id"]): copy.deepcopy(dict(row)) for row in tx.items("tasks")}


def _topological_tasks(tasks: Mapping[str, Mapping[str, Any]]) -> list[str]:
    indegree = {tid: 0 for tid in tasks}
    dependents: dict[str, set[str]] = {tid: set() for tid in tasks}
    for tid, row in tasks.items():
        spec = row.get("spec") if isinstance(row.get("spec"), Mapping) else {}
        for dep in spec.get("depends_on", []) or []:
            if dep in tasks:
                indegree[tid] += 1
                dependents.setdefault(dep, set()).add(tid)
    queue = deque(sorted(tid for tid, degree in indegree.items() if degree == 0))
    order: list[str] = []
    while queue:
        current = queue.popleft()
        order.append(current)
        for dependent in sorted(dependents.get(current, ())):
            indegree[dependent] -= 1
            if indegree[dependent] == 0:
                queue.append(dependent)
    for tid in sorted(tasks):
        if tid not in order:
            order.append(tid)
    return order


def _descendants(tasks: Mapping[str, Mapping[str, Any]], root: str) -> set[str]:
    dependents: dict[str, set[str]] = {tid: set() for tid in tasks}
    for tid, row in tasks.items():
        spec = row.get("spec") if isinstance(row.get("spec"), Mapping) else {}
        for dep in spec.get("depends_on", []) or []:
            if dep in tasks:
                dependents.setdefault(str(dep), set()).add(tid)
    seen = {root}
    queue = deque([root])
    while queue:
        current = queue.popleft()
        for dependent in dependents.get(current, ()):
            if dependent not in seen:
                seen.add(dependent)
                queue.append(dependent)
    return seen


def _human_rules(task: Mapping[str, Any]) -> list[dict[str, Any]]:
    spec = task.get("spec") if isinstance(task.get("spec"), Mapping) else {}
    return [
        copy.deepcopy(dict(rule))
        for rule in spec.get("acceptance", [])
        if isinstance(rule, Mapping) and rule.get("type") == "human_review"
    ]


def _candidate_for(tx: Any, task: Mapping[str, Any]) -> dict[str, Any] | None:
    cid = task.get("candidate_id")
    if not isinstance(cid, str) or not cid:
        return None
    row = tx.get("candidates", cid)
    if not isinstance(row, Mapping) or row.get("task_id") != _task_id_of(task):
        return None
    return copy.deepcopy(dict(row))


def _verification_for(tx: Any, task: Mapping[str, Any]) -> dict[str, Any] | None:
    vid = task.get("completion_verification_id") or task.get("current_verification_id")
    if not isinstance(vid, str) or not vid:
        return None
    row = tx.get("verifications", vid)
    if not isinstance(row, Mapping) or row.get("task_id") != _task_id_of(task):
        return None
    return copy.deepcopy(dict(row))


def _upstream_verification_current(tx: Any, dep_id: str) -> tuple[bool, list[str]]:
    dep = tx.get("tasks", dep_id)
    if not isinstance(dep, Mapping) or dep.get("status") != "completed":
        return False, ["upstream_task_not_completed"]
    vid = dep.get("completion_verification_id")
    verif = tx.get("verifications", vid or "")
    if not isinstance(verif, Mapping):
        return False, ["upstream_verification_missing"]
    if (
        verif.get("task_id") != dep_id
        or verif.get("verdict") != "passed"
        or verif.get("valid", True) is False
        or verif.get("current", True) is False
        or verif.get("invalidated_at") is not None
    ):
        return False, ["upstream_verification_not_current"]
    return True, []


def _artifacts_digest(candidate: Mapping[str, Any] | None) -> str | None:
    if not isinstance(candidate, Mapping):
        return None
    return candidate.get("artifacts_digest") or _digest(candidate.get("artifacts", []))


def _verification_digest(verif: Mapping[str, Any] | None) -> str | None:
    if not isinstance(verif, Mapping):
        return None
    fields = (
        "id",
        "task_id",
        "candidate_id",
        "candidate_generation",
        "task_spec_digest",
        "artifacts_digest",
        "verdict",
        "rule_results",
        "upstream",
        "issued_at",
        "valid",
        "current",
        "invalidated_at",
        "invalidated_reason",
    )
    return _digest({field: verif.get(field) for field in fields})


def _clause_binding(
    tx: Any, task: Mapping[str, Any], rule: Mapping[str, Any]
) -> dict[str, Any] | None:
    candidate = _candidate_for(tx, task)
    if candidate is None or candidate.get("status") != "submitted":
        return None
    return {
        "project_id": task.get("project_id"),
        "task_id": _task_id_of(task),
        "spec_digest": task.get("spec_digest"),
        "candidate_generation": task.get("candidate_generation"),
        "candidate_id": candidate.get("id"),
        "artifacts_digest": _artifacts_digest(candidate),
        "rule_id": rule.get("id"),
        "rule_digest": _digest(rule),
    }


def _current_clause_approval(
    tx: Any, task: Mapping[str, Any], rule: Mapping[str, Any]
) -> dict[str, Any] | None:
    binding = _clause_binding(tx, task, rule)
    if binding is None:
        return None
    row = tx.get("runtime_meta", _clause_id(_task_id_of(task), str(rule.get("id"))))
    if (
        isinstance(row, Mapping)
        and row.get("kind") == E_CLAUSE_KIND
        and row.get("status") == "approved"
        and row.get("binding") == binding
    ):
        return copy.deepcopy(dict(row))
    return None


def _overall_binding(tx: Any, task: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(task, Mapping) or task.get("status") != "completed":
        return None
    candidate = _candidate_for(tx, task)
    verif = _verification_for(tx, task)
    if candidate is None or candidate.get("status") != "submitted" or verif is None:
        return None
    if (
        verif.get("verdict") != "passed"
        or verif.get("valid", True) is False
        or verif.get("current", True) is False
        or verif.get("invalidated_at") is not None
    ):
        return None
    return {
        "project_id": task.get("project_id"),
        "task_id": _task_id_of(task),
        "spec_digest": task.get("spec_digest"),
        "candidate_generation": task.get("candidate_generation"),
        "candidate_id": candidate.get("id"),
        "artifacts_digest": _artifacts_digest(candidate),
        "verification_id": verif.get("id"),
        "verification_digest": _verification_digest(verif),
    }


def _overall_row(tx: Any, task_id: str) -> dict[str, Any] | None:
    row = tx.get("runtime_meta", _overall_id(task_id))
    if (
        isinstance(row, Mapping)
        and row.get("kind") == E_OVERALL_KIND
        and row.get("task_id") == task_id
    ):
        return copy.deepcopy(dict(row))
    return None


def _overall_prerequisite_reasons(tx: Any, task: Mapping[str, Any]) -> list[str]:
    reasons: list[str] = []
    if task.get("status") != "completed":
        reasons.append("task_not_completed")
        return reasons
    verif = _verification_for(tx, task)
    if (
        verif is None
        or verif.get("verdict") != "passed"
        or verif.get("valid", True) is False
        or verif.get("current", True) is False
        or verif.get("invalidated_at") is not None
    ):
        reasons.append("verification_not_current")
    for rule in _human_rules(task):
        if _current_clause_approval(tx, task, rule) is None:
            reasons.append("clause_not_approved:" + str(rule.get("id")))
    spec = task.get("spec") if isinstance(task.get("spec"), Mapping) else {}
    for dep_id in spec.get("depends_on", []) or []:
        ok, why = _upstream_verification_current(tx, str(dep_id))
        if not ok:
            reasons.append("upstream_verification_invalid:" + str(dep_id))
        elif not _overall_effective_in_tx(tx, str(dep_id))[0]:
            reasons.append("upstream_acceptance_invalid:" + str(dep_id))
    return reasons


def _overall_stale_reasons(tx: Any, task: Mapping[str, Any], overall: Mapping[str, Any]) -> list[str]:
    reasons: list[str] = []
    if overall.get("status") != "accepted":
        reasons.append("overall_not_accepted")
    current = _overall_binding(tx, task)
    frozen = overall.get("binding") if isinstance(overall.get("binding"), Mapping) else {}
    if current is None:
        reasons.append("current_report_not_acceptable")
        return reasons
    for key in frozen:
        if current.get(key) != frozen.get(key):
            if key in {"verification_id", "verification_digest"}:
                reasons.append("report_changed")
            elif key in {"candidate_id", "candidate_generation", "artifacts_digest"}:
                reasons.append("candidate_changed")
            elif key in {"plan_version", "spec_digest"}:
                reasons.append("spec_changed")
            else:
                reasons.append(f"binding_changed:{key}")
    for rule in _human_rules(task):
        if _current_clause_approval(tx, task, rule) is None:
            reasons.append("clause_not_approved:" + str(rule.get("id")))
    spec = task.get("spec") if isinstance(task.get("spec"), Mapping) else {}
    for dep_id in spec.get("depends_on", []) or []:
        if not _overall_effective_in_tx(tx, str(dep_id))[0]:
            reasons.append("upstream_acceptance_invalid:" + str(dep_id))
    return sorted(set(reasons))


def _overall_effective_in_tx(
    tx: Any, task_id: str, memo: dict[str, tuple[bool, list[str]]] | None = None
) -> tuple[bool, list[str]]:
    if memo is None:
        memo = {}
    if task_id in memo:
        return memo[task_id]
    # Defensive cycle guard; plans are validated DAGs.
    memo[task_id] = (False, ["task_missing"])
    task = tx.get("tasks", task_id)
    if not isinstance(task, Mapping):
        return False, ["task_missing"]
    if task.get("status") != "completed":
        result = (False, ["task_not_completed"])
        memo[task_id] = result
        return result
    overall = _overall_row(tx, task_id)
    if overall is None:
        result = (False, ["overall_missing"])
        memo[task_id] = result
        return result
    reasons = _overall_stale_reasons(tx, task, overall)
    result = (not reasons, reasons)
    memo[task_id] = result
    return result


def _deps_e_ready(tx: Any, task: Mapping[str, Any]) -> tuple[bool, list[str]]:
    reasons: list[str] = []
    spec = task.get("spec") if isinstance(task.get("spec"), Mapping) else {}
    for dep_id in spec.get("depends_on", []) or []:
        ok, why = _upstream_verification_current(tx, str(dep_id))
        if not ok:
            reasons.extend(f"{dep_id}:{item}" for item in why)
            continue
        effective, why2 = _overall_effective_in_tx(tx, str(dep_id))
        if not effective:
            reasons.extend(f"{dep_id}:{item}" for item in why2)
    return (not reasons, sorted(set(reasons)))


# ---------------------------------------------------------------------------
# Reviewable snapshots and batch views
# ---------------------------------------------------------------------------


def _opening_terms(task_id: str, term: Any) -> dict[str, Any]:
    if term is None:
        return {"scope": {"operation": "task_worker_start", "task_id": task_id}, "max_starts": 1, "expires_at": None}
    if not isinstance(term, Mapping):
        raise EReviewError("opening term must be a mapping", reason="opening_term_invalid")
    if set(term) - {"scope", "max_starts", "expires_at", "allow_quota_resume"}:
        raise EReviewError("unsupported opening restriction", reason="opening_term_invalid")
    if not isinstance(term.get("allow_quota_resume", False), bool):
        raise EReviewError("quota resume permission must be boolean", reason="opening_term_invalid")
    scope = term.get("scope")
    if scope is None:
        scope = {"operation": "task_worker_start", "task_id": task_id}
    try:
        clean_scope = _json(scope)
    except EReviewError:
        raise
    if clean_scope in (None, "", [], {}):
        raise EReviewError("opening scope must be explicit", reason="opening_scope_missing")
    if clean_scope != {"operation": "task_worker_start", "task_id": task_id}:
        raise EReviewError("unsupported or mismatched opening scope", reason="opening_scope_invalid")
    max_starts = term.get("max_starts", 1)
    if isinstance(max_starts, bool) or not isinstance(max_starts, int) or max_starts < 1:
        raise EReviewError("max_starts must be a positive integer", reason="max_starts_invalid")
    expires_at = term.get("expires_at")
    if expires_at is not None:
        expires_at = _finite(expires_at, "expires_at")
    result = {"scope": clean_scope, "max_starts": max_starts, "expires_at": expires_at}
    if term.get("allow_quota_resume") is True:
        result["allow_quota_resume"] = True
    return result


def _opening_task_eligible(task: Mapping[str, Any]) -> bool:
    """Whether the task may request a new E start authorization.

    C continuation/expiry leaves the task blocked or failed until a fresh
    opening is reviewed.  Those explicit E-managed wait states are eligible;
    unrelated blocked/failed states are not.
    """

    status = task.get("status")
    if status in {"ready", "retry_wait"}:
        return True
    reason = task.get("blocked_reason")
    if status == "blocked":
        return reason in {"e_authority_closed", "c_waiting_continuation"}
    if status == "failed":
        return reason == "c_round_expired"
    return False


def _item_binding(
    tx: Any, task: Mapping[str, Any], kind: str, *, rule: Mapping[str, Any] | None = None,
    terms: Mapping[str, Any] | None = None
) -> dict[str, Any] | None:
    if kind == "clause":
        if rule is None:
            return None
        return _clause_binding(tx, task, rule)
    if kind == "overall":
        return _overall_binding(tx, task)
    if kind == "opening":
        return {
            "project_id": task.get("project_id"),
            "task_id": _task_id_of(task),
            "spec_digest": task.get("spec_digest"),
            "task_status": task.get("status"),
            "candidate_generation": task.get("candidate_generation"),
            "candidate_attempt_id": task.get("candidate_attempt_id"),
            "terms_digest": _digest(dict(terms or {})),
        }
    return None


def _active_opening_rows(tx: Any, task_id: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for row in tx.items("runtime_meta"):
        if (
            row.get("kind") == E_OPENING_KIND
            and row.get("task_id") == task_id
            and row.get("status") in {"issued", "partially_consumed"}
            and int(row.get("used_starts", 0)) < int(row.get("max_starts", 0))
        ):
            rows.append(copy.deepcopy(dict(row)))
    return rows


def _pending_impacts(tx: Any, task_id: str) -> list[dict[str, Any]]:
    return [
        copy.deepcopy(dict(row))
        for row in tx.items("runtime_meta")
        if row.get("kind") == E_OPENING_KIND
        and row.get("task_id") == task_id
        and row.get("impact_status") == "pending"
    ]


def _open_attempt_rows(tx: Any, task_id: str) -> list[dict[str, Any]]:
    return [
        copy.deepcopy(dict(row))
        for row in tx.items("activity_attempts")
        if row.get("task_id") == task_id and row.get("status") == _OPEN_ATTEMPT
    ]


def _task_card(tx: Any, task: Mapping[str, Any]) -> dict[str, Any]:
    task_id = _task_id_of(task)
    candidate = _candidate_for(tx, task)
    verif = _verification_for(tx, task)
    clauses = []
    for rule in _human_rules(task):
        row = tx.get("runtime_meta", _clause_id(task_id, str(rule.get("id"))))
        binding = _clause_binding(tx, task, rule)
        clauses.append(
            {
                "rule_id": rule.get("id"),
                "description": rule.get("description"),
                "approved": _current_clause_approval(tx, task, rule) is not None,
                "status": row.get("status") if isinstance(row, Mapping) else "unseen",
            }
        )
    deps = []
    spec = task.get("spec") if isinstance(task.get("spec"), Mapping) else {}
    for dep_id in spec.get("depends_on", []) or []:
        dep_ok, dep_why = _upstream_verification_current(tx, str(dep_id))
        eff, eff_why = _overall_effective_in_tx(tx, str(dep_id))
        deps.append(
            {
                "task_id": dep_id,
                "verification_current": dep_ok,
                "overall_current": eff,
                "reasons": list(dep_why) + list(eff_why),
            }
        )
    gaps: list[str] = []
    if candidate is None or candidate.get("status") != "submitted":
        gaps.append("candidate_not_submitted")
    for rule in _human_rules(task):
        if _current_clause_approval(tx, task, rule) is None:
            gaps.append("clause_not_approved:" + str(rule.get("id")))
    if (
        verif is None
        or verif.get("verdict") != "passed"
        or verif.get("valid", True) is False
        or verif.get("current", True) is False
    ):
        gaps.append("verification_not_passed")
    for dep in deps:
        if not dep["overall_current"]:
            gaps.append("upstream_acceptance_missing:" + str(dep["task_id"]))
    if _pending_impacts(tx, task_id):
        gaps.append("revocation_impact_pending")
    task_policy = _policy(tx, task.get("project_id"))
    if task_policy is not None and not _policy_ledger_current(tx, task_policy):
        gaps.append("ledger_identity_mismatch")
    if _active_opening_rows(tx, task_id):
        gaps.append("opening_authorization_active")
    overall = _overall_row(tx, task_id)
    return {
        "task_id": task_id,
        "title": task.get("spec", {}).get("title"),
        "status": task.get("status"),
        "plan_version": task.get("plan_version"),
        "spec_digest": task.get("spec_digest"),
        "candidate_generation": task.get("candidate_generation"),
        "candidate_id": task.get("candidate_id"),
        "artifacts_digest": _artifacts_digest(candidate),
        "verification_id": task.get("completion_verification_id"),
        "verification_digest": _verification_digest(verif),
        "clauses": clauses,
        "upstream": deps,
        "gaps": sorted(set(gaps)),
        "overall_status": overall.get("status") if overall else "unseen",
        "overall_effective": _overall_effective_in_tx(tx, task_id)[0] if overall else False,
    }


def _item_display_snapshot(tx: Any, task: Mapping[str, Any], kind: str, *, rule: Mapping[str, Any] | None = None) -> dict[str, Any]:
    candidate = _candidate_for(tx, task)
    verif = _verification_for(tx, task)
    upstream = []
    spec = task.get("spec") if isinstance(task.get("spec"), Mapping) else {}
    for dep_id in spec.get("depends_on", []) or []:
        dep = tx.get("tasks", str(dep_id))
        dep_overall = _overall_row(tx, str(dep_id))
        upstream.append(
            {
                "task_id": dep_id,
                "status": dep.get("status") if isinstance(dep, Mapping) else None,
                "verification_id": dep.get("completion_verification_id") if isinstance(dep, Mapping) else None,
                "overall_status": dep_overall.get("status") if dep_overall else None,
            }
        )
    return {
        "spec_version": {"plan_version": task.get("plan_version"), "spec_digest": task.get("spec_digest")},
        "candidate_generation": task.get("candidate_generation"),
        "candidate_id": task.get("candidate_id"),
        "artifacts_digest": _artifacts_digest(candidate),
        "artifact_refs": copy.deepcopy(candidate.get("artifacts", [])) if candidate else [],
        "verification": {
            "id": verif.get("id") if verif else None,
            "verdict": verif.get("verdict") if verif else None,
            "digest": _verification_digest(verif),
            "rule_results": copy.deepcopy(verif.get("rule_results", [])) if verif else [],
        },
        "upstream": upstream,
        "gaps": _task_card(tx, task)["gaps"],
        "rule": copy.deepcopy(dict(rule)) if rule else None,
    }


def _build_item(
    tx: Any, task: Mapping[str, Any], number: int, kind: str, *,
    rule: Mapping[str, Any] | None = None, terms: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    binding = _item_binding(tx, task, kind, rule=rule, terms=terms)
    if binding is None:
        raise EReviewError("review item has no current binding", reason="item_binding_missing")
    item: dict[str, Any] = {
        "item_id": str(number),
        "number": number,
        "kind": kind,
        "task_id": _task_id_of(task),
        "binding": copy.deepcopy(binding),
        "snapshot": _item_display_snapshot(tx, task, kind, rule=rule),
        "gaps": list(_task_card(tx, task)["gaps"]),
    }
    if kind == "clause":
        item["rule_id"] = rule.get("id") if rule else None
        item["title"] = "clause:" + str(rule.get("id")) if rule else "clause"
        item["requires"] = []
    elif kind == "overall":
        item["rule_id"] = None
        item["title"] = "overall:" + _task_id_of(task)
        item["requires"] = []
    else:
        item["rule_id"] = None
        item["title"] = "opening:" + _task_id_of(task)
        item["proposed"] = _json(dict(terms or {}))
    item["snapshot_digest"] = _digest(
        {"kind": kind, "task_id": item["task_id"], "rule_id": item.get("rule_id"), "binding": binding}
    )
    return item


def _item_stale_reasons(tx: Any, item: Mapping[str, Any]) -> list[str]:
    task = tx.get("tasks", item.get("task_id"))
    if not isinstance(task, Mapping):
        return ["task_missing"]
    kind = item.get("kind")
    terms = item.get("proposed") if kind == "opening" else None
    rule = None
    if kind == "clause":
        spec = task.get("spec") if isinstance(task.get("spec"), Mapping) else {}
        rule = next(
            (
                copy.deepcopy(dict(candidate))
                for candidate in spec.get("acceptance", [])
                if isinstance(candidate, Mapping) and candidate.get("id") == item.get("rule_id")
            ),
            None,
        )
    current = _item_binding(
        tx, task, str(kind), rule=rule, terms=terms
    )
    if current is None:
        return ["current_binding_missing"]
    frozen = item.get("binding") if isinstance(item.get("binding"), Mapping) else {}
    changed = sorted(key for key in frozen if current.get(key) != frozen.get(key))
    if changed:
        reasons: list[str] = []
        for key in changed:
            if key in {"candidate_id", "candidate_generation", "artifacts_digest"}:
                reasons.append("candidate_changed")
            elif key in {"plan_version", "spec_digest"}:
                reasons.append("spec_changed")
            elif key == "verification_digest" or key == "verification_id":
                reasons.append("report_changed")
            else:
                reasons.append("binding_changed:" + key)
        return sorted(set(reasons))
    return []


def _batch_freeze_digest(project_id: str, ledger_id: str, items: list[dict[str, Any]]) -> str:
    return _digest(
        {
            "project_id": project_id,
            "ledger_id": ledger_id,
            "items": [
                {
                    "item_id": item["item_id"],
                    "kind": item["kind"],
                    "task_id": item["task_id"],
                    "snapshot_digest": item["snapshot_digest"],
                }
                for item in items
            ],
        }
    )


# ---------------------------------------------------------------------------
# Acceptance invalidation (same transaction as a withdrawn approval)
# ---------------------------------------------------------------------------


def _mutate_e_rows_for_invalidated_tasks(
    tx: Any,
    affected: set[str],
    now: float,
    *,
    reason: str,
    root_task_id: str,
    withdraw_clause_id: str | None = None,
    withdraw_overall_id: str | None = None,
) -> dict[str, dict[str, Any]]:
    overrides: dict[str, dict[str, Any]] = {}
    for row in tx.items("runtime_meta"):
        rid = str(row.get("id"))
        kind = row.get("kind")
        task_id = row.get("task_id")
        if task_id not in affected:
            continue
        updated: dict[str, Any] | None = None
        if kind == E_CLAUSE_KIND and row.get("status") == "approved":
            updated = copy.deepcopy(dict(row))
            if rid == withdraw_clause_id:
                updated["status"] = "withdrawn"
                updated["withdrawn_at"] = now
                updated["withdrawn_reason"] = reason
            else:
                updated["status"] = "stale"
                updated["invalidated_at"] = now
                updated["invalidated_reason"] = reason
                updated["invalidated_by_root"] = root_task_id
            updated["revision"] = int(row.get("revision", 0)) + 1
        elif kind == E_OVERALL_KIND and row.get("status") == "accepted":
            updated = copy.deepcopy(dict(row))
            if rid == withdraw_overall_id:
                updated["status"] = "withdrawn"
                updated["withdrawn_at"] = now
                updated["withdrawn_reason"] = reason
            else:
                updated["status"] = "invalidated"
                updated["invalidated_at"] = now
                updated["invalidated_reason"] = reason
                updated["invalidated_by_root"] = root_task_id
            updated["revision"] = int(row.get("revision", 0)) + 1
        elif kind == E_OPENING_KIND and row.get("status") in {
            "issued",
            "partially_consumed",
            "consumed",
        }:
            updated = copy.deepcopy(dict(row))
            consumed_before = int(row.get("used_starts", 0)) > 0
            updated["status"] = "revoked"
            updated["revoked_at"] = now
            updated["revoked_reason"] = reason if task_id == root_task_id else "upstream_invalidated"
            updated["revoked_by"] = {"system": "e-review-invalidation", "root_task_id": root_task_id}
            updated["consumed_before_revocation"] = consumed_before
            if consumed_before:
                updated["impact_status"] = "pending"
                updated["impact_required_at"] = now
            updated["revision"] = int(row.get("revision", 0)) + 1
        if updated is not None:
            overrides[rid] = updated
    return overrides


def _invalidate_work_and_dependents_in_tx(
    tx: Any,
    root_task_id: str,
    now: float,
    *,
    reason: str,
    withdraw_clause_id: str | None = None,
    withdraw_overall_id: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Invalidate a task's acceptance and all DAG dependents in this tx.

    This mirrors the existing deterministic revalidation invalidation without
    changing its legacy path: current verification becomes non-current, open
    work is closed, descendants are blocked, and all E approvals/authorities
    for affected tasks are withdrawn/stale/revoked in the same transaction.
    """

    task_rows = {row["id"]: copy.deepcopy(dict(row)) for row in tx.items("tasks")}
    if root_task_id not in task_rows:
        raise EReviewError("unknown task", reason="task_missing")
    affected = _descendants(task_rows, root_task_id)
    topo = [tid for tid in _topological_tasks(task_rows) if tid in affected]
    rows_by_table = {
        table: {row["id"]: copy.deepcopy(dict(row)) for row in tx.items(table)}
        for table in ("tasks", "activity_attempts", "candidates", "verifications", "timers")
    }
    changed_ids: dict[str, set[str]] = {table: set() for table in rows_by_table}

    def update(table: str, row: dict[str, Any]) -> None:
        rows_by_table[table][row["id"]] = row
        changed_ids[table].add(row["id"])

    for tid in topo:
        task = copy.deepcopy(rows_by_table["tasks"].get(tid) or task_rows[tid])
        old_status = task.get("status")
        is_root = tid == root_task_id
        # Preserve truly terminal historical states except that dependents of a
        # withdrawn upstream are explicitly blocked if they had live acceptance.
        preserve_terminal = old_status in {"cancelled", "failed", "reconciliation_required"}
        if not preserve_terminal and old_status in {
            "completed", "running", "verifying", "retry_wait", "ready", "pending", "blocked"
        }:
            old_vid = task.get("completion_verification_id") or task.get("current_verification_id")
            if old_vid and old_vid in rows_by_table["verifications"]:
                verif = rows_by_table["verifications"][old_vid]
                if verif.get("task_id") == tid and (
                    verif.get("valid", True) is not False or verif.get("current", True) is not False
                ):
                    verif["valid"] = False
                    verif["current"] = False
                    verif["invalidated_at"] = now
                    verif["invalidated_reason"] = reason if is_root else "upstream_invalidated"
                    verif["invalidated_by"] = _E_SOURCE
                    update("verifications", verif)
                if is_root:
                    task["last_completion_verification_id"] = old_vid
                    task["last_verification_id"] = old_vid
            for aid, attempt in list(rows_by_table["activity_attempts"].items()):
                if attempt.get("task_id") == tid and attempt.get("status") == _OPEN_ATTEMPT:
                    attempt["status"] = "cancelled"
                    attempt["ended_at"] = now
                    attempt["updated_at"] = now
                    attempt["ended_reason"] = "e_review_invalidated"
                    update("activity_attempts", attempt)
            for cid, candidate in list(rows_by_table["candidates"].items()):
                if candidate.get("task_id") == tid and candidate.get("status") in _OPEN_CANDIDATES:
                    candidate["status"] = "invalidated"
                    candidate["updated_at"] = now
                    candidate["invalidated_at"] = now
                    candidate["invalidated_reason"] = reason if is_root else "upstream_invalidated"
                    update("candidates", candidate)
            for timer_id, timer in list(rows_by_table["timers"].items()):
                if timer.get("task_id") == tid and timer.get("status") == "pending":
                    timer["status"] = "cancelled"
                    timer["updated_at"] = now
                    timer["cancelled_at"] = now
                    update("timers", timer)
            if task.get("candidate_attempt_id"):
                task["last_candidate_attempt_id"] = task.get("candidate_attempt_id")
            task["candidate_attempt_id"] = None
            task["candidate_id"] = None
            task["candidate_ready"] = False
            task["verifier_attempt_id"] = None
            task["completion_verification_id"] = None
            task["current_verification_id"] = None
            task["completed_at"] = None
            task["retry_at"] = None
            if is_root:
                task["status"] = "pending"
                task["blocked_reason"] = None
            elif not preserve_terminal:
                task["status"] = "blocked"
                task["blocked_reason"] = "upstream_invalidated"
            task["updated_at"] = now
            update("tasks", task)

    e_overrides = _mutate_e_rows_for_invalidated_tasks(
        tx,
        affected,
        now,
        reason=reason,
        root_task_id=root_task_id,
        withdraw_clause_id=withdraw_clause_id,
        withdraw_overall_id=withdraw_overall_id,
    )
    e_changes = [_change("runtime_meta", row) for row in e_overrides.values()]

    # Build per-task changes for task/attempt/candidate/verification/timer rows.
    old_by_table = {
        table: {row["id"]: row for row in tx.items(table)}
        for table in rows_by_table
    }
    changes_by_task: dict[str, list[dict[str, Any]]] = {tid: [] for tid in affected}
    for table, rows in rows_by_table.items():
        for rid in sorted(changed_ids[table]):
            old = old_by_table[table].get(rid)
            new = rows.get(rid)
            if new is None or old == new:
                continue
            tid = new.get("task_id") if table != "tasks" else new.get("id")
            if tid in changes_by_task:
                changes_by_task[str(tid)].append(_change(table, new))

    events: list[dict[str, Any]] = []
    for tid in topo:
        changes = changes_by_task.get(tid, [])
        if not changes:
            continue
        events.append(
            _event(
                "acceptance.invalidated",
                {"task_id": tid},
                {
                    "reason": reason if tid == root_task_id else "upstream_invalidated",
                    "invalidated_by": _E_SOURCE,
                    "root_task_id": root_task_id,
                    "candidate_generation_unchanged": True,
                },
                changes,
            )
        )
    # E row changes are grouped in one final same-transaction event.
    events.append(
        _event(
            "e.review.invalidated",
            {"task_id": root_task_id},
            {
                "root_task_id": root_task_id,
                "reason": reason,
                "affected_task_ids": sorted(affected),
                "withdrawn_clause_id": withdraw_clause_id,
                "withdrawn_overall_id": withdraw_overall_id,
            },
            e_changes,
        )
    )
    result = {
        "root_task_id": root_task_id,
        "affected_task_ids": sorted(affected),
        "changes": len(e_changes),
        "events": len(events),
    }
    return events, result


def _sync_e_rows_after_external_invalidation_in_tx(
    tx: Any,
    task_ids: list[str] | set[str],
    now: float,
    *,
    reason: str = "evidence_or_upstream_changed",
) -> list[dict[str, Any]]:
    """Queue E invalidation when existing runtime paths invalidated tasks.

    This only rewrites E-owned rows; the caller already changed task state in
    the same transaction.  It is a no-op on old ledgers without E rows.
    """

    affected = {str(tid) for tid in task_ids}
    if not affected:
        return []
    root = sorted(affected)[0]
    overrides = _mutate_e_rows_for_invalidated_tasks(
        tx, affected, now, reason=reason, root_task_id=root
    )
    if not overrides:
        return []
    return [
        _event(
            "e.review.invalidated",
            {"task_id": root},
            {
                "root_task_id": root,
                "reason": reason,
                "affected_task_ids": sorted(affected),
                "sync_only": True,
            },
            [_change("runtime_meta", row) for row in overrides.values()],
        )
    ]


# ---------------------------------------------------------------------------
# Explicit enablement and review provider
# ---------------------------------------------------------------------------


def enable_e_review(
    runtime: Any,
    *,
    key: str,
    project_id: str,
    host_subject: str = "host",
    host_receipt: str = "explicit-confirmation",
) -> dict[str, Any]:
    """Explicitly enable E for one project before any worker attempt exists."""

    key = _text(key, "key")
    project_id = _text(project_id, "project_id")
    host_subject = _text(host_subject, "host_subject")
    host_receipt = _text(host_receipt, "host_receipt")
    request = {
        "op": "e_enable_review",
        "project_id": project_id,
        "host_subject": host_subject,
        "host_receipt": host_receipt,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        if tx.get("runtime_meta", _policy_id(project_id)) is not None:
            raise EReviewError("E review is already enabled for this project", reason="already_enabled")
        tasks = [row for row in tx.items("tasks") if row.get("project_id") == project_id]
        if not tasks:
            raise EReviewError("project has no tasks", reason="project_missing")
        task_ids = {row.get("id") for row in tasks}
        if any(
            row.get("task_id") in task_ids and row.get("kind") == "worker"
            for row in tx.items("activity_attempts")
        ):
            raise EReviewError(
                "E review must be enabled before a task has any formal worker attempt",
                reason="task_has_history",
            )
        row = {
            "id": _policy_id(project_id),
            "kind": E_POLICY_KIND,
            "policy_version": E_POLICY_VERSION,
            "status": "enabled",
            "project_id": project_id,
            "ledger_id": _ledger_identity(runtime, tx),
            "enabled_at": now,
            "enabled_by_key": key,
            "host_subject": host_subject,
            "host_receipt": host_receipt,
            "clause_source": "human_review",
        }
        event = _event(
            "e.policy.enabled",
            {"project_id": project_id},
            {"policy_version": E_POLICY_VERSION, "host_subject": host_subject},
            [_change("runtime_meta", row)],
        )
        return [event], {"enabled": True, "policy": copy.deepcopy(row)}

    result = copy.deepcopy(runtime._transact(key, request, decide))
    # A deterministic verifier needs E's per-clause evidence provider.  This
    # is best-effort for custom callable policies, which are still guarded by
    # the explicit E completion precheck below.
    try:
        install_e_review_provider(runtime)
    except Exception:
        pass
    return result


class EHumanReviewProvider:
    """Trusted human-review provider backed by current E clause approvals."""

    def __init__(self, runtime: Any, previous: Any = None) -> None:
        self.runtime = runtime
        self.previous = previous

    def _previous_result(self, context: Mapping[str, Any]) -> Any:
        if self.previous is None:
            return None
        provider = self.previous
        try:
            if callable(provider):
                return provider(**dict(context))
            for name in (
                "review", "evaluate", "provide", "approve", "get_evidence",
                "lookup", "get", "verify",
            ):
                fn = getattr(provider, name, None)
                if callable(fn):
                    return fn(**dict(context))
        except TypeError:
            # Custom callables may accept positional/less-specific context.
            if callable(provider):
                return provider(context)
            raise
        return None

    def review(self, task: Mapping[str, Any] | None = None, candidate: Mapping[str, Any] | None = None,
               rule: Mapping[str, Any] | None = None, **context: Any) -> Any:
        base_context = dict(context)
        base_context.update({"task": task, "candidate": candidate, "rule": rule})
        previous = self._previous_result(base_context)
        if previous is not None:
            return previous
        if not isinstance(task, Mapping) or not isinstance(candidate, Mapping) or not isinstance(rule, Mapping):
            return None
        task_id = task.get("task_id") or task.get("id")
        if not isinstance(task_id, str) or not task_id:
            return None
        project_id = task.get("project_id")
        if not e_review_enabled(self.runtime, str(project_id)):
            return None
        row = self.runtime.get("runtime_meta", _clause_id(task_id, str(rule.get("id"))))
        if not (
            isinstance(row, Mapping)
            and row.get("kind") == E_CLAUSE_KIND
            and row.get("status") == "approved"
        ):
            return None
        binding = row.get("binding") if isinstance(row.get("binding"), Mapping) else {}
        expected = {
            "task_id": task_id,
            "rule_id": rule.get("id"),
            "candidate_id": candidate.get("id"),
            "candidate_generation": candidate.get("candidate_generation"),
            "artifacts_digest": candidate.get("artifacts_digest"),
            "spec_digest": task.get("spec_digest"),
        }
        if any(binding.get(key) != value for key, value in expected.items()):
            return None
        # A changed report invalidates overall acceptance but a clause
        # approval remains tied to the same clause/candidate/artifact/spec.
        return {
            "approved": True,
            "approval_id": row.get("id"),
            "approver": row.get("host", {}).get("subject"),
            "reviewer": row.get("host", {}).get("subject"),
            "evidence_id": row.get("id"),
            "task_id": task_id,
            "rule_id": rule.get("id"),
            "candidate_id": candidate.get("id"),
            "candidate_generation": candidate.get("candidate_generation"),
            "spec_digest": task.get("spec_digest"),
            "artifacts_digest": candidate.get("artifacts_digest"),
            "plan_version": task.get("plan_version"),
            "provider": "e-review",
            "e_approval_revision": row.get("revision", 0),
        }

    __call__ = review


def install_e_review_provider(runtime: Any) -> bool:
    """Install E's human-review evidence provider on a deterministic verifier.

    Existing trusted human-review providers stay authoritative: the E lookup
    is only used when the previous provider returns no decision.  Returns
    ``False`` for custom policies that do not expose ``human_review_provider``.
    """

    policy = runtime._get_trusted_policy() if hasattr(runtime, "_get_trusted_policy") else None
    if policy is None or not hasattr(policy, "human_review_provider"):
        return False
    previous = getattr(policy, "human_review_provider", None)
    if isinstance(previous, EHumanReviewProvider) and previous.runtime is runtime:
        return False
    # An operator-supplied trusted human-review provider remains authoritative
    # and is not silently replaced.  E still enforces its own per-clause
    # precheck at completion, so both trusted sources can be required.
    if previous is not None:
        return False
    policy.human_review_provider = EHumanReviewProvider(runtime, previous)
    return True


def restore_e_review_provider(runtime: Any) -> bool:
    """Re-attach E's provider on reopen only for an already-enabled ledger."""

    store = getattr(runtime, "store", None)
    if store is None:
        return False
    try:
        rows = store.items("runtime_meta")
    except Exception:
        # Opening a damaged legacy ledger must still reach the existing
        # recover/rebuild path rather than fail in this optional E hook.
        return False
    if not any(
        row.get("kind") == E_POLICY_KIND and row.get("status") == "enabled"
        for row in rows
    ):
        return False
    return install_e_review_provider(runtime)


# ---------------------------------------------------------------------------
# Opening authorization issue/consume and E authority guards
# ---------------------------------------------------------------------------


def _issue_opening_in_tx(
    runtime: Any,
    tx: Any,
    task: Mapping[str, Any],
    *,
    host: Mapping[str, Any],
    terms: Mapping[str, Any],
    now: float,
    origin_key: str,
    batch_id: str | None = None,
    item_id: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    task_id = _task_id_of(task)
    policy = _policy(tx, task.get("project_id"))
    if policy is None:
        raise EReviewError("E review is not enabled for this project", reason="e_policy_not_enabled")
    if not _policy_ledger_current(tx, policy):
        raise EReviewError(
            "the E policy belongs to another ledger instance or storage location",
            reason="ledger_identity_changed",
        )
    if not _opening_task_eligible(task):
        raise EReviewError(
            "opening authorization requires a ready task",
            reason="task_not_ready",
            details={"task_status": task.get("status")},
        )
    if _active_opening_rows(tx, task_id):
        raise EReviewError(
            "an unconsumed opening authorization is already active",
            reason="opening_authorization_active",
        )
    if _pending_impacts(tx, task_id):
        raise EReviewError(
            "a consumed opening revocation awaits impact reconciliation",
            reason="revocation_impact_pending",
        )
    deps_ok, dep_reasons = _deps_e_ready(tx, task)
    if not deps_ok:
        raise EReviewError(
            "upstream review acceptance is not current",
            reason="dependency_not_accepted",
            details={"reasons": dep_reasons},
        )
    scope = _opening_terms(task_id, terms)["scope"]
    max_starts = terms.get("max_starts", 1)
    expires_at = terms.get("expires_at")
    if isinstance(max_starts, bool) or not isinstance(max_starts, int) or max_starts < 1:
        raise EReviewError("max_starts must be positive", reason="max_starts_invalid")
    if expires_at is not None:
        expires_at = _finite(expires_at, "expires_at")
        if expires_at <= now:
            raise EReviewError("opening authorization is already expired", reason="authorization_expired")
    auth_id = _make_id("eoa", batch_id or origin_key, task_id, host.get("claim_digest"), now)
    row = {
        "id": _opening_id(auth_id),
        "kind": E_OPENING_KIND,
        "authorization_id": auth_id,
        "ledger_id": _ledger_identity(runtime, tx),
        "project_id": task.get("project_id"),
        "task_id": task_id,
        "plan_version": task.get("plan_version"),
        "spec_digest": task.get("spec_digest"),
        "issued_generation": task.get("candidate_generation", 0),
        "status": "issued",
        "scope": copy.deepcopy(scope),
        "max_starts": int(max_starts),
        "allow_quota_resume": terms.get("allow_quota_resume") is True,
        "quota_resumes": [],
        "used_starts": 0,
        "consumed_attempt_ids": [],
        "consumed_generations": [],
        "issued_at": now,
        "expires_at": expires_at,
        "issued_by": copy.deepcopy(dict(host)),
        "origin_key": origin_key,
        "batch_id": batch_id,
        "item_id": item_id,
        "revision": 1,
    }
    event = _event(
        "e.opening.issued",
        {"task_id": task_id, "authorization_id": auth_id},
        {"max_starts": int(max_starts), "scope": copy.deepcopy(scope), "batch_id": batch_id, "item_id": item_id},
        [_change("runtime_meta", row)],
    )
    return [event], row


def _select_start_authorization(tx: Any, task: Mapping[str, Any], now: float, ledger_id: str) -> tuple[dict[str, Any] | None, str]:
    task_id = _task_id_of(task)
    rows = []
    for row in tx.items("runtime_meta"):
        if row.get("kind") == E_OPENING_KIND and row.get("task_id") == task_id:
            rows.append(row)
    available = []
    for row in rows:
        if (row.get("ledger_id") != ledger_id
                or row.get("project_id") != task.get("project_id")
                or row.get("scope") != {"operation": "task_worker_start", "task_id": task_id}
                or row.get("plan_version") != task.get("plan_version")):
            continue
        if row.get("status") not in {"issued", "partially_consumed"}:
            continue
        if int(row.get("used_starts", 0)) >= int(row.get("max_starts", 0)):
            continue
        expires_at = row.get("expires_at")
        if expires_at is not None and float(expires_at) <= now:
            continue
        if row.get("spec_digest") != task.get("spec_digest"):
            continue
        available.append(copy.deepcopy(dict(row)))
    if available:
        available.sort(key=lambda row: (str(row.get("issued_at", "")), str(row.get("id"))))
        return available[-1], "ok"
    revoked_for_task = [
        row
        for row in rows
        if row.get("status") == "revoked"
        and (
            row.get("spec_digest") == task.get("spec_digest")
        )
    ]
    if revoked_for_task:
        return None, "e_authority_revoked"
    if any(row.get("status") in {"issued", "partially_consumed"} for row in rows):
        return None, "opening_authorization_stale_or_exhausted"
    if any(row.get("status") in {"consumed", "exhausted"} for row in rows):
        return None, "opening_authorization_exhausted"
    return None, "opening_authorization_missing"


def check_quota_resume(tx: Any, task: Mapping[str, Any], round_id: str, now: float):
    """Resolve the original approval from the immutable first attempt, never a new grant."""
    from . import c_control as C

    policy = _policy(tx, task.get("project_id"))
    if policy is None:
        return None
    tid = _task_id_of(task)
    state = C._load_state(tx, tid)
    current = state.get("round") or {}
    prior = state.get("c_attempt") or {}
    ids = current.get("attempt_ids") or []
    if (not ids or current.get("round_id") != round_id or current.get("status") != "waiting"
            or current.get("current_attempt_id") != ids[-1]
            or prior.get("attempt_id") != ids[-1]
            or (prior.get("revocation") or {}).get("continuation_class") != "quota"):
        raise EReviewError("not a waiting quota interruption", reason="resume_binding_mismatch")
    auth = _consumed_authorization_for_attempt(tx, task, ids[0])
    if (not auth or auth.get("allow_quota_resume") is not True
            or auth.get("plan_version") != task.get("plan_version")
            or auth.get("scope") != {"operation": "task_worker_start", "task_id": tid}
            or not _policy_ledger_current(tx, policy)
            or _pending_impacts(tx, tid) or not _deps_e_ready(tx, task)[0]):
        raise EReviewError("quota resume not authorized", reason="quota_resume_not_authorized")
    if auth.get("expires_at") is not None and now >= auth["expires_at"]:
        raise EReviewError("quota resume expired", reason="authorization_expired")
    used = current["auto_continuations_used"]
    if used >= C.C_MAX_AUTO_CONTINUATIONS:
        raise EReviewError("automatic resume limit", reason="auto_continuation_limit")
    if used and current["progress_serial"] <= current["last_auto_progress_serial"]:
        raise EReviewError("no verified progress", reason="no_progress_since_last_auto")
    if current["remaining_ms"] <= 0:
        raise EReviewError("budget exhausted", reason="budget_exhausted")
    return auth


def consume_e_opening_for_start_in_tx(
    runtime: Any,
    tx: Any,
    task: Mapping[str, Any],
    *,
    attempt_id: str,
    generation: int,
    now: float,
    auto_resume_round: str | None = None,
) -> dict[str, Any] | None:
    """Consume one opening start in the same transaction as worker creation.

    Returns ``None`` on any ledger where E was never explicitly enabled.
    Raises :class:`EReviewError` before any work starts when E is enabled and
    the authorization, dependency, expiry or count check fails.
    """

    project_id = task.get("project_id")
    policy = _policy(tx, project_id if isinstance(project_id, str) else None)
    if policy is None:
        return None
    if not _policy_ledger_current(tx, policy):
        raise EReviewError(
            "the E policy belongs to another ledger instance or storage location",
            reason="ledger_identity_changed",
        )
    if _pending_impacts(tx, _task_id_of(task)):
        raise EReviewError(
            "a consumed revocation awaits impact reconciliation",
            reason="revocation_impact_pending",
        )
    deps_ok, dep_reasons = _deps_e_ready(tx, task)
    if not deps_ok:
        raise EReviewError(
            "upstream review acceptance is not current",
            reason="dependency_not_accepted",
            details={"reasons": dep_reasons},
        )
    if auto_resume_round is not None:
        auth = check_quota_resume(tx, task, auto_resume_round, now)
        why = "quota_resume_not_authorized"
    else:
        auth, why = _select_start_authorization(tx, task, now, _ledger_identity(runtime, tx))
    if auth is None:
        raise EReviewError(
            "no usable E opening authorization",
            reason=why,
            details={"task_id": _task_id_of(task)},
        )
    updated = copy.deepcopy(auth)
    if auto_resume_round is not None:
        updated["quota_resumes"].append({"round_id": auto_resume_round, "attempt_id": attempt_id,
                                         "generation": generation, "at": now})
    else:
        updated["used_starts"] = int(auth.get("used_starts", 0)) + 1
    updated["status"] = "consumed" if updated["used_starts"] >= int(auth["max_starts"]) else "partially_consumed"
    updated.setdefault("consumed_attempt_ids", []).append(attempt_id)
    updated.setdefault("consumed_generations", []).append(int(generation))
    updated["first_consumed_at"] = auth.get("first_consumed_at") or now
    updated["last_consumed_at"] = now
    updated["consumed_generation"] = int(generation)
    updated["last_consumed_attempt_id"] = attempt_id
    updated["revision"] = int(auth.get("revision", 0)) + 1

    changes = [_change("runtime_meta", updated)]
    events: list[dict[str, Any]] = []
    # A new execution cannot inherit a prior task-wide acceptance.
    existing_overall = _overall_row(tx, _task_id_of(task))
    if existing_overall is not None and existing_overall.get("status") == "accepted":
        invalid = copy.deepcopy(existing_overall)
        invalid["status"] = "invalidated"
        invalid["invalidated_at"] = now
        invalid["invalidated_reason"] = "new_execution_started"
        invalid["invalidated_by_authorization_id"] = auth.get("authorization_id")
        invalid["revision"] = int(existing_overall.get("revision", 0)) + 1
        changes.append(_change("runtime_meta", invalid))

    event = _event(
        "e.quota_resume.consumed" if auto_resume_round is not None else "e.opening.consumed",
        {"task_id": _task_id_of(task), "authorization_id": auth.get("authorization_id")},
        {
            "used_starts": updated["used_starts"],
            "resume_round": auto_resume_round,
            "max_starts": updated["max_starts"],
            "attempt_id": attempt_id,
            "candidate_generation": generation,
        },
        changes,
    )
    events.append(event)
    return {
        "authorization": updated,
        "events": events,
        "changes": changes,
        "authorization_id": auth.get("authorization_id"),
        "used_starts": updated["used_starts"],
        "remaining_starts": int(updated["max_starts"]) - int(updated["used_starts"]),
    }


def _consumed_authorization_for_attempt(
    reader: Any, task: Mapping[str, Any], attempt_id: str | None = None
) -> dict[str, Any] | None:
    task_id = _task_id_of(task)
    target_attempt = attempt_id or task.get("candidate_attempt_id")
    if not isinstance(target_attempt, str) or not target_attempt:
        return None
    current_ledger = _ledger_identity(None, reader)
    matches: list[dict[str, Any]] = []
    for row in reader.items("runtime_meta"):
        if row.get("kind") != E_OPENING_KIND or row.get("task_id") != task_id:
            continue
        if row.get("ledger_id") != current_ledger:
            continue
        if row.get("project_id") != task.get("project_id"):
            continue
        if target_attempt in (row.get("consumed_attempt_ids") or []):
            matches.append(copy.deepcopy(dict(row)))
    if not matches:
        return None
    # Prefer a non-revoked matching authorization; if any matching auth for
    # this attempt is revoked, the authority is closed.
    if any(row.get("status") == "revoked" for row in matches):
        return None
    allowed = [
        row
        for row in matches
        if row.get("status") in {"consumed", "partially_consumed"}
        and row.get("spec_digest") == task.get("spec_digest")
    ]
    return allowed[-1] if allowed else None


def e_authority_gate(reader: Any, task_id: str, *, attempt_id: str | None = None) -> dict[str, Any]:
    """Read-only E authority gate used by C and existing dispatch paths."""

    task = reader.get("tasks", task_id)
    if not isinstance(task, Mapping):
        return {"allowed": True, "reason": "e_disabled", "enabled": False}
    policy = _policy(reader, task.get("project_id"))
    if policy is None:
        return {"allowed": True, "reason": "e_disabled", "enabled": False}
    if not _policy_ledger_current(reader, policy):
        return {
            "allowed": False,
            "enabled": True,
            "reason": "e_ledger_identity_changed",
            "task_id": task_id,
        }
    target_attempt = attempt_id or task.get("candidate_attempt_id")
    if isinstance(target_attempt, str) and target_attempt:
        attempt_row = reader.get("activity_attempts", target_attempt)
        if (
            not isinstance(attempt_row, Mapping)
            or attempt_row.get("task_id") != task_id
        ):
            return {
                "allowed": False,
                "enabled": True,
                "reason": "e_attempt_binding_mismatch",
                "task_id": task_id,
                "attempt_id": target_attempt,
            }
    auth = _consumed_authorization_for_attempt(reader, task, attempt_id)
    if auth is None:
        return {
            "allowed": False,
            "enabled": True,
            "reason": "e_authority_revoked_or_missing",
            "task_id": task_id,
        }
    return {
        "allowed": True,
        "enabled": True,
        "reason": "allowed",
        "task_id": task_id,
        "authorization_id": auth.get("authorization_id"),
    }


def assert_e_tool_authority_in_reader(reader: Any, task_id: str, operation: str, *, attempt_id: str | None = None) -> None:
    gate = e_authority_gate(reader, task_id, attempt_id=attempt_id)
    if not gate.get("allowed"):
        raise EReviewError(
            f"E authority closed for {operation}: {gate.get('reason')}",
            reason=str(gate.get("reason") or "e_authority_closed"),
            details=gate,
        )


def assert_e_verifier_start_allowed_in_tx(tx: Any, task: Mapping[str, Any], operation: str = "start_verifier") -> None:
    if _policy(tx, task.get("project_id")) is None:
        return
    _require_current_policy(tx, task.get("project_id"))
    assert_e_tool_authority_in_reader(tx, _task_id_of(task), operation)


def assert_e_completion_preconditions_in_tx(
    tx: Any,
    task: Mapping[str, Any],
    candidate: Mapping[str, Any],
    spec: Mapping[str, Any],
) -> None:
    if _policy(tx, task.get("project_id")) is None:
        return
    _require_current_policy(tx, task.get("project_id"))
    assert_e_tool_authority_in_reader(tx, _task_id_of(task), "complete")
    for rule in spec.get("acceptance", []):
        if isinstance(rule, Mapping) and rule.get("type") == "human_review":
            if _current_clause_approval(tx, task, rule) is None:
                raise EReviewError(
                    f"human clause {rule.get('id')!r} is not currently approved in E",
                    reason="e_clause_not_approved",
                    details={"task_id": _task_id_of(task), "rule_id": rule.get("id")},
                )


def assert_e_adoption_allowed_in_tx(
    tx: Any, task: Mapping[str, Any], origin: Mapping[str, Any]
) -> None:
    if _policy(tx, task.get("project_id")) is None:
        return
    _require_current_policy(tx, task.get("project_id"))
    assert_e_tool_authority_in_reader(
        tx, _task_id_of(task), "adopt_reconciled_candidate", attempt_id=str(origin.get("id") or "")
    )


# ---------------------------------------------------------------------------
# Public batch API: freeze, prepare, resume, inspect
# ---------------------------------------------------------------------------


def _batch_row(tx: Any, batch_id: str) -> dict[str, Any]:
    row = tx.get("runtime_meta", _batch_id(batch_id))
    if not isinstance(row, Mapping) or row.get("kind") != E_BATCH_KIND:
        raise EReviewError(f"unknown review batch {batch_id!r}", reason="batch_missing")
    return copy.deepcopy(dict(row))


def _collect_freeze_items(
    tx: Any,
    tasks: dict[str, dict[str, Any]],
    task_ids: list[str],
    *,
    include_opening: bool,
    include_clauses: bool,
    include_overall: bool,
    opening_terms: Mapping[str, Any] | None,
) -> list[dict[str, Any]]:
    topo = _topological_tasks(tasks)
    selected = [tid for tid in topo if tid in set(task_ids)]
    terms_map = dict(opening_terms or {})
    items: list[dict[str, Any]] = []
    topo_pos = {tid: index for index, tid in enumerate(topo)}
    pending_items: list[tuple[int, int, dict[str, Any]]] = []
    for tid in selected:
        task = tasks[tid]
        # Display order: opening, clauses in plan order, overall.
        if include_opening and _opening_task_eligible(task):
            if not _active_opening_rows(tx, tid):
                terms = _opening_terms(tid, terms_map.get(tid))
                raw = _build_item(tx, task, 0, "opening", terms=terms)
                pending_items.append(
                    (topo_pos[tid], 0, {**raw, "proposed": _json(terms)})
                )
        if include_clauses:
            spec = task.get("spec") if isinstance(task.get("spec"), Mapping) else {}
            for rule in spec.get("acceptance", []):
                if not isinstance(rule, Mapping) or rule.get("type") != "human_review":
                    continue
                if _current_clause_approval(tx, task, rule) is not None:
                    continue
                if _clause_binding(tx, task, rule) is None:
                    continue
                raw = _build_item(tx, task, 0, "clause", rule=rule)
                pending_items.append((topo_pos[tid], 1, raw))
        if include_overall and task.get("status") == "completed":
            if _overall_binding(tx, task) is not None and not _overall_effective_in_tx(tx, tid)[0]:
                raw = _build_item(tx, task, 0, "overall")
                pending_items.append((topo_pos[tid], 2, raw))
    # Stable display order: task topo, then opening/clauses/overall.
    pending_items.sort(key=lambda entry: (entry[0], entry[1], str(entry[2].get("rule_id") or "")))
    for index, (_pos, _prio, item) in enumerate(pending_items, start=1):
        item["item_id"] = str(index)
        item["number"] = index
        # snapshot_digest is independent of the user-facing number.
        item["snapshot_digest"] = _digest(
            {
                "kind": item["kind"],
                "task_id": item["task_id"],
                "rule_id": item.get("rule_id"),
                "binding": item["binding"],
                "proposed": item.get("proposed"),
            }
        )
        items.append(item)
    return items


def freeze_review_batch(
    runtime: Any,
    *,
    key: str,
    project_id: str,
    task_ids: list[str] | tuple[str, ...] | None = None,
    include_opening: bool = True,
    include_clauses: bool = True,
    include_overall: bool = True,
    opening_terms: Mapping[str, Any] | None = None,
    batch_id: str | None = None,
) -> dict[str, Any]:
    """Freeze immutable review items and their supporting evidence snapshot."""

    key = _text(key, "key")
    project_id = _text(project_id, "project_id")
    provided = list(task_ids) if task_ids is not None else None
    provided_batch = batch_id or ("ebatch_" + uuid.uuid4().hex[:16])
    _text(provided_batch, "batch_id")
    request = {
        "op": "e_freeze_review_batch",
        "project_id": project_id,
        "task_ids": sorted(provided) if provided is not None else None,
        "include_opening": bool(include_opening),
        "include_clauses": bool(include_clauses),
        "include_overall": bool(include_overall),
        "opening_terms": _json(dict(opening_terms or {})),
        "batch_id": provided_batch,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        policy = _policy(tx, project_id)
        if policy is None:
            raise EReviewError("E review is not explicitly enabled", reason="e_policy_not_enabled")
        if not _policy_ledger_current(tx, policy):
            raise EReviewError(
                "the E policy belongs to another ledger instance or storage location",
                reason="ledger_identity_changed",
            )
        tasks = {
            str(row["id"]): copy.deepcopy(dict(row))
            for row in tx.items("tasks")
            if row.get("project_id") == project_id
        }
        if not tasks:
            raise EReviewError("project has no tasks", reason="project_missing")
        selected = sorted(tasks) if provided is None else list(provided or [])
        unknown = sorted(set(selected).difference(tasks))
        if unknown:
            raise EReviewError("batch names unknown tasks", reason="task_missing", details={"tasks": unknown})
        if tx.get("runtime_meta", _batch_id(provided_batch)) is not None:
            raise EReviewError("review batch id already exists", reason="batch_already_exists")
        ledger_id = _ledger_identity(runtime, tx)
        items = _collect_freeze_items(
            tx,
            tasks,
            selected,
            include_opening=include_opening,
            include_clauses=include_clauses,
            include_overall=include_overall,
            opening_terms=opening_terms,
        )
        cards = [_task_card(tx, tasks[tid]) for tid in selected]
        freeze_digest = _batch_freeze_digest(project_id, ledger_id, items)
        row = {
            "id": _batch_id(provided_batch),
            "kind": E_BATCH_KIND,
            "batch_id": provided_batch,
            "project_id": project_id,
            "ledger_id": ledger_id,
            "status": "frozen",
            "created_at": now,
            "created_by_key": key,
            "freeze_digest": freeze_digest,
            "items": copy.deepcopy(items),
            "task_cards": copy.deepcopy(cards),
            "pending": {},
            "decisions": {},
            "selections_requested": {},
            "revision": 0,
            "round": 0,
        }
        event = _event(
            "e.batch.frozen",
            {"batch_id": provided_batch, "project_id": project_id},
            {
                "freeze_digest": freeze_digest,
                "item_count": len(items),
                "item_ids": [item["item_id"] for item in items],
            },
            [_change("runtime_meta", row)],
        )
        return [event], {"batch": copy.deepcopy(row), "batch_id": provided_batch}

    result = copy.deepcopy(runtime._transact(key, request, decide))
    return get_review_batch(runtime, provided_batch) if result.get("batch_id") else result


def _batch_view(runtime: Any, row: Mapping[str, Any]) -> dict[str, Any]:
    view = copy.deepcopy(dict(row))
    current_ledger = _ledger_identity(runtime, runtime.store)
    ledger_current = row.get("ledger_id") == current_ledger
    view["ledger_current"] = ledger_current
    view["current_ledger_id"] = current_ledger
    view["items_view"] = []
    for item in row.get("items", []) or []:
        item_copy = copy.deepcopy(dict(item))
        reasons: list[str] = []
        try:
            # Use a read-only transaction view through the store when possible.
            reasons = _item_stale_reasons(runtime.store, item)
        except Exception as exc:  # view is diagnostic, never a grant
            reasons = ["view_error:" + type(exc).__name__]
        if not ledger_current:
            reasons = ["ledger_identity_changed", *reasons]
        item_copy["current"] = not reasons
        item_copy["stale_reasons"] = reasons
        item_copy["decision"] = copy.deepcopy((row.get("decisions") or {}).get(item.get("item_id")))
        view["items_view"].append(item_copy)
    pending = row.get("pending") or {}
    decisions = row.get("decisions") or {}
    view["pending_item_ids"] = sorted(pending, key=lambda value: int(value))
    view["pending_count"] = len(pending)
    view["decision_count"] = len(decisions)
    if pending:
        view["status"] = "in_progress"
    elif decisions:
        view["status"] = "partially_decided" if len(decisions) < len(row.get("items", []) or []) else "decided"
    else:
        view["status"] = "frozen"
    return view


def get_review_batch(runtime: Any, batch_id: str) -> dict[str, Any]:
    row = _batch_row(runtime.store, batch_id)
    return _batch_view(runtime, row)


def make_e_batch_decision_claim(
    runtime: Any, batch_id: str, item_id: str, decision: str
) -> dict[str, Any]:
    """Build the canonical unsigned claim a host must authenticate."""

    batch = _batch_row(runtime.store, batch_id)
    item = next(
        (item for item in batch.get("items", []) if str(item.get("item_id")) == str(item_id)),
        None,
    )
    if item is None:
        raise EReviewError("unknown review item", reason="item_missing")
    normalized = _normalize_decision(decision)
    return {
        "kind": E_DECISION_CLAIM_KIND,
        "action": "decide_batch_item",
        "project_id": batch.get("project_id"),
        "ledger_id": batch.get("ledger_id"),
        "batch_id": batch.get("batch_id"),
        "batch_freeze_digest": batch.get("freeze_digest"),
        "item_id": str(item.get("item_id")),
        "item_digest": item.get("snapshot_digest"),
        "task_id": item.get("task_id"),
        "decision": normalized,
    }


def _normalize_decision(value: Any) -> str:
    if not isinstance(value, str):
        raise EReviewError("decision must be approve or reject", reason="decision_invalid")
    normalized = _DECISIONS.get(value.strip().lower())
    if normalized is None:
        raise EReviewError("decision must be approve or reject", reason="decision_invalid")
    return normalized


def _normalize_selections(selections: Any) -> dict[str, str]:
    if selections is None:
        return {}
    if not isinstance(selections, Mapping):
        raise EReviewError("selections must be a mapping of item id to decision", reason="selections_invalid")
    result: dict[str, str] = {}
    for raw_key, raw_value in selections.items():
        key = str(raw_key)
        # Accept the UI-style "1" and numeric 1 keys.
        if isinstance(raw_value, Mapping):
            raw_value = raw_value.get("decision")
        if raw_value is None:
            continue
        if isinstance(raw_value, str) and raw_value.strip().lower() in {"abstain", "skip", ""}:
            continue
        decision = _normalize_decision(raw_value)
        if key in result:
            raise EReviewError("duplicate review selection", reason="selection_duplicate")
        result[key] = decision
    return result


def _auth_for_batch_item(
    runtime: Any,
    batch: Mapping[str, Any],
    item: Mapping[str, Any],
    decision: str,
    claim: Any,
) -> dict[str, Any]:
    expected = {
        "kind": E_DECISION_CLAIM_KIND,
        "action": "decide_batch_item",
        "project_id": batch.get("project_id"),
        "ledger_id": batch.get("ledger_id"),
        "batch_id": batch.get("batch_id"),
        "batch_freeze_digest": batch.get("freeze_digest"),
        "item_id": str(item.get("item_id")),
        "item_digest": item.get("snapshot_digest"),
        "task_id": item.get("task_id"),
        "decision": decision,
    }
    return _authenticate_claim(runtime, claim, expected)


def prepare_review_batch(
    runtime: Any,
    *,
    key: str,
    batch_id: str,
    selections: Mapping[str, Any],
    host_claims: Mapping[str, Any],
) -> dict[str, Any]:
    """Authenticate every selected item once and persist resumable intents."""

    key = _text(key, "key")
    batch_id = _text(batch_id, "batch_id")
    normalized = _normalize_selections(selections)
    if not isinstance(host_claims, Mapping):
        raise EReviewError("host_claims must be a mapping", reason="host_claims_invalid")
    request = {
        "op": "e_prepare_review_batch",
        "batch_id": batch_id,
        "selections": copy.deepcopy(dict(selections)),
        "host_claims": _json(dict(host_claims)),
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        batch = _batch_row(tx, batch_id)
        if _ledger_identity(runtime, tx) != batch.get("ledger_id"):
            raise EReviewError("review batch ledger identity changed", reason="ledger_identity_changed")
        if batch.get("pending"):
            raise EReviewError(
                "review batch already has pending decisions; resume it first",
                reason="batch_pending_decisions",
            )
        _require_current_policy(tx, batch.get("project_id"))
        by_id = {str(item.get("item_id")): item for item in batch.get("items", [])}
        unknown = sorted(set(normalized).difference(by_id))
        if unknown:
            raise EReviewError("selection names unknown item(s)", reason="item_missing", details={"items": unknown})
        pending: dict[str, dict[str, Any]] = {}
        round_token = f"r{int(batch.get('round', 0)) + 1}"
        for item_id in sorted(normalized, key=lambda value: int(value)):
            item = by_id[item_id]
            if item_id in (batch.get("decisions") or {}):
                raise EReviewError(
                    "review item already has a recorded decision",
                    reason="item_already_decided",
                    details={"item_id": item_id},
                )
            decision = normalized[item_id]
            claim = host_claims.get(item_id)
            if claim is None:
                # Accept numeric keys in host_claims as supplied by callers.
                claim = host_claims.get(int(item_id)) if item_id.isdigit() else None
            if claim is None:
                raise EReviewError(
                    "a host claim is required for each selected decision",
                    reason="host_claim_missing",
                    details={"item_id": item_id},
                )
            host = _auth_for_batch_item(runtime, batch, item, decision, claim)
            pending[item_id] = {
                "decision": decision,
                "host": host,
                "round_token": round_token,
                "prepared_at": now,
            }
        updated = copy.deepcopy(batch)
        updated["pending"] = pending
        updated["selections_requested"] = copy.deepcopy(normalized)
        updated["round"] = int(batch.get("round", 0)) + 1
        updated["revision"] = int(batch.get("revision", 0)) + 1
        updated["prepared_at"] = now
        event = _event(
            "e.batch.decisions_prepared",
            {"batch_id": batch_id},
            {
                "round_token": round_token,
                "item_ids": sorted(pending, key=lambda value: int(value)),
                "decisions": {item_id: row["decision"] for item_id, row in pending.items()},
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {"batch": copy.deepcopy(updated), "batch_id": batch_id}

    runtime._transact(key, request, decide)
    return get_review_batch(runtime, batch_id)


def _pending_processing_order(tx: Any, batch: Mapping[str, Any], pending_ids: list[str]) -> list[str]:
    tasks = _task_rows(tx)
    topo = _topological_tasks(tasks)
    pos = {tid: index for index, tid in enumerate(topo)}
    items = {str(item.get("item_id")): item for item in batch.get("items", [])}
    priority = {"clause": 0, "opening": 1, "overall": 2}

    def key(item_id: str) -> tuple[int, int, int]:
        item = items.get(item_id, {})
        return (
            pos.get(str(item.get("task_id")), len(pos)),
            priority.get(str(item.get("kind")), 9),
            int(item_id) if item_id.isdigit() else 10**9,
        )

    return sorted(pending_ids, key=key)


def _apply_pending_batch_item(
    runtime: Any,
    batch_id: str,
    item_id: str,
    round_token: str,
) -> dict[str, Any]:
    key = f"e-batch-item:{batch_id}:{item_id}:{round_token}"
    request = {
        "op": "e_decide_batch_item",
        "batch_id": batch_id,
        "item_id": item_id,
        "round_token": round_token,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        batch = _batch_row(tx, batch_id)
        if batch.get("ledger_id") != _ledger_identity(runtime, tx):
            raise EReviewError("pending review belongs to another ledger", reason="ledger_identity_changed")
        _require_current_policy(tx, batch.get("project_id"))
        pending = (batch.get("pending") or {}).get(item_id)
        if not isinstance(pending, Mapping) or pending.get("round_token") != round_token:
            return [], {
                "batch_id": batch_id,
                "item_id": item_id,
                "skipped": True,
                "reason": "pending_decision_not_found",
            }
        item = next((i for i in batch.get("items", []) if str(i.get("item_id")) == item_id), None)
        if item is None:
            raise EReviewError("frozen item missing", reason="item_missing")
        decision = str(pending.get("decision"))
        host = copy.deepcopy(dict(pending.get("host") or {}))
        stale = _item_stale_reasons(tx, item)
        base_decision: dict[str, Any] = {
            "item_id": item_id,
            "kind": item.get("kind"),
            "task_id": item.get("task_id"),
            "decision": decision,
            "recorded_at": now,
            "host": host,
            "round_token": round_token,
            "snapshot_digest": item.get("snapshot_digest"),
        }
        extra_events: list[dict[str, Any]] = []
        extra_changes: list[dict[str, Any]] = []
        outcome: dict[str, Any]
        if decision == "reject":
            outcome = {**base_decision, "status": "rejected", "reason": "reviewer_rejected"}
            decision_id = _make_id("edec", batch_id, item_id, round_token, "reject")
        elif stale:
            outcome = {
                **base_decision,
                "status": "stale",
                "reason": "frozen_snapshot_stale",
                "stale_reasons": stale,
            }
            decision_id = _make_id("edec", batch_id, item_id, round_token, "stale")
        else:
            try:
                if item.get("kind") == "opening":
                    terms = item.get("proposed") if isinstance(item.get("proposed"), Mapping) else {}
                    ev, auth = _issue_opening_in_tx(
                        runtime,
                        tx,
                        tx.get("tasks", item.get("task_id")),
                        host=host,
                        terms=terms,
                        now=now,
                        origin_key=f"batch:{batch_id}:{item_id}",
                        batch_id=batch_id,
                        item_id=item_id,
                    )
                    extra_events = ev
                    extra_changes = [
                        _change("runtime_meta", auth)
                    ]
                    outcome = {
                        **base_decision,
                        "status": "approved",
                        "reason": "opening_authorization_issued",
                        "authorization_id": auth.get("authorization_id"),
                    }
                elif item.get("kind") == "clause":
                    task = tx.get("tasks", item.get("task_id"))
                    rule = None
                    spec = task.get("spec") if isinstance(task, Mapping) else {}
                    for candidate_rule in spec.get("acceptance", []) if isinstance(spec, Mapping) else []:
                        if isinstance(candidate_rule, Mapping) and candidate_rule.get("id") == item.get("rule_id"):
                            rule = candidate_rule
                            break
                    if not isinstance(task, Mapping) or rule is None:
                        raise EReviewError("clause no longer exists", reason="clause_missing")
                    old = tx.get("runtime_meta", _clause_id(str(item.get("task_id")), str(item.get("rule_id"))))
                    row = {
                        "id": _clause_id(str(item.get("task_id")), str(item.get("rule_id"))),
                        "kind": E_CLAUSE_KIND,
                        "approval_id": old.get("approval_id") if isinstance(old, Mapping) else None,
                        "project_id": task.get("project_id"),
                        "task_id": item.get("task_id"),
                        "rule_id": item.get("rule_id"),
                        "status": "approved",
                        "binding": copy.deepcopy(item.get("binding")),
                        "approved_at": now,
                        "host": host,
                        "batch_id": batch_id,
                        "item_id": item_id,
                        "revision": (int(old.get("revision", 0)) + 1) if isinstance(old, Mapping) else 1,
                    }
                    row["approval_id"] = row.get("approval_id") or _make_id("ecl", row["id"], row["revision"])
                    event = _event(
                        "e.clause.approved",
                        {"task_id": item.get("task_id"), "rule_id": item.get("rule_id")},
                        {"approval_id": row["approval_id"], "binding_summary": item.get("binding")},
                        [_change("runtime_meta", row)],
                    )
                    extra_events = [event]
                    extra_changes = [_change("runtime_meta", row)]
                    outcome = {
                        **base_decision,
                        "status": "approved",
                        "reason": "clause_approved",
                        "approval_id": row["approval_id"],
                    }
                elif item.get("kind") == "overall":
                    task = tx.get("tasks", item.get("task_id"))
                    if not isinstance(task, Mapping):
                        raise EReviewError("task missing", reason="task_missing")
                    prereq = _overall_prerequisite_reasons(tx, task)
                    # Exclude task-not-completed here: that is a stale report
                    # and was already classified by _item_stale_reasons.
                    prereq = [reason for reason in prereq if reason != "task_not_completed"]
                    if prereq:
                        raise EReviewError(
                            "overall acceptance prerequisites are not met",
                            reason="overall_prerequisites_missing",
                            details={"reasons": prereq},
                        )
                    binding = _overall_binding(tx, task)
                    if binding is None or binding != item.get("binding"):
                        raise EReviewError("report binding is stale", reason="report_changed")
                    old = _overall_row(tx, str(item.get("task_id")))
                    row = {
                        "id": _overall_id(str(item.get("task_id"))),
                        "kind": E_OVERALL_KIND,
                        "acceptance_id": old.get("acceptance_id") if isinstance(old, Mapping) else None,
                        "project_id": task.get("project_id"),
                        "task_id": item.get("task_id"),
                        "status": "accepted",
                        "binding": copy.deepcopy(binding),
                        "accepted_at": now,
                        "host": host,
                        "batch_id": batch_id,
                        "item_id": item_id,
                        "clause_approval_ids": {
                            str(rule.get("id")): _current_clause_approval(tx, task, rule).get("approval_id")
                            for rule in _human_rules(task)
                        },
                        "upstream_acceptances": {
                            str(dep_id): _overall_row(tx, str(dep_id))
                            for dep_id in (task.get("spec", {}).get("depends_on", []) or [])
                        },
                        "revision": (int(old.get("revision", 0)) + 1) if isinstance(old, Mapping) else 1,
                    }
                    row["acceptance_id"] = row.get("acceptance_id") or _make_id("eacc", row["id"], row["revision"])
                    event = _event(
                        "e.overall.accepted",
                        {"task_id": item.get("task_id")},
                        {
                            "acceptance_id": row["acceptance_id"],
                            "binding": copy.deepcopy(binding),
                            "clause_approval_ids": copy.deepcopy(row["clause_approval_ids"]),
                        },
                        [_change("runtime_meta", row)],
                    )
                    extra_events = [event]
                    extra_changes = [_change("runtime_meta", row)]
                    outcome = {
                        **base_decision,
                        "status": "approved",
                        "reason": "overall_accepted",
                        "acceptance_id": row["acceptance_id"],
                    }
                else:
                    raise EReviewError("unknown review item kind", reason="item_kind_invalid")
                decision_id = _make_id("edec", batch_id, item_id, round_token, "approve", outcome.get("status"), now)
            except EReviewError as exc:
                # Business prerequisites fail closed as a recorded per-item
                # outcome; independent items in the same batch may continue.
                outcome = {
                    **base_decision,
                    "status": "blocked",
                    "reason": exc.reason,
                    "details": exc.details,
                }
                decision_id = _make_id("edec", batch_id, item_id, round_token, "blocked")
        outcome["decision_id"] = decision_id
        updated = copy.deepcopy(batch)
        updated.setdefault("pending", {}).pop(item_id, None)
        updated.setdefault("decisions", {})[item_id] = copy.deepcopy(outcome)
        updated["revision"] = int(batch.get("revision", 0)) + 1
        updated["updated_at"] = now
        batch_change = _change("runtime_meta", updated)
        final_event = _event(
            "e.batch.decision_recorded",
            {"batch_id": batch_id, "item_id": item_id},
            {**outcome, "remaining_pending": len(updated.get("pending") or {})},
            [batch_change],
        )
        return [*extra_events, final_event], {
            "batch_id": batch_id,
            "item_id": item_id,
            "outcome": copy.deepcopy(outcome),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def resume_review_batch(runtime: Any, batch_id: str) -> dict[str, Any]:
    """Continue all pending items in dependency order after a crash/reopen."""

    batch_id = _text(batch_id, "batch_id")
    row = _batch_row(runtime.store, batch_id)
    if row.get("ledger_id") != _ledger_identity(runtime, runtime.store):
        raise EReviewError(
            "review batch belongs to another ledger instance or storage location",
            reason="ledger_identity_changed",
        )
    _require_current_policy(runtime.store, row.get("project_id"))
    pending_ids = list((row.get("pending") or {}).keys())
    order = _pending_processing_order(runtime.store, row, pending_ids)
    processed: list[dict[str, Any]] = []
    for item_id in order:
        current = _batch_row(runtime.store, batch_id)
        pending = (current.get("pending") or {}).get(item_id)
        if not isinstance(pending, Mapping):
            continue
        result = _apply_pending_batch_item(
            runtime, batch_id, item_id, str(pending.get("round_token"))
        )
        if not result.get("skipped"):
            processed.append(result.get("outcome") or {})
    view = get_review_batch(runtime, batch_id)
    view["processed"] = processed
    return view


def submit_review_batch(
    runtime: Any,
    *,
    key: str,
    batch_id: str,
    selections: Mapping[str, Any],
    host_claims: Mapping[str, Any],
) -> dict[str, Any]:
    """Prepare authenticated decisions, then resume item-by-item receipts."""

    prepare_review_batch(
        runtime,
        key=key,
        batch_id=batch_id,
        selections=selections,
        host_claims=host_claims,
    )
    return resume_review_batch(runtime, batch_id)


# ---------------------------------------------------------------------------
# Direct host-authenticated withdrawal / revocation / revalidation
# ---------------------------------------------------------------------------


def make_e_action_claim(
    runtime: Any, action: str, *, project_id: str | None = None, task_id: str | None = None, **fields: Any
) -> dict[str, Any]:
    """Build the canonical unsigned claim for a direct E action."""

    action = _text(action, "action")
    if project_id is None and task_id is not None:
        task = runtime.get("tasks", task_id)
        if not isinstance(task, Mapping):
            raise EReviewError("unknown task", reason="task_missing")
        project_id = task.get("project_id")
    project_id = _text(project_id, "project_id")
    claim: dict[str, Any] = {
        "kind": E_ACTION_CLAIM_KIND,
        "action": action,
        "project_id": project_id,
        "ledger_id": _ledger_identity(runtime, runtime.store),
    }
    if task_id is not None:
        claim["task_id"] = task_id
    claim.update(_json(dict(fields)))
    return claim


def _verify_action_claim(
    runtime: Any, tx: Any, claim: Any, action: str, *, project_id: str, **fields: Any
) -> dict[str, Any]:
    expected: dict[str, Any] = {
        "kind": E_ACTION_CLAIM_KIND,
        "action": action,
        "project_id": project_id,
        "ledger_id": _ledger_identity(runtime, tx),
        "task_id": fields.get("task_id"),
    }
    expected.update(_json(fields))
    expected = {key: value for key, value in expected.items() if value is not None}
    return _authenticate_claim(runtime, claim, expected)


def revoke_opening_authorization(
    runtime: Any,
    *,
    key: str,
    authorization_id: str,
    host_claim: Mapping[str, Any],
    reason: str = "revoked",
) -> dict[str, Any]:
    """Revoke an issued or consumed opening authorization.

    Revoking a consumed authorization does not pretend the executor has
    stopped.  It immediately closes E-controlled tool/dispatch gates and
    records a pending impact inventory for the host to reconcile before any new
    opening authorization is issued.
    """

    key = _text(key, "key")
    authorization_id = _text(authorization_id, "authorization_id")
    reason = _text(reason, "reason")
    request = {
        "op": "e_revoke_opening",
        "authorization_id": authorization_id,
        "host_claim": _json(dict(host_claim)),
        "reason": reason,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _opening_id(authorization_id))
        if not isinstance(row, Mapping) or row.get("kind") != E_OPENING_KIND:
            raise EReviewError("unknown opening authorization", reason="authorization_missing")
        task_id = str(row.get("task_id"))
        policy = _policy(tx, row.get("project_id"))
        if policy is None:
            raise EReviewError("E review is not enabled for this project", reason="e_policy_not_enabled")
        if not _policy_ledger_current(tx, policy) or row.get("ledger_id") != _ledger_identity(runtime, tx):
            raise EReviewError(
                "the opening authorization belongs to another ledger instance or storage location",
                reason="ledger_identity_changed",
            )
        host = _verify_action_claim(
            runtime,
            tx,
            host_claim,
            "revoke_opening",
            project_id=str(row.get("project_id")),
            task_id=task_id,
            authorization_id=authorization_id,
            reason=reason,
        )
        if row.get("status") == "revoked":
            return [], {
                "revoked": False,
                "already_revoked": True,
                "authorization_id": authorization_id,
                "impact_status": row.get("impact_status"),
                "authorization": copy.deepcopy(dict(row)),
            }
        consumed_before = int(row.get("used_starts", 0)) > 0
        updated = copy.deepcopy(dict(row))
        updated["status"] = "revoked"
        updated["revoked_at"] = now
        updated["revoked_reason"] = reason
        updated["revoked_by"] = host
        updated["consumed_before_revocation"] = consumed_before
        updated["revision"] = int(row.get("revision", 0)) + 1
        if consumed_before:
            updated["impact_status"] = "pending"
            updated["impact_required_at"] = now
        event = _event(
            "e.opening.revoked",
            {"task_id": task_id, "authorization_id": authorization_id},
            {
                "reason": reason,
                "consumed_before_revocation": consumed_before,
                "requires_impact_reconciliation": consumed_before,
                "tools_granted": False,
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "revoked": True,
            "already_revoked": False,
            "authorization_id": authorization_id,
            "task_id": task_id,
            "consumed_before_revocation": consumed_before,
            "requires_impact_reconciliation": consumed_before,
            "impact_status": updated.get("impact_status"),
            "authorization": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def _validate_revocation_evidence(
    tx: Any,
    row: Mapping[str, Any],
    evidence: Any,
    *,
    ledger_id: str,
    instance_id: str | None,
) -> tuple[dict[str, Any], list[str]]:
    """Validate executor-bound stop and impact evidence for every Attempt."""

    def fail(message: str, reason: str, details: Mapping[str, Any] | None = None) -> None:
        raise EReviewError(message, reason=reason, details=details)

    if not isinstance(evidence, Mapping):
        fail("revocation impact evidence must be a mapping", "impact_evidence_invalid")
    clean = _json(dict(evidence))
    if clean.get("kind") != E_IMPACT_EVIDENCE_KIND:
        fail("revocation impact evidence kind is invalid", "impact_evidence_invalid")
    if clean.get("ledger_id") != ledger_id:
        fail("revocation impact evidence is bound to another ledger", "impact_evidence_ledger_mismatch")
    if instance_id is not None and clean.get("instance_id") != instance_id:
        fail("revocation impact evidence is bound to another instance", "impact_evidence_instance_mismatch")
    for field in ("project_id", "task_id", "authorization_id"):
        if clean.get(field) != row.get(field):
            fail(
                f"revocation impact evidence does not bind {field}",
                f"impact_evidence_{field}_mismatch",
            )
    raw_consumed = row.get("consumed_attempt_ids")
    consumed = sorted(
        {
            str(value)
            for value in (raw_consumed if isinstance(raw_consumed, (list, tuple)) else [])
            if isinstance(value, str) and value
        }
    )
    if not consumed:
        fail("consumed authorization does not list its Attempts", "impact_attempts_missing")
    attempts = clean.get("attempts")
    if not isinstance(attempts, list) or not attempts:
        fail("revocation impact evidence must list every consumed Attempt", "impact_attempts_missing")
    seen: set[str] = set()
    for entry in attempts:
        if not isinstance(entry, Mapping):
            fail("revocation impact Attempt evidence must be a mapping", "impact_evidence_invalid")
        attempt_id = entry.get("attempt_id")
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            fail("revocation impact Attempt evidence has no attempt_id", "impact_attempt_missing")
        if attempt_id in seen:
            fail("revocation impact evidence repeats an Attempt", "impact_attempt_duplicate")
        seen.add(attempt_id)
        attempt_row = tx.get("activity_attempts", attempt_id)
        if not isinstance(attempt_row, Mapping) or attempt_row.get("task_id") != row.get("task_id"):
            fail("revocation impact Attempt is not bound to this task", "impact_attempt_missing")
        if attempt_row.get("status") not in _CLOSED_ATTEMPTS:
            fail("revocation impact Attempt is still open", "impact_attempt_still_open")
        if entry.get("ledger_id") != ledger_id:
            fail("Attempt stop evidence is bound to another ledger", "impact_attempt_ledger_mismatch")
        if instance_id is not None and entry.get("instance_id") != instance_id:
            fail("Attempt stop evidence is bound to another instance", "impact_attempt_instance_mismatch")
        if entry.get("stopped") is not True or entry.get("stop_verified") is not True:
            fail("Attempt stop is not verified by a trusted executor", "impact_stop_not_verified")
        proof_id = entry.get("stop_proof_id")
        receipt_id = entry.get("executor_receipt_id")
        checkpoint_digest = entry.get("checkpoint_digest")
        if not isinstance(proof_id, str) or not proof_id.strip():
            fail("Attempt stop evidence has no proof id", "impact_stop_proof_missing")
        if not isinstance(receipt_id, str) or not receipt_id.strip():
            fail("Attempt stop evidence has no executor receipt", "impact_executor_receipt_missing")
        if not isinstance(checkpoint_digest, str) or not checkpoint_digest.strip():
            fail("Attempt stop evidence has no checkpoint digest", "impact_checkpoint_missing")
        if entry.get("checkpoint_valid") is not True:
            fail("Attempt stop evidence has no valid checkpoint", "impact_checkpoint_invalid")
        _finite(entry.get("observed_at"), "observed_at")
        tree = entry.get("process_tree")
        if not isinstance(tree, Mapping) or tree.get("stopped") is not True:
            fail("Attempt process tree is not proven stopped", "impact_process_tree_not_stopped")
        active = tree.get("active_processes")
        if isinstance(active, bool) or not isinstance(active, int) or active != 0:
            fail("Attempt process tree still has active processes", "impact_process_tree_active")
        if not isinstance(tree.get("receipt_id"), str) or not tree["receipt_id"].strip():
            fail("Attempt process tree has no executor receipt", "impact_process_tree_receipt_missing")
        in_flight = entry.get("in_flight_requests")
        if not isinstance(in_flight, list):
            fail("Attempt stop evidence has no in-flight inventory", "impact_in_flight_missing")
        pending_impacts = entry.get("pending_impacts")
        if not isinstance(pending_impacts, list) or pending_impacts:
            fail("Attempt impacts are not reconciled", "impact_not_reconciled")
        if entry.get("impacts_reconciled") is not True:
            fail("Attempt impacts are not reconciled", "impact_not_reconciled")
        c_attempt = tx.get("runtime_meta", f"c:attempt:{attempt_id}")
        if isinstance(c_attempt, Mapping):
            if c_attempt.get("stop_verified") is not True:
                fail("C Attempt has no trusted stop proof", "impact_stop_not_verified")
            if c_attempt.get("stop_proof_id") != proof_id:
                fail("C stop proof id does not match the impact evidence", "impact_stop_proof_mismatch")
            c_stop = tx.get("runtime_meta", f"c:stop_proof:{attempt_id}")
            if not isinstance(c_stop, Mapping):
                fail("C stop proof record is missing", "impact_stop_proof_missing")
            if c_stop.get("proof_id") != proof_id:
                fail("C stop proof record does not match", "impact_stop_proof_mismatch")
            if c_stop.get("checkpoint_valid") is not True:
                fail("C checkpoint is not valid", "impact_checkpoint_invalid")
            if c_stop.get("checkpoint_digest") != checkpoint_digest:
                fail("C checkpoint digest does not match", "impact_checkpoint_mismatch")
            if c_stop.get("executor_receipt_id") != receipt_id:
                fail("executor receipt does not match the C stop proof", "impact_executor_receipt_mismatch")
            if _json(c_stop.get("process_tree")) != _json(tree):
                fail("process tree disposition does not match the C stop proof", "impact_process_tree_mismatch")
            if _json(c_stop.get("in_flight_requests", [])) != _json(in_flight):
                fail("in-flight inventory does not match the C stop proof", "impact_in_flight_mismatch")
    if seen != set(consumed):
        fail(
            "revocation impact evidence must cover every consumed Attempt",
            "impact_attempts_incomplete",
            {
                "missing": sorted(set(consumed).difference(seen)),
                "extra": sorted(seen.difference(consumed)),
            },
        )
    from .base import _pending_items

    pending = _pending_items(tx, str(row.get("task_id")))
    if pending.get("pending_effects") or pending.get("pending_exposures"):
        fail(
            "ledger Effects/exposures must be reconciled before clearing the E block",
            "impact_ledger_pending",
            {
                "pending_effects": pending.get("pending_effects"),
                "pending_exposures": pending.get("pending_exposures"),
            },
        )
    from .c_control import _pending_impact_ids

    c_pending = _pending_impact_ids(tx, str(row.get("task_id")))
    if c_pending:
        fail(
            "C impacts must be reconciled before clearing the E block",
            "impact_ledger_pending",
            {"c_pending_impacts": c_pending},
        )
    return clean, consumed


def _verify_revocation_evidence(
    runtime: Any,
    tx: Any,
    row: Mapping[str, Any],
    evidence: Mapping[str, Any],
    *,
    ledger_id: str,
    instance_id: str | None,
    attempt_ids: list[str],
    evidence_digest: str,
) -> dict[str, Any]:
    verifier = getattr(runtime, "_e_impact_verifier", None)
    if not callable(verifier):
        raise EReviewError(
            "no trusted revocation-impact verifier is configured",
            reason="impact_verifier_unavailable",
        )
    context = {
        "authorization_id": row.get("authorization_id"),
        "project_id": row.get("project_id"),
        "task_id": row.get("task_id"),
        "ledger_id": ledger_id,
        "instance_id": instance_id,
        "attempt_ids": list(attempt_ids),
        "evidence": copy.deepcopy(dict(evidence)),
        "evidence_digest": evidence_digest,
    }
    try:
        result = verifier(copy.deepcopy(context))
    except Exception as exc:  # a verifier failure is never reconciliation
        raise EReviewError(
            "trusted revocation-impact verification failed",
            reason="impact_verification_failed",
        ) from exc
    if not isinstance(result, Mapping) or result.get("ok") is not True:
        raise EReviewError(
            "revocation impact was not verified by the trusted executor",
            reason="impact_not_verified",
        )
    if result.get("evidence_digest") != evidence_digest:
        raise EReviewError(
            "trusted verifier did not bind the exact evidence",
            reason="impact_evidence_digest_mismatch",
        )
    if result.get("authorization_id") != row.get("authorization_id"):
        raise EReviewError(
            "trusted verifier bound another authorization",
            reason="impact_authorization_mismatch",
        )
    if result.get("ledger_id") != ledger_id:
        raise EReviewError(
            "trusted verifier bound another ledger",
            reason="impact_ledger_mismatch",
        )
    if instance_id is not None and result.get("instance_id") != instance_id:
        raise EReviewError(
            "trusted verifier bound another instance",
            reason="impact_instance_mismatch",
        )
    verified_attempts = result.get("attempt_ids")
    if (
        not isinstance(verified_attempts, (list, tuple))
        or sorted(str(value) for value in verified_attempts) != attempt_ids
    ):
        raise EReviewError(
            "trusted verifier did not cover every consumed Attempt",
            reason="impact_attempts_incomplete",
        )
    if result.get("stop_verified") is not True or result.get("impacts_reconciled") is not True:
        raise EReviewError(
            "trusted verifier did not confirm stop and impact reconciliation",
            reason="impact_not_verified",
        )
    receipt_id = _text(result.get("receipt_id"), "receipt_id")
    return {
        "receipt_id": receipt_id,
        "verified_at": result.get("verified_at"),
        "attempt_ids": list(attempt_ids),
    }


def reconcile_e_revocation_impact(
    runtime: Any,
    *,
    key: str,
    authorization_id: str,
    host_claim: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any]:
    """Record trusted stop and impact reconciliation for a consumed revocation.

    Reconciliation never reactivates the revoked authority.  It requires an
    executor-attested stop proof for every consumed Attempt and reconciled
    Effects/exposures; without that evidence the pending impact keeps blocking
    all new openings and consumes.
    """

    key = _text(key, "key")
    authorization_id = _text(authorization_id, "authorization_id")
    if not isinstance(evidence, Mapping):
        raise EReviewError("evidence must be a mapping", reason="impact_evidence_invalid")
    evidence_clean = _json(dict(evidence))
    evidence_digest = _digest(evidence_clean)
    request = {
        "op": "e_reconcile_revocation_impact",
        "authorization_id": authorization_id,
        "host_claim": _json(dict(host_claim)),
        "evidence": evidence_clean,
        "evidence_digest": evidence_digest,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        row = tx.get("runtime_meta", _opening_id(authorization_id))
        if not isinstance(row, Mapping) or row.get("kind") != E_OPENING_KIND:
            raise EReviewError("unknown opening authorization", reason="authorization_missing")
        if row.get("status") != "revoked" or row.get("impact_status") != "pending":
            raise EReviewError("authorization has no pending revocation impact", reason="impact_not_pending")
        policy = _policy(tx, row.get("project_id"))
        if policy is None:
            raise EReviewError("E review is not enabled for this project", reason="e_policy_not_enabled")
        ledger_id = _ledger_identity(runtime, tx)
        if not _policy_ledger_current(tx, policy) or row.get("ledger_id") != ledger_id:
            raise EReviewError(
                "the opening authorization belongs to another ledger instance or storage location",
                reason="ledger_identity_changed",
            )
        instance_row = tx.get("runtime_meta", "ledger_instance")
        instance_id = (
            str(instance_row.get("instance_id"))
            if isinstance(instance_row, Mapping)
            and isinstance(instance_row.get("instance_id"), str)
            and instance_row.get("instance_id")
            else None
        )
        task_id = str(row.get("task_id"))
        host = _verify_action_claim(
            runtime,
            tx,
            host_claim,
            "reconcile_revocation_impact",
            project_id=str(row.get("project_id")),
            task_id=task_id,
            authorization_id=authorization_id,
            evidence_digest=evidence_digest,
        )
        clean, attempt_ids = _validate_revocation_evidence(
            tx,
            row,
            evidence_clean,
            ledger_id=ledger_id,
            instance_id=instance_id,
        )
        verified = _verify_revocation_evidence(
            runtime,
            tx,
            row,
            clean,
            ledger_id=ledger_id,
            instance_id=instance_id,
            attempt_ids=attempt_ids,
            evidence_digest=evidence_digest,
        )
        updated = copy.deepcopy(dict(row))
        updated["impact_status"] = "reconciled"
        updated["impact_reconciled_at"] = now
        updated["impact_evidence_digest"] = evidence_digest
        updated["impact_reconciled_by"] = host
        updated["impact_stop_attempt_ids"] = list(attempt_ids)
        updated["impact_verifier"] = copy.deepcopy(verified)
        updated["revision"] = int(row.get("revision", 0)) + 1
        event = _event(
            "e.opening.impact_reconciled",
            {"task_id": task_id, "authorization_id": authorization_id},
            {
                "evidence_digest": evidence_digest,
                "attempt_ids": list(attempt_ids),
                "stop_verified": True,
                "impacts_reconciled": True,
                "tools_granted": False,
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "reconciled": True,
            "authorization_id": authorization_id,
            "impact_status": "reconciled",
            "attempt_ids": list(attempt_ids),
            "stop_verified": True,
            "impacts_reconciled": True,
            "tools_granted": False,
            "authorization": copy.deepcopy(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def withdraw_clause_approval(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    rule_id: str,
    host_claim: Mapping[str, Any],
    reason: str = "withdrawn",
) -> dict[str, Any]:
    """Append a withdrawal and propagate task/downstream invalidation atomically."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    rule_id = _text(rule_id, "rule_id")
    reason = _text(reason, "reason")
    request = {
        "op": "e_withdraw_clause",
        "task_id": task_id,
        "rule_id": rule_id,
        "host_claim": _json(dict(host_claim)),
        "reason": reason,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        task = tx.get("tasks", task_id)
        if not isinstance(task, Mapping):
            raise EReviewError("unknown task", reason="task_missing")
        policy = _policy(tx, task.get("project_id"))
        if policy is None:
            raise EReviewError("E review is not enabled for this project", reason="e_policy_not_enabled")
        if not _policy_ledger_current(tx, policy):
            raise EReviewError(
                "the E policy belongs to another ledger instance or storage location",
                reason="ledger_identity_changed",
            )
        clause_id = _clause_id(task_id, rule_id)
        row = tx.get("runtime_meta", clause_id)
        if not isinstance(row, Mapping) or row.get("kind") != E_CLAUSE_KIND:
            raise EReviewError("unknown clause approval", reason="clause_approval_missing")
        if row.get("status") != "approved":
            raise EReviewError("clause approval is not currently approved", reason="clause_not_approved")
        host = _verify_action_claim(
            runtime,
            tx,
            host_claim,
            "withdraw_clause",
            project_id=str(task.get("project_id")),
            task_id=task_id,
            rule_id=rule_id,
            reason=reason,
        )
        events, result = _invalidate_work_and_dependents_in_tx(
            tx,
            task_id,
            now,
            reason="e_clause_withdrawn",
            withdraw_clause_id=clause_id,
        )
        header = _event(
            "e.clause.withdrawn",
            {"task_id": task_id, "rule_id": rule_id},
            {"reason": reason, "host": host, "affected_task_ids": result["affected_task_ids"]},
            [],
        )
        return [header, *events], {
            **result,
            "withdrawn": True,
            "task_id": task_id,
            "rule_id": rule_id,
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def withdraw_overall_acceptance(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    host_claim: Mapping[str, Any],
    reason: str = "withdrawn",
) -> dict[str, Any]:
    """Append withdrawal of task-wide acceptance and invalidate same-tx DAG."""

    key = _text(key, "key")
    task_id = _text(task_id, "task_id")
    reason = _text(reason, "reason")
    request = {
        "op": "e_withdraw_overall",
        "task_id": task_id,
        "host_claim": _json(dict(host_claim)),
        "reason": reason,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        task = tx.get("tasks", task_id)
        if not isinstance(task, Mapping):
            raise EReviewError("unknown task", reason="task_missing")
        policy = _policy(tx, task.get("project_id"))
        if policy is None:
            raise EReviewError("E review is not enabled for this project", reason="e_policy_not_enabled")
        if not _policy_ledger_current(tx, policy):
            raise EReviewError(
                "the E policy belongs to another ledger instance or storage location",
                reason="ledger_identity_changed",
            )
        overall = _overall_row(tx, task_id)
        if overall is None or overall.get("status") != "accepted":
            raise EReviewError("task has no accepted overall acceptance", reason="overall_not_accepted")
        host = _verify_action_claim(
            runtime,
            tx,
            host_claim,
            "withdraw_overall",
            project_id=str(task.get("project_id")),
            task_id=task_id,
            reason=reason,
        )
        events, result = _invalidate_work_and_dependents_in_tx(
            tx,
            task_id,
            now,
            reason="e_overall_withdrawn",
            withdraw_overall_id=_overall_id(task_id),
        )
        header = _event(
            "e.overall.withdrawn",
            {"task_id": task_id},
            {"reason": reason, "host": host, "affected_task_ids": result["affected_task_ids"]},
            [],
        )
        return [header, *events], {
            **result,
            "withdrawn": True,
            "task_id": task_id,
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def revalidate_e_review(
    runtime: Any, *, key: str, task_id: str | None = None
) -> dict[str, Any]:
    """Recompute E evidence currency and propagate stale reports in one tx."""

    key = _text(key, "key")
    request = {"op": "e_revalidate_review", "task_id": task_id}

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        tasks = _task_rows(tx)
        if task_id is not None and task_id not in tasks:
            raise EReviewError("unknown task", reason="task_missing")
        candidates = [task_id] if task_id is not None else sorted(tasks)
        enabled = False
        roots: set[str] = set()
        for tid in candidates:
            task = tasks[tid]
            policy = _policy(tx, task.get("project_id"))
            if policy is None:
                continue
            if not _policy_ledger_current(tx, policy):
                raise EReviewError(
                    "the E policy belongs to another ledger instance or storage location",
                    reason="ledger_identity_changed",
                )
            enabled = True
            overall = _overall_row(tx, tid)
            if overall is not None and overall.get("status") == "accepted":
                stale = _overall_stale_reasons(tx, task, overall)
                if stale:
                    roots.add(tid)
            spec = task.get("spec") if isinstance(task.get("spec"), Mapping) else {}
            for rule in spec.get("acceptance", []):
                if not isinstance(rule, Mapping) or rule.get("type") != "human_review":
                    continue
                approval = tx.get("runtime_meta", _clause_id(tid, str(rule.get("id"))))
                if isinstance(approval, Mapping) and approval.get("status") == "approved":
                    if _current_clause_approval(tx, task, rule) is None:
                        roots.add(tid)
        if not enabled:
            return [], {"status": "skipped", "reason": "e_policy_not_enabled", "invalidated": []}
        if not roots:
            return [], {
                "status": "unchanged",
                "checked": candidates,
                "invalidated": [],
                "affected": [],
            }
        all_events: list[dict[str, Any]] = []
        invalidated: set[str] = set()
        root_order = [tid for tid in _topological_tasks(tasks) if tid in roots]
        for root in root_order:
            if root in invalidated:
                # An earlier stale ancestor already invalidated this subtree;
                # do not re-run it as a root and mistakenly promote a blocked
                # descendant to pending.
                continue
            events, result = _invalidate_work_and_dependents_in_tx(
                tx, root, now, reason="e_report_changed_or_clause_invalidated"
            )
            all_events.extend(events)
            invalidated.update(result["affected_task_ids"])
        return all_events, {
            "status": "revalidated",
            "checked": candidates,
            "invalidated": sorted(invalidated),
            "roots": sorted(roots),
            "events": len(all_events),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def read_e_review_state(runtime: Any, task_id: str) -> dict[str, Any]:
    reader = getattr(runtime, "store", runtime)
    task = reader.get("tasks", task_id)
    if not isinstance(task, Mapping):
        raise EReviewError("unknown task", reason="task_missing")
    policy = _policy(reader, task.get("project_id"))
    current_ledger = _ledger_identity(runtime, reader)
    ledger_matches = bool(policy is not None and policy.get("ledger_id") == current_ledger)
    auths = [
        copy.deepcopy(dict(row))
        for row in reader.items("runtime_meta")
        if row.get("kind") == E_OPENING_KIND and row.get("task_id") == task_id
    ]
    clauses = []
    for rule in _human_rules(task):
        row = reader.get("runtime_meta", _clause_id(task_id, str(rule.get("id"))))
        clauses.append(
            {
                "rule_id": rule.get("id"),
                "status": row.get("status") if isinstance(row, Mapping) else "unseen",
                "approval": copy.deepcopy(dict(row)) if isinstance(row, Mapping) else None,
                "current": _current_clause_approval(reader, task, rule) is not None,
            }
        )
    overall = _overall_row(reader, task_id)
    overall_effective, overall_reasons = (
        _overall_effective_in_tx(reader, task_id) if policy is not None else (False, [])
    )
    return {
        "task_id": task_id,
        "enabled": policy is not None,
        "ledger_id": current_ledger,
        "ledger_matches": ledger_matches,
        "policy": policy,
        "card": _task_card(reader, task) if policy is not None else None,
        "authorizations": auths,
        "clauses": clauses,
        "overall": overall,
        "overall_effective": overall_effective,
        "overall_reasons": overall_reasons,
        "pending_revocation_impacts": _pending_impacts(reader, task_id),
    }
