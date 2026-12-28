"""Real single human_review decisions for DART control projects.

The operator's approve/reject decision is recorded as ordinary ledger state
through the core Store transaction API.  It is then consumed by
dart_core.verifier.DeterministicVerifier as its trusted
``human_review_provider``; the resulting Verification and task completion are
produced by the core ``start_verifier`` / ``complete`` commands.  This module
never synthesizes a verdict or edits a projection directly.

The dispatch gate is only released for the core ``complete`` call (which
requires an open gate) and is closed again before returning.  No worker is
started and no other task is dispatched here.
"""
from __future__ import annotations

import copy
import hashlib
import json
import re
import uuid
from collections.abc import Mapping

from dart_core.store import IdempotencyConflict
from dart_core.tasks import VerificationFailed, _digest, _normalize_artifacts
from dart_core.verifier import DeterministicVerifier

REVIEW_KIND = "manual_review_decision"
REVIEWER = "local-dsh-owner"
_CODE = re.compile(r"[A-Z_0-9]{3,64}\Z")
_STABLE_CODES = {
    "REVIEW_STALE",
    "REVIEW_ARTIFACT",
    "REVIEW_EVIDENCE",
    "REVIEW_ALREADY_DECIDED",
    "REVIEW_RULE",
    "REVIEW_BLOCKED",
    "REVIEW_CONFLICT",
    "REVIEW_FAILED",
    "REVIEW_REASON_REQUIRED",
    "REVIEW_FIELDS",
    "REVIEW_DECISION",
}


def _canonical(value):
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def decision_id(task_id, rule_id, candidate_id):
    value = _canonical([task_id, rule_id, candidate_id]).encode("utf-8")
    return "mr_" + hashlib.sha256(value).hexdigest()[:24]


def _human_rules(task):
    spec = task.get("spec") if isinstance(task, Mapping) else None
    acceptance = spec.get("acceptance") if isinstance(spec, Mapping) else None
    if not isinstance(acceptance, list):
        return []
    return [
        copy.deepcopy(dict(rule))
        for rule in acceptance
        if isinstance(rule, Mapping) and rule.get("type") == "human_review"
    ]


def _artifacts_of(candidate):
    """Validate the immutable candidate artifact references with core helpers."""

    try:
        normalized = _normalize_artifacts(candidate.get("artifacts", []))
    except (TypeError, ValueError):
        return None
    if _digest(normalized) != candidate.get("artifacts_digest"):
        return None
    if "artifact_refs" in candidate and candidate.get("artifact_refs") != normalized:
        return None
    return normalized


def _trim_artifacts(artifacts):
    return [{"path": item["path"], "sha256": item["sha256"]} for item in artifacts]


def _human_result(verification, rule_id):
    for field in ("rule_results", "rules"):
        rows = verification.get(field)
        if not isinstance(rows, list):
            continue
        for row in rows:
            if (
                isinstance(row, Mapping)
                and row.get("rule_id") == rule_id
                and row.get("type") in (None, "human_review")
            ):
                return row
    return None


def _reviewed_outcome(verification, rule_id):
    """Return the already-processed human decision, if any."""

    if not isinstance(verification, Mapping):
        return None
    result = _human_result(verification, rule_id)
    if not isinstance(result, Mapping):
        return None
    if result.get("verdict") == "passed":
        return "approve"
    detail = result.get("detail") if isinstance(result.get("detail"), Mapping) else {}
    status = str(detail.get("status", "")).lower()
    if result.get("reason") == "blocked_review" or status in {"rejected", "denied"}:
        return "reject"
    return None


def _processed_verifications(verifications, task_id, candidate_id, rule_id):
    for verification in verifications:
        if not isinstance(verification, Mapping):
            continue
        if (
            verification.get("task_id") != task_id
            or verification.get("candidate_id") != candidate_id
        ):
            continue
        outcome = _reviewed_outcome(verification, rule_id)
        if outcome is not None:
            return outcome
    return None


def _candidate_for(tables, task):
    candidate_id = task.get("candidate_id")
    if not isinstance(candidate_id, str) or not candidate_id:
        return None
    candidate = next(
        (
            row
            for row in tables.get("candidates", [])
            if isinstance(row, Mapping) and row.get("id") == candidate_id
        ),
        None,
    )
    if not isinstance(candidate, Mapping):
        return None
    if candidate.get("task_id") != task.get("id"):
        return None
    if candidate.get("status") != "submitted":
        return None
    if candidate.get("candidate_generation") != task.get("candidate_generation"):
        return None
    return candidate


def _pending_for_task(tables, task):
    if task.get("status") != "verifying":
        return None
    if (
        task.get("active") is False
        or task.get("pause_requested")
        or task.get("cancel_requested")
    ):
        return None
    rules = _human_rules(task)
    if len(rules) != 1:
        return None
    rule = rules[0]
    rule_id = rule.get("id")
    if not isinstance(rule_id, str) or not rule_id:
        return None
    candidate = _candidate_for(tables, task)
    if candidate is None:
        return None
    artifacts = _artifacts_of(candidate)
    if artifacts is None:
        return None
    if _processed_verifications(
        tables.get("verifications", []), task.get("id"), candidate.get("id"), rule_id
    ) is not None:
        return None
    spec = task.get("spec") if isinstance(task.get("spec"), Mapping) else {}
    trimmed = _trim_artifacts(artifacts)
    return {
        "task": task.get("id"),
        "taskId": task.get("id"),
        "title": spec.get("title", ""),
        "candidateId": candidate.get("id"),
        "candidateGeneration": candidate.get("candidate_generation"),
        "ruleId": rule_id,
        "description": rule.get("description", ""),
        "rules": [{"id": rule_id, "description": rule.get("description", "")}],
        "artifacts": trimmed,
        "artifactsDigest": candidate.get("artifacts_digest"),
        "specDigest": task.get("spec_digest"),
        "planVersion": task.get("plan_version"),
    }


def pending_review(state, task_id=None):
    """Return the pending single-human_review candidate view or None.

    Only ledger-derived state is used.  A candidate whose human_review rule
    already has a recorded pass/reject in a Verification is not pending.
    """

    if not isinstance(state, Mapping):
        return None
    tables = state.get("tables")
    if not isinstance(tables, Mapping):
        return None
    tasks = [
        row
        for row in tables.get("tasks", [])
        if isinstance(row, Mapping) and isinstance(row.get("id"), str)
    ]
    if task_id is not None:
        if not isinstance(task_id, str) or not task_id:
            return None
        tasks = [row for row in tasks if row.get("id") == task_id]
    else:
        tasks.sort(key=lambda row: row.get("id"))
    for task in tasks:
        view = _pending_for_task(tables, task)
        if view is not None:
            return view
    return None


def _binding_matches(row, task, candidate, rule):
    if not all(
        isinstance(item, Mapping) for item in (row, task, candidate, rule)
    ):
        return False
    try:
        return bool(
            row.get("kind") == REVIEW_KIND
            and row.get("project_id") == task.get("project_id")
            and row.get("task_id") == task.get("id")
            and row.get("rule_id") == rule.get("id")
            and row.get("rule_digest") == _digest(dict(rule))
            and row.get("candidate_id") == candidate.get("id")
            and candidate.get("task_id") == task.get("id")
            and row.get("candidate_generation")
            == candidate.get("candidate_generation")
            == task.get("candidate_generation")
            and row.get("spec_digest") == task.get("spec_digest")
            and row.get("artifacts_digest") == candidate.get("artifacts_digest")
            and row.get("plan_version") == task.get("plan_version")
        )
    except (TypeError, ValueError):
        return False


class ManualReviewProvider:
    """Trusted human_review provider backed by durable manual decisions."""

    def __init__(self, runtime):
        self.runtime = runtime

    def review(self, task=None, candidate=None, rule=None, **context):
        if not all(isinstance(item, Mapping) for item in (task, candidate, rule)):
            return None
        task_id = task.get("id")
        rule_id = rule.get("id")
        candidate_id = candidate.get("id")
        if not all(
            isinstance(value, str) and value
            for value in (task_id, rule_id, candidate_id)
        ):
            return None
        row = self.runtime.get(
            "runtime_meta", decision_id(task_id, rule_id, candidate_id)
        )
        if not _binding_matches(row, task, candidate, rule):
            # Only revalidate an existing, current approval carried by load_plan.
            # A pending decision may never authorize a newer plan or candidate.
            previous = row.get("plan_version") if isinstance(row, Mapping) else None
            vid = task.get("completion_verification_id")
            if not (vid and task.get("status") == "completed"
                    and task.get("candidate_id") == candidate_id
                    and isinstance(previous, int) and previous < task.get("plan_version", 0)
                    and row.get("decision") == "approve"
                    and _binding_matches(row, dict(task, plan_version=previous), candidate, rule)):
                return None
            prior = self.runtime.get("verifications", vid)
            if not (prior and prior.get("current") is True and not prior.get("invalidated_at")
                    and prior.get("task_id") == task_id and prior.get("candidate_id") == candidate_id
                    and prior.get("plan_version") == previous
                    and prior.get("artifacts_digest") == row.get("artifacts_digest")
                    and _reviewed_outcome(prior, rule_id) == "approve"):
                return None
        binding = {
            "task_id": task_id,
            "rule_id": rule_id,
            "candidate_id": candidate_id,
            "candidate_generation": candidate.get("candidate_generation"),
            "spec_digest": task.get("spec_digest"),
            "artifacts_digest": candidate.get("artifacts_digest"),
            "plan_version": task.get("plan_version"),
        }
        decision = row.get("decision")
        if decision == "approve":
            evidence_ref = {
                "kind": "manual_review_decision",
                "provider": "manual-review",
                "decision": "approve",
                "decision_id": row.get("id"),
                "reviewer": row.get("reviewer"),
                "reason": row.get("reason", ""),
                "reviewed_at": row.get("recorded_at"),
                "artifacts": copy.deepcopy(row.get("artifacts", [])),
                **copy.deepcopy(binding),
            }
            return {
                "approved": True,
                "approval_id": row.get("id"),
                "approver": row.get("reviewer"),
                "reviewer": row.get("reviewer"),
                "provider": "manual-review",
                "decision_id": row.get("id"),
                "reason": row.get("reason", ""),
                "evidence_refs": [evidence_ref],
                **copy.deepcopy(binding),
            }
        if decision == "reject":
            evidence_ref = {
                "kind": "manual_review_decision",
                "provider": "manual-review",
                "decision": "reject",
                "decision_id": row.get("id"),
                "reviewer": row.get("reviewer"),
                "reason": row.get("reason", ""),
                "reviewed_at": row.get("recorded_at"),
                "artifacts": copy.deepcopy(row.get("artifacts", [])),
                **copy.deepcopy(binding),
            }
            return {
                "approved": False,
                "status": "rejected",
                "reason": row.get("reason", ""),
                "decision_id": row.get("id"),
                "reviewer": row.get("reviewer"),
                "provider": "manual-review",
                "evidence_refs": [evidence_ref],
                **copy.deepcopy(binding),
            }
        return None


def build_verifier(runtime, task=None):
    """Build the real DeterministicVerifier with durable manual-review evidence."""

    provider = ManualReviewProvider(runtime)
    try:
        from dart_core.e_review import E_POLICY_KIND, EHumanReviewProvider

        enabled = any(
            isinstance(row, Mapping)
            and row.get("kind") == E_POLICY_KIND
            and row.get("status") == "enabled"
            for row in runtime.items("runtime_meta")
        )
        if enabled:
            # Keep E's ledger-backed clause approvals working when a project
            # also uses them (including core revalidation of older tasks).
            provider = EHumanReviewProvider(runtime, provider)
    except Exception:
        pass
    options = {}
    if isinstance(task, Mapping):
        for name in ("rule_set_version", "verifier_version"):
            value = task.get(name)
            if isinstance(value, str) and value.strip():
                options[name] = value
    return DeterministicVerifier(human_review_provider=provider, **options)


def _plan_current(runtime, plans, task):
    try:
        project_plans = [
            row
            for row in plans
            if isinstance(row, Mapping)
            and row.get("project_id") == task.get("project_id")
        ]
        if not project_plans:
            return False
        latest = max(int(row.get("plan_version")) for row in project_plans)
        if latest != int(task.get("plan_version")):
            return False
        row = next(
            (
                item
                for item in project_plans
                if item.get("id") == task.get("plan_id")
                and item.get("plan_version") == task.get("plan_version")
            ),
            None,
        )
        plan = row.get("plan") if isinstance(row, Mapping) else None
        if not isinstance(plan, Mapping):
            return False
        specs = plan.get("tasks") if isinstance(plan.get("tasks"), list) else []
        plan_task = next(
            (
                spec
                for spec in specs
                if isinstance(spec, Mapping) and spec.get("id") == task.get("id")
            ),
            None,
        )
        if not isinstance(plan_task, Mapping) or dict(plan_task) != task.get("spec"):
            return False
        return (
            runtime._acceptance_contract_digest(plan_task, plan)
            == task.get("spec_digest")
        )
    except (KeyError, TypeError, ValueError):
        return False


def _record_decision(
    rt, task, candidate, rule, artifacts, trimmed, decision, reason, record_id
):
    expected = {
        "project_id": task.get("project_id"),
        "task_id": task.get("id"),
        "rule_id": rule.get("id"),
        "rule_digest": _digest(rule),
        "candidate_id": candidate.get("id"),
        "candidate_generation": candidate.get("candidate_generation"),
        "plan_version": task.get("plan_version"),
        "spec_digest": task.get("spec_digest"),
        "artifacts_digest": candidate.get("artifacts_digest"),
        "artifacts": trimmed,
    }
    request = {
        "op": "manual_review_decide",
        "decision": decision,
        "reason": reason,
        "reviewer": REVIEWER,
        **copy.deepcopy(expected),
    }

    def decide(tx):
        cur_task = tx.get("tasks", expected["task_id"])
        cur_candidate = tx.get("candidates", expected["candidate_id"])
        if not isinstance(cur_task, Mapping) or not isinstance(cur_candidate, Mapping):
            raise ValueError("REVIEW_STALE")
        if cur_task.get("status") != "verifying":
            raise ValueError("REVIEW_STALE")
        if (
            cur_task.get("active") is False
            or cur_task.get("pause_requested")
            or cur_task.get("cancel_requested")
        ):
            raise ValueError("REVIEW_STALE")
        if not _plan_current(rt, tx.items("plans"), cur_task):
            raise ValueError("REVIEW_STALE")
        rules = _human_rules(cur_task)
        if len(rules) != 1:
            raise ValueError("REVIEW_RULE")
        cur_rule = rules[0]
        artifacts_now = _artifacts_of(cur_candidate)
        actual = {
            "project_id": cur_task.get("project_id"),
            "task_id": cur_task.get("id"),
            "rule_id": cur_rule.get("id"),
            "rule_digest": _digest(cur_rule),
            "candidate_id": cur_candidate.get("id"),
            "candidate_generation": cur_task.get("candidate_generation"),
            "plan_version": cur_task.get("plan_version"),
            "spec_digest": cur_task.get("spec_digest"),
            "artifacts_digest": cur_candidate.get("artifacts_digest"),
            "artifacts": _trim_artifacts(artifacts_now) if artifacts_now is not None else None,
        }
        if (
            actual != expected
            or cur_task.get("candidate_id") != expected["candidate_id"]
            or cur_candidate.get("task_id") != expected["task_id"]
            or cur_candidate.get("status") != "submitted"
            or cur_candidate.get("candidate_generation")
            != cur_task.get("candidate_generation")
        ):
            raise ValueError("REVIEW_STALE")
        if tx.get("runtime_meta", record_id) is not None:
            raise ValueError("REVIEW_ALREADY_DECIDED")
        if _processed_verifications(
            tx.items("verifications"),
            expected["task_id"],
            expected["candidate_id"],
            expected["rule_id"],
        ) is not None:
            raise ValueError("REVIEW_ALREADY_DECIDED")
        now = rt.clock()
        row = {
            "id": record_id,
            "kind": REVIEW_KIND,
            "decision_id": record_id,
            "recorded_at": now,
            **copy.deepcopy(expected),
            "decision": decision,
            "reason": reason,
            "reviewer": REVIEWER,
        }
        event = {
            "type": "manual_review.decided",
            "subject": {
                "task_id": expected["task_id"],
                "candidate_id": expected["candidate_id"],
                "rule_id": expected["rule_id"],
            },
            "data": {
                "decision_id": record_id,
                "decision": decision,
                "reason": reason,
                "reviewer": REVIEWER,
                "candidate_generation": expected["candidate_generation"],
                "artifacts_digest": expected["artifacts_digest"],
            },
            "changes": [
                {"table": "runtime_meta", "id": record_id, "value": row}
            ],
        }
        return [event], {
            "decision_id": record_id,
            "decision": decision,
            "reviewed_at": now,
        }

    try:
        rt.store.transact(
            f"manual-review:{record_id}:decision", request, decide
        )
    except IdempotencyConflict as exc:
        raise ValueError("REVIEW_ALREADY_DECIDED") from exc
    except ValueError as exc:
        if _CODE.fullmatch(str(exc)) and str(exc) in _STABLE_CODES:
            raise
        raise ValueError("REVIEW_STALE") from exc
    recorded = rt.get("runtime_meta", record_id)
    if (
        not _binding_matches(recorded, task, candidate, rule)
        or recorded.get("decision") != decision
        or recorded.get("artifacts") != trimmed
    ):
        raise ValueError("REVIEW_STALE")
    return recorded


def _rejected_verification(exc, rule_id):
    result = exc.result if isinstance(exc.result, Mapping) else {}
    rows = result.get("rule_results") if isinstance(result.get("rule_results"), list) else []
    for row in rows:
        if not isinstance(row, Mapping) or row.get("rule_id") != rule_id:
            continue
        detail = row.get("detail") if isinstance(row.get("detail"), Mapping) else {}
        if row.get("reason") == "blocked_review" or str(
            detail.get("status", "")
        ).lower() in {"rejected", "denied"}:
            return True
    return False


def review(ctl, key, binding, args, projects=None):
    """Apply one approve/reject decision and return a fresh control snapshot."""

    task_id = args.get("task")
    candidate_id = args.get("candidateId")
    if (
        not isinstance(task_id, str)
        or not task_id.strip()
        or not isinstance(candidate_id, str)
        or not candidate_id.strip()
    ):
        raise ValueError("REVIEW_FIELDS")
    task_id = task_id.strip()
    candidate_id = candidate_id.strip()
    decision = args.get("decision")
    if decision not in ("approve", "reject"):
        raise ValueError("REVIEW_DECISION")
    reason = args.get("reason", "")
    if reason is None:
        reason = ""
    if not isinstance(reason, str):
        raise ValueError("REVIEW_REASON_REQUIRED")
    reason = reason.strip()
    if not reason:
        raise ValueError("REVIEW_REASON_REQUIRED")

    rt = ctl.execution(binding)
    opened = False
    try:
        task = rt.get("tasks", task_id)
        if not isinstance(task, Mapping):
            raise ValueError("REVIEW_STALE")
        rules = _human_rules(task)
        if (
            len(rules) != 1
            or not isinstance(rules[0].get("id"), str)
            or not rules[0].get("id")
        ):
            raise ValueError("REVIEW_RULE")
        rule = rules[0]
        candidate = rt.get("candidates", candidate_id)
        if not isinstance(candidate, Mapping):
            raise ValueError("REVIEW_STALE")
        if (
            task.get("status") == "completed"
            and task.get("candidate_id") == candidate_id
            and candidate.get("task_id") == task_id
        ):
            raise ValueError("REVIEW_ALREADY_DECIDED")
        if (
            task.get("candidate_id") != candidate_id
            or task.get("status") != "verifying"
            or task.get("active") is False
            or task.get("pause_requested")
            or task.get("cancel_requested")
        ):
            raise ValueError("REVIEW_STALE")
        if (
            candidate.get("task_id") != task_id
            or candidate.get("status") != "submitted"
            or candidate.get("candidate_generation")
            != task.get("candidate_generation")
        ):
            raise ValueError("REVIEW_STALE")
        if not _plan_current(rt, rt.items("plans"), task):
            raise ValueError("REVIEW_STALE")
        artifacts = _artifacts_of(candidate)
        if artifacts is None:
            raise ValueError("REVIEW_EVIDENCE")
        trimmed = _trim_artifacts(artifacts)
        if _processed_verifications(
            rt.items("verifications"), task_id, candidate_id, rule["id"]
        ) is not None:
            raise ValueError("REVIEW_ALREADY_DECIDED")
        checked = DeterministicVerifier().check_candidate_artifacts(
            artifacts, workspace=rt.workspace
        )
        if not checked.get("ok"):
            raise ValueError("REVIEW_ARTIFACT")

        record_id = decision_id(task_id, rule["id"], candidate_id)
        recorded = rt.get("runtime_meta", record_id)
        if recorded is not None:
            if not _binding_matches(recorded, task, candidate, rule):
                raise ValueError("REVIEW_STALE")
            if recorded.get("decision") != decision:
                raise ValueError("REVIEW_ALREADY_DECIDED")
            if recorded.get("artifacts") != trimmed:
                raise ValueError("REVIEW_STALE")

        # Core complete() requires an open dispatch gate.  Use the existing
        # recorded operator release only around this verification and close it
        # again in finally; no worker start_worker() is called here.
        try:
            ctl.release(rt)
        except Exception as exc:
            raise ValueError("REVIEW_BLOCKED") from exc
        opened = True

        if recorded is None:
            recorded = _record_decision(
                rt,
                task,
                candidate,
                rule,
                artifacts,
                trimmed,
                decision,
                reason,
                record_id,
            )
        effective_reason = recorded.get("reason", reason)
        if not isinstance(effective_reason, str):
            effective_reason = reason

        rt.trusted_verifier = build_verifier(rt, task)
        start_key = f"manual-review:{record_id}:verifier"
        try:
            started = rt.start_verifier(start_key, task_id)
        except Exception as exc:
            raise ValueError("REVIEW_CONFLICT") from exc
        attempt_id = started.get("attempt_id") if isinstance(started, Mapping) else None
        if not isinstance(attempt_id, str) or not attempt_id:
            raise ValueError("REVIEW_CONFLICT")

        complete_key = f"manual-review:{record_id}:complete"
        evidence = {
            "kind": "manual_review",
            "decision_id": record_id,
            "decision": decision,
            "candidate_id": candidate_id,
            "candidate_generation": task.get("candidate_generation"),
            "artifacts_digest": candidate.get("artifacts_digest"),
            "reason": effective_reason,
        }
        try:
            completed = rt.complete(complete_key, attempt_id, evidence)
        except VerificationFailed as exc:
            if decision != "reject" or not _rejected_verification(exc, rule["id"]):
                raise ValueError("REVIEW_FAILED") from exc
        except ValueError as exc:
            message = str(exc)
            if _CODE.fullmatch(message) and message in _STABLE_CODES:
                raise
            raise ValueError("REVIEW_CONFLICT") from exc
        else:
            if (
                decision != "approve"
                or not isinstance(completed, Mapping)
                or completed.get("status") != "completed"
            ):
                raise ValueError("REVIEW_FAILED")
    finally:
        try:
            if opened:
                rt.recover("manual-review-close-" + uuid.uuid4().hex)
                rt.store.checkpoint()
        finally:
            rt.close()
    return ctl.snapshot(key, binding)
