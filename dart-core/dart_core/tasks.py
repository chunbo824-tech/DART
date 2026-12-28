"""DART P2 local task runtime mixin.

The mixin is deliberately small and storage-only: it uses the existing
``Store.transact`` / event ledger, accepts fake workers and an injected,
trusted local verifier policy, and performs no model, Codex, network, or
Temporal calls.

Host contract
-------------
A host class mixes this in and provides:

* ``self.store`` -- an open :class:`dart_core.store.Store`.
* ``self.workspace`` -- the existing workspace directory used by
  :func:`dart_core.plan.validate_plan`.
* ``self.clock()`` -- a deterministic numeric (or datetime) clock.
* ``self._require_open(tx, task_id=None)`` -- the dispatch-gate check.  It
  must raise ``ValueError`` when a new dispatch is not allowed.  TasksMixin
  also checks pause/cancel state itself.

Optional configuration is read from instance attributes or a ``config`` /
``settings`` / ``runtime_config`` mapping:

* ``trusted_verifier`` (aliases: ``verifier_policy``, ``fake_verifier``,
  ``verifier``) -- either a callable, an object with a ``verify`` method, or
  a mapping containing ``verify``/``evaluate``/``rules``.  A callable receives
  the task, candidate, evidence and related context and returns a bool or a
  verdict mapping.  ``complete`` never accepts a caller-supplied ``passed``
  verdict in place of this policy.
* ``rule_set_version`` and ``verifier_version`` -- strings frozen into task
  rows by ``load_plan`` and checked again at completion.  For convenience a
  policy may expose the same values as attributes or mapping keys.
* ``verifier_timeout_seconds`` -- optional verifier deadline override;
  otherwise the task's ``timeout_seconds`` is used.
* ``retry_delay_seconds`` -- optional fallback delay when the task has no
  explicit ``retry_policy``.  The default is zero so local callers can drive
  retries explicitly; an explicit retry policy's ``initial_interval_seconds``
  is persisted on the retry timer and enforced as a due time.

Task projection fields
----------------------
``tasks`` rows contain ``id``/``task_id``, ``project_id``, ``plan_id``,
``plan_version``, ``spec``, ``spec_digest``, ``status``,
``candidate_generation``, ``candidate_attempt_id``, ``candidate_id``,
``pause_requested``, ``cancel_requested``, plus control timestamps and the
current verifier/completion pointers.  ``spec_digest`` is the acceptance
contract digest (dependencies, inputs/outputs, acceptance rules, timeout,
attempt limit, retry policy, worker type/name and referenced command policy);
title/description edits alone can be carried forward.

``activity_attempts`` rows contain ``id``, ``task_id``, ``activity_id``,
``kind`` (``worker``/``verifier``/``child``), ``status``
(``started``/``succeeded``/``failed``/``timed_out``/``cancelled``),
``candidate_generation`` and ``deadline``, plus heartbeat/progress timestamps.

All public command methods take the caller's idempotency ``key`` first.
"""

from __future__ import annotations

import copy
import hashlib
import inspect
import json
import math
import uuid
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from .effects import ALLOW, retry_decision
from .plan import validate_plan

__all__ = [
    "RunRef",
    "TasksMixin",
    "VerificationFailed",
    "TASK_STATUSES",
    "ATTEMPT_STATUSES",
    "ATTEMPT_KINDS",
]

TASK_STATUSES = (
    "pending",
    "ready",
    "running",
    "verifying",
    "completed",
    "retry_wait",
    "blocked",
    "reconciliation_required",
    "failed",
    "cancelled",
)
ATTEMPT_STATUSES = ("started", "succeeded", "failed", "timed_out", "cancelled")
ATTEMPT_KINDS = ("worker", "verifier", "child")
_TERMINAL_WORKFLOWS = frozenset({"completed", "failed", "cancelled"})
_CLOSED_ATTEMPTS = frozenset({"succeeded", "failed", "timed_out", "cancelled"})
_ARTIFACT_DIGEST_KEYS = (
    "sha256",
    "digest",
    "content_sha256",
    "content_hash",
    "hash",
    "content_digest",
    "checksum",
)


@dataclass(frozen=True)
class RunRef:
    """Field-only placeholder for a logical workflow execution run."""

    run_id: str
    workflow_id: str
    status: str = "running"


class VerificationFailed(ValueError):
    """Raised after a failed verification outcome has been durably recorded.

    The failed ``verification.failed`` event and Verification row are committed
    before this exception is raised, so callers that expect ``ValueError`` on a
    non-passing verifier still get the audit record with per-rule outcomes.
    """

    def __init__(self, message: str, *, result: Mapping[str, Any] | None = None) -> None:
        super().__init__(message)
        self.result = copy.deepcopy(dict(result)) if isinstance(result, Mapping) else None
        self.verification_id = (
            self.result.get("verification_id") if self.result is not None else None
        )
        self.rule_results = (
            copy.deepcopy(self.result.get("rule_results", []))
            if self.result is not None
            else []
        )


def _canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def _digest(value: Any) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _make_id(prefix: str, *parts: Any) -> str:
    return f"{prefix}_{_digest([prefix, *parts])[:24]}"


def _change(table: str, row: Mapping[str, Any]) -> dict[str, Any]:
    value = copy.deepcopy(dict(row))
    return {"table": table, "id": value["id"], "value": value}


def _event(
    event_type: str,
    subject: Mapping[str, Any],
    data: Mapping[str, Any],
    changes: list[dict[str, Any]],
    *,
    event_id: str | None = None,
) -> dict[str, Any]:
    event: dict[str, Any] = {
        "type": event_type,
        "subject": copy.deepcopy(dict(subject)),
        "data": copy.deepcopy(dict(data)),
        "changes": copy.deepcopy(changes),
    }
    if event_id is not None:
        event["event_id"] = event_id
    return event


def _nonempty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _normalize_artifacts(artifacts: Any) -> list[dict[str, Any]]:
    """Return immutable, digest-bearing artifact references.

    A bare path without a content digest is rejected: mutable path strings are
    not sufficient evidence for completion.  For convenience a mapping of
    ``name -> digest`` or ``name -> {path, sha256, version}`` is accepted, as
    is one artifact dictionary or a list of dictionaries.
    """

    if artifacts is None:
        return []
    raw_items: list[dict[str, Any]]
    if isinstance(artifacts, Mapping):
        if any(key in artifacts for key in _ARTIFACT_DIGEST_KEYS):
            raw_items = [dict(artifacts)]
        else:
            raw_items = []
            for name, value in artifacts.items():
                if not _nonempty_str(name):
                    raise ValueError("artifact names must be non-empty strings")
                if isinstance(value, Mapping):
                    item = dict(value)
                    item.setdefault("id", str(name))
                    item.setdefault("path", str(name))
                elif isinstance(value, str) and value:
                    item = {"id": str(name), "path": str(name), "sha256": value}
                else:
                    raise ValueError(
                        f"artifact {name!r} must contain an immutable digest"
                    )
                raw_items.append(item)
    elif isinstance(artifacts, list):
        raw_items = []
        for index, value in enumerate(artifacts):
            if not isinstance(value, Mapping):
                raise ValueError(f"artifacts[{index}] must be a JSON object")
            raw_items.append(dict(value))
    else:
        raise ValueError("artifacts must be a list or JSON object")

    normalized: list[dict[str, Any]] = []
    for index, raw in enumerate(raw_items):
        item = copy.deepcopy(raw)
        artifact_id = (
            item.get("id")
            or item.get("artifact_id")
            or item.get("path")
            or item.get("ref")
            or f"artifact-{index}"
        )
        if not _nonempty_str(artifact_id):
            raise ValueError("artifact id must be a non-empty string")
        path = item.get("path") or item.get("ref") or artifact_id
        if not _nonempty_str(path):
            raise ValueError("artifact path/reference must be a non-empty string")
        digest_value = None
        for key in _ARTIFACT_DIGEST_KEYS:
            value = item.get(key)
            if value is not None:
                if not _nonempty_str(value):
                    raise ValueError(
                        f"artifact {artifact_id!r} {key} must be a non-empty string"
                    )
                if digest_value is not None and value != digest_value:
                    raise ValueError(
                        f"artifact {artifact_id!r} has conflicting content digests"
                    )
                digest_value = value
        if digest_value is None:
            raise ValueError(
                f"artifact {artifact_id!r} requires an immutable content digest"
            )
        item["id"] = str(artifact_id)
        item["path"] = str(path)
        item["sha256"] = digest_value
        _canonical_json(item)  # reject non-JSON caller data early
        normalized.append(item)
    return normalized


def _effect_is_effective(row: Mapping[str, Any]) -> bool:
    outcome = str(row.get("outcome") or "").lower()
    status = str(row.get("status") or "").lower()
    return bool(
        row.get("effective") is True
        or row.get("confirmed_effective") is True
        or outcome in {"effective", "confirmed_effective", "succeeded"}
        or status in {"effective", "confirmed_effective", "succeeded"}
    )


def _effect_retry_safe(row: Mapping[str, Any]) -> bool:
    if _effect_is_effective(row):
        return False
    if row.get("resolved") is True:
        return True
    outcome = str(row.get("outcome") or "").lower()
    status = str(row.get("status") or "").lower()
    if outcome == "prepared" and status not in {"authorized", "dispatching"}:
        return True
    if outcome == "known_ineffective" and row.get("old_cannot_apply") is True:
        return True
    if status in {"no_effect", "not_effective", "resolved"} and outcome != "unknown":
        return True
    if status == "known_ineffective" and (
        row.get("old_cannot_apply") is True or row.get("cannot_apply") is True
    ):
        return True
    return False


def _effect_has_retry_proof(row: Mapping[str, Any]) -> bool:
    """Require recorded negative evidence before lifting task reconciliation."""

    outcome = str(row.get("outcome") or "").lower()
    status = str(row.get("status") or "").lower()
    if outcome == "prepared" and status not in {"authorized", "dispatching"}:
        # A prepared Effect was never authorized, so no external call exists.
        return True
    history = row.get("evidence")
    if not isinstance(history, list):
        return False
    for entry in history:
        if not isinstance(entry, Mapping):
            continue
        data = entry.get("data")
        if not isinstance(data, Mapping) or not data:
            continue
        if "known_ineffective" in {outcome, status}:
            if (
                entry.get("outcome") == "known_ineffective"
                and entry.get("old_cannot_apply") is True
            ):
                return True
        else:
            return True
    return False


def _finite_time(value: Any) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return isinstance(value, int) or math.isfinite(value)


def _effect_blocks_completion(row: Mapping[str, Any]) -> bool:
    if row.get("resolved") is True:
        return False
    if _effect_is_effective(row):
        return False
    return not _effect_retry_safe(row)


def _exposure_blocks(row: Mapping[str, Any]) -> bool:
    if row.get("resolved") is True or row.get("reconciled") is True:
        return False
    if row.get("possible_unmanaged_effects") is False:
        return False
    status = str(row.get("status") or "").lower()
    if status in {
        "resolved",
        "reconciled",
        "cleared",
        "closed",
        "no_effect",
        "known_no_effect",
        "cancelled",
    }:
        return False
    return True


def _exposure_has_retry_proof(row: Mapping[str, Any]) -> bool:
    status = str(row.get("status") or "").lower()
    history = row.get("evidence")
    if not isinstance(history, list):
        return False
    for entry in history:
        if not isinstance(entry, Mapping):
            continue
        data = entry.get("data")
        if not isinstance(data, Mapping) or not data:
            continue
        if entry.get("outcome") == "effective" and status in {
            "closed",
            "effective",
            "confirmed_effective",
        }:
            return True
        if (
            entry.get("outcome") == "known_ineffective"
            and entry.get("old_cannot_apply") is True
            and status == "closed"
        ):
            return True
    return False


def _matches_task(
    row: Mapping[str, Any],
    task_id: str,
    attempt: Mapping[str, Any] | None = None,
) -> bool:
    row_task = row.get("task_id")
    linked_attempt = (
        row.get("activity_attempt_id")
        or row.get("origin_activity_attempt_id")
        or row.get("candidate_attempt_id")
    )
    if row_task is not None and row_task != task_id:
        return False
    if attempt is not None:
        if linked_attempt is not None and linked_attempt != attempt["id"]:
            return False
        generation = row.get("candidate_generation")
        if (
            generation is not None
            and generation != attempt.get("candidate_generation")
        ):
            return False
    if row_task == task_id:
        return True
    return attempt is not None and linked_attempt == attempt["id"]


class _EffectFilterView:
    """Hide only Effects that this transaction is about to re-authorize."""

    def __init__(self, tx: Any, hidden_effect_ids: set[str]) -> None:
        self._tx = tx
        self._hidden = hidden_effect_ids

    def get(self, table: str, id: str) -> dict[str, Any] | None:
        if table == "effects" and id in self._hidden:
            return None
        return self._tx.get(table, id)

    def items(self, table: str) -> list[dict[str, Any]]:
        rows = self._tx.items(table)
        if table != "effects":
            return rows
        return [row for row in rows if row.get("id") not in self._hidden]


def _parse_rule_passed(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"passed", "pass", "ok", "true"}
    if isinstance(value, Mapping):
        if "passed" in value:
            return bool(value["passed"])
        if "ok" in value:
            return bool(value["ok"])
        verdict = value.get("verdict", value.get("status"))
        return _parse_rule_passed(verdict)
    return False


class TasksMixin:
    """Task, candidate, verification, control and basic workflow commands."""

    # Safe defaults; a host may set these on the subclass or instance, or via
    # a ``config`` mapping.  See the module docstring.
    trusted_verifier: Any = None
    rule_set_version: str = "1"
    verifier_version: str = "1"

    # ------------------------------------------------------------------
    # Host/configuration helpers
    # ------------------------------------------------------------------
    def _config_mapping(self) -> Mapping[str, Any] | None:
        for name in ("config", "settings", "runtime_config"):
            value = getattr(self, name, None)
            if isinstance(value, Mapping):
                return value
        return None

    def _cfg(self, *names: str, default: Any = None) -> Any:
        config = self._config_mapping()
        instance_vars = getattr(self, "__dict__", {})
        for name in names:
            if isinstance(config, Mapping) and name in config:
                return config[name]
            if name in instance_vars:
                return instance_vars[name]
            if hasattr(self, name):
                return getattr(self, name)
        return default

    def _now(self) -> float:
        value = self.clock()
        if isinstance(value, datetime):
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            value = value.timestamp()
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("clock() must return a number or datetime")
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError("clock() must return a finite time")
        return value

    def _get_trusted_policy(self) -> Any:
        return self._cfg(
            "trusted_verifier",
            "verifier_policy",
            "fake_verifier",
            "_trusted_verifier",
            "verifier",
            default=None,
        )

    def _configured_version(self, kind: str) -> str:
        if kind == "verifier":
            names = (
                "verifier_version",
                "trusted_verifier_version",
                "fake_verifier_version",
            )
        else:
            names = ("rule_set_version", "trusted_rule_set_version")
        value = self._cfg(*names, default="1")
        if not _nonempty_str(value):
            raise ValueError(f"{kind} version configuration must be a non-empty string")
        return str(value)

    def _policy_version(self, policy: Any, kind: str) -> str | None:
        if isinstance(policy, Mapping):
            keys = (
                ("verifier_version", "trusted_verifier_version", "version")
                if kind == "verifier"
                else ("rule_set_version", "version")
            )
            for key in keys:
                if key in policy and policy[key] is not None:
                    return str(policy[key])
        else:
            keys = (
                ("verifier_version", "version")
                if kind == "verifier"
                else ("rule_set_version",)
            )
            for key in keys:
                value = getattr(policy, key, None)
                if value is not None:
                    return str(value)
        return None

    def _resolve_policy_versions(self, policy: Any) -> tuple[str, str]:
        rule_version = self._configured_version("rule_set")
        verifier_version = self._configured_version("verifier")
        if policy is not None:
            policy_rule = self._policy_version(policy, "rule_set")
            if policy_rule:
                if rule_version == "1":
                    rule_version = policy_rule
                elif policy_rule != rule_version:
                    raise ValueError("configured and policy rule_set_version differ")
            policy_verifier = self._policy_version(policy, "verifier")
            if policy_verifier:
                if verifier_version == "1":
                    verifier_version = policy_verifier
                elif policy_verifier != verifier_version:
                    raise ValueError("configured and policy verifier_version differ")
        return rule_version, verifier_version

    def _call_policy_callable(
        self,
        fn: Any,
        context: dict[str, Any],
        positional: list[Any],
    ) -> Any:
        try:
            signature = inspect.signature(fn)
        except (TypeError, ValueError):
            return fn(*positional[:3])
        params = list(signature.parameters.values())
        args: list[Any] = []
        kwargs: dict[str, Any] = {}
        required = [
            p
            for p in params
            if p.kind
            not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
            and p.default is inspect.Parameter.empty
        ]
        for index, param in enumerate(params):
            if param.kind is inspect.Parameter.VAR_KEYWORD:
                kwargs.update(
                    {
                        key: value
                        for key, value in context.items()
                        if not key.startswith("_")
                    }
                )
                continue
            if param.kind is inspect.Parameter.VAR_POSITIONAL:
                args.extend(positional)
                continue
            if param.name in context:
                value = context[param.name]
            elif param.default is not inspect.Parameter.empty:
                continue
            elif len(required) == 1:
                value = context
            else:
                value = positional[min(index, len(positional) - 1)]
            if param.kind is inspect.Parameter.POSITIONAL_ONLY:
                args.append(value)
            else:
                kwargs[param.name] = value
        return fn(*args, **kwargs)

    def _run_trusted_policy(
        self,
        task: Mapping[str, Any],
        candidate: Mapping[str, Any],
        evidence: Mapping[str, Any],
        attempt: Mapping[str, Any],
        origin_attempt: Mapping[str, Any] | None,
        plan_row: Mapping[str, Any] | None,
        upstream: list[dict[str, Any]],
        artifacts: list[dict[str, Any]],
        rules: list[dict[str, Any]],
        now: float,
    ) -> Any:
        policy = self._get_trusted_policy()
        if policy is None:
            raise ValueError(
                "no injected trusted verifier policy; caller evidence cannot complete a task"
            )
        context: dict[str, Any] = {
            "task": copy.deepcopy(dict(task)),
            "spec": copy.deepcopy(task.get("spec", {})),
            "candidate": copy.deepcopy(dict(candidate)),
            "artifacts": copy.deepcopy(artifacts),
            "evidence": copy.deepcopy(dict(evidence)),
            "attempt": copy.deepcopy(dict(attempt)),
            "verifier_attempt": copy.deepcopy(dict(attempt)),
            "origin_attempt": copy.deepcopy(dict(origin_attempt))
            if origin_attempt is not None
            else None,
            "plan": copy.deepcopy(dict(plan_row)) if plan_row is not None else None,
            "upstream": copy.deepcopy(upstream),
            "rules": copy.deepcopy(rules),
            "now": now,
            "workspace": getattr(self, "workspace", None),
            "rule_set_version": task.get("rule_set_version"),
            "verifier_version": task.get("verifier_version"),
        }
        evidence_and_rule = [evidence, rules]
        positional = [task, candidate, evidence]

        if isinstance(policy, Mapping):
            for key in ("verify", "evaluate", "decide", "predicate"):
                fn = policy.get(key)
                if callable(fn):
                    return self._call_policy_callable(fn, context, positional)
            rules_policy = policy.get("rules")
            if rules_policy is None:
                # Also accept a mapping keyed directly by rule id or rule type.
                matched: dict[str, Any] = {}
                for rule in rules:
                    fn = policy.get(rule["id"])
                    if not callable(fn):
                        fn = policy.get(rule["type"])
                    if callable(fn):
                        matched[rule["id"]] = fn
                if matched:
                    rules_policy = matched
            if isinstance(rules_policy, Mapping):
                results: dict[str, Any] = {}
                for rule in rules:
                    rule_id = rule["id"]
                    fn = rules_policy.get(rule_id)
                    if fn is None:
                        results[rule_id] = False
                        continue
                    rule_context = {
                        **context,
                        "rule": copy.deepcopy(rule),
                        "rule_id": rule_id,
                    }
                    results[rule_id] = self._call_policy_callable(
                        fn,
                        rule_context,
                        [rule, evidence, task],
                    )
            elif callable(rules_policy):
                results = self._call_policy_callable(
                    rules_policy,
                    {**context, "evidence_and_rule": evidence_and_rule},
                    [rules, evidence, task],
                )
            else:
                raise ValueError(
                    "trusted verifier policy mapping has no callable verify/evaluate/rules"
                )
            result: dict[str, Any] = {"rules": results}
            for key in ("verifier_version", "rule_set_version", "version"):
                if key in policy:
                    result[key] = policy[key]
            return result

        fn = getattr(policy, "verify", None)
        if not callable(fn):
            fn = getattr(policy, "evaluate", None)
        if not callable(fn):
            if callable(policy):
                fn = policy
            else:
                raise ValueError("injected trusted verifier policy is not callable")
        return self._call_policy_callable(fn, context, positional)

    def _interpret_verification(
        self,
        raw: Any,
        rules: list[dict[str, Any]],
        expected_rule_version: str,
        expected_verifier_version: str,
    ) -> tuple[bool, list[dict[str, Any]], dict[str, Any]]:
        required_ids = [rule["id"] for rule in rules]
        rule_map: dict[str, dict[str, Any]] = {}
        marker: bool | None = None
        result_versions: dict[str, str] = {}
        generic_refs: Any = []

        def parse_rules(raw_rules: Any) -> None:
            if isinstance(raw_rules, Mapping):
                iterator = raw_rules.items()
            elif isinstance(raw_rules, list):
                iterator = []
                for item in raw_rules:
                    if isinstance(item, Mapping):
                        rid = item.get("rule_id", item.get("id"))
                        if rid is not None:
                            iterator.append((rid, item))
                    elif isinstance(item, str):
                        iterator.append((item, True))
            else:
                return
            for rule_id, value in iterator:
                if not _nonempty_str(rule_id):
                    continue
                passed = _parse_rule_passed(value)
                refs: Any = []
                extras: dict[str, Any] = {}
                if isinstance(value, Mapping):
                    refs = value.get("evidence_refs", value.get("evidence", []))
                    for extra_key in ("detail", "reason"):
                        if extra_key in value:
                            try:
                                _canonical_json(value[extra_key])
                            except (TypeError, ValueError):
                                continue
                            extras[extra_key] = copy.deepcopy(value[extra_key])
                rule_map[str(rule_id)] = {
                    "passed": passed,
                    "evidence_refs": copy.deepcopy(refs),
                    **extras,
                }

        if isinstance(raw, bool):
            marker = raw
        elif isinstance(raw, str):
            marker = _parse_rule_passed(raw)
        elif isinstance(raw, Mapping):
            for key in ("verifier_version", "rule_set_version"):
                if key in raw and raw[key] is not None:
                    result_versions[key] = str(raw[key])
            if "passed" in raw:
                marker = bool(raw["passed"])
            elif "approved" in raw:
                marker = bool(raw["approved"])
            elif "ok" in raw:
                marker = bool(raw["ok"])
            elif "verdict" in raw:
                marker = _parse_rule_passed(raw["verdict"])
            elif "status" in raw:
                marker = _parse_rule_passed(raw["status"])
            generic_refs = raw.get("evidence_refs", raw.get("artifact_refs", []))
            if "rule_results" in raw:
                parse_rules(raw["rule_results"])
            elif "rules" in raw:
                parse_rules(raw["rules"])
        elif raw is not None:
            raise ValueError("trusted verifier returned an unsupported verdict value")

        if result_versions.get("verifier_version", expected_verifier_version) != expected_verifier_version:
            raise ValueError("trusted verifier version does not match the task binding")
        if result_versions.get("rule_set_version", expected_rule_version) != expected_rule_version:
            raise ValueError("trusted rule set version does not match the task binding")

        if not rule_map and marker is not None:
            for rule in rules:
                rule_map[rule["id"]] = {
                    "passed": marker,
                    "evidence_refs": copy.deepcopy(generic_refs),
                }

        rule_results: list[dict[str, Any]] = []
        all_rules_passed = bool(required_ids)
        for rule in rules:
            parsed = rule_map.get(rule["id"])
            passed = bool(parsed and parsed["passed"])
            refs = parsed["evidence_refs"] if parsed else copy.deepcopy(generic_refs)
            if not isinstance(refs, (list, dict)):
                refs = [refs] if refs else []
            result_row: dict[str, Any] = {
                "rule_id": rule["id"],
                "type": rule["type"],
                "verdict": "passed" if passed else "failed",
                "evidence_refs": copy.deepcopy(refs),
            }
            if parsed:
                for extra_key in ("detail", "reason"):
                    if extra_key in parsed:
                        result_row[extra_key] = copy.deepcopy(parsed[extra_key])
            rule_results.append(result_row)
            all_rules_passed = all_rules_passed and passed

        # A policy returning only a blanket marker is trusted as its explicit
        # verdict over all required rules; any provided rule table is stricter.
        passed = all_rules_passed and marker is not False
        if marker is None and not rule_map:
            passed = False
        return passed, rule_results, result_versions

    def _verification_extras(self, raw: Mapping[str, Any] | None) -> dict[str, Any]:
        """Keep JSON-safe structured verifier evidence without breaking old policies."""

        extras: dict[str, Any] = {
            "evidence_inputs": [],
            "artifact_results": [],
            "upstream_results": [],
            "verifier_kind": None,
            "failures": [],
        }
        if not isinstance(raw, Mapping):
            return extras
        for key in ("evidence_inputs", "artifact_results", "upstream_results", "failures"):
            value = raw.get(key)
            if isinstance(value, list):
                try:
                    _canonical_json(value)
                except (TypeError, ValueError):
                    continue
                extras[key] = copy.deepcopy(value)
        kind = raw.get("verifier_kind")
        if _nonempty_str(kind):
            extras["verifier_kind"] = str(kind)
        return extras

    def _closed_attempt_row(self, attempt: Mapping[str, Any], status: str, now: float, reason: str | None = None) -> dict[str, Any]:
        row = copy.deepcopy(dict(attempt))
        row["status"] = status
        row["ended_at"] = now
        row["updated_at"] = now
        if reason:
            row["ended_reason"] = reason
        return row

    def _timer_row(
        self,
        timer_id: str,
        task_id: str,
        kind: str,
        due: float,
        now: float,
        *,
        attempt_id: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        return {
            "id": timer_id,
            "timer_id": timer_id,
            "task_id": task_id,
            "attempt_id": attempt_id,
            "kind": kind,
            "due": due,
            "due_at": due,
            "status": "pending",
            "created_at": now,
            "updated_at": now,
            "fired_at": None,
            "metadata": copy.deepcopy(dict(metadata or {})),
        }

    # ------------------------------------------------------------------
    # Plan loading and revision propagation
    # ------------------------------------------------------------------
    def _acceptance_contract_digest(
        self,
        task_spec: Mapping[str, Any],
        plan: Mapping[str, Any],
    ) -> str:
        referenced_commands: dict[str, Any] = {}
        allowed = plan.get("allowed_commands", {})
        for rule in task_spec.get("acceptance", []):
            if rule.get("type") == "command_check":
                command_id = rule.get("command_id")
                if command_id in allowed:
                    referenced_commands[command_id] = allowed[command_id]
        contract = {
            "id": task_spec["id"],
            "type": task_spec["type"],
            "worker": task_spec.get("worker"),
            "depends_on": task_spec["depends_on"],
            "inputs": task_spec["inputs"],
            "outputs": task_spec["outputs"],
            "acceptance": task_spec["acceptance"],
            "timeout_seconds": task_spec["timeout_seconds"],
            "max_attempts": task_spec["max_attempts"],
            "retry_policy": task_spec.get("retry_policy"),
            "referenced_commands": referenced_commands,
        }
        return _digest(contract)

    def _task_row_base(
        self,
        task_spec: Mapping[str, Any],
        *,
        project_id: str,
        plan_id: str,
        plan_version: int,
        spec_digest: str,
        rule_set_version: str,
        verifier_version: str,
        now: float,
    ) -> dict[str, Any]:
        task_id = task_spec["id"]
        return {
            "id": task_id,
            "task_id": task_id,
            "project_id": project_id,
            "plan_id": plan_id,
            "plan_version": plan_version,
            "spec": copy.deepcopy(dict(task_spec)),
            "spec_digest": spec_digest,
            "status": "pending",
            "candidate_generation": 0,
            "candidate_attempt_id": None,
            "candidate_id": None,
            "candidate_ready": False,
            "verifier_attempt_id": None,
            "completion_verification_id": None,
            "current_verification_id": None,
            "last_verification_id": None,
            "last_completion_verification_id": None,
            "last_candidate_attempt_id": None,
            "pause_requested": False,
            "pause_requested_at": None,
            "cancel_requested": False,
            "cancel_requested_at": None,
            "cancel_confirmed_at": None,
            "completed_at": None,
            "cancelled_at": None,
            "blocked_reason": None,
            "retry_at": None,
            "rule_set_version": rule_set_version,
            "verifier_version": verifier_version,
            "active": True,
            "created_at": now,
            "updated_at": now,
        }

    def load_plan(
        self,
        key: str,
        plan: dict[str, Any],
        *,
        force_reverify: list[str] | tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        """Validate a plan, create/revise durable tasks and propagate invalidation."""

        validated = validate_plan(plan, self.workspace)
        project_id = validated["project_id"]
        plan_version = validated["plan_version"]
        plan_id = f"{project_id}:v{plan_version}"
        plan_digest = _digest(validated)
        forced = set(force_reverify or [])
        if forced:
            known_ids = {task["id"] for task in validated["tasks"]}
            unknown = sorted(forced.difference(known_ids))
            if unknown:
                raise ValueError(f"force_reverify names unknown tasks: {unknown}")
        request = {
            "op": "load_plan",
            "plan": validated,
            "force_reverify": sorted(forced),
        }

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            policy = self._get_trusted_policy()
            rule_version, verifier_version = self._resolve_policy_versions(policy)
            all_plans = tx.items("plans")
            project_plans = [
                row for row in all_plans if row.get("project_id") == project_id
            ]
            same_snapshot: dict[str, Any] | None = None
            if project_plans:
                latest = max(int(row["plan_version"]) for row in project_plans)
                existing_same = next(
                    (
                        row
                        for row in project_plans
                        if int(row["plan_version"]) == plan_version
                    ),
                    None,
                )
                if plan_version < latest:
                    raise ValueError(
                        f"plan_version {plan_version} is older than current {latest}"
                    )
                if plan_version == latest:
                    if existing_same is None or existing_same.get("plan_digest") != plan_digest:
                        raise ValueError(
                            f"plan_version {plan_version} already exists with different content"
                        )
                    versions_changed = any(
                        (
                            row.get("project_id") == project_id
                            and row.get("active") is not False
                            and (
                                (
                                    row.get("rule_set_version") is not None
                                    and row.get("rule_set_version") != rule_version
                                )
                                or (
                                    row.get("verifier_version") is not None
                                    and row.get("verifier_version") != verifier_version
                                )
                            )
                        )
                        for row in tx.items("tasks")
                    )
                    if not versions_changed:
                        return [], {
                            "project_id": project_id,
                            "plan_version": plan_version,
                            "plan_id": existing_same["id"],
                            "unchanged": True,
                            "created": [],
                            "invalidated": [],
                            "carried_forward": [],
                            "ready": [],
                        }
                    same_snapshot = copy.deepcopy(existing_same)
            else:
                existing_tasks = tx.items("tasks")
                if existing_tasks:
                    other_projects = {
                        row.get("project_id") for row in existing_tasks
                    }.difference({None, project_id})
                    if other_projects:
                        raise ValueError(
                            "this store already contains another project: "
                            + ", ".join(sorted(str(x) for x in other_projects))
                        )

            existing_tasks = tx.items("tasks")
            old_tasks = {row["id"]: row for row in existing_tasks}
            old_attempts = tx.items("activity_attempts")
            old_candidates = tx.items("candidates")
            old_verifications = tx.items("verifications")
            old_timers = tx.items("timers")

            if same_snapshot is not None:
                plan_row = same_snapshot
            else:
                plan_row = {
                    "id": plan_id,
                    "plan_id": plan_id,
                    "project_id": project_id,
                    "plan_version": plan_version,
                    "schema_version": validated.get("schema_version"),
                    "plan": copy.deepcopy(validated),
                    "plan_digest": plan_digest,
                    "created_at": now,
                    "loaded_at": now,
                }
            new_specs = {task["id"]: copy.deepcopy(task) for task in validated["tasks"]}
            new_digests = {
                task_id: self._acceptance_contract_digest(spec, validated)
                for task_id, spec in new_specs.items()
            }

            # Determine direct invalidations and recursively propagate through
            # both the old and new DAG edges (removal can have old dependents).
            dependents: dict[str, set[str]] = {}
            for row_or_spec in [*old_tasks.values(), *new_specs.values()]:
                if "spec" in row_or_spec and isinstance(row_or_spec["spec"], Mapping):
                    spec = row_or_spec["spec"]
                else:
                    spec = row_or_spec
                tid = spec.get("id") or row_or_spec.get("id")
                for dep in spec.get("depends_on", []):
                    dependents.setdefault(dep, set()).add(tid)
            direct_invalid: set[str] = set()
            version_changed_tasks: set[str] = set()
            removed = set(old_tasks).difference(new_specs)
            for task_id, old in old_tasks.items():
                if task_id in removed:
                    continue
                old_contract = old.get("spec_digest")
                if old_contract is None and isinstance(old.get("spec"), Mapping):
                    old_contract = _digest(old["spec"])
                version_changed = bool(
                    (
                        old.get("rule_set_version") is not None
                        and old.get("rule_set_version") != rule_version
                    )
                    or (
                        old.get("verifier_version") is not None
                        and old.get("verifier_version") != verifier_version
                    )
                )
                if version_changed:
                    version_changed_tasks.add(task_id)
                if (
                    task_id in forced
                    or old_contract != new_digests[task_id]
                    or version_changed
                ):
                    direct_invalid.add(task_id)
            seed = set(removed) | direct_invalid
            descendants: set[str] = set()
            queue = deque(seed)
            seen = set(seed)
            while queue:
                current = queue.popleft()
                for dependent in dependents.get(current, ()):
                    if dependent not in seen:
                        seen.add(dependent)
                        descendants.add(dependent)
                        queue.append(dependent)
            upstream_invalid = {
                tid for tid in (direct_invalid | descendants) if tid in new_specs
            }.difference(direct_invalid)

            updated_attempts: dict[str, dict[str, Any]] = {}
            updated_candidates: dict[str, dict[str, Any]] = {}
            updated_verifications: dict[str, dict[str, Any]] = {}
            updated_timers: dict[str, dict[str, Any]] = {}
            final_tasks: dict[str, dict[str, Any]] = {}
            task_events: list[dict[str, Any]] = []

            def close_open_work(
                task_id: str,
                reason: str,
                *,
                now_value: float,
            ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
                closed_attempts: list[dict[str, Any]] = []
                closed_candidates: list[dict[str, Any]] = []
                for attempt in old_attempts:
                    if attempt.get("task_id") != task_id or attempt.get("status") != "started":
                        continue
                    row = updated_attempts.get(attempt["id"], copy.deepcopy(attempt))
                    if row.get("status") != "started":
                        continue
                    row = self._closed_attempt_row(row, "cancelled", now_value, reason)
                    updated_attempts[row["id"]] = row
                    closed_attempts.append(row)
                for candidate in old_candidates:
                    if candidate.get("task_id") != task_id:
                        continue
                    row = updated_candidates.get(candidate["id"], copy.deepcopy(candidate))
                    if row.get("status") not in {"started", "submitted", "active", "adopted"}:
                        continue
                    row["status"] = "invalidated"
                    row["updated_at"] = now_value
                    row["invalidated_at"] = now_value
                    row["invalidated_reason"] = reason
                    updated_candidates[row["id"]] = row
                    closed_candidates.append(row)
                for timer in old_timers:
                    if timer.get("task_id") != task_id:
                        continue
                    row = updated_timers.get(timer["id"], copy.deepcopy(timer))
                    if row.get("status") != "pending":
                        continue
                    row["status"] = "cancelled"
                    row["updated_at"] = now_value
                    row["cancelled_at"] = now_value
                    updated_timers[row["id"]] = row
                return closed_attempts, closed_candidates

            def invalidate_verification(
                task_id: str,
                task_row: Mapping[str, Any],
                reason: str,
                now_value: float,
            ) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
                verif_id = task_row.get("completion_verification_id") or task_row.get("current_verification_id")
                if not verif_id:
                    return None, []
                existing = updated_verifications.get(verif_id)
                if existing is None:
                    existing = next(
                        (row for row in old_verifications if row["id"] == verif_id),
                        None,
                    )
                if existing is None:
                    return None, []
                row = updated_verifications.get(verif_id, copy.deepcopy(existing))
                row["valid"] = False
                row["current"] = False
                row["invalidated_at"] = now_value
                row["invalidated_reason"] = reason
                row["invalidated_by_plan_version"] = plan_version
                updated_verifications[verif_id] = row
                return row, [row]

            def deps_completed(task_id: str, task_lookup: Mapping[str, Mapping[str, Any]]) -> bool:
                for dep in new_specs[task_id]["depends_on"]:
                    dep_row = task_lookup.get(dep)
                    if not dep_row or dep_row.get("status") != "completed":
                        return False
                    verif_id = dep_row.get("completion_verification_id")
                    if not verif_id:
                        return False
                    verif = updated_verifications.get(verif_id)
                    if verif is None:
                        verif = next(
                            (row for row in old_verifications if row["id"] == verif_id),
                            None,
                        )
                    if not verif:
                        return False
                    if (
                        verif.get("verdict") != "passed"
                        or verif.get("valid", True) is False
                        or verif.get("current", True) is False
                    ):
                        return False
                return True

            # First pass: create/update all tasks in new plan.
            for task_def in validated["tasks"]:
                task_id = task_def["id"]
                spec = new_specs[task_id]
                spec_digest = new_digests[task_id]
                old = old_tasks.get(task_id)
                old_was_valid = bool(
                    old
                    and old.get("completion_verification_id")
                    and old.get("status") == "completed"
                )
                invalidated = task_id in upstream_invalid or task_id in direct_invalid
                if old is None:
                    row = self._task_row_base(
                        spec,
                        project_id=project_id,
                        plan_id=plan_id,
                        plan_version=plan_version,
                        spec_digest=spec_digest,
                        rule_set_version=rule_version,
                        verifier_version=verifier_version,
                        now=now,
                    )
                    row["status"] = "pending"
                    final_tasks[task_id] = row
                    task_events.append(
                        _event(
                            "task.created",
                            {"project_id": project_id, "task_id": task_id},
                            {"plan_version": plan_version, "spec_digest": spec_digest},
                            [_change("tasks", row)],
                        )
                    )
                    continue

                row = copy.deepcopy(old)
                row["task_id"] = task_id
                row["project_id"] = project_id
                row["plan_id"] = plan_id
                row["plan_version"] = plan_version
                row["spec"] = copy.deepcopy(spec)
                row["spec_digest"] = spec_digest
                row["rule_set_version"] = rule_version
                row["verifier_version"] = verifier_version
                row["active"] = True
                row["updated_at"] = now

                if invalidated:
                    if task_id in upstream_invalid:
                        reason = "upstream_invalidated"
                    elif task_id in forced:
                        reason = "force_reverify"
                    elif task_id in version_changed_tasks:
                        reason = "rule_or_verifier_version_changed"
                    else:
                        reason = "acceptance_changed"
                    old_verif_id = row.get("completion_verification_id") or row.get("current_verification_id")
                    inv_row, verif_changes = invalidate_verification(
                        task_id, row, reason, now
                    )
                    closed_attempts, closed_candidates = close_open_work(
                        task_id, reason, now_value=now
                    )
                    if old_verif_id:
                        row["last_completion_verification_id"] = old_verif_id
                        row["last_verification_id"] = old_verif_id
                    if row.get("candidate_attempt_id"):
                        row["last_candidate_attempt_id"] = row["candidate_attempt_id"]
                    row["candidate_attempt_id"] = None
                    row["candidate_id"] = None
                    row["candidate_ready"] = False
                    row["verifier_attempt_id"] = None
                    row["completion_verification_id"] = None
                    row["current_verification_id"] = None
                    row["completed_at"] = None
                    row["retry_at"] = None
                    if old.get("status") == "cancelled":
                        row["status"] = "cancelled"
                        row["blocked_reason"] = old.get("blocked_reason")
                    elif task_id in upstream_invalid:
                        row["status"] = "blocked"
                        row["blocked_reason"] = "upstream_invalidated"
                    else:
                        row["status"] = "pending"
                        row["blocked_reason"] = None
                    final_tasks[task_id] = row
                    changes = [_change("tasks", row)]
                    changes.extend(_change("activity_attempts", r) for r in closed_attempts)
                    changes.extend(_change("candidates", r) for r in closed_candidates)
                    changes.extend(_change("verifications", r) for r in verif_changes)
                    task_events.append(
                        _event(
                            "acceptance.invalidated",
                            {"project_id": project_id, "task_id": task_id},
                            {
                                "reason": reason,
                                "plan_version": plan_version,
                                "old_verification_id": old_verif_id,
                                "invalidated_verification_id": inv_row["id"] if inv_row else None,
                            },
                            changes,
                        )
                    )
                    continue

                final_tasks[task_id] = row
                changes = [_change("tasks", row)]
                event_type = "task.plan_updated"
                data: dict[str, Any] = {"plan_version": plan_version}
                if old_was_valid:
                    event_type = "acceptance.carried_forward"
                    data["verification_id"] = row.get("completion_verification_id")
                    data["from_plan_version"] = old.get("plan_version")
                task_events.append(
                    _event(
                        event_type,
                        {"project_id": project_id, "task_id": task_id},
                        data,
                        changes,
                    )
                )

            # Removed tasks are closed and invalidated, never silently dropped.
            for task_id, old in old_tasks.items():
                if task_id in new_specs:
                    continue
                row = copy.deepcopy(old)
                row["active"] = False
                row["updated_at"] = now
                row["candidate_attempt_id"] = None
                row["candidate_id"] = None
                row["candidate_ready"] = False
                row["verifier_attempt_id"] = None
                row["completion_verification_id"] = None
                row["current_verification_id"] = None
                row["retry_at"] = None
                if old.get("status") != "cancelled":
                    row["status"] = "cancelled"
                    row["cancelled_at"] = now
                    row["cancel_confirmed_at"] = now
                row["blocked_reason"] = "removed_by_plan"
                inv_row, verif_changes = invalidate_verification(
                    task_id, old, "removed_by_plan", now
                )
                closed_attempts, closed_candidates = close_open_work(
                    task_id, "removed_by_plan", now_value=now
                )
                final_tasks[task_id] = row
                changes = [_change("tasks", row)]
                changes.extend(_change("activity_attempts", r) for r in closed_attempts)
                changes.extend(_change("candidates", r) for r in closed_candidates)
                changes.extend(_change("verifications", r) for r in verif_changes)
                task_events.append(
                    _event(
                        "task.removed",
                        {"project_id": project_id, "task_id": task_id},
                        {"plan_version": plan_version},
                        changes,
                    )
                )

            # Second pass: dependency readiness for all current tasks.
            # Repeat because plan order is not guaranteed topological.
            changed_any = True
            while changed_any:
                changed_any = False
                for task_def in validated["tasks"]:
                    task_id = task_def["id"]
                    row = final_tasks[task_id]
                    if row.get("status") not in {"pending", "blocked"}:
                        continue
                    if row.get("blocked_reason") not in {None, "upstream_invalidated", "waiting_for_dependencies"}:
                        continue
                    if row.get("pause_requested") or row.get("cancel_requested"):
                        continue
                    if deps_completed(task_id, final_tasks):
                        row["status"] = "ready"
                        row["blocked_reason"] = None
                        row["updated_at"] = now
                        changed_any = True

            # Rebuild task changes after readiness pass so events carry final rows.
            new_ids = set(new_specs)
            event_by_task: dict[str, dict[str, Any]] = {}
            for evt in task_events:
                tid = evt["subject"].get("task_id")
                if tid:
                    event_by_task[tid] = evt
            for task_id in list(final_tasks):
                evt = event_by_task.get(task_id)
                if evt is None:
                    continue
                task_changes = [
                    change
                    for change in evt["changes"]
                    if change["table"] == "tasks" and change["id"] == task_id
                ]
                if task_changes:
                    task_changes[0]["value"] = copy.deepcopy(final_tasks[task_id])
            # If an event's task row appears after readiness, update its change
            # and also expose the final row in that event.
            events: list[dict[str, Any]] = [
                _event(
                    "plan.loaded" if not project_plans else "plan.revised",
                    {"project_id": project_id, "plan_id": plan_id},
                    {
                        "plan_version": plan_version,
                        "plan_digest": plan_digest,
                        "task_ids": sorted(new_specs),
                    },
                    [_change("plans", plan_row)],
                )
            ]
            events.extend(task_events)
            # Readiness may have changed a task after its own event was built.
            # Replace each task row in its event, then append a final update
            # event only when no earlier event can carry that final value.
            for task_id, evt in event_by_task.items():
                has_task_change = any(
                    c["table"] == "tasks" and c["id"] == task_id
                    for c in evt["changes"]
                )
                if has_task_change:
                    for change in evt["changes"]:
                        if change["table"] == "tasks" and change["id"] == task_id:
                            change["value"] = copy.deepcopy(final_tasks[task_id])
            invalidated = [
                task_id
                for task_id in new_specs
                if task_id in direct_invalid or task_id in upstream_invalid
            ]
            from .e_review import _sync_e_rows_after_external_invalidation_in_tx

            events.extend(
                _sync_e_rows_after_external_invalidation_in_tx(
                    tx,
                    invalidated,
                    now,
                    reason="plan_revision_invalidated_task",
                )
            )
            carried = [
                task_id
                for task_id in new_specs
                if task_id in old_tasks
                and old_tasks[task_id].get("status") == "completed"
                and task_id not in direct_invalid
                and task_id not in upstream_invalid
            ]
            created = [task_id for task_id in new_specs if task_id not in old_tasks]
            ready = [
                task_id
                for task_id, row in final_tasks.items()
                if task_id in new_specs and row.get("status") == "ready"
            ]
            return events, {
                "project_id": project_id,
                "plan_version": plan_version,
                "plan_id": plan_id,
                "unchanged": False,
                "created": created,
                "invalidated": sorted(invalidated),
                "carried_forward": sorted(carried),
                "ready": sorted(ready),
                "task_ids": sorted(new_specs),
            }

        return self.store.transact(key, request, decide)

    # ------------------------------------------------------------------
    # Worker/candidate/verifier lifecycle
    # ------------------------------------------------------------------
    def _require_task_control_open(self, task: Mapping[str, Any], action: str) -> None:
        if task.get("active") is False:
            raise ValueError(f"task {task.get('task_id')!r} is no longer active; cannot {action}")
        if task.get("pause_requested"):
            raise ValueError(f"task {task.get('task_id')!r} is paused; cannot {action}")
        if task.get("cancel_requested"):
            raise ValueError(f"task {task.get('task_id')!r} has cancellation requested; cannot {action}")

    def _candidate_origin_is_valid(
        self,
        task: Mapping[str, Any],
        candidate: Mapping[str, Any],
        origin: Mapping[str, Any] | None,
    ) -> bool:
        if origin is None:
            return False
        if origin.get("task_id") != task["id"] or origin.get("kind") != "worker":
            return False
        if origin.get("id") != task.get("candidate_attempt_id"):
            return False
        if candidate.get("origin_activity_attempt_id") != origin["id"]:
            return False
        if candidate.get("candidate_generation") != task["candidate_generation"]:
            return False
        if candidate.get("id") != task.get("candidate_id"):
            return False
        if candidate.get("adopted") is True:
            # Adoption advances the candidate generation by one while the
            # original worker attempt remains closed at its old generation.
            return (
                origin.get("status") in _CLOSED_ATTEMPTS
                and candidate.get("adopted_by_event") is not None
                and int(origin.get("candidate_generation", -1)) + 1
                == int(task["candidate_generation"])
            )
        if origin.get("candidate_generation") != task["candidate_generation"]:
            return False
        return origin.get("status") == "succeeded"

    def _start_worker_in_tx(
        self,
        tx: Any,
        task: Mapping[str, Any],
        key: str,
        now: float,
        *,
        deadline_override: float | None = None,
        enforce_max_attempts: bool = True,
        c_internal: bool = False,
        auto_resume_round: str | None = None,
    ) -> tuple[
        list[dict[str, Any]],
        dict[str, Any],
        dict[str, Any],
        dict[str, Any],
        dict[str, Any],
    ]:
        """Validate one worker start and build its rows inside a transaction."""

        task_id = task.get("task_id") or task["id"]
        if not c_internal:
            # Lazy import avoids a module cycle: c_control builds on the
            # existing TasksMixin transaction helpers.
            from .c_control import assert_legacy_dispatch_allowed

            assert_legacy_dispatch_allowed(tx, task_id, "start_worker")
        self._require_task_control_open(task, "start worker")
        if task.get("status") not in {"ready", "retry_wait"}:
            raise ValueError(
                f"task {task_id!r} in status {task.get('status')!r} cannot start a worker"
            )
        retry_at = task.get("retry_at")
        if task.get("status") == "retry_wait" and retry_at is not None and now < retry_at:
            raise ValueError(
                f"retry timer for task {task_id!r} is not due until {retry_at}"
            )
        attempts = tx.items("activity_attempts")
        worker_attempts = [
            row
            for row in attempts
            if row.get("task_id") == task_id and row.get("kind") == "worker"
        ]
        if any(row.get("status") == "started" for row in worker_attempts):
            raise ValueError(f"task {task_id!r} already has an open worker attempt")
        if task.get("candidate_attempt_id") or task.get("candidate_id"):
            raise ValueError(f"task {task_id!r} already has a current candidate")
        max_attempts = int(task.get("spec", {}).get("max_attempts", 1))
        if enforce_max_attempts and len(worker_attempts) >= max_attempts:
            raise ValueError(f"task {task_id!r} has exhausted worker max_attempts")
        # Verify DAG readiness even if a stale projection was hand-edited.
        for dep_id in task.get("spec", {}).get("depends_on", []):
            dep = tx.get("tasks", dep_id)
            if dep is None or dep.get("status") != "completed":
                raise ValueError(f"task {task_id!r} dependency {dep_id!r} is not complete")

        generation = int(task.get("candidate_generation", 0)) + 1
        attempt_id = _make_id("att", key, "worker", task_id, generation)
        candidate_id = _make_id("cand", attempt_id, generation)
        timeout_seconds = task["spec"]["timeout_seconds"]
        if deadline_override is None:
            deadline = now + float(timeout_seconds)
        else:
            deadline = float(deadline_override)
            if not math.isfinite(deadline) or deadline <= now:
                raise ValueError("deadline_override must be a finite time after now")
        attempt = {
            "id": attempt_id,
            "attempt_id": attempt_id,
            "task_id": task_id,
            "activity_id": f"worker:{task_id}",
            "kind": "worker",
            "status": "started",
            "candidate_generation": generation,
            "deadline": deadline,
            "started_at": now,
            "updated_at": now,
            "ended_at": None,
            "heartbeat_at": now,
            "last_heartbeat_at": now,
            "progress": None,
            "plan_version": task.get("plan_version"),
            "spec_digest": task.get("spec_digest"),
            "key": key,
        }
        candidate = {
            "id": candidate_id,
            "candidate_id": candidate_id,
            "task_id": task_id,
            "candidate_generation": generation,
            "origin_activity_attempt_id": attempt_id,
            "plan_version": task.get("plan_version"),
            "spec_digest": task.get("spec_digest"),
            "rule_set_version": task.get("rule_set_version"),
            "verifier_version": task.get("verifier_version"),
            "status": "started",
            "artifacts": [],
            "artifact_refs": [],
            "artifacts_digest": _digest([]),
            "adopted": False,
            "adopted_by_event": None,
            "created_at": now,
            "updated_at": now,
            "submitted_at": None,
        }
        row = copy.deepcopy(dict(task))
        row["task_id"] = task_id
        row["status"] = "running"
        row["candidate_generation"] = generation
        row["candidate_attempt_id"] = attempt_id
        row["candidate_id"] = candidate_id
        row["candidate_ready"] = False
        row["verifier_attempt_id"] = None
        row["last_candidate_attempt_id"] = attempt_id
        row["retry_at"] = None
        row["blocked_reason"] = None
        row["updated_at"] = now

        timeout_timer_id = _make_id("tmr", attempt_id, "timeout")
        timer = self._timer_row(
            timeout_timer_id,
            task_id,
            "attempt_timeout",
            deadline,
            now,
            attempt_id=attempt_id,
            metadata={"attempt_id": attempt_id, "kind": "worker"},
        )
        changes = [
            _change("tasks", row),
            _change("activity_attempts", attempt),
            _change("candidates", candidate),
            _change("timers", timer),
        ]
        # Retry timers are consumed by a successful new dispatch.
        for existing_timer in tx.items("timers"):
            if (
                existing_timer.get("task_id") == task_id
                and existing_timer.get("kind") == "retry"
                and existing_timer.get("status") == "pending"
            ):
                consumed = copy.deepcopy(existing_timer)
                consumed["status"] = "fired"
                consumed["fired_at"] = now
                consumed["updated_at"] = now
                changes.append(_change("timers", consumed))
        from .e_review import consume_e_opening_for_start_in_tx

        e_opening_gate = consume_e_opening_for_start_in_tx(
            self,
            tx,
            task,
            auto_resume_round=auto_resume_round,
            attempt_id=attempt_id,
            generation=generation,
            now=now,
        )
        events = [
            _event(
                "activity_attempt.started",
                {"task_id": task_id, "activity_attempt_id": attempt_id},
                {
                    "kind": "worker",
                    "candidate_id": candidate_id,
                    "candidate_generation": generation,
                    "deadline": deadline,
                },
                changes,
            )
        ]
        if e_opening_gate is not None:
            changes.extend(e_opening_gate["changes"])
            events.extend(e_opening_gate["events"])
        result = {
            "task_id": task_id,
            "attempt_id": attempt_id,
            "activity_attempt_id": attempt_id,
            "candidate_id": candidate_id,
            "candidate_generation": generation,
            "status": "started",
            "deadline": deadline,
            "task_status": "running",
            "timeout_timer_id": timeout_timer_id,
        }
        if e_opening_gate is not None:
            result["e_opening_authorization_id"] = e_opening_gate["authorization_id"]
        return events, result, row, attempt, candidate

    def start_worker(self, key: str, task_id: str) -> dict[str, Any]:
        """Dispatch a candidate-producing worker with a fresh generation/attempt."""

        request = {"op": "start_worker", "task_id": task_id}

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            from .c_control import assert_legacy_dispatch_allowed

            assert_legacy_dispatch_allowed(tx, task_id, "start_worker")
            self._require_open(tx, task_id)
            now = self._now()
            task = tx.get("tasks", task_id)
            if task is None:
                raise ValueError(f"unknown task: {task_id!r}")
            events, result, _task_row, _attempt, _candidate = (
                self._start_worker_in_tx(tx, task, key, now)
            )
            return events, result

        self._revalidate_before_work(key)
        return self.store.transact(key, request, decide)

    def retry_reconciled_task(
        self,
        key: str,
        task_id: str,
        *,
        dedupe_windows: Mapping[str, Mapping[str, Any]] | None = None,
        scheduler_waited: bool = False,
    ) -> dict[str, Any]:
        """Lift task-level reconciliation after the Effect guards pass.

        Effects with recorded ``known_ineffective`` + ``old_cannot_apply``
        evidence may release the task to ``retry_wait`` so a later
        ``start_worker`` creates the next generation.  An ``unknown`` Effect
        never becomes ``known_ineffective`` here: the caller must supply an
        explicit trusted ``acceptance_deadline`` and ``dedupe_until`` window
        for each unresolved Effect.  When the retry delay is due, one
        transaction starts the next worker attempt and issues a fresh
        authorization bound to that attempt; actual sending still requires
        ``claim_dispatch`` / ``dispatch_once`` with the new authorization.
        """

        normalized_windows: dict[str, dict[str, int | float]] = {}
        if dedupe_windows is not None:
            if not isinstance(dedupe_windows, Mapping):
                raise ValueError(
                    "dedupe_windows must be a mapping keyed by effect id"
                )
            for effect_id, window in dedupe_windows.items():
                if not _nonempty_str(effect_id):
                    raise ValueError(
                        "dedupe_windows keys must be non-empty effect ids"
                    )
                if not isinstance(window, Mapping):
                    raise ValueError("each dedupe window must be a mapping")
                acceptance_deadline = window.get("acceptance_deadline")
                dedupe_until = window.get("dedupe_until")
                if not _finite_time(acceptance_deadline) or not _finite_time(
                    dedupe_until
                ):
                    raise ValueError(
                        "each dedupe window requires finite acceptance_deadline "
                        "and dedupe_until"
                    )
                normalized_windows[str(effect_id)] = {
                    "acceptance_deadline": acceptance_deadline,
                    "dedupe_until": dedupe_until,
                }
        request = {
            "op": "retry_reconciled_task",
            "task_id": task_id,
            "dedupe_windows": normalized_windows,
        }
        if scheduler_waited:
            request["scheduler_waited"] = True

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            task = tx.get("tasks", task_id)
            if task is None:
                raise ValueError(f"unknown task: {task_id!r}")
            from .c_control import assert_legacy_dispatch_allowed

            assert_legacy_dispatch_allowed(tx, task_id, "retry_reconciled_task")
            self._require_task_control_open(task, "retry reconciled task")
            if task.get("status") not in {"reconciliation_required", "retry_wait"}:
                raise ValueError(
                    f"task {task_id!r} in status {task.get('status')!r} is not awaiting reconciliation"
                )
            origin_id = task.get("last_candidate_attempt_id")
            origin = tx.get("activity_attempts", origin_id or "")
            if (
                origin is None
                or origin.get("kind") != "worker"
                or origin.get("task_id") != task_id
            ):
                raise ValueError(
                    "reconciled retry requires a known original worker attempt"
                )
            if origin.get("status") not in _CLOSED_ATTEMPTS:
                raise ValueError("original worker attempt must remain terminal")
            if origin.get("candidate_generation") != task.get(
                "candidate_generation"
            ):
                raise ValueError(
                    "original worker attempt does not match the current candidate generation"
                )
            if task.get("candidate_attempt_id") or task.get("candidate_id"):
                raise ValueError("task already has a current candidate")
            worker_attempts = [
                row
                for row in tx.items("activity_attempts")
                if row.get("task_id") == task_id and row.get("kind") == "worker"
            ]
            if any(row.get("status") == "started" for row in worker_attempts):
                raise ValueError(f"task {task_id!r} already has an open worker attempt")
            max_attempts = int(task.get("spec", {}).get("max_attempts", 1))
            if len(worker_attempts) >= max_attempts:
                raise ValueError(f"task {task_id!r} has exhausted worker max_attempts")
            for dep_id in task.get("spec", {}).get("depends_on", []):
                dep = tx.get("tasks", dep_id)
                dep_verif = (
                    tx.get("verifications", dep.get("completion_verification_id") or "")
                    if dep is not None
                    else None
                )
                if (
                    dep is None
                    or dep.get("status") != "completed"
                    or dep_verif is None
                    or dep_verif.get("task_id") != dep_id
                    or dep_verif.get("verdict") != "passed"
                    or dep_verif.get("valid", True) is False
                    or dep_verif.get("current", True) is False
                    or dep_verif.get("invalidated_at") is not None
                ):
                    raise ValueError(
                        f"task {task_id!r} dependency {dep_id!r} has no current valid verification"
                    )
            for exposure in tx.items("side_effect_exposures"):
                if not _matches_task(exposure, task_id):
                    continue
                if _exposure_blocks(exposure):
                    raise ValueError("unresolved side-effect exposure blocks retry")
                if not _exposure_has_retry_proof(exposure):
                    raise ValueError(
                        f"exposure {exposure.get('id')!r} lacks recorded reconciliation evidence"
                    )

            unresolved: dict[str, dict[str, Any]] = {}
            safe_effect_ids: list[str] = []
            for effect in tx.items("effects"):
                if not _matches_task(effect, task_id):
                    continue
                effect_id = str(effect.get("id"))
                if _effect_is_effective(effect):
                    raise ValueError(
                        f"effect {effect_id!r} is confirmed effective; adopt the reconciled candidate instead"
                    )
                if _effect_retry_safe(effect):
                    if not _effect_has_retry_proof(effect):
                        raise ValueError(
                            f"effect {effect_id!r} lacks recorded no-effect evidence"
                        )
                    safe_effect_ids.append(effect_id)
                    continue
                unresolved[effect_id] = effect

            granted = set(normalized_windows)
            extra = sorted(granted.difference(unresolved))
            if extra:
                raise ValueError(
                    "dedupe window supplied for non-unresolved effect(s): "
                    + ", ".join(extra)
                )
            missing = sorted(set(unresolved).difference(granted))
            if missing:
                raise ValueError(
                    "unresolved effect(s) require explicit dedupe_windows with "
                    "acceptance_deadline and dedupe_until: " + ", ".join(missing)
                )
            for effect_id in sorted(unresolved):
                effect = unresolved[effect_id]
                window = normalized_windows[effect_id]
                decision = retry_decision(
                    {
                        "outcome": effect.get("outcome"),
                        "old_cannot_apply": effect.get("old_cannot_apply", False),
                        "dedupe_until": window["dedupe_until"],
                        "operation_key": effect.get("operation_key"),
                        "params_digest": effect.get("params_digest"),
                    },
                    now,
                    acceptance_deadline=window["acceptance_deadline"],
                )
                if decision != ALLOW:
                    raise ValueError(
                        f"effect {effect_id!r} cannot be retried safely (decision={decision})"
                    )

            if unresolved:
                self._require_open(_EffectFilterView(tx, set(unresolved)), task_id)
            else:
                self._require_open(tx, task_id)

            delay = 0 if scheduler_waited else self._retry_delay(task.get("spec", {}))
            due = now + delay
            if not unresolved:
                if task.get("status") != "reconciliation_required":
                    raise ValueError(
                        f"task {task_id!r} is not awaiting task-level reconciliation"
                    )
                row = copy.deepcopy(dict(task))
                row["task_id"] = task_id
                row["status"] = "retry_wait"
                row["blocked_reason"] = None
                row["retry_at"] = due
                row["updated_at"] = now
                retry_timer_id = _make_id("tmr", origin["id"], "retry")
                timer = self._timer_row(
                    retry_timer_id,
                    task_id,
                    "retry",
                    due,
                    now,
                    attempt_id=origin["id"],
                    metadata={
                        "attempt_id": origin["id"],
                        "generation": origin.get("candidate_generation"),
                    },
                )
                event = _event(
                    "task.reconciliation_resolved",
                    {"task_id": task_id},
                    {
                        "outcome": "retry_wait",
                        "retry_at": due,
                        "resolved_effect_ids": sorted(safe_effect_ids),
                        "next_generation": int(task.get("candidate_generation", 0)) + 1,
                    },
                    [_change("tasks", row), _change("timers", timer)],
                )
                return [event], {
                    "task_id": task_id,
                    "status": "retry_wait",
                    "outcome": "retry_wait",
                    "task_status": "retry_wait",
                    "retry_at": due,
                    "retry_timer_id": retry_timer_id,
                    "candidate_generation": task.get("candidate_generation", 0),
                    "last_candidate_attempt_id": origin["id"],
                    "resolved_effect_ids": sorted(safe_effect_ids),
                    "authorizations": [],
                }

            if task.get("status") == "retry_wait":
                retry_at = task.get("retry_at")
                if retry_at is None or now < retry_at:
                    raise ValueError(
                        f"retry timer for task {task_id!r} is not due until {retry_at}"
                    )
            elif due > now:
                row = copy.deepcopy(dict(task))
                row["task_id"] = task_id
                row["status"] = "retry_wait"
                row["blocked_reason"] = None
                row["retry_at"] = due
                row["updated_at"] = now
                retry_timer_id = _make_id("tmr", origin["id"], "retry")
                timer = self._timer_row(
                    retry_timer_id,
                    task_id,
                    "retry",
                    due,
                    now,
                    attempt_id=origin["id"],
                    metadata={
                        "attempt_id": origin["id"],
                        "generation": origin.get("candidate_generation"),
                        "requires_dedupe_authorization": True,
                    },
                )
                event = _event(
                    "task.retry_scheduled",
                    {"task_id": task_id},
                    {
                        "outcome": "retry_wait",
                        "retry_at": due,
                        "requires_dedupe_authorization": True,
                        "pending_effect_ids": sorted(unresolved),
                    },
                    [_change("tasks", row), _change("timers", timer)],
                )
                return [event], {
                    "task_id": task_id,
                    "status": "retry_wait",
                    "outcome": "retry_wait",
                    "task_status": "retry_wait",
                    "retry_at": due,
                    "retry_timer_id": retry_timer_id,
                    "candidate_generation": task.get("candidate_generation", 0),
                    "last_candidate_attempt_id": origin["id"],
                    "pending_effect_ids": sorted(unresolved),
                    "authorizations": [],
                }

            start_input = copy.deepcopy(dict(task))
            start_input["status"] = "retry_wait"
            start_input["retry_at"] = now
            start_input["blocked_reason"] = None
            events, base_result, new_task, new_attempt, _new_candidate = (
                self._start_worker_in_tx(tx, start_input, key, now)
            )
            authorizations: list[dict[str, Any]] = []
            for effect_id in sorted(unresolved):
                window = normalized_windows[effect_id]
                event, auth_result = self._authorize_effect_tx(
                    tx,
                    unresolved[effect_id],
                    new_task,
                    new_attempt,
                    now=now,
                    dedupe_arg=window["dedupe_until"],
                    deadline_arg=window["acceptance_deadline"],
                )
                if not auth_result.get("authorized"):
                    raise ValueError(
                        f"effect {effect_id!r} did not receive a fresh retry authorization"
                    )
                auth_row = auth_result.get("authorization")
                if not isinstance(auth_row, dict):
                    raise ValueError(
                        f"effect {effect_id!r} authorization row is missing"
                    )
                events.append(event)
                authorizations.append(copy.deepcopy(auth_row))
            result = dict(base_result)
            result.update(
                {
                    "outcome": "retry_authorized",
                    "task_status": "running",
                    "dedupe_required": True,
                    "authorization_id": (
                        authorizations[0]["authorization_id"]
                        if len(authorizations) == 1
                        else None
                    ),
                    "authorizations": copy.deepcopy(authorizations),
                    "pending_effect_ids": [],
                    "reconciled_effect_ids": sorted(safe_effect_ids),
                }
            )
            return events, result

        self._revalidate_before_work(key)
        return self.store.transact(key, request, decide)

    def submit_candidate(
        self,
        key: str,
        attempt_id: str,
        artifacts: Any,
    ) -> dict[str, Any]:
        """Submit immutable candidate artifacts for the current open worker."""

        normalized = _normalize_artifacts(artifacts)
        artifacts_digest = _digest(normalized)
        request = {
            "op": "submit_candidate",
            "attempt_id": attempt_id,
            "artifacts": normalized,
            "artifacts_digest": artifacts_digest,
        }

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            attempt = tx.get("activity_attempts", attempt_id)
            if attempt is None or attempt.get("kind") != "worker":
                raise ValueError(f"unknown worker attempt: {attempt_id!r}")
            task_id = attempt["task_id"]
            task = tx.get("tasks", task_id)
            if task is None:
                raise ValueError(f"unknown task: {task_id!r}")
            from .c_control import assert_legacy_dispatch_allowed

            assert_legacy_dispatch_allowed(tx, task_id, "submit_candidate")
            from .e_review import assert_e_tool_authority_in_reader

            assert_e_tool_authority_in_reader(tx, task_id, "submit_candidate")
            if attempt.get("status") != "started":
                raise ValueError(f"worker attempt {attempt_id!r} is closed")
            if (
                attempt.get("candidate_generation") != task.get("candidate_generation")
                or task.get("candidate_attempt_id") != attempt_id
                or task.get("candidate_generation") is None
            ):
                raise ValueError("worker attempt is not the current candidate generation")
            if task.get("status") != "running":
                raise ValueError(
                    f"task {task_id!r} in status {task.get('status')!r} cannot submit a candidate"
                )
            if task.get("active") is False:
                raise ValueError(f"task {task_id!r} is inactive")
            candidate_id = task.get("candidate_id") or _make_id(
                "cand", attempt_id, attempt.get("candidate_generation")
            )
            candidate = tx.get("candidates", candidate_id)
            if candidate is None:
                raise ValueError("current candidate row is missing")
            if candidate.get("origin_activity_attempt_id") != attempt_id:
                raise ValueError("candidate origin does not match the worker attempt")

            attempt_row = copy.deepcopy(attempt)
            attempt_row["status"] = "succeeded"
            attempt_row["ended_at"] = now
            attempt_row["updated_at"] = now
            attempt_row["artifacts"] = copy.deepcopy(normalized)
            attempt_row["artifacts_digest"] = artifacts_digest

            candidate_row = copy.deepcopy(candidate)
            candidate_row["status"] = "submitted"
            candidate_row["artifacts"] = copy.deepcopy(normalized)
            candidate_row["artifact_refs"] = copy.deepcopy(normalized)
            candidate_row["artifacts_digest"] = artifacts_digest
            candidate_row["submitted_at"] = now
            candidate_row["updated_at"] = now

            row = copy.deepcopy(task)
            row["task_id"] = task_id
            row["candidate_id"] = candidate_id
            row["candidate_ready"] = True
            row["updated_at"] = now
            blocked = bool(row.get("pause_requested") or row.get("cancel_requested"))
            if not blocked:
                row["status"] = "verifying"
                row["candidate_ready"] = False
            changes = [
                _change("tasks", row),
                _change("activity_attempts", attempt_row),
                _change("candidates", candidate_row),
            ]
            for timer in tx.items("timers"):
                if (
                    timer.get("attempt_id") == attempt_id
                    and timer.get("kind") == "attempt_timeout"
                    and timer.get("status") == "pending"
                ):
                    closed_timer = copy.deepcopy(timer)
                    closed_timer["status"] = "cancelled"
                    closed_timer["updated_at"] = now
                    closed_timer["cancelled_at"] = now
                    changes.append(_change("timers", closed_timer))
            event_type = "candidate.submitted" if not blocked else "candidate.recorded"
            return [
                _event(
                    event_type,
                    {
                        "task_id": task_id,
                        "candidate_id": candidate_id,
                        "candidate_generation": attempt.get("candidate_generation"),
                    },
                    {
                        "attempt_id": attempt_id,
                        "artifacts_digest": artifacts_digest,
                        "advanced": not blocked,
                    },
                    changes,
                )
            ], {
                "task_id": task_id,
                "attempt_id": attempt_id,
                "candidate_id": candidate_id,
                "candidate_generation": task.get("candidate_generation"),
                "status": row["status"],
                "task_status": row["status"],
                "advanced": not blocked,
                "artifacts": copy.deepcopy(normalized),
                "artifacts_digest": artifacts_digest,
            }

        return self.store.transact(key, request, decide)

    def start_verifier(self, key: str, task_id: str) -> dict[str, Any]:
        """Dispatch an independent verifier attempt without changing generation."""

        request = {"op": "start_verifier", "task_id": task_id}

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            self._require_open(tx, task_id)
            now = self._now()
            task = tx.get("tasks", task_id)
            if task is None:
                raise ValueError(f"unknown task: {task_id!r}")
            self._require_task_control_open(task, "start verifier")
            if task.get("status") != "verifying":
                raise ValueError(
                    f"task {task_id!r} in status {task.get('status')!r} cannot start a verifier"
                )
            retry_at = task.get("verifier_retry_at")
            if retry_at is not None and now < retry_at:
                raise ValueError(f"verifier retry timer is not due until {retry_at}")
            if not task.get("candidate_id") or not task.get("candidate_attempt_id"):
                raise ValueError(f"task {task_id!r} has no current candidate")
            candidate = tx.get("candidates", task["candidate_id"])
            if (
                candidate is None
                or candidate.get("status") != "submitted"
                or candidate.get("task_id") != task_id
                or candidate.get("candidate_generation") != task.get("candidate_generation")
            ):
                raise ValueError(f"task {task_id!r} has no valid submitted candidate")
            from .e_review import assert_e_verifier_start_allowed_in_tx

            assert_e_verifier_start_allowed_in_tx(tx, task, "start_verifier")
            existing_attempts = tx.items("activity_attempts")
            if any(
                row.get("task_id") == task_id
                and row.get("kind") == "verifier"
                and row.get("status") == "started"
                for row in existing_attempts
            ):
                raise ValueError(f"task {task_id!r} already has an open verifier attempt")
            attempt_id = _make_id("att", key, "verifier", task_id)
            timeout_seconds = self._cfg(
                "verifier_timeout_seconds",
                default=task["spec"]["timeout_seconds"],
            )
            if (
                isinstance(timeout_seconds, bool)
                or not isinstance(timeout_seconds, (int, float))
                or timeout_seconds <= 0
            ):
                raise ValueError("verifier_timeout_seconds must be positive")
            deadline = now + float(timeout_seconds)
            generation = int(task.get("candidate_generation", 0))
            attempt = {
                "id": attempt_id,
                "attempt_id": attempt_id,
                "task_id": task_id,
                "activity_id": f"verify:{task_id}",
                "kind": "verifier",
                "status": "started",
                "candidate_generation": generation,
                "deadline": deadline,
                "started_at": now,
                "updated_at": now,
                "ended_at": None,
                "heartbeat_at": now,
                "last_heartbeat_at": now,
                "progress": None,
                "plan_version": task.get("plan_version"),
                "spec_digest": task.get("spec_digest"),
                "candidate_id": task.get("candidate_id"),
                "key": key,
            }
            row = copy.deepcopy(task)
            row["task_id"] = task_id
            row["verifier_attempt_id"] = attempt_id
            row["verifier_retry_at"] = None
            row["candidate_ready"] = False
            row["updated_at"] = now
            timer_id = _make_id("tmr", attempt_id, "timeout")
            timer = self._timer_row(
                timer_id,
                task_id,
                "attempt_timeout",
                deadline,
                now,
                attempt_id=attempt_id,
                metadata={"attempt_id": attempt_id, "kind": "verifier"},
            )
            changes = [
                _change("tasks", row), _change("activity_attempts", attempt),
                _change("timers", timer),
            ]
            for existing_timer in tx.items("timers"):
                if (existing_timer.get("task_id") == task_id
                        and existing_timer.get("kind") == "verifier_retry"
                        and existing_timer.get("status") == "pending"):
                    existing_timer.update(status="fired", fired_at=now, updated_at=now)
                    changes.append(_change("timers", existing_timer))
            return [
                _event(
                    "activity_attempt.started",
                    {"task_id": task_id, "activity_attempt_id": attempt_id},
                    {
                        "kind": "verifier",
                        "candidate_id": task.get("candidate_id"),
                        "candidate_generation": generation,
                        "deadline": deadline,
                    },
                    changes,
                )
            ], {
                "task_id": task_id,
                "attempt_id": attempt_id,
                "activity_attempt_id": attempt_id,
                "candidate_id": task.get("candidate_id"),
                "candidate_generation": generation,
                "status": "started",
                "deadline": deadline,
                "task_status": task["status"],
                "timeout_timer_id": timer_id,
            }

        self._revalidate_before_work(key)
        return self.store.transact(key, request, decide)

    def complete(
        self,
        key: str,
        verifier_attempt_id: str,
        evidence: dict[str, Any],
    ) -> dict[str, Any]:
        """Issue verification and complete only when every closure condition holds."""

        if not isinstance(evidence, Mapping):
            raise ValueError("evidence must be a JSON object")
        # Fail early on non-JSON caller evidence, before creating a receipt.
        _canonical_json(dict(evidence))
        request = {
            "op": "complete",
            "verifier_attempt_id": verifier_attempt_id,
            "evidence": copy.deepcopy(dict(evidence)),
        }

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            verifier = tx.get("activity_attempts", verifier_attempt_id)
            if verifier is None or verifier.get("kind") != "verifier":
                raise ValueError(f"unknown verifier attempt: {verifier_attempt_id!r}")
            task_id = verifier["task_id"]
            self._require_open(tx, task_id)
            task = tx.get("tasks", task_id)
            if task is None:
                raise ValueError(f"unknown task: {task_id!r}")
            self._require_task_control_open(task, "complete")
            if task.get("status") != "verifying":
                raise ValueError(
                    f"task {task_id!r} in status {task.get('status')!r} cannot be completed"
                )
            if verifier.get("status") != "started":
                raise ValueError(f"verifier attempt {verifier_attempt_id!r} is closed")
            if task.get("verifier_attempt_id") != verifier_attempt_id:
                raise ValueError("verifier attempt is not current for the task")
            if verifier.get("candidate_generation") != task.get("candidate_generation"):
                raise ValueError("verifier attempt candidate generation is stale")

            candidate = tx.get("candidates", task.get("candidate_id") or "")
            if candidate is None or candidate.get("task_id") != task_id:
                raise ValueError(f"task {task_id!r} has no current candidate row")
            origin = tx.get(
                "activity_attempts", candidate.get("origin_activity_attempt_id") or ""
            )
            if candidate.get("status") != "submitted":
                raise ValueError("candidate is not in a submitted state")
            if not self._candidate_origin_is_valid(task, candidate, origin):
                raise ValueError(
                    "candidate origin attempt/generation is not valid for completion"
                )
            if task.get("candidate_id") != candidate.get("id"):
                raise ValueError("task candidate pointer does not match current candidate")
            if candidate.get("candidate_generation") != task.get("candidate_generation"):
                raise ValueError("candidate generation does not match the task")
            artifacts = _normalize_artifacts(candidate.get("artifacts", []))
            if _digest(artifacts) != candidate.get("artifacts_digest"):
                raise ValueError("candidate artifacts digest no longer matches")
            if artifacts != candidate.get("artifact_refs", artifacts):
                # A missing artifact_refs field is tolerated for old rows, but
                # a present, divergent immutable reference list is not.
                if "artifact_refs" in candidate:
                    raise ValueError("candidate artifact references are inconsistent")

            plans = tx.items("plans")
            plan_row = next(
                (
                    row
                    for row in plans
                    if row.get("id") == task.get("plan_id")
                    and row.get("plan_version") == task.get("plan_version")
                    and row.get("project_id") == task.get("project_id")
                ),
                None,
            )
            if plan_row is None:
                raise ValueError("task is not bound to a current immutable plan snapshot")
            latest_version = max(
                int(row["plan_version"])
                for row in plans
                if row.get("project_id") == task.get("project_id")
            )
            if latest_version != int(task.get("plan_version", -1)):
                raise ValueError("task is bound to a superseded plan version")
            plan_task = next(
                (
                    spec
                    for spec in plan_row.get("plan", {}).get("tasks", [])
                    if spec.get("id") == task_id
                ),
                None,
            )
            if plan_task is None:
                raise ValueError("task is absent from its current plan snapshot")
            computed_digest = self._acceptance_contract_digest(plan_task, plan_row["plan"])
            if computed_digest != task.get("spec_digest") or task.get("spec") != plan_task:
                raise ValueError("task spec/contract digest does not match current plan")
            spec = task["spec"]
            rules = copy.deepcopy(spec.get("acceptance", []))
            from .e_review import assert_e_completion_preconditions_in_tx

            assert_e_completion_preconditions_in_tx(tx, task, candidate, spec)

            expected_rule_version = task.get("rule_set_version")
            expected_verifier_version = task.get("verifier_version")
            policy = self._get_trusted_policy()
            if policy is None:
                raise ValueError(
                    "no injected trusted verifier policy; caller evidence cannot complete a task"
                )
            configured_rule_version, configured_verifier_version = self._resolve_policy_versions(
                policy
            )
            if configured_rule_version != expected_rule_version:
                raise ValueError("rule set version changed after plan load")
            if configured_verifier_version != expected_verifier_version:
                raise ValueError("verifier version changed after plan load")

            upstream: list[dict[str, Any]] = []
            for dep_id in spec.get("depends_on", []):
                dep = tx.get("tasks", dep_id)
                if dep is None or dep.get("status") != "completed":
                    raise ValueError(f"upstream dependency {dep_id!r} is not currently complete")
                dep_verif_id = dep.get("completion_verification_id")
                dep_verif = tx.get("verifications", dep_verif_id or "")
                if (
                    dep_verif is None
                    or dep_verif.get("task_id") != dep_id
                    or dep_verif.get("verdict") != "passed"
                    or dep_verif.get("valid", True) is False
                    or dep_verif.get("current", True) is False
                    or dep_verif.get("invalidated_at") is not None
                ):
                    raise ValueError(
                        f"upstream dependency {dep_id!r} has no current valid verification"
                    )
                dep_artifacts = copy.deepcopy(
                    dep_verif.get("artifact_refs")
                    or dep_verif.get("artifacts")
                    or []
                )
                upstream.append(
                    {
                        "task_id": dep_id,
                        "verification_id": dep_verif_id,
                        "artifact_refs": dep_artifacts,
                    }
                )

            effects = tx.items("effects")
            exposures = tx.items("side_effect_exposures")
            if any(
                _matches_task(row, task_id) and _effect_blocks_completion(row)
                for row in effects
            ):
                raise ValueError("task has an unresolved effect; completion is blocked")
            if any(
                _matches_task(row, task_id) and _exposure_blocks(row)
                for row in exposures
            ):
                raise ValueError("task has an unresolved side-effect exposure")

            raw_verdict = self._run_trusted_policy(
                task,
                candidate,
                evidence,
                verifier,
                origin,
                plan_row,
                upstream,
                artifacts,
                rules,
                now,
            )
            passed, rule_results, _versions = self._interpret_verification(
                raw_verdict,
                rules,
                expected_rule_version,
                expected_verifier_version,
            )
            extras = self._verification_extras(raw_verdict)
            if not passed:
                failed = [
                    row["rule_id"]
                    for row in rule_results
                    if row["verdict"] != "passed"
                ]
                failure_message = (
                    "trusted verifier did not pass every required rule"
                    + (f": {failed}" if failed else "")
                )
                failed_id = _make_id(
                    "ver", key, "verification", verifier_attempt_id
                )
                failed_verification = {
                    "id": failed_id,
                    "verification_id": failed_id,
                    "task_id": task_id,
                    "project_id": task.get("project_id"),
                    "plan_id": task.get("plan_id"),
                    "plan_version": task.get("plan_version"),
                    "task_spec_digest": task.get("spec_digest"),
                    "rule_set_version": expected_rule_version,
                    "verifier_version": expected_verifier_version,
                    "candidate_id": candidate["id"],
                    "candidate_generation": task.get("candidate_generation"),
                    "origin_activity_attempt_id": candidate.get(
                        "origin_activity_attempt_id"
                    ),
                    "verification_activity_attempt_id": verifier_attempt_id,
                    "artifact_refs": copy.deepcopy(artifacts),
                    "artifacts": copy.deepcopy(artifacts),
                    "artifacts_digest": _digest(artifacts),
                    "upstream": copy.deepcopy(upstream),
                    "rules": copy.deepcopy(rule_results),
                    "rule_results": copy.deepcopy(rule_results),
                    "verdict": "failed",
                    "issued_at": now,
                    "failed_at": now,
                    "evidence_digest": _digest(dict(evidence)),
                    "valid": False,
                    "current": False,
                    "adopted_candidate": candidate.get("adopted") is True,
                    "failure_message": failure_message,
                    "failed_rules": copy.deepcopy(failed),
                    **extras,
                }
                failed_verifier = self._closed_attempt_row(
                    verifier, "failed", now, "verification_failed"
                )
                failed_verifier["verification_id"] = failed_id
                failed_task = copy.deepcopy(task)
                failed_task["task_id"] = task_id
                failed_task["verifier_attempt_id"] = None
                failed_task["last_verification_id"] = failed_id
                failed_task["last_failed_verification_id"] = failed_id
                failed_task["candidate_ready"] = False
                failed_task["updated_at"] = now
                failed_changes: list[dict[str, Any]] = []
                for timer in tx.items("timers"):
                    if (
                        timer.get("attempt_id") == verifier_attempt_id
                        and timer.get("status") == "pending"
                    ):
                        timer_row = copy.deepcopy(timer)
                        timer_row["status"] = "cancelled"
                        timer_row["updated_at"] = now
                        timer_row["cancelled_at"] = now
                        failed_changes.append(_change("timers", timer_row))
                failed_changes.extend(
                    [
                        _change("verifications", failed_verification),
                        _change("activity_attempts", failed_verifier),
                        _change("tasks", failed_task),
                    ]
                )
                return [
                    _event(
                        "verification.failed",
                        {"task_id": task_id, "verification_id": failed_id},
                        {
                            "candidate_id": candidate["id"],
                            "candidate_generation": task.get("candidate_generation"),
                            "verifier_attempt_id": verifier_attempt_id,
                            "verdict": "failed",
                            "failed_rules": copy.deepcopy(failed),
                            "failures": copy.deepcopy(extras["failures"]),
                        },
                        failed_changes,
                    )
                ], {
                    "task_id": task_id,
                    "verification_id": failed_id,
                    "candidate_id": candidate["id"],
                    "candidate_generation": task.get("candidate_generation"),
                    "verifier_attempt_id": verifier_attempt_id,
                    "status": "verification_failed",
                    "task_status": "verifying",
                    "verdict": "failed",
                    "rule_results": copy.deepcopy(rule_results),
                    "failed_rules": copy.deepcopy(failed),
                    "message": failure_message,
                    "completed_at": None,
                }

            verification_id = _make_id("ver", key, "verification", verifier_attempt_id)
            verification = {
                "id": verification_id,
                "verification_id": verification_id,
                "task_id": task_id,
                "project_id": task.get("project_id"),
                "plan_id": task.get("plan_id"),
                "plan_version": task.get("plan_version"),
                "task_spec_digest": task.get("spec_digest"),
                "rule_set_version": expected_rule_version,
                "verifier_version": expected_verifier_version,
                "candidate_id": candidate["id"],
                "candidate_generation": task.get("candidate_generation"),
                "origin_activity_attempt_id": candidate.get("origin_activity_attempt_id"),
                "verification_activity_attempt_id": verifier_attempt_id,
                "artifact_refs": copy.deepcopy(artifacts),
                "artifacts": copy.deepcopy(artifacts),
                "artifacts_digest": _digest(artifacts),
                "upstream": copy.deepcopy(upstream),
                "rules": copy.deepcopy(rule_results),
                "rule_results": copy.deepcopy(rule_results),
                "verdict": "passed",
                "issued_at": now,
                "evidence_digest": _digest(dict(evidence)),
                "valid": True,
                "current": True,
                "adopted_candidate": candidate.get("adopted") is True,
                **extras,
            }
            verifier_row = self._closed_attempt_row(verifier, "succeeded", now)
            verifier_row["verification_id"] = verification_id

            row = copy.deepcopy(task)
            row["task_id"] = task_id
            row["status"] = "completed"
            row["completed_at"] = now
            row["completion_verification_id"] = verification_id
            row["current_verification_id"] = verification_id
            row["last_verification_id"] = verification_id
            row["verifier_attempt_id"] = None
            row["candidate_ready"] = False
            row["retry_at"] = None
            row["blocked_reason"] = None
            row["updated_at"] = now

            changes: list[dict[str, Any]] = []
            for timer in tx.items("timers"):
                if (
                    timer.get("task_id") == task_id
                    and timer.get("status") == "pending"
                ):
                    timer_row = copy.deepcopy(timer)
                    timer_row["status"] = "cancelled"
                    timer_row["updated_at"] = now
                    timer_row["cancelled_at"] = now
                    changes.append(_change("timers", timer_row))
            changes.extend(
                [
                    _change("verifications", verification),
                    _change("activity_attempts", verifier_row),
                ]
            )
            events = [
                _event(
                    "verification.passed",
                    {"task_id": task_id, "verification_id": verification_id},
                    {
                        "candidate_id": candidate["id"],
                        "candidate_generation": task.get("candidate_generation"),
                        "verifier_attempt_id": verifier_attempt_id,
                        "verdict": "passed",
                    },
                    changes,
                )
            ]

            # Promote waiting dependents once every upstream is currently valid.
            dependent_changes: list[dict[str, Any]] = []
            all_tasks = tx.items("tasks")
            for dependent in all_tasks:
                if dependent.get("id") == task_id:
                    continue
                dep_spec = dependent.get("spec", {})
                if task_id not in dep_spec.get("depends_on", []):
                    continue
                if dependent.get("status") not in {"pending", "blocked"}:
                    continue
                if dependent.get("blocked_reason") not in {
                    None,
                    "upstream_invalidated",
                    "waiting_for_dependencies",
                }:
                    continue
                if dependent.get("pause_requested") or dependent.get("cancel_requested"):
                    continue
                all_ready = True
                for dep_id in dep_spec.get("depends_on", []):
                    dep_row = row if dep_id == task_id else tx.get("tasks", dep_id)
                    if dep_row is None or dep_row.get("status") != "completed":
                        all_ready = False
                        break
                    dep_verif = (
                        verification
                        if dep_id == task_id
                        else tx.get("verifications", dep_row.get("completion_verification_id") or "")
                    )
                    if (
                        dep_verif is None
                        or dep_verif.get("verdict") != "passed"
                        or dep_verif.get("valid", True) is False
                        or dep_verif.get("current", True) is False
                    ):
                        all_ready = False
                        break
                if all_ready:
                    promoted = copy.deepcopy(dependent)
                    promoted["status"] = "ready"
                    promoted["blocked_reason"] = None
                    promoted["updated_at"] = now
                    dependent_changes.append(_change("tasks", promoted))

            changes.append(_change("tasks", row))
            changes.extend(dependent_changes)
            events.append(
                _event(
                    "task.completed",
                    {"task_id": task_id},
                    {
                        "verification_id": verification_id,
                        "candidate_id": candidate["id"],
                        "candidate_generation": task.get("candidate_generation"),
                        "completed_at": now,
                    },
                    changes,
                )
            )
            return events, {
                "task_id": task_id,
                "verification_id": verification_id,
                "candidate_id": candidate["id"],
                "candidate_generation": task.get("candidate_generation"),
                "verifier_attempt_id": verifier_attempt_id,
                "status": "completed",
                "task_status": "completed",
                "verdict": "passed",
                "rule_results": copy.deepcopy(rule_results),
                "completed_at": now,
            }

        self._revalidate_before_work(key)
        result = self.store.transact(key, request, decide)
        if (
            isinstance(result, Mapping)
            and result.get("status") == "verification_failed"
            and result.get("verdict") != "passed"
        ):
            raise VerificationFailed(
                str(
                    result.get("message")
                    or "trusted verifier did not pass every required rule"
                ),
                result=result,
            )
        return result

    # ------------------------------------------------------------------
    # Current-evidence revalidation / durable invalidation
    # ------------------------------------------------------------------
    @staticmethod
    def _policy_revalidation_callable(policy: Any) -> Any:
        if isinstance(policy, Mapping):
            fn = policy.get("revalidate_evidence")
            if fn is None:
                fn = policy.get("revalidate")
        else:
            fn = getattr(policy, "revalidate_evidence", None)
        return fn if callable(fn) else None

    @staticmethod
    def _policy_artifact_checker(policy: Any) -> Any:
        if isinstance(policy, Mapping):
            fn = policy.get("check_candidate_artifacts")
        else:
            fn = getattr(policy, "check_candidate_artifacts", None)
        return fn if callable(fn) else None

    def _revalidate_before_work(self, key: str) -> dict[str, Any] | None:
        """Invalidate stale evidence before any new candidate/verifier work.

        Only policies that explicitly expose a revalidation hook participate;
        legacy/custom callables keep their historical behaviour and rows.
        An accepted main-command receipt skips preflight entirely so replay
        remains observationally unchanged.  Attempts without a main receipt
        use a fresh preflight command key, so a previously rejected command
        cannot pin stale validation results.
        """

        policy = self._get_trusted_policy()
        if policy is None:
            return None
        if self._policy_revalidation_callable(policy) is None:
            return None
        store = getattr(self, "store", None)
        has_receipt = getattr(store, "has_receipt", None)
        if (
            isinstance(key, str)
            and key
            and callable(has_receipt)
            and has_receipt(key)
        ):
            return None
        return self._execute_revalidation(
            f"{key}\x00revalidate-evidence\x00{uuid.uuid4().hex}",
            None,
            persist_noop=False,
        )

    def _before_effect_send(self, claim: Mapping[str, Any]) -> None:
        """Re-check deterministic evidence after a claim and before its send.

        The permit is already consumed when this hook runs.  Stale evidence is
        durably invalidated first; the sender is never called when the claimed
        task/attempt is no longer current.  Policies without a revalidation
        hook keep their existing opaque behaviour.
        """

        from .e_review import assert_e_tool_authority_in_reader

        claim_task_id = claim.get("task_id")
        if isinstance(claim_task_id, str) and claim_task_id:
            assert_e_tool_authority_in_reader(
                self.store,
                claim_task_id,
                "effect_send",
                attempt_id=claim.get("attempt_id")
                if isinstance(claim.get("attempt_id"), str)
                else None,
            )
        policy = self._get_trusted_policy()
        if policy is None or self._policy_revalidation_callable(policy) is None:
            return
        claim_id = claim.get("claim_id")
        self._revalidate_before_work(f"effect-send:{claim_id}")
        task_id = claim.get("task_id")
        attempt_id = claim.get("attempt_id")
        effect_id = claim.get("effect_id")
        authorization_id = claim.get("authorization_id")
        task = self.store.get("tasks", task_id) if isinstance(task_id, str) else None
        attempt = (
            self.store.get("activity_attempts", attempt_id)
            if isinstance(attempt_id, str)
            else None
        )
        effect = (
            self.store.get("effects", effect_id) if isinstance(effect_id, str) else None
        )
        authorization = (
            self.store.get("effect_authorizations", authorization_id)
            if isinstance(authorization_id, str)
            else None
        )
        attempt_live = bool(
            isinstance(claim_id, str)
            and claim_id
            and isinstance(task, Mapping)
            and isinstance(attempt, Mapping)
            and task.get("candidate_attempt_id") == attempt_id
            and attempt.get("task_id") == task_id
            and attempt.get("status") == "started"
            and attempt.get("candidate_generation")
            == task.get("candidate_generation")
            == claim.get("candidate_generation")
        )
        effect_live = bool(
            isinstance(effect, Mapping)
            and isinstance(authorization, Mapping)
            and effect.get("task_id") == task_id
            and effect.get("last_claim_id") == claim_id
            and effect.get("outcome") == "unknown"
            and authorization.get("status") == "claimed"
            and authorization.get("consumed") is True
            and authorization.get("claim_id") == claim_id
            and authorization.get("effect_id") == effect_id
            and authorization.get("attempt_id") == attempt_id
        )
        if not (attempt_live and effect_live):
            raise ValueError(
                "acceptance evidence changed before dispatch send; "
                "the claimed dispatch is no longer current"
            )

    def _revalidation_context(
        self,
        *,
        task: Mapping[str, Any],
        spec: Mapping[str, Any],
        candidate: Mapping[str, Any],
        artifacts: list[Any],
        upstream: list[Any],
        rules: list[Any],
        plan_row: Mapping[str, Any] | None,
        verification: Mapping[str, Any],
        attempt: Mapping[str, Any] | None,
        origin: Mapping[str, Any] | None,
        now: float,
    ) -> dict[str, Any]:
        return {
            "task": copy.deepcopy(dict(task)),
            "spec": copy.deepcopy(dict(spec)),
            "candidate": copy.deepcopy(dict(candidate)),
            "artifacts": copy.deepcopy(artifacts),
            "evidence": {},
            "attempt": copy.deepcopy(dict(attempt))
            if isinstance(attempt, Mapping)
            else None,
            "verifier_attempt": copy.deepcopy(dict(attempt))
            if isinstance(attempt, Mapping)
            else None,
            "origin_attempt": copy.deepcopy(dict(origin))
            if isinstance(origin, Mapping)
            else None,
            "plan": copy.deepcopy(dict(plan_row))
            if isinstance(plan_row, Mapping)
            else None,
            "upstream": copy.deepcopy(upstream),
            "rules": copy.deepcopy(rules),
            "now": now,
            "workspace": getattr(self, "workspace", None),
            "rule_set_version": task.get("rule_set_version"),
            "verifier_version": task.get("verifier_version"),
            "verification": copy.deepcopy(dict(verification)),
        }

    def revalidate_evidence(
        self, key: str, *, task_id: str | None = None
    ) -> dict[str, Any]:
        """Recompute current acceptance validity and durably propagate failure.

        Completed deterministic Verifications are re-checked against actual
        candidate/upstream file content, recorded evidence-input hashes
        (including schema/rule-read files), trusted command authorization and
        trusted review evidence.  Verifying candidates are re-checked against
        their immutable artifact refs.  Any failure closes old candidate/attempt
        ingress, marks the Verification invalid/current=false, cancels pending
        timers and blocks dependent work, **without** incrementing
        ``candidate_generation`` and without creating/authorizing/opening any
        Effect.  Old records are retained as history.  ``task_id`` limits the
        directly checked root task (dependents still propagate).
        """

        if not isinstance(key, str) or not key:
            raise ValueError("command key must be a non-empty string")
        if task_id is not None and not isinstance(task_id, str):
            raise ValueError("task_id must be a string or None")
        return self._execute_revalidation(
            key, task_id, persist_noop=True
        )

    def _execute_revalidation(
        self, key: str, task_id: str | None, *, persist_noop: bool
    ) -> dict[str, Any]:
        request = {"op": "revalidate_evidence", "task_id": task_id}

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            return self._revalidate_evidence_in_tx(tx, task_id)

        return self.store.transact(
            key, request, decide, persist_noop=persist_noop
        )

    def revalidate_acceptance(
        self, key: str, *, task_id: str | None = None
    ) -> dict[str, Any]:
        """Alias for :meth:`revalidate_evidence`."""

        return self.revalidate_evidence(key, task_id=task_id)

    def _revalidate_evidence_in_tx(
        self, tx: Any, task_id: str | None
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        policy = self._get_trusted_policy()
        revalidate = self._policy_revalidation_callable(policy)
        if revalidate is None:
            return [], {
                "status": "skipped",
                "reason": "trusted verifier policy has no evidence revalidation hook",
                "checked": [],
                "invalidated": [],
                "changed": [],
            }
        now = self._now()
        task_rows: dict[str, dict[str, Any]] = {
            row["id"]: copy.deepcopy(row) for row in tx.items("tasks")
        }
        if task_id is not None and task_id not in task_rows:
            raise ValueError(f"unknown task: {task_id!r}")
        verification_rows: dict[str, dict[str, Any]] = {
            row["id"]: copy.deepcopy(row) for row in tx.items("verifications")
        }
        attempt_rows: dict[str, dict[str, Any]] = {
            row["id"]: copy.deepcopy(row) for row in tx.items("activity_attempts")
        }
        candidate_rows: dict[str, dict[str, Any]] = {
            row["id"]: copy.deepcopy(row) for row in tx.items("candidates")
        }
        timer_rows: dict[str, dict[str, Any]] = {
            row["id"]: copy.deepcopy(row) for row in tx.items("timers")
        }
        plans = [copy.deepcopy(row) for row in tx.items("plans")]
        row_maps: dict[str, dict[str, dict[str, Any]]] = {
            "tasks": task_rows,
            "activity_attempts": attempt_rows,
            "candidates": candidate_rows,
            "verifications": verification_rows,
            "timers": timer_rows,
        }
        dirty: dict[str, set[str]] = {table: set() for table in row_maps}

        def safe_copy(value: Any) -> Any:
            if value is None:
                return None
            try:
                _canonical_json(value)
            except (TypeError, ValueError):
                return None
            return copy.deepcopy(value)

        def plan_for(task: Mapping[str, Any]) -> dict[str, Any] | None:
            for row in plans:
                if (
                    row.get("id") == task.get("plan_id")
                    and row.get("plan_version") == task.get("plan_version")
                    and row.get("project_id") == task.get("project_id")
                ):
                    return row
            return None

        dependents: dict[str, set[str]] = {tid: set() for tid in task_rows}
        indegree: dict[str, int] = {tid: 0 for tid in task_rows}
        for tid, row in task_rows.items():
            spec = row.get("spec") if isinstance(row.get("spec"), Mapping) else {}
            for dep in spec.get("depends_on", []):
                if dep in indegree:
                    indegree[tid] += 1
                    dependents.setdefault(dep, set()).add(tid)
        order: list[str] = []
        queue = deque(sorted(tid for tid, degree in indegree.items() if degree == 0))
        while queue:
            current = queue.popleft()
            order.append(current)
            for dependent in sorted(dependents.get(current, ())):
                if dependent in indegree:
                    indegree[dependent] -= 1
                    if indegree[dependent] == 0:
                        queue.append(dependent)
        for tid in sorted(task_rows):
            if tid not in order:
                order.append(tid)

        def completion_is_valid(dep_id: str) -> bool:
            dep = task_rows.get(dep_id)
            if dep is None or dep.get("status") != "completed":
                return False
            vid = dep.get("completion_verification_id")
            verif = verification_rows.get(vid or "")
            return bool(
                verif
                and verif.get("task_id") == dep_id
                and verif.get("verdict") == "passed"
                and verif.get("valid", True) is not False
                and verif.get("current", True) is not False
                and verif.get("invalidated_at") is None
            )

        def deps_valid(tid: str) -> bool:
            spec = task_rows[tid].get("spec")
            spec = spec if isinstance(spec, Mapping) else {}
            return all(
                completion_is_valid(dep) for dep in spec.get("depends_on", [])
            )

        event_entries: list[dict[str, Any]] = []
        direct_invalidated: set[str] = set()
        propagated: dict[str, dict[str, set[str]]] = {}
        checked: list[str] = []

        def propagate(root_id: str) -> None:
            queue_local = deque(
                (child, root_id) for child in sorted(dependents.get(root_id, ()))
            )
            seen_edges: set[tuple[str, str]] = set()
            while queue_local:
                child, parent = queue_local.popleft()
                if child not in task_rows:
                    continue
                if (child, parent) in seen_edges:
                    continue
                seen_edges.add((child, parent))
                info = propagated.setdefault(
                    child, {"parents": set(), "roots": set()}
                )
                info["parents"].add(parent)
                info["roots"].add(root_id)
                for nxt in sorted(dependents.get(child, ())):
                    queue_local.append((nxt, child))

        def invalidate_task(
            tid: str,
            reason: str,
            *,
            rule_results: Any = None,
            failures: Any = None,
            changed_evidence: Any = None,
            upstream_ids: list[str] | None = None,
            root_ids: list[str] | None = None,
        ) -> bool:
            task = task_rows[tid]
            old_status = task.get("status")
            old_ver_id = task.get("completion_verification_id") or task.get(
                "current_verification_id"
            )
            pending_attempts = [
                aid
                for aid, att in attempt_rows.items()
                if att.get("task_id") == tid and att.get("status") == "started"
            ]
            open_candidates = [
                cid
                for cid, cand in candidate_rows.items()
                if cand.get("task_id") == tid
                and cand.get("status")
                in {"started", "submitted", "active", "adopted"}
            ]
            pending_timers = [
                tmid
                for tmid, tmr in timer_rows.items()
                if tmr.get("task_id") == tid and tmr.get("status") == "pending"
            ]
            existing_verif = verification_rows.get(old_ver_id or "")
            verif_open = bool(
                existing_verif
                and (
                    existing_verif.get("valid", True) is not False
                    or existing_verif.get("current", True) is not False
                )
            )
            if (
                old_status in {"cancelled", "failed", "reconciliation_required"}
                and not pending_attempts
                and not open_candidates
                and not pending_timers
                and not (existing_verif and (old_ver_id or verif_open))
            ):
                return False
            task["task_id"] = tid
            changed: dict[str, list[str]] = {"tasks": [tid]}
            if old_ver_id:
                task["last_completion_verification_id"] = old_ver_id
                task["last_verification_id"] = old_ver_id
                if verif_open:
                    assert existing_verif is not None
                    existing_verif["valid"] = False
                    existing_verif["current"] = False
                    existing_verif["invalidated_at"] = now
                    existing_verif["invalidated_reason"] = reason
                    existing_verif["invalidated_by"] = "revalidation"
                    if rule_results is not None or failures is not None or changed_evidence is not None:
                        existing_verif["revalidation"] = {
                            "checked_at": now,
                            "rule_results": safe_copy(rule_results) or [],
                            "failures": safe_copy(failures) or [],
                            "changed_evidence": safe_copy(changed_evidence) or [],
                        }
                    dirty["verifications"].add(old_ver_id)
                    changed["verifications"] = [old_ver_id]
            for aid in sorted(pending_attempts):
                att = attempt_rows[aid]
                att["status"] = "cancelled"
                att["ended_at"] = now
                att["updated_at"] = now
                att["ended_reason"] = reason
                dirty["activity_attempts"].add(aid)
                changed.setdefault("activity_attempts", []).append(aid)
            for cid in sorted(open_candidates):
                cand = candidate_rows[cid]
                cand["status"] = "invalidated"
                cand["updated_at"] = now
                cand["invalidated_at"] = now
                cand["invalidated_reason"] = reason
                dirty["candidates"].add(cid)
                changed.setdefault("candidates", []).append(cid)
            for tmid in sorted(pending_timers):
                tmr = timer_rows[tmid]
                tmr["status"] = "cancelled"
                tmr["updated_at"] = now
                tmr["cancelled_at"] = now
                dirty["timers"].add(tmid)
                changed.setdefault("timers", []).append(tmid)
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
            if old_status in {"cancelled", "failed", "reconciliation_required"}:
                pass
            elif reason == "upstream_invalidated":
                task["status"] = "blocked"
                task["blocked_reason"] = "upstream_invalidated"
            else:
                task["status"] = "pending"
                task["blocked_reason"] = None
            task["updated_at"] = now
            dirty["tasks"].add(tid)
            payload: dict[str, Any] = {
                "reason": reason,
                "plan_version": task.get("plan_version"),
                "old_verification_id": old_ver_id,
                "invalidated_verification_id": old_ver_id
                if old_ver_id in changed.get("verifications", [])
                else None,
                "candidate_generation": task.get("candidate_generation"),
                "candidate_generation_unchanged": True,
                "invalidated_by": "revalidation",
            }
            for key, value in (
                ("rule_results", rule_results),
                ("failures", failures),
                ("changed_evidence", changed_evidence),
            ):
                copied = safe_copy(value)
                if copied is not None:
                    payload[key] = copied
            if upstream_ids:
                payload["upstream_task_ids"] = sorted(set(upstream_ids))
            if root_ids:
                payload["root_invalidated"] = sorted(set(root_ids))
            event_entries.append(
                {"task_id": tid, "data": payload, "changed": changed}
            )
            return True

        checker = self._policy_artifact_checker(policy)
        for tid in order:
            task = task_rows[tid]
            if tid in propagated:
                info = propagated[tid]
                invalidate_task(
                    tid,
                    "upstream_invalidated",
                    upstream_ids=sorted(info["parents"]),
                    root_ids=sorted(info["roots"]),
                )
                continue
            if task.get("active") is False:
                continue
            if task_id is not None and tid != task_id:
                continue
            status = task.get("status")
            if status == "completed":
                verif = verification_rows.get(
                    task.get("completion_verification_id") or ""
                )
                if (
                    not isinstance(verif, Mapping)
                    or verif.get("verifier_kind") != "deterministic"
                    or verif.get("verdict") != "passed"
                    or verif.get("valid", True) is False
                    or verif.get("current", True) is False
                ):
                    continue
                checked.append(tid)
                candidate = candidate_rows.get(task.get("candidate_id") or "")
                if candidate is None or candidate.get("status") != "submitted":
                    if invalidate_task(
                        tid,
                        "evidence_changed",
                        failures=["current candidate row is missing"],
                        root_ids=[tid],
                    ):
                        direct_invalidated.add(tid)
                        propagate(tid)
                    continue
                spec = (
                    task.get("spec")
                    if isinstance(task.get("spec"), Mapping)
                    else {}
                )
                artifacts = copy.deepcopy(
                    candidate.get("artifacts")
                    or verif.get("artifact_refs")
                    or []
                )
                upstream: list[dict[str, Any]] = []
                upstream_current = True
                for dep_id in spec.get("depends_on", []):
                    if not completion_is_valid(dep_id):
                        upstream_current = False
                        break
                    dep_verif = (
                        verification_rows.get(
                            task_rows[dep_id].get("completion_verification_id") or ""
                        )
                        or {}
                    )
                    upstream.append(
                        {
                            "task_id": dep_id,
                            "verification_id": dep_verif.get("id"),
                            "artifact_refs": copy.deepcopy(
                                dep_verif.get("artifact_refs")
                                or dep_verif.get("artifacts")
                                or []
                            ),
                        }
                    )
                if not upstream_current:
                    if invalidate_task(
                        tid,
                        "upstream_invalidated",
                        failures=["upstream verification is not current"],
                        root_ids=[tid],
                    ):
                        direct_invalidated.add(tid)
                        propagate(tid)
                    continue
                plan_row = plan_for(task)
                rules = copy.deepcopy(list(spec.get("acceptance", [])))
                attempt = attempt_rows.get(
                    verif.get("verification_activity_attempt_id") or ""
                )
                origin = attempt_rows.get(
                    candidate.get("origin_activity_attempt_id") or ""
                )
                context = self._revalidation_context(
                    task=task,
                    spec=spec,
                    candidate=candidate,
                    artifacts=artifacts,
                    upstream=upstream,
                    rules=rules,
                    plan_row=plan_row,
                    verification=verif,
                    attempt=attempt,
                    origin=origin,
                    now=now,
                )
                try:
                    raw = self._call_policy_callable(revalidate, context, [context])
                    reval_passed, reval_rows, _versions = (
                        self._interpret_verification(
                            raw,
                            rules,
                            task.get("rule_set_version"),
                            task.get("verifier_version"),
                        )
                    )
                except Exception as exc:  # noqa: BLE001 - fail closed with audit
                    reval_passed = False
                    message = f"revalidation_error: {type(exc).__name__}: {exc}"
                    reval_rows = []
                    for old_row in verif.get("rule_results") or verif.get("rules") or []:
                        if isinstance(old_row, Mapping):
                            failed_row = copy.deepcopy(dict(old_row))
                            failed_row["verdict"] = "failed"
                            failed_row["reason"] = message
                            reval_rows.append(failed_row)
                    raw = {
                        "verdict": "failed",
                        "rule_results": reval_rows,
                        "failures": [message],
                    }
                if reval_passed:
                    continue
                failures = (
                    raw.get("failures")
                    if isinstance(raw, Mapping)
                    and isinstance(raw.get("failures"), list)
                    else []
                )
                changed_evidence = (
                    raw.get("changed_evidence")
                    if isinstance(raw, Mapping)
                    and isinstance(raw.get("changed_evidence"), list)
                    else []
                )
                if invalidate_task(
                    tid,
                    "evidence_changed",
                    rule_results=reval_rows,
                    failures=failures,
                    changed_evidence=changed_evidence,
                    root_ids=[tid],
                ):
                    direct_invalidated.add(tid)
                    propagate(tid)
            elif status == "verifying":
                if checker is None:
                    continue
                candidate = candidate_rows.get(task.get("candidate_id") or "")
                if candidate is None or candidate.get("status") != "submitted":
                    continue
                checked.append(tid)
                artifacts = copy.deepcopy(candidate.get("artifacts") or [])
                check_context = {
                    "task": copy.deepcopy(dict(task)),
                    "candidate": copy.deepcopy(dict(candidate)),
                    "artifacts": copy.deepcopy(artifacts),
                    "workspace": getattr(self, "workspace", None),
                    "now": now,
                }
                try:
                    check_raw = self._call_policy_callable(
                        checker,
                        check_context,
                        [artifacts, getattr(self, "workspace", None)],
                    )
                except Exception as exc:  # noqa: BLE001
                    check_raw = {
                        "ok": False,
                        "failures": [
                            f"artifact_check_error: {type(exc).__name__}: {exc}"
                        ],
                    }
                if not (isinstance(check_raw, Mapping) and check_raw.get("ok") is True):
                    failures = (
                        check_raw.get("failures")
                        if isinstance(check_raw, Mapping)
                        and isinstance(check_raw.get("failures"), list)
                        else ["candidate artifact content is stale"]
                    )
                    if invalidate_task(
                        tid,
                        "evidence_changed",
                        failures=failures,
                        changed_evidence=check_raw.get("changed_evidence")
                        if isinstance(check_raw, Mapping)
                        else None,
                        root_ids=[tid],
                    ):
                        direct_invalidated.add(tid)
                        propagate(tid)

        affected = set(propagated) | direct_invalidated
        for tid in order:
            if tid not in affected:
                continue
            task = task_rows[tid]
            if task.get("active") is False:
                continue
            if task.get("status") not in {"pending", "blocked"}:
                continue
            if task.get("blocked_reason") not in {
                None,
                "upstream_invalidated",
                "waiting_for_dependencies",
            }:
                continue
            if task.get("pause_requested") or task.get("cancel_requested"):
                continue
            if deps_valid(tid):
                task["status"] = "ready"
                task["blocked_reason"] = None
                task["updated_at"] = now
                dirty["tasks"].add(tid)

        events: list[dict[str, Any]] = []
        for entry in event_entries:
            changes: list[dict[str, Any]] = []
            for table in (
                "tasks",
                "activity_attempts",
                "candidates",
                "verifications",
                "timers",
            ):
                for rid in entry["changed"].get(table, []):
                    row = row_maps[table].get(rid)
                    if row is not None:
                        changes.append(_change(table, row))
            events.append(
                _event(
                    "acceptance.invalidated",
                    {"task_id": entry["task_id"]},
                    entry["data"],
                    changes,
                )
            )
        invalidated_all = direct_invalidated | set(propagated)
        from .e_review import _sync_e_rows_after_external_invalidation_in_tx

        events.extend(
            _sync_e_rows_after_external_invalidation_in_tx(
                tx,
                invalidated_all,
                now,
                reason="evidence_revalidation_invalidated_task",
            )
        )
        return events, {
            "status": "revalidated" if events else "unchanged",
            "checked": sorted(set(checked)),
            "invalidated": sorted(invalidated_all),
            "direct_invalidated": sorted(direct_invalidated),
            "invalidated_by_upstream": sorted(propagated),
            "changed": sorted(dirty["tasks"]),
            "events": len(events),
        }

    # ------------------------------------------------------------------
    # Activity control: heartbeat, timeout, pause/resume, cancel
    # ------------------------------------------------------------------
    def heartbeat(
        self,
        key: str,
        attempt_id: str,
        progress: Any = None,
    ) -> dict[str, Any]:
        """Record liveness/progress for an open attempt; never proves success."""

        if progress is not None:
            _canonical_json(progress)
        request = {
            "op": "heartbeat",
            "attempt_id": attempt_id,
            "progress": progress,
        }

        def decide(
            tx: Any, requested_id: str = attempt_id
        ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            attempt = tx.get("activity_attempts", requested_id)
            if attempt is None:
                task = tx.get("tasks", requested_id)
                if task is not None:
                    open_attempts = [
                        row
                        for row in tx.items("activity_attempts")
                        if row.get("task_id") == task["id"]
                        and row.get("status") == "started"
                    ]
                    preferred = (
                        task.get("verifier_attempt_id")
                        if task.get("status") == "verifying"
                        else task.get("candidate_attempt_id")
                    )
                    chosen = next(
                        (row for row in open_attempts if row.get("id") == preferred),
                        open_attempts[0] if len(open_attempts) == 1 else None,
                    )
                    attempt = chosen
                if attempt is None:
                    raise ValueError(f"unknown activity attempt: {requested_id!r}")
            attempt_id = attempt["id"]
            if attempt.get("status") != "started":
                raise ValueError(f"activity attempt {attempt_id!r} is closed")
            row = copy.deepcopy(attempt)
            row["heartbeat_at"] = now
            row["last_heartbeat_at"] = now
            row["updated_at"] = now
            if progress is not None:
                row["progress"] = copy.deepcopy(progress)
            return [
                _event(
                    "activity_attempt.heartbeat",
                    {"task_id": attempt["task_id"], "activity_attempt_id": attempt_id},
                    {"heartbeat_at": now, "progress": copy.deepcopy(progress)},
                    [_change("activity_attempts", row)],
                )
            ], {
                "task_id": attempt["task_id"],
                "attempt_id": attempt_id,
                "activity_attempt_id": attempt_id,
                "status": "started",
                "heartbeat_at": now,
                "last_heartbeat_at": now,
                "progress": copy.deepcopy(progress),
                "deadline": attempt.get("deadline"),
            }

        return self.store.transact(key, request, decide)

    def _retry_delay(self, spec: Mapping[str, Any]) -> float:
        policy = spec.get("retry_policy")
        if isinstance(policy, Mapping) and "initial_interval_seconds" in policy:
            value = policy.get("initial_interval_seconds")
        else:
            value = self._cfg("retry_delay_seconds", default=0)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
            raise ValueError("retry delay must be a non-negative number")
        return float(value)

    def _matching_pending_effects(
        self, tx: Any, task_id: str, attempt: Mapping[str, Any]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        effects = [
            row
            for row in tx.items("effects")
            if _matches_task(row, task_id, attempt)
        ]
        exposures = [
            row
            for row in tx.items("side_effect_exposures")
            if _matches_task(row, task_id, attempt) and _exposure_blocks(row)
        ]
        return effects, exposures

    def timeout(
        self, key: str, attempt_id: str, *, error_code: str | None = None,
        retry_exhausted: bool = False,
    ) -> dict[str, Any]:
        """Close an interrupted attempt and decide retry vs reconciliation."""

        request = {"op": "timeout", "attempt_id": attempt_id}
        if error_code is not None:
            request["error_code"] = error_code
        if retry_exhausted:
            request["retry_exhausted"] = True
        closed_status = "failed" if error_code is not None else "timed_out"
        failure_reason = error_code or "deadline_expired"

        def decide(
            tx: Any, requested_id: str = attempt_id
        ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            attempt = tx.get("activity_attempts", requested_id)
            if attempt is None:
                task = tx.get("tasks", requested_id)
                if task is not None:
                    open_attempts = [
                        row
                        for row in tx.items("activity_attempts")
                        if row.get("task_id") == task["id"]
                        and row.get("status") == "started"
                    ]
                    preferred = (
                        task.get("verifier_attempt_id")
                        if task.get("status") == "verifying"
                        else task.get("candidate_attempt_id")
                    )
                    chosen = next(
                        (row for row in open_attempts if row.get("id") == preferred),
                        open_attempts[0] if len(open_attempts) == 1 else None,
                    )
                    attempt = chosen
                if attempt is None:
                    raise ValueError(f"unknown activity attempt: {requested_id!r}")
            attempt_id = attempt["id"]
            task_id = attempt["task_id"]
            task = tx.get("tasks", task_id)
            if task is None:
                raise ValueError(f"unknown task: {task_id!r}")
            if attempt.get("status") != "started":
                return [], {
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                    "status": "too_late",
                    "outcome": "too_late",
                    "timed_out": False,
                    "task_status": task.get("status"),
                }
            if attempt.get("kind") == "worker":
                from .c_control import c_policy_enabled, c_timeout_attempt_in_tx

                if c_policy_enabled(tx, task_id):
                    return c_timeout_attempt_in_tx(
                        self,
                        tx,
                        attempt,
                        key=key,
                        now=now,
                        error_code=error_code,
                        retry_exhausted=retry_exhausted,
                    )

            kind = attempt.get("kind")
            current_worker = (
                kind == "worker"
                and task.get("status") == "running"
                and task.get("candidate_attempt_id") == attempt_id
                and task.get("candidate_generation") == attempt.get("candidate_generation")
            )
            current_verifier = (
                kind == "verifier"
                and task.get("status") == "verifying"
                and task.get("verifier_attempt_id") == attempt_id
                and task.get("candidate_generation") == attempt.get("candidate_generation")
            )
            current_child = kind == "child"

            changes: list[dict[str, Any]] = []
            if kind == "worker" and not current_worker:
                stale = self._closed_attempt_row(
                    attempt, closed_status, now, "stale_attempt"
                )
                return [
                    _event(
                        f"activity_attempt.{closed_status}",
                        {"task_id": task_id, "activity_attempt_id": attempt_id},
                        {"outcome": "stale", "task_effect": "none"},
                        [_change("activity_attempts", stale)],
                    )
                ], {
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                    "status": "stale",
                    "outcome": "stale",
                    "timed_out": True,
                    "task_status": task.get("status"),
                }
            if kind == "verifier" and not current_verifier:
                stale = self._closed_attempt_row(
                    attempt, closed_status, now, "stale_attempt"
                )
                return [
                    _event(
                        f"activity_attempt.{closed_status}",
                        {"task_id": task_id, "activity_attempt_id": attempt_id},
                        {"outcome": "stale", "task_effect": "none"},
                        [_change("activity_attempts", stale)],
                    )
                ], {
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                    "status": "stale",
                    "outcome": "stale",
                    "timed_out": True,
                    "task_status": task.get("status"),
                }

            closed_attempt = self._closed_attempt_row(
                attempt, closed_status, now, failure_reason
            )
            changes.append(_change("activity_attempts", closed_attempt))
            for timer in tx.items("timers"):
                if timer.get("attempt_id") == attempt_id and timer.get("status") == "pending":
                    timer_row = copy.deepcopy(timer)
                    timer_row["status"] = "fired"
                    timer_row["fired_at"] = now
                    timer_row["updated_at"] = now
                    changes.append(_change("timers", timer_row))

            if kind == "worker" and current_worker:
                effects, blocking_exposures = self._matching_pending_effects(
                    tx, task_id, attempt
                )
                unsafe_effect = any(not _effect_retry_safe(row) for row in effects)
                needs_reconcile = unsafe_effect or bool(blocking_exposures)
                row = copy.deepcopy(task)
                row["task_id"] = task_id
                row["last_candidate_attempt_id"] = attempt_id
                row["candidate_attempt_id"] = None
                row["candidate_id"] = None
                row["candidate_ready"] = False
                row["verifier_attempt_id"] = None
                row["retry_at"] = None
                row["updated_at"] = now
                candidates = tx.items("candidates")
                for candidate in candidates:
                    if (
                        candidate.get("origin_activity_attempt_id") == attempt_id
                        and candidate.get("candidate_generation")
                        == attempt.get("candidate_generation")
                    ):
                        cand_row = copy.deepcopy(candidate)
                        cand_row["status"] = closed_status
                        cand_row["updated_at"] = now
                        cand_row["timed_out_at"] = now
                        changes.append(_change("candidates", cand_row))
                spec = task.get("spec", {})
                all_worker_attempts = [
                    r
                    for r in tx.items("activity_attempts")
                    if r.get("task_id") == task_id and r.get("kind") == "worker"
                ]
                max_attempts = int(spec.get("max_attempts", 1))
                retry_timer = None
                if needs_reconcile:
                    row["status"] = "reconciliation_required"
                    row["blocked_reason"] = "unresolved_effect_or_exposure"
                    outcome = "reconciliation_required"
                elif error_code is not None and error_code in spec.get(
                    "retry_policy", {}
                ).get("non_retryable_error_codes", []):
                    row["status"] = "failed"
                    row["blocked_reason"] = error_code
                    outcome = "failed"
                elif retry_exhausted or len(all_worker_attempts) >= max_attempts:
                    row["status"] = "failed"
                    row["blocked_reason"] = "max_attempts_exhausted"
                    outcome = "failed"
                else:
                    delay = self._retry_delay(spec)
                    row["status"] = "retry_wait"
                    row["blocked_reason"] = None
                    row["retry_at"] = now + delay
                    outcome = "retry_wait"
                    retry_timer = self._timer_row(
                        _make_id("tmr", attempt_id, "retry"),
                        task_id,
                        "retry",
                        now + delay,
                        now,
                        attempt_id=attempt_id,
                        metadata={"attempt_id": attempt_id, "generation": attempt.get("candidate_generation")},
                    )
                    changes.append(_change("timers", retry_timer))
                changes.append(_change("tasks", row))
                events = [
                    _event(
                        f"candidate_attempt.{closed_status}",
                        {"task_id": task_id, "activity_attempt_id": attempt_id},
                        {
                            "candidate_generation": attempt.get("candidate_generation"),
                            "outcome": outcome,
                        },
                        changes,
                    )
                ]
                return events, {
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                    "status": closed_status,
                    "outcome": outcome,
                    "timed_out": True,
                    "task_status": row["status"],
                    "retry_at": row.get("retry_at"),
                    "retry_timer_id": retry_timer["id"] if retry_timer else None,
                }

            if kind == "verifier" and current_verifier:
                row = copy.deepcopy(task)
                row["task_id"] = task_id
                row["verifier_attempt_id"] = None
                row["updated_at"] = now
                spec = task.get("spec", {})
                effects, blocking_exposures = self._matching_pending_effects(
                    tx, task_id, attempt
                )
                if blocking_exposures or any(not _effect_retry_safe(row) for row in effects):
                    outcome = "reconciliation_required"
                elif retry_exhausted or (
                    error_code is not None
                    and error_code in spec.get("retry_policy", {}).get("non_retryable_error_codes", [])
                ):
                    outcome = "failed"
                else:
                    outcome = "retry_verifier"
                if outcome != "retry_verifier":
                    row["status"] = outcome
                    row["blocked_reason"] = failure_reason
                    row["verifier_retry_at"] = None
                    changes.append(_change("tasks", row))
                    return [_event(
                        f"verifier_attempt.{closed_status}",
                        {"task_id": task_id, "activity_attempt_id": attempt_id},
                        {"outcome": outcome, "candidate_preserved": True},
                        changes,
                    )], {
                        "task_id": task_id, "attempt_id": attempt_id,
                        "status": closed_status, "outcome": outcome,
                        "task_status": row["status"],
                    }
                delay = self._retry_delay(spec)
                row["verifier_retry_at"] = now + delay
                retry_timer = self._timer_row(
                    _make_id("tmr", attempt_id, "verifier_retry"),
                    task_id,
                    "verifier_retry",
                    now + delay,
                    now,
                    attempt_id=attempt_id,
                    metadata={"attempt_id": attempt_id, "generation": attempt.get("candidate_generation")},
                )
                changes.extend([_change("tasks", row), _change("timers", retry_timer)])
                return [
                    _event(
                        f"verifier_attempt.{closed_status}",
                        {"task_id": task_id, "activity_attempt_id": attempt_id},
                        {
                            "candidate_generation": task.get("candidate_generation"),
                            "candidate_preserved": True,
                        },
                        changes,
                    )
                ], {
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                    "status": closed_status,
                    "outcome": "retry_verifier",
                    "timed_out": True,
                    "task_status": task.get("status"),
                    "candidate_generation": task.get("candidate_generation"),
                    "candidate_id": task.get("candidate_id"),
                    "retry_at": row.get("verifier_retry_at"),
                    "retry_timer_id": retry_timer["id"],
                }

            if kind == "child" and current_child:
                row = copy.deepcopy(task)
                row["task_id"] = task_id
                row["updated_at"] = now
                changes.append(_change("tasks", row))
                workflows = tx.items("workflow_executions")
                for workflow in workflows:
                    if workflow.get("activity_attempt_id") != attempt_id:
                        continue
                    wf_row = copy.deepcopy(workflow)
                    wf_row["status"] = "failed"
                    wf_row["error"] = "child_attempt_timed_out"
                    wf_row["ended_at"] = now
                    wf_row["updated_at"] = now
                    wf_row["waiting_on"] = []
                    changes.append(_change("workflow_executions", wf_row))
                return [
                    _event(
                        "child_attempt.timed_out",
                        {"task_id": task_id, "activity_attempt_id": attempt_id},
                        {"outcome": "timed_out"},
                        changes,
                    )
                ], {
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                    "status": "timed_out",
                    "outcome": "child_timed_out",
                    "timed_out": True,
                    "task_status": task.get("status"),
                }

            changes.append(_change("tasks", copy.deepcopy(task)))
            return [
                _event(
                    "activity_attempt.timed_out",
                    {"task_id": task_id, "activity_attempt_id": attempt_id},
                    {"outcome": "timed_out", "kind": kind},
                    changes,
                )
            ], {
                "task_id": task_id,
                "attempt_id": attempt_id,
                "status": "timed_out",
                "outcome": "timed_out",
                "timed_out": True,
                "task_status": task.get("status"),
            }

        return self.store.transact(key, request, decide)

    def pause(self, key: str, task_id: str, *, source: str = "operator",
              observation_key: str | None = None) -> dict[str, Any]:
        """Set the independent pause flag; does not revoke authorized work."""

        request = {"op": "pause", "task_id": task_id}
        if source != "operator":
            request["source"] = source
            request["observation_key"] = observation_key

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            task = tx.get("tasks", task_id)
            if task is None:
                raise ValueError(f"unknown task: {task_id!r}")
            from .c_control import assert_legacy_dispatch_allowed

            assert_legacy_dispatch_allowed(tx, task_id, "pause")
            if source == "quota":
                observation = tx.get("runtime_meta", f"quota:{task_id}") or {}
                if observation.get("observation_key") != observation_key or observation.get("allowed") is not False:
                    return [], {"outcome": "observation_superseded", "task_id": task_id}
            if task.get("status") in {"completed", "cancelled", "failed"}:
                return [], {
                    "task_id": task_id,
                    "status": "too_late",
                    "outcome": "too_late",
                    "pause_requested": bool(task.get("pause_requested")),
                    "task_status": task.get("status"),
                }
            if task.get("pause_requested") and not (
                source == "operator" and task.get("pause_source") == "quota"
            ):
                return [], {
                    "task_id": task_id,
                    "status": "paused",
                    "outcome": "already_paused",
                    "pause_requested": True,
                    "task_status": task.get("status"),
                }
            row = copy.deepcopy(task)
            row["task_id"] = task_id
            row["pause_requested"] = True
            row["pause_requested_at"] = now
            row["pause_source"] = source
            row["updated_at"] = now
            return [
                _event(
                    "task.paused",
                    {"task_id": task_id},
                    {"pause_requested_at": now},
                    [_change("tasks", row)],
                )
            ], {
                "task_id": task_id,
                "status": "paused",
                "outcome": "paused",
                "pause_requested": True,
                "pause_requested_at": now,
                "task_status": row["status"],
            }

        return self.store.transact(key, request, decide)

    def resume(self, key: str, task_id: str, *, source: str = "operator",
               observation_key: str | None = None) -> dict[str, Any]:
        """Clear pause and revalidate an evidence-ready candidate for verifying."""

        request = {"op": "resume", "task_id": task_id}
        if source != "operator":
            request["source"] = source
            request["observation_key"] = observation_key

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            task = tx.get("tasks", task_id)
            if task is None:
                raise ValueError(f"unknown task: {task_id!r}")
            from .c_control import assert_legacy_dispatch_allowed

            assert_legacy_dispatch_allowed(tx, task_id, "resume")
            if source == "quota":
                observation = tx.get("runtime_meta", f"quota:{task_id}") or {}
                if observation.get("observation_key") != observation_key or observation.get("allowed") is not True:
                    return [], {"outcome": "observation_superseded", "task_id": task_id}
            if task.get("status") in {"completed", "cancelled"}:
                return [], {
                    "task_id": task_id,
                    "status": "too_late",
                    "outcome": "too_late",
                    "pause_requested": bool(task.get("pause_requested")),
                    "task_status": task.get("status"),
                }
            if not task.get("pause_requested") or (
                source == "quota" and task.get("pause_source") != "quota"
            ):
                return [], {
                    "task_id": task_id,
                    "status": "not_paused",
                    "outcome": "not_paused",
                    "pause_requested": False,
                    "task_status": task.get("status"),
                }
            row = copy.deepcopy(task)
            row["task_id"] = task_id
            row["pause_requested"] = False
            row["pause_requested_at"] = None
            row.pop("pause_source", None)
            row["updated_at"] = now
            if (
                row.get("status") == "running"
                and row.get("candidate_ready")
                and row.get("candidate_id")
                and not row.get("cancel_requested")
            ):
                candidate = tx.get("candidates", row["candidate_id"])
                if (
                    candidate is not None
                    and candidate.get("status") == "submitted"
                    and candidate.get("candidate_generation") == row.get("candidate_generation")
                ):
                    row["status"] = "verifying"
                    row["candidate_ready"] = False
            return [
                _event(
                    "task.resumed",
                    {"task_id": task_id},
                    {"resumed_at": now, "status": row["status"]},
                    [_change("tasks", row)],
                )
            ], {
                "task_id": task_id,
                "status": "running" if row["status"] not in {"completed", "cancelled"} else row["status"],
                "outcome": "resumed",
                "pause_requested": False,
                "resumed_at": now,
                "task_status": row["status"],
            }

        return self.store.transact(key, request, decide)

    def request_cancel(self, key: str, task_id: str) -> dict[str, Any]:
        """Persist a cancellation request; confirmation is a separate command."""

        request = {"op": "request_cancel", "task_id": task_id}

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            task = tx.get("tasks", task_id)
            if task is None:
                raise ValueError(f"unknown task: {task_id!r}")
            if task.get("status") == "completed":
                return [], {
                    "task_id": task_id,
                    "status": "too_late",
                    "outcome": "too_late",
                    "cancel_requested": bool(task.get("cancel_requested")),
                    "task_status": task.get("status"),
                }
            if task.get("status") == "cancelled":
                return [], {
                    "task_id": task_id,
                    "status": "cancelled",
                    "outcome": "already_cancelled",
                    "cancel_requested": True,
                    "task_status": "cancelled",
                }
            if task.get("cancel_requested"):
                return [], {
                    "task_id": task_id,
                    "status": "cancel_requested",
                    "outcome": "already_requested",
                    "cancel_requested": True,
                    "task_status": task.get("status"),
                }
            row = copy.deepcopy(task)
            row["task_id"] = task_id
            row["cancel_requested"] = True
            row["cancel_requested_at"] = now
            row["updated_at"] = now
            return [
                _event(
                    "task.cancel_requested",
                    {"task_id": task_id},
                    {"cancel_requested_at": now},
                    [_change("tasks", row)],
                )
            ], {
                "task_id": task_id,
                "status": "cancel_requested",
                "outcome": "cancel_requested",
                "cancel_requested": True,
                "cancel_requested_at": now,
                "task_status": row["status"],
            }

        return self.store.transact(key, request, decide)

    def confirm_cancel(self, key: str, task_id: str) -> dict[str, Any]:
        """Confirm actual stop, close open attempts and cancel pending timers."""

        request = {"op": "confirm_cancel", "task_id": task_id}

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            task = tx.get("tasks", task_id)
            if task is None:
                raise ValueError(f"unknown task: {task_id!r}")
            from .c_control import assert_legacy_dispatch_allowed

            assert_legacy_dispatch_allowed(tx, task_id, "confirm_cancel")
            if task.get("status") == "completed":
                raise ValueError("a completed task cannot be cancelled")
            if task.get("status") == "cancelled":
                return [], {
                    "task_id": task_id,
                    "status": "cancelled",
                    "outcome": "already_cancelled",
                    "task_status": "cancelled",
                    "cancel_requested": True,
                }
            if not task.get("cancel_requested"):
                raise ValueError("a cancellation request must be committed before confirmation")

            changes: list[dict[str, Any]] = []
            for attempt in tx.items("activity_attempts"):
                if attempt.get("task_id") != task_id or attempt.get("status") != "started":
                    continue
                closed = self._closed_attempt_row(
                    attempt, "cancelled", now, "cancel_confirmed"
                )
                changes.append(_change("activity_attempts", closed))
            for candidate in tx.items("candidates"):
                if (
                    candidate.get("task_id") == task_id
                    and candidate.get("status") in {"started", "submitted"}
                ):
                    cand_row = copy.deepcopy(candidate)
                    cand_row["status"] = "cancelled"
                    cand_row["updated_at"] = now
                    cand_row["cancelled_at"] = now
                    changes.append(_change("candidates", cand_row))
            for timer in tx.items("timers"):
                if timer.get("task_id") == task_id and timer.get("status") == "pending":
                    timer_row = copy.deepcopy(timer)
                    timer_row["status"] = "cancelled"
                    timer_row["updated_at"] = now
                    timer_row["cancelled_at"] = now
                    changes.append(_change("timers", timer_row))

            row = copy.deepcopy(task)
            row["task_id"] = task_id
            row["status"] = "cancelled"
            row["cancel_requested"] = True
            row["cancel_confirmed_at"] = now
            row["cancelled_at"] = now
            row["candidate_attempt_id"] = None
            row["candidate_id"] = None
            row["candidate_ready"] = False
            row["verifier_attempt_id"] = None
            row["retry_at"] = None
            row["blocked_reason"] = None
            row["updated_at"] = now
            changes.append(_change("tasks", row))
            return [
                _event(
                    "task.cancelled",
                    {"task_id": task_id},
                    {"cancelled_at": now},
                    changes,
                )
            ], {
                "task_id": task_id,
                "status": "cancelled",
                "outcome": "cancelled",
                "task_status": "cancelled",
                "cancel_requested": True,
                "cancel_confirmed_at": now,
                "cancelled_at": now,
            }

        return self.store.transact(key, request, decide)

    # ------------------------------------------------------------------
    # Explicit reconciled-candidate adoption
    # ------------------------------------------------------------------
    def adopt_reconciled_candidate(
        self,
        key: str,
        task_id_or_attempt_id: str | None = None,
        origin_attempt_id: str | None = None,
        artifacts: Any = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Explicitly adopt a confirmed-effective, closed worker's candidate.

        Accepted call shapes include ``(key, task_id, origin_attempt_id,
        artifacts)`` and ``(key, origin_attempt_id, artifacts=...)``.  Keyword
        ``task_id`` / ``attempt_id`` / ``origin_attempt_id`` forms are also
        accepted.  Adoption creates a new candidate generation, keeps the old
        attempt closed, enters verifying, and never completes directly.
        """

        kw_task = kwargs.pop("task_id", None)
        kw_origin = kwargs.pop("origin_attempt_id", None)
        kw_attempt = kwargs.pop("attempt_id", None)
        if kwargs:
            raise TypeError(f"unexpected adoption arguments: {sorted(kwargs)}")
        # Tolerate (key, origin_attempt_id, artifacts) where the third
        # positional slot is the artifact collection rather than an attempt id.
        if origin_attempt_id is not None and not isinstance(origin_attempt_id, str):
            if artifacts is None:
                artifacts = origin_attempt_id
            origin_attempt_id = None
        task_id: str | None = kw_task
        origin_id: str | None = kw_attempt or kw_origin or origin_attempt_id
        if task_id_or_attempt_id is not None:
            if kw_task is not None:
                # A positional task id plus a named origin uses the named
                # origin; otherwise treat the positional value as origin.
                origin_id = origin_id or task_id_or_attempt_id
            elif origin_id is not None:
                task_id = task_id_or_attempt_id
            elif origin_attempt_id is not None:
                task_id = task_id_or_attempt_id
                origin_id = origin_attempt_id
            elif kw_origin is not None or kw_attempt is not None:
                task_id = task_id_or_attempt_id
                origin_id = kw_attempt or kw_origin
            elif self.store.get("activity_attempts", task_id_or_attempt_id) is not None:
                origin_id = task_id_or_attempt_id
            else:
                task_id = task_id_or_attempt_id
        origin_id = origin_id or origin_attempt_id
        if origin_id is None and task_id is not None:
            existing_task = self.store.get("tasks", task_id)
            if existing_task is not None:
                origin_id = existing_task.get("last_candidate_attempt_id")
        if task_id is None and origin_id is not None:
            existing_origin = self.store.get("activity_attempts", origin_id)
            if existing_origin is not None:
                task_id = existing_origin.get("task_id")
        if task_id is None and origin_id is None:
            raise ValueError("adoption requires a task id or worker attempt id")
        # If only a task id was supplied, let the transaction use its
        # last_candidate_attempt_id.  Otherwise the request is fully resolved.
        if task_id is not None and origin_id is None:
            existing_task = self.store.get("tasks", task_id)
            if existing_task is not None:
                origin_id = existing_task.get("last_candidate_attempt_id")
        elif origin_id is not None:
            existing_origin = self.store.get("activity_attempts", origin_id)
            if existing_origin is None:
                raise ValueError(f"unknown origin worker attempt: {origin_id!r}")
            if task_id is None:
                task_id = existing_origin.get("task_id")
        if task_id is None:
            raise ValueError("unable to resolve adoption task")
        artifact_input = artifacts
        normalized_preview = None
        if artifact_input is not None:
            normalized_preview = _normalize_artifacts(artifact_input)
        request = {
            "op": "adopt_reconciled_candidate",
            "task_id": task_id,
            "origin_attempt_id": origin_id,
            "artifacts": normalized_preview,
        }

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            resolved_task_id = task_id
            origin_id_local = origin_id
            self._require_open(tx, resolved_task_id)
            task = tx.get("tasks", resolved_task_id)
            if task is None:
                raise ValueError(f"unknown task: {resolved_task_id!r}")
            from .c_control import assert_legacy_dispatch_allowed

            assert_legacy_dispatch_allowed(
                tx, resolved_task_id, "adopt_reconciled_candidate"
            )
            self._require_task_control_open(task, "adopt reconciled candidate")
            if task.get("status") != "reconciliation_required":
                raise ValueError(
                    f"task {resolved_task_id!r} in status {task.get('status')!r} is not awaiting reconciliation"
                )
            if not origin_id_local:
                origin_id_local = task.get("last_candidate_attempt_id")
            origin = tx.get("activity_attempts", origin_id_local or "")
            if origin is None or origin.get("kind") != "worker":
                raise ValueError("adoption requires a known worker origin attempt")
            if origin.get("task_id") != resolved_task_id:
                raise ValueError("origin attempt belongs to a different task")
            from .e_review import assert_e_adoption_allowed_in_tx

            assert_e_adoption_allowed_in_tx(tx, task, origin)
            if origin.get("status") not in _CLOSED_ATTEMPTS:
                raise ValueError("origin worker attempt must remain closed")
            origin_generation = int(origin.get("candidate_generation", 0))
            if origin_generation != int(task.get("candidate_generation", 0)):
                raise ValueError(
                    "a newer candidate generation exists; reconciled evidence is stale"
                )
            # No other active/newer candidate or worker attempt may exist.
            attempts = tx.items("activity_attempts")
            for attempt in attempts:
                if attempt.get("task_id") != resolved_task_id or attempt.get("kind") != "worker":
                    continue
                if attempt.get("id") == origin["id"]:
                    continue
                if attempt.get("status") == "started" or int(
                    attempt.get("candidate_generation", 0)
                ) > origin_generation:
                    raise ValueError(
                        "another active or newer worker candidate blocks adoption"
                    )
            candidates = tx.items("candidates")
            for candidate in candidates:
                if candidate.get("task_id") != resolved_task_id:
                    continue
                if candidate.get("origin_activity_attempt_id") == origin["id"] and candidate.get(
                    "candidate_generation"
                ) == origin_generation:
                    continue
                if candidate.get("status") in {"started", "submitted", "adopted"} or int(
                    candidate.get("candidate_generation", 0)
                ) > origin_generation:
                    raise ValueError(
                        "another active or newer candidate blocks adoption"
                    )

            effects = [
                row
                for row in tx.items("effects")
                if _matches_task(row, resolved_task_id, origin)
            ]
            effective_rows = [row for row in effects if _effect_is_effective(row)]
            if not effective_rows:
                raise ValueError(
                    "reconciled adoption requires confirmed effective evidence"
                )
            if any(_effect_blocks_completion(row) for row in effects):
                raise ValueError("unresolved effect evidence blocks adoption")
            if any(
                _matches_task(row, resolved_task_id, origin) and _exposure_blocks(row)
                for row in tx.items("side_effect_exposures")
            ):
                raise ValueError("unresolved side-effect exposure blocks adoption")

            if normalized_preview is not None:
                normalized = copy.deepcopy(normalized_preview)
            else:
                old_candidate = next(
                    (
                        row
                        for row in candidates
                        if row.get("origin_activity_attempt_id") == origin["id"]
                        and row.get("candidate_generation") == origin_generation
                    ),
                    None,
                )
                raw_artifacts = (
                    origin.get("artifacts")
                    or (old_candidate or {}).get("artifact_refs")
                    or (old_candidate or {}).get("artifacts")
                    or []
                )
                normalized = _normalize_artifacts(raw_artifacts)
            artifacts_digest = _digest(normalized)
            new_generation = origin_generation + 1
            new_candidate_id = _make_id("cand", key, "adopted", resolved_task_id, new_generation)
            adoption_event_id = _make_id("evt", key, "candidate.adopted", resolved_task_id)
            candidate = {
                "id": new_candidate_id,
                "candidate_id": new_candidate_id,
                "task_id": resolved_task_id,
                "candidate_generation": new_generation,
                "origin_activity_attempt_id": origin["id"],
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
                "created_at": now,
                "updated_at": now,
                "submitted_at": now,
            }
            row = copy.deepcopy(task)
            row["task_id"] = resolved_task_id
            row["status"] = "verifying"
            row["candidate_generation"] = new_generation
            row["candidate_attempt_id"] = origin["id"]
            row["candidate_id"] = new_candidate_id
            row["candidate_ready"] = False
            row["verifier_attempt_id"] = None
            row["blocked_reason"] = None
            row["retry_at"] = None
            row["updated_at"] = now
            event = _event(
                "candidate.adopted",
                {
                    "task_id": resolved_task_id,
                    "candidate_id": new_candidate_id,
                    "candidate_generation": new_generation,
                },
                {
                    "origin_activity_attempt_id": origin["id"],
                    "origin_status": origin["status"],
                    "adopted_by_event": adoption_event_id,
                    "effective_effect_ids": sorted(
                        str(e.get("id")) for e in effective_rows
                    ),
                    "artifacts_digest": artifacts_digest,
                    "requires_verification": True,
                },
                [
                    _change("tasks", row),
                    _change("candidates", candidate),
                ],
                event_id=adoption_event_id,
            )
            return [event], {
                "task_id": resolved_task_id,
                "candidate_id": new_candidate_id,
                "candidate_generation": new_generation,
                "origin_activity_attempt_id": origin["id"],
                "origin_attempt_status": origin["status"],
                "adopted_by_event": adoption_event_id,
                "status": "verifying",
                "task_status": "verifying",
                "requires_verification": True,
                "artifacts_digest": artifacts_digest,
            }

        self._revalidate_before_work(key)
        return self.store.transact(key, request, decide)

    # ------------------------------------------------------------------
    # Checkpoint entry point
    # ------------------------------------------------------------------
    def add_checkpoint(self, key: str | None = None, **metadata: Any) -> dict[str, Any]:
        """Record a command receipt and persist a checkpoint via the base store."""

        if key is None:
            checkpoint = self.store.checkpoint()
            return {
                "checkpoint_id": checkpoint["checkpoint_id"],
                "seq": checkpoint["seq"],
                "digest": checkpoint["digest"],
                "already_recorded": False,
            }
        if not isinstance(key, str) or not key:
            raise ValueError("checkpoint key must be a non-empty string")
        _canonical_json(metadata)
        marker_id = _make_id("meta", key, "checkpoint")
        intent_request = {
            "op": "checkpoint",
            "key": key,
            "metadata": metadata,
        }

        def mark_intent(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            existing = tx.get("runtime_meta", marker_id)
            if existing is not None:
                return [], {
                    "already_recorded": True,
                    "checkpoint_id": existing.get("checkpoint_id"),
                    "seq": existing.get("seq"),
                    "digest": existing.get("digest"),
                }
            now = self._now()
            marker = {
                "id": marker_id,
                "key": key,
                "status": "requested",
                "created_at": now,
                "updated_at": now,
                "checkpoint_id": None,
                "seq": None,
                "digest": None,
                "metadata": copy.deepcopy(metadata),
            }
            return [
                _event(
                    "checkpoint.requested",
                    {"checkpoint_key": key},
                    {"metadata": copy.deepcopy(metadata)},
                    [_change("runtime_meta", marker)],
                )
            ], {
                "already_recorded": False,
                "marker_id": marker_id,
                "checkpoint_id": None,
            }

        intent = self.store.transact(key, intent_request, mark_intent)
        marker_id = intent["marker_id"]
        existing_marker = self.store.get("runtime_meta", marker_id)
        if (
            intent.get("already_recorded")
            or (
                existing_marker is not None
                and existing_marker.get("status") == "completed"
                and existing_marker.get("checkpoint_id")
            )
        ):
            marker = existing_marker or {}
            return {
                "already_recorded": True,
                "checkpoint_id": marker.get("checkpoint_id")
                or intent.get("checkpoint_id"),
                "seq": marker.get("seq", intent.get("seq")),
                "digest": marker.get("digest", intent.get("digest")),
            }
        checkpoint = self.store.checkpoint()

        def attach_result(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            marker = tx.get("runtime_meta", marker_id)
            if marker is None:
                raise ValueError("checkpoint marker disappeared")
            row = copy.deepcopy(marker)
            now = self._now()
            row["status"] = "completed"
            row["checkpoint_id"] = checkpoint["checkpoint_id"]
            row["seq"] = checkpoint["seq"]
            row["digest"] = checkpoint["digest"]
            row["updated_at"] = now
            return [
                _event(
                    "checkpoint.recorded",
                    {"checkpoint_key": key, "checkpoint_id": checkpoint["checkpoint_id"]},
                    {"seq": checkpoint["seq"], "digest": checkpoint["digest"]},
                    [_change("runtime_meta", row)],
                )
            ], {
                "already_recorded": False,
                "checkpoint_id": checkpoint["checkpoint_id"],
                "seq": checkpoint["seq"],
                "digest": checkpoint["digest"],
            }

        return self.store.transact(f"{key}\x00checkpoint-recorded", intent_request, attach_result)

    def checkpoint(self, key: str | None = None, **metadata: Any) -> dict[str, Any]:
        """Alias for :meth:`add_checkpoint` using the base store's checkpoint."""

        return self.add_checkpoint(key, **metadata)

    # ------------------------------------------------------------------
    # Basic workflow / child records, wait and finish constraints
    # ------------------------------------------------------------------
    def _workflow_row(
        self,
        workflow_id: str,
        workflow_type: str,
        now: float,
        *,
        parent_workflow_id: str | None = None,
        parent_task_id: str | None = None,
        task_id: str | None = None,
        activity_attempt_id: str | None = None,
    ) -> dict[str, Any]:
        run_id = _make_id("run", workflow_id, now)
        run_ref = RunRef(run_id=run_id, workflow_id=workflow_id, status="running")
        return {
            "id": workflow_id,
            "workflow_id": workflow_id,
            "workflow_type": workflow_type,
            "status": "running",
            "parent_workflow_id": parent_workflow_id,
            "parent_task_id": parent_task_id,
            "task_id": task_id,
            "activity_attempt_id": activity_attempt_id,
            "child_workflows": [],
            "waiting_on": [],
            "waiting_for_children": False,
            "run_refs": [
                {
                    "run_id": run_ref.run_id,
                    "workflow_id": run_ref.workflow_id,
                    "status": run_ref.status,
                }
            ],
            "result": None,
            "error": None,
            "created_at": now,
            "updated_at": now,
            "ended_at": None,
        }

    def start_workflow(
        self,
        key: str,
        workflow_id: str | None = None,
        *,
        workflow_type: str = "local",
        parent_workflow_id: str | None = None,
        parent_task_id: str | None = None,
        task_id: str | None = None,
        **metadata: Any,
    ) -> dict[str, Any]:
        """Create a basic local workflow execution record (no engine launch)."""

        if workflow_id is None:
            workflow_id = _make_id("wf", key)
        _canonical_json(metadata)
        request = {
            "op": "start_workflow",
            "workflow_id": workflow_id,
            "workflow_type": workflow_type,
            "parent_workflow_id": parent_workflow_id,
            "parent_task_id": parent_task_id,
            "task_id": task_id,
            "metadata": metadata,
        }

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            existing = tx.get("workflow_executions", workflow_id)
            if existing is not None:
                raise ValueError(f"workflow {workflow_id!r} already exists")
            task = tx.get("tasks", task_id or "") if task_id else None
            row = self._workflow_row(
                workflow_id,
                workflow_type,
                now,
                parent_workflow_id=parent_workflow_id,
                parent_task_id=parent_task_id,
                task_id=task_id,
            )
            row["metadata"] = copy.deepcopy(metadata)
            return [
                _event(
                    "workflow.started",
                    {"workflow_id": workflow_id},
                    {"workflow_type": workflow_type, "task_id": task_id},
                    [_change("workflow_executions", row)],
                )
            ], {
                "workflow_id": workflow_id,
                "run_id": row["run_refs"][0]["run_id"],
                "run_refs": copy.deepcopy(row["run_refs"]),
                "status": "running",
                "workflow_status": "running",
                "task_id": task_id,
                "task_status": task.get("status") if task else None,
            }

        return self.store.transact(key, request, decide)

    def start_child(
        self,
        key: str,
        parent_id: str | None = None,
        child_id: str | None = None,
        *,
        workflow_type: str = "child",
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Create or attach a child workflow under a workflow or task parent."""

        parent_workflow_id = kwargs.pop("parent_workflow_id", None)
        parent_task_id = kwargs.pop("parent_task_id", None)
        task_id = kwargs.pop("task_id", None)
        if parent_id is None:
            parent_id = (
                kwargs.pop("parent", None)
                or parent_workflow_id
                or parent_task_id
            )
        if child_id is None:
            child_id = kwargs.pop("child_workflow_id", None)
        if kwargs:
            raise TypeError(f"unexpected start_child arguments: {sorted(kwargs)}")
        if not _nonempty_str(parent_id):
            raise ValueError("start_child requires a parent workflow or task id")
        if child_id is None:
            child_id = _make_id("wf", key, "child", parent_id)
        request = {
            "op": "start_child",
            "parent_id": parent_id,
            "child_id": child_id,
            "workflow_type": workflow_type,
            "parent_workflow_id": parent_workflow_id,
            "parent_task_id": parent_task_id,
            "task_id": task_id,
        }

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            parent_workflow = tx.get("workflow_executions", parent_id)
            parent_task = tx.get("tasks", parent_id)
            if parent_workflow is None and parent_task is None:
                raise ValueError(f"unknown workflow or task parent: {parent_id!r}")
            resolved_parent_wf = (
                parent_workflow_id
                or (parent_workflow["id"] if parent_workflow is not None else None)
            )
            resolved_parent_task = (
                parent_task_id
                or (parent_task["id"] if parent_task is not None else None)
            )
            if task_id is None:
                child_task = tx.get("tasks", child_id)
                resolved_task_id = child_id if child_task is not None else None
            else:
                child_task = tx.get("tasks", task_id)
                if child_task is None:
                    raise ValueError(f"unknown child task: {task_id!r}")
                resolved_task_id = task_id
            existing_child = tx.get("workflow_executions", child_id)
            parent_row: dict[str, Any] | None = None
            if existing_child is not None:
                child_row = copy.deepcopy(existing_child)
                if child_row.get("status") in _TERMINAL_WORKFLOWS:
                    raise ValueError("a terminal child workflow cannot be attached")
                if child_row.get("parent_workflow_id") not in {None, resolved_parent_wf}:
                    raise ValueError("child workflow already has a different parent")
                if child_row.get("parent_task_id") not in {None, resolved_parent_task}:
                    raise ValueError("child workflow already has a different parent task")
                child_row["parent_workflow_id"] = resolved_parent_wf
                child_row["parent_task_id"] = resolved_parent_task
                child_row["task_id"] = child_row.get("task_id") or resolved_task_id
                child_row["updated_at"] = now
            else:
                child_row = self._workflow_row(
                    child_id,
                    workflow_type,
                    now,
                    parent_workflow_id=resolved_parent_wf,
                    parent_task_id=resolved_parent_task,
                    task_id=resolved_task_id,
                )

            # A parent task gets a child ActivityAttempt record as well.
            if resolved_parent_task and not child_row.get("activity_attempt_id"):
                parent_task_row = tx.get("tasks", resolved_parent_task)
                if parent_task_row is None:
                    raise ValueError(f"unknown parent task: {resolved_parent_task!r}")
                child_attempt_id = _make_id("att", key, "child", child_id)
                timeout_seconds = self._cfg(
                    "child_timeout_seconds",
                    default=parent_task_row.get("spec", {}).get("timeout_seconds", 3600),
                )
                if (
                    isinstance(timeout_seconds, bool)
                    or not isinstance(timeout_seconds, (int, float))
                    or timeout_seconds <= 0
                ):
                    raise ValueError("child_timeout_seconds must be positive")
                deadline = now + float(timeout_seconds)
                child_attempt = {
                    "id": child_attempt_id,
                    "attempt_id": child_attempt_id,
                    "task_id": resolved_parent_task,
                    "activity_id": f"child:{child_id}",
                    "kind": "child",
                    "status": "started",
                    "candidate_generation": parent_task_row.get("candidate_generation", 0),
                    "deadline": deadline,
                    "started_at": now,
                    "updated_at": now,
                    "ended_at": None,
                    "heartbeat_at": now,
                    "last_heartbeat_at": now,
                    "progress": None,
                    "workflow_id": child_id,
                    "key": key,
                }
                child_row["activity_attempt_id"] = child_attempt_id
                parent_row = copy.deepcopy(parent_task_row)
                parent_row["task_id"] = resolved_parent_task
                children = list(parent_row.get("waiting_for_children", []))
                if child_id not in children:
                    children.append(child_id)
                parent_row["waiting_for_children"] = children
                parent_row["updated_at"] = now
                changes = [
                    _change("workflow_executions", child_row),
                    _change("activity_attempts", child_attempt),
                    _change("tasks", parent_row),
                ]
            elif parent_workflow is not None:
                parent_row = copy.deepcopy(parent_workflow)
                children = list(parent_row.get("child_workflows", []))
                if child_id not in children:
                    children.append(child_id)
                parent_row["child_workflows"] = children
                parent_row["updated_at"] = now
                changes = [
                    _change("workflow_executions", child_row),
                    _change("workflow_executions", parent_row),
                ]
            else:
                # Parent is a task without a workflow row.
                parent_row = copy.deepcopy(parent_task)
                parent_row["task_id"] = parent_id
                children = list(parent_row.get("waiting_for_children", []))
                if child_id not in children:
                    children.append(child_id)
                parent_row["waiting_for_children"] = children
                parent_row["updated_at"] = now
                changes = [
                    _change("workflow_executions", child_row),
                    _change("tasks", parent_row),
                ]

            return [
                _event(
                    "workflow.child_started",
                    {"workflow_id": child_id, "parent_id": parent_id},
                    {
                        "parent_workflow_id": resolved_parent_wf,
                        "parent_task_id": resolved_parent_task,
                        "task_id": child_row.get("task_id"),
                    },
                    changes,
                )
            ], {
                "workflow_id": child_id,
                "child_workflow_id": child_id,
                "run_id": child_row["run_refs"][0]["run_id"],
                "run_refs": copy.deepcopy(child_row["run_refs"]),
                "status": "running",
                "workflow_status": "running",
                "parent_id": parent_id,
                "parent_workflow_id": resolved_parent_wf,
                "parent_task_id": resolved_parent_task,
                "task_id": child_row.get("task_id"),
                "activity_attempt_id": child_row.get("activity_attempt_id"),
            }

        return self.store.transact(key, request, decide)

    def start_child_workflow(
        self,
        key: str,
        parent_id: str | None = None,
        child_id: str | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Alias for :meth:`start_child`."""

        return self.start_child(key, parent_id, child_id, **kwargs)

    def wait(
        self,
        key: str,
        target_id: str | None = None,
        on: list[str] | tuple[str, ...] | str | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Mark a workflow or task as waiting for children without finishing it."""

        children = kwargs.pop("children", None)
        if target_id is None:
            target_id = kwargs.pop("workflow_id", None) or kwargs.pop("task_id", None)
        if kwargs:
            raise TypeError(f"unexpected wait arguments: {sorted(kwargs)}")
        if not _nonempty_str(target_id):
            raise ValueError("wait requires a workflow or task target id")
        if children is not None:
            on = children
        if isinstance(on, str):
            watch = [on]
        elif on is None:
            watch = None
        else:
            watch = [str(item) for item in on]
        request = {"op": "wait", "target_id": target_id, "on": watch}

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            workflow = tx.get("workflow_executions", target_id)
            task = tx.get("tasks", target_id)
            if workflow is None and task is None:
                raise ValueError(f"unknown workflow or task target: {target_id!r}")
            if workflow is not None:
                if workflow.get("status") in _TERMINAL_WORKFLOWS:
                    raise ValueError("a terminal workflow cannot wait on children")
                if watch is None:
                    child_ids = list(workflow.get("child_workflows", []))
                else:
                    child_ids = list(dict.fromkeys(watch))
                active: list[str] = []
                for child_id in child_ids:
                    child_wf = tx.get("workflow_executions", child_id)
                    child_task = tx.get("tasks", child_id)
                    if child_wf is None and child_task is None:
                        raise ValueError(f"unknown wait target: {child_id!r}")
                    if child_wf is not None:
                        if child_wf.get("status") not in _TERMINAL_WORKFLOWS:
                            active.append(child_id)
                    elif child_task.get("status") != "completed":
                        active.append(child_id)
                row = copy.deepcopy(workflow)
                row["waiting_on"] = active
                row["waiting_for_children"] = bool(active)
                if active:
                    row["status"] = "waiting"
                elif row["status"] == "waiting":
                    row["status"] = "running"
                row["updated_at"] = now
                return [
                    _event(
                        "workflow.waiting",
                        {"workflow_id": target_id},
                        {"waiting_on": active},
                        [_change("workflow_executions", row)],
                    )
                ], {
                    "workflow_id": target_id,
                    "status": row["status"],
                    "workflow_status": row["status"],
                    "waiting_on": active,
                    "finished": not bool(active),
                }
            if task.get("status") in {"completed", "cancelled"}:
                raise ValueError("a terminal task cannot wait on children")
            if watch is None:
                child_ids = list(task.get("waiting_for_children", []))
            else:
                child_ids = list(dict.fromkeys(watch))
            active = []
            for child_id in child_ids:
                child_wf = tx.get("workflow_executions", child_id)
                child_task = tx.get("tasks", child_id)
                if child_wf is None and child_task is None:
                    raise ValueError(f"unknown wait target: {child_id!r}")
                if child_wf is not None:
                    if child_wf.get("status") not in _TERMINAL_WORKFLOWS:
                        active.append(child_id)
                elif child_task.get("status") != "completed":
                    active.append(child_id)
            row = copy.deepcopy(task)
            row["task_id"] = target_id
            row["waiting_for"] = active
            row["updated_at"] = now
            if active:
                if row.get("status") in {"ready", "retry_wait", "pending"}:
                    row["waiting_previous_status"] = row["status"]
                    row["status"] = "blocked"
                    row["blocked_reason"] = "waiting_for_child"
            elif row.get("status") == "blocked" and row.get("blocked_reason") == "waiting_for_child":
                row["status"] = row.get("waiting_previous_status") or "ready"
                row["blocked_reason"] = None
            return [
                _event(
                    "task.waiting",
                    {"task_id": target_id},
                    {"waiting_for": active},
                    [_change("tasks", row)],
                )
            ], {
                "task_id": target_id,
                "status": row["status"],
                "task_status": row["status"],
                "waiting_for": active,
                "finished": not bool(active),
            }

        return self.store.transact(key, request, decide)

    def finish(
        self,
        key: str,
        target_id: str | None = None,
        status: str = "completed",
        result: Any = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Finish a workflow only after all of its children are terminal."""

        error = kwargs.pop("error", None)
        if target_id is None:
            target_id = kwargs.pop("workflow_id", None) or kwargs.pop("task_id", None)
        if kwargs:
            raise TypeError(f"unexpected finish arguments: {sorted(kwargs)}")
        if not _nonempty_str(target_id):
            raise ValueError("finish requires a workflow or task target id")
        if not isinstance(status, str) and result is None:
            result = status
            status = "completed"
        if status not in _TERMINAL_WORKFLOWS:
            raise ValueError("finish status must be completed, failed, or cancelled")
        if result is not None:
            _canonical_json(result)
        request = {
            "op": "finish",
            "target_id": target_id,
            "status": status,
            "result": result,
            "error": error,
        }

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            now = self._now()
            workflow = tx.get("workflow_executions", target_id)
            task = tx.get("tasks", target_id)
            if workflow is None and task is None:
                raise ValueError(f"unknown workflow or task target: {target_id!r}")
            if workflow is None:
                # Tasks finish through verification or confirmed cancellation;
                # finish() only enforces the child wait constraint and never
                # fabricates completion authority.
                for child_id in task.get("waiting_for_children", []) + list(task.get("waiting_for", [])):
                    child_wf = tx.get("workflow_executions", child_id)
                    if child_wf is not None and child_wf.get("status") not in _TERMINAL_WORKFLOWS:
                        raise ValueError("parent task still has a running child workflow")
                if task.get("status") != "completed":
                    raise ValueError(
                        "task completion requires verifier-backed complete(); finish cannot bypass it"
                    )
                return [], {
                    "task_id": target_id,
                    "status": task.get("status"),
                    "task_status": task.get("status"),
                    "outcome": "already_completed",
                }
            if workflow.get("status") in _TERMINAL_WORKFLOWS:
                return [], {
                    "workflow_id": target_id,
                    "status": workflow.get("status"),
                    "workflow_status": workflow.get("status"),
                    "outcome": "too_late",
                }
            children = list(
                dict.fromkeys(
                    list(workflow.get("child_workflows", []))
                    + list(workflow.get("waiting_on", []))
                )
            )
            for child_id in children:
                child_wf = tx.get("workflow_executions", child_id)
                child_task = tx.get("tasks", child_id)
                if child_wf is not None:
                    if child_wf.get("status") not in _TERMINAL_WORKFLOWS:
                        raise ValueError(
                            f"child workflow {child_id!r} is still {child_wf.get('status')!r}"
                        )
                elif child_task is not None:
                    if child_task.get("status") != "completed":
                        raise ValueError(
                            f"child task {child_id!r} is still {child_task.get('status')!r}"
                        )
                else:
                    raise ValueError(f"unknown child {child_id!r}")

            row = copy.deepcopy(workflow)
            row["status"] = status
            row["result"] = copy.deepcopy(result)
            row["error"] = copy.deepcopy(error)
            row["ended_at"] = now
            row["updated_at"] = now
            row["waiting_on"] = []
            row["waiting_for_children"] = False
            if row.get("run_refs"):
                row["run_refs"][-1]["status"] = status
            changes = [_change("workflow_executions", row)]

            if row.get("activity_attempt_id"):
                child_attempt = tx.get("activity_attempts", row["activity_attempt_id"])
                if child_attempt is not None and child_attempt.get("status") == "started":
                    attempt_status = {
                        "completed": "succeeded",
                        "failed": "failed",
                        "cancelled": "cancelled",
                    }[status]
                    attempt_row = self._closed_attempt_row(
                        child_attempt, attempt_status, now, f"child_{status}"
                    )
                    changes.append(_change("activity_attempts", attempt_row))

            parent_workflow_id = row.get("parent_workflow_id")
            parent_task_id = row.get("parent_task_id")
            if parent_workflow_id:
                parent = tx.get("workflow_executions", parent_workflow_id)
                if parent is not None:
                    parent_row = copy.deepcopy(parent)
                    waiting = [
                        child
                        for child in parent_row.get("waiting_on", [])
                        if child != target_id
                    ]
                    parent_row["waiting_on"] = waiting
                    parent_row["waiting_for_children"] = bool(waiting)
                    if not waiting and parent_row.get("status") == "waiting":
                        parent_row["status"] = "running"
                    parent_row["updated_at"] = now
                    changes.append(_change("workflow_executions", parent_row))
            if parent_task_id:
                parent_task = tx.get("tasks", parent_task_id)
                if parent_task is not None:
                    parent_row = copy.deepcopy(parent_task)
                    parent_row["task_id"] = parent_task_id
                    waiting_children = [
                        child
                        for child in parent_row.get("waiting_for_children", [])
                        if child != target_id
                    ]
                    parent_row["waiting_for_children"] = waiting_children
                    waiting = [
                        child
                        for child in parent_row.get("waiting_for", [])
                        if child != target_id
                    ]
                    parent_row["waiting_for"] = waiting
                    if (
                        not waiting
                        and not waiting_children
                        and parent_row.get("blocked_reason") == "waiting_for_child"
                    ):
                        parent_row["status"] = (
                            parent_row.get("waiting_previous_status") or "ready"
                        )
                        parent_row["blocked_reason"] = None
                    parent_row["updated_at"] = now
                    changes.append(_change("tasks", parent_row))

            return [
                _event(
                    "workflow.finished",
                    {"workflow_id": target_id},
                    {
                        "status": status,
                        "result": copy.deepcopy(result),
                        "error": copy.deepcopy(error),
                    },
                    changes,
                )
            ], {
                "workflow_id": target_id,
                "status": status,
                "workflow_status": status,
                "result": copy.deepcopy(result),
                "ended_at": now,
                "children_all_terminal": True,
            }

        return self.store.transact(key, request, decide)

    def finish_workflow(
        self,
        key: str,
        workflow_id: str | None = None,
        status: str = "completed",
        result: Any = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Alias for :meth:`finish`."""

        return self.finish(key, workflow_id, status, result, **kwargs)
