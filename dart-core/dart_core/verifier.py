"""Deterministic acceptance verification for the local DART runtime.

``DeterministicVerifier`` is an injected, trusted verifier policy for
:class:`dart_core.runtime.LocalRuntime`.  It never trusts caller supplied
``complete(evidence=...)`` booleans: every verdict is computed from the
immutable task/plan snapshot, actual bounded regular file contents, the
trusted operator command allow-list, and (only for the two optional review
rule types) an explicitly injected trusted evidence provider or approval
mapping.

Supported frozen acceptance rule types:

* ``file_exists`` / ``file_hash`` / ``row_count`` -- read a bounded regular
  file below the workspace root and compare its actual SHA-256 / row count.
  ``row_count`` counts non-empty UTF-8 text lines, non-empty CSV/TSV records,
  JSON array items (or the list in ``{"rows": [...]}``), and non-empty JSONL
  lines (each line must be strict JSON).
* ``json_schema`` -- validate strict JSON (UTF-8, no NaN/Infinity, no duplicate
  object keys) against a local Draft 2020-12 schema.  External ``$ref`` /
  ``$dynamicRef`` values and non-2020-12 dialects are rejected; nothing is
  fetched from the network.
* ``dependency_check`` -- require the named upstream task to be present in the
  runtime-built current upstream list and re-check the upstream artifact refs
  against actual file content.
* ``command_check`` -- only after ``dart_core.plan.authorize_command`` matches
  the plan declaration exactly against the operator-owned
  ``trusted_commands`` mapping (executable, argv, cwd, SHA-256, timeout).  The
  approved executable is invoked directly (no shell), with a finite bounded
  timeout, and output is discarded; only the exit code is recorded.  Accepted
  exit codes are owned by the trusted operator policy (default ``[0]``) and
  cannot be widened by a plan declaration.  Windows batch executables
  (``.cmd``/``.bat``) are refused before execution.  Repeating verification in
  revalidation mode never launches commands again.
* ``human_review`` / ``agent_review`` -- optional.  They pass only when an
  explicitly injected trusted provider/approval mapping approves them; the
  default is pending/failed.  Approval is only clause evidence; the runtime's
  trusted verifier still issues the unified Verification record.

Every verification also checks the current candidate artifacts and all
upstream artifact refs against actual file content.  The returned
``evidence_inputs`` are digest-bearing references for every file read
(including schema files and candidate artifacts); ``LocalRuntime`` stores them
on the Verification record, and :meth:`revalidate_evidence` uses them to
detect stale evidence without executing any command.

``collect_artifacts(workspace, relative_paths)`` builds the immutable,
versioned references accepted by ``submit_candidate``.
"""

from __future__ import annotations

import copy
import csv
import hashlib
import inspect
import io
import json
import math
import os
import re
import stat
import subprocess
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from .plan import (
    _resolve_within,
    _workspace_root as _canonical_workspace,
    authorize_command,
)

__all__ = ["DeterministicVerifier", "collect_artifacts"]

_SHA256_RE = re.compile(r"[a-f0-9]{64}\Z")
_ALLOWED_SCHEMA_URIS = frozenset(
    {
        "https://json-schema.org/draft/2020-12/schema",
        "http://json-schema.org/draft/2020-12/schema",
    }
)
_DEFAULT_MAX_FILE_BYTES = 16 * 1024 * 1024
_DEFAULT_MAX_COMMAND_TIMEOUT_SECONDS = 300
_ARTIFACT_VERSION_PREFIX = "sha256:"


def _is_batch_executable(executable: Any) -> bool:
    return isinstance(executable, str) and Path(executable).suffix.lower() in {
        ".cmd",
        ".bat",
    }


def _canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def _artifact_ref(relative_path: str, sha256_hex: str, size: int) -> dict[str, Any]:
    basename = relative_path.rsplit("/", 1)[-1]
    artifact_id = "art_" + hashlib.sha256(
        ("dart-artifact\0" + relative_path + "\0" + sha256_hex).encode("utf-8")
    ).hexdigest()[:24]
    return {
        "id": artifact_id,
        "artifact_id": artifact_id,
        "path": relative_path,
        "relative_path": relative_path,
        "basename": basename,
        "name": basename,
        "sha256": sha256_hex,
        "size": size,
        "version": _ARTIFACT_VERSION_PREFIX + sha256_hex,
    }


def _read_regular_file(
    root: Path, relative_path: Any, field: str, max_bytes: int
) -> tuple[str, bytes, str]:
    if not isinstance(relative_path, str):
        raise ValueError(f"{field}: path must be a workspace-relative string")
    target = _resolve_within(root, relative_path, field)
    try:
        info = target.stat()
    except (OSError, ValueError):
        raise ValueError(
            f"{field}: cannot access {relative_path!r}"
        ) from None
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"{field}: {relative_path!r} is not a regular file")
    if info.st_size > max_bytes:
        raise ValueError(
            f"{field}: {relative_path!r} exceeds the {max_bytes}-byte bound"
        )
    try:
        with target.open("rb") as stream:
            data = stream.read(max_bytes + 1)
    except OSError:
        raise ValueError(
            f"{field}: cannot read {relative_path!r}"
        ) from None
    if len(data) > max_bytes:
        raise ValueError(
            f"{field}: {relative_path!r} exceeds the {max_bytes}-byte bound"
        )
    return relative_path, data, hashlib.sha256(data).hexdigest()


def _reject_json_constant(value: str) -> Any:
    raise ValueError(f"non-finite JSON number is not allowed: {value}")


def _unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            shown = key if len(key) <= 80 else key[:77] + "..."
            raise ValueError(f"duplicate JSON object key: {shown!r}")
        result[key] = value
    return result


def _strict_json(data: bytes, field: str) -> Any:
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError(f"{field}: not valid UTF-8") from None
    try:
        return json.loads(
            text,
            parse_constant=_reject_json_constant,
            object_pairs_hook=_unique_json_object,
        )
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"{field}: invalid JSON at line {exc.lineno} column {exc.colno}"
        ) from None
    except (ValueError, RecursionError) as exc:
        raise ValueError(f"{field}: invalid JSON: {exc}") from None


def _reject_remote_schema_refs(node: Any) -> None:
    if isinstance(node, Mapping):
        for key, value in node.items():
            if key in ("$ref", "$dynamicRef"):
                if not isinstance(value, str) or not value.startswith("#"):
                    raise ValueError(
                        "JSON Schema external references are not allowed "
                        "(offline validation only)"
                    )
            elif key == "$schema":
                if (
                    not isinstance(value, str)
                    or value.rstrip("#") not in _ALLOWED_SCHEMA_URIS
                ):
                    raise ValueError(
                        "JSON Schema must declare Draft 2020-12 offline"
                    )
            _reject_remote_schema_refs(value)
    elif isinstance(node, list):
        for item in node:
            _reject_remote_schema_refs(item)


def _validate_offline_json_schema(
    instance: Any, schema: Any
) -> tuple[bool, dict[str, Any]]:
    _reject_remote_schema_refs(schema)
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        raise ValueError(f"invalid JSON Schema: {exc.message}") from None
    validator = Draft202012Validator(schema)
    try:
        errors = list(validator.iter_errors(instance))
    except Exception as exc:  # noqa: BLE001 - schema machinery failure is a rule failure
        raise ValueError(
            f"JSON Schema validation could not run: {type(exc).__name__}"
        ) from None
    if not errors:
        return True, {}
    errors.sort(
        key=lambda err: (
            err.json_path,
            str(err.validator or ""),
        )
    )
    first = errors[0]
    return False, {
        "error_path": first.json_path,
        "validator": first.validator,
    }


def _count_rows(relative_path: str, data: bytes) -> int:
    name = relative_path.rsplit("/", 1)[-1]
    extension = name.rsplit(".", 1)[1].lower() if "." in name else ""
    if extension == "json":
        instance = _strict_json(data, "row_count JSON")
        if isinstance(instance, list):
            return len(instance)
        if isinstance(instance, Mapping) and isinstance(instance.get("rows"), list):
            return len(instance["rows"])
        raise ValueError(
            "row_count JSON must be an array or an object with a 'rows' array"
        )
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("row_count requires UTF-8 text") from None
    if extension in {"jsonl", "ndjson"}:
        count = 0
        for index, line in enumerate(text.splitlines(), 1):
            if not line.strip():
                continue
            _strict_json(line.encode("utf-8"), f"row_count JSONL line {index}")
            count += 1
        return count
    if extension in {"csv", "tsv"}:
        delimiter = "," if extension == "csv" else "\t"
        reader = csv.reader(io.StringIO(text), delimiter=delimiter)
        count = 0
        try:
            for row in reader:
                if any(cell.strip() for cell in row):
                    count += 1
        except csv.Error as exc:
            raise ValueError(
                f"row_count CSV parse error: {type(exc).__name__}"
            ) from None
        return count
    return sum(1 for line in text.splitlines() if line.strip())


def _call_with_context(fn: Any, context: Mapping[str, Any]) -> Any:
    """Call a trusted callable with only named context it accepts."""

    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError):
        return fn(dict(context))
    params = list(signature.parameters.values())
    required = [
        param
        for param in params
        if param.kind
        not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
        and param.default is inspect.Parameter.empty
    ]
    args: list[Any] = []
    kwargs: dict[str, Any] = {}
    for param in params:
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
            continue
        if param.name in context:
            value = context[param.name]
        elif param.default is not inspect.Parameter.empty:
            continue
        elif len(required) == 1:
            value = dict(context)
        else:
            value = None
        if param.kind is inspect.Parameter.POSITIONAL_ONLY:
            args.append(value)
        else:
            kwargs[param.name] = value
    return fn(*args, **kwargs)


def _approval_lookup(
    mapping: Any, rule: Mapping[str, Any], task: Mapping[str, Any]
) -> Any:
    rule_id = str(rule.get("id"))
    task_id = str(task.get("id"))
    rule_type = str(rule.get("type"))
    if isinstance(mapping, Mapping):
        for key in (
            rule_id,
            f"{task_id}:{rule_id}",
            f"{task_id}/{rule_id}",
            rule_type,
        ):
            if key in mapping:
                return mapping[key]
        try:
            if (task_id, rule_id) in mapping:
                return mapping[(task_id, rule_id)]
        except TypeError:
            pass
        nested = mapping.get(task_id)
        if isinstance(nested, Mapping) and rule_id in nested:
            return nested[rule_id]
        return None
    if isinstance(mapping, (list, tuple)):
        for record in mapping:
            if (
                isinstance(record, Mapping)
                and record.get("task_id") in (None, task_id)
                and record.get("rule_id") == rule_id
            ):
                return record
    return None


class DeterministicVerifier:
    """Trusted deterministic verifier policy for ``LocalRuntime``.

    Parameters
    ----------
    trusted_commands:
        Operator-owned mapping keyed by ``command_id`` using the
        :func:`dart_core.plan.authorize_command` policy shape.  A plan's
        ``allowed_commands`` entry is never execution permission by itself.
        A policy entry may optionally include ``expect_exit_codes`` to approve
        nonzero exit codes (the trusted default is ``[0]``).  A rule's declared
        list must match that effective trusted policy; an omitted declaration
        inherits it.
    trusted_evidence_provider / review_provider / human_review_provider /
    agent_review_provider:
        Explicitly trusted evidence source for optional review clauses.  It may
        be a callable, an object with one of ``review``/``evaluate``/``provide``/
        ``approve``/``get_evidence``/``lookup``/``get``/``verify``, or a mapping
        keyed by rule id / ``task:rule`` / ``(task, rule)`` / type whose values
        are callables or approval records.  It is called with the current
        task/candidate/rule context; caller ``complete(evidence=...)`` is never
        consulted.
    approvals:
        Optional operator-owned approval mapping (same lookup keys) or list of
        records binding ``task_id``/``rule_id`` when those fields are present.
        Supplying this mapping is itself the explicit trust decision.
    max_file_bytes / max_command_timeout_seconds:
        Hard bounds applied before reading a file or launching a command.
    rule_set_version / verifier_version:
        Optional semantic versions frozen into task rows and Verification rows.
        Defaults are ``"1"`` for compatibility with the existing runtime.
    """

    rule_set_version = "1"
    verifier_version = "1"

    def __init__(
        self,
        trusted_commands: Mapping[str, Any] | None = None,
        *,
        trusted_evidence_provider: Any = None,
        review_provider: Any = None,
        human_review_provider: Any = None,
        agent_review_provider: Any = None,
        approvals: Any = None,
        max_file_bytes: int = _DEFAULT_MAX_FILE_BYTES,
        max_command_timeout_seconds: int = _DEFAULT_MAX_COMMAND_TIMEOUT_SECONDS,
        rule_set_version: str | None = None,
        verifier_version: str | None = None,
        **options: Any,
    ) -> None:
        command_alias = None
        for key in ("commands", "command_policy"):
            if key in options:
                if trusted_commands is not None or command_alias is not None:
                    raise TypeError("trusted_commands supplied more than once")
                command_alias = options.pop(key)
        for key in ("evidence_provider", "approval_provider"):
            if key in options:
                value = options.pop(key)
                if trusted_evidence_provider is not None:
                    raise TypeError(f"{key} supplied together with trusted_evidence_provider")
                trusted_evidence_provider = value
        for key in ("trusted_approvals",):
            if key in options:
                value = options.pop(key)
                if approvals is not None:
                    raise TypeError(f"{key} supplied together with approvals")
                approvals = value
        if options:
            raise TypeError(
                f"unknown DeterministicVerifier options: {sorted(options)}"
            )
        commands = trusted_commands if trusted_commands is not None else command_alias
        if commands is not None and not isinstance(commands, Mapping):
            raise ValueError("trusted_commands must be a mapping keyed by command_id")
        if isinstance(max_file_bytes, bool) or not isinstance(max_file_bytes, int):
            raise ValueError("max_file_bytes must be a positive integer")
        if max_file_bytes <= 0:
            raise ValueError("max_file_bytes must be a positive integer")
        if isinstance(max_command_timeout_seconds, bool) or not isinstance(
            max_command_timeout_seconds, int
        ):
            raise ValueError("max_command_timeout_seconds must be a positive integer")
        if max_command_timeout_seconds <= 0:
            raise ValueError("max_command_timeout_seconds must be a positive integer")
        self.trusted_commands: Mapping[str, Any] = (
            commands if commands is not None else {}
        )
        self.trusted_evidence_provider = trusted_evidence_provider
        self.review_provider = review_provider
        self.human_review_provider = human_review_provider
        self.agent_review_provider = agent_review_provider
        self.approvals = approvals
        self.max_file_bytes = max_file_bytes
        self.max_command_timeout_seconds = max_command_timeout_seconds
        if rule_set_version is not None:
            if not isinstance(rule_set_version, str) or not rule_set_version.strip():
                raise ValueError("rule_set_version must be a non-empty string")
            self.rule_set_version = rule_set_version
        if verifier_version is not None:
            if not isinstance(verifier_version, str) or not verifier_version.strip():
                raise ValueError("verifier_version must be a non-empty string")
            self.verifier_version = verifier_version

    # ------------------------------------------------------------------
    # Paths and review evidence
    # ------------------------------------------------------------------
    def _root(self, workspace: Any = None) -> Path:
        value = workspace if workspace is not None else getattr(self, "workspace", None)
        if value is None:
            raise ValueError("workspace is required for deterministic verification")
        try:
            return _canonical_workspace(Path(value))
        except (TypeError, ValueError, OSError) as exc:
            raise ValueError(f"workspace is not usable: {exc}") from None

    def _review_provider_for(self, rule_type: str) -> Any:
        if rule_type == "human_review":
            choices = (
                self.human_review_provider,
                self.review_provider,
                self.trusted_evidence_provider,
            )
        else:
            choices = (
                self.agent_review_provider,
                self.review_provider,
                self.trusted_evidence_provider,
            )
        for choice in choices:
            if choice is not None:
                return choice
        return None

    def _invoke_review_provider(
        self, provider: Any, rule: Mapping[str, Any], context: Mapping[str, Any]
    ) -> tuple[Any, str, bool]:
        rule_context = dict(context)
        rule_context["rule"] = copy.deepcopy(dict(rule))
        rule_context["rule_id"] = rule.get("id")
        rule_context["rule_type"] = rule.get("type")
        if isinstance(provider, Mapping):
            for name in (
                "review",
                "evaluate",
                "provide",
                "approve",
                "get_evidence",
                "lookup",
                "get",
                "verify",
            ):
                fn = provider.get(name)
                if callable(fn):
                    return _call_with_context(fn, rule_context), f"mapping.{name}", False
            record = _approval_lookup(provider, rule, context.get("task") or {})
            if record is None:
                return None, "trusted_mapping", True
            if callable(record):
                return (
                    _call_with_context(record, rule_context),
                    "trusted_mapping.rule",
                    False,
                )
            return record, "trusted_mapping.rule", True
        if callable(provider):
            return (
                _call_with_context(provider, rule_context),
                getattr(provider, "__qualname__", type(provider).__name__),
                False,
            )
        for name in (
            "review",
            "evaluate",
            "provide",
            "approve",
            "get_evidence",
            "lookup",
            "get",
            "verify",
        ):
            fn = getattr(provider, name, None)
            if callable(fn):
                return (
                    _call_with_context(fn, rule_context),
                    f"{type(provider).__qualname__}.{name}",
                    False,
                )
        raise ValueError("trusted evidence provider is not callable")

    @staticmethod
    def _review_failure(
        reason: str, detail: Mapping[str, Any] | None = None
    ) -> dict[str, Any]:
        return {
            "verdict": "failed",
            "evidence_refs": [],
            "reason": reason,
            "detail": copy.deepcopy(dict(detail or {})),
        }

    def _interpret_review_result(
        self,
        result: Any,
        rule: Mapping[str, Any],
        task: Mapping[str, Any],
        candidate: Mapping[str, Any],
        provider_name: str,
        *,
        static: bool,
    ) -> dict[str, Any]:
        kind = rule.get("type")
        if isinstance(result, bool):
            if not result:
                return self._review_failure(
                    "review_denied",
                    {"status": "denied", "provider": provider_name},
                )
            record: dict[str, Any] = {"approved": True}
        elif isinstance(result, Mapping):
            record = copy.deepcopy(dict(result))
            try:
                _canonical_json(record)
            except (TypeError, ValueError):
                return self._review_failure(
                    "review_record_not_json",
                    {"status": "invalid", "provider": provider_name},
                )
            if "approved" in record:
                raw_approved = record.get("approved")
                approved = raw_approved is True or (
                    isinstance(raw_approved, str)
                    and raw_approved.strip().lower()
                    in {"approved", "passed", "pass", "ok"}
                )
            elif "passed" in record:
                approved = record.get("passed") is True
            else:
                raw_verdict = record.get("verdict", record.get("status"))
                approved = raw_verdict is True or (
                    isinstance(raw_verdict, str)
                    and raw_verdict.strip().lower()
                    in {"passed", "pass", "approved", "ok"}
                )
            if not approved:
                status = str(
                    record.get("status", record.get("verdict", "not_approved"))
                ).lower()
                reason = (
                    "pending_review"
                    if status in {"pending", "waiting"}
                    else (
                        "blocked_review"
                        if status in {"blocked", "denied", "rejected"}
                        else "review_not_approved"
                    )
                )
                return self._review_failure(
                    reason,
                    {
                        "status": status,
                        "provider": provider_name,
                        "static": static,
                    },
                )
        else:
            return self._review_failure(
                "review_result_must_be_object",
                {"status": "invalid", "provider": provider_name},
            )

        expected_bindings = {
            "task_id": task.get("id"),
            "rule_id": rule.get("id"),
            "candidate_id": candidate.get("id"),
            "candidate_generation": candidate.get("candidate_generation"),
            "spec_digest": task.get("spec_digest"),
            "artifacts_digest": candidate.get("artifacts_digest"),
            "plan_version": task.get("plan_version"),
        }
        mismatched = sorted(
            key
            for key, value in expected_bindings.items()
            if key in record and record.get(key) != value
        )
        if mismatched:
            return self._review_failure(
                "review_binding_mismatch",
                {
                    "status": "invalid",
                    "provider": provider_name,
                    "mismatched_fields": mismatched,
                },
            )

        evidence_id = (
            record.get("approval_id")
            or record.get("evidence_id")
            or record.get("id")
        )
        approver = (
            record.get("approver")
            or record.get("reviewer")
            or record.get("operator")
        )
        record_sha = hashlib.sha256(
            _canonical_json(record).encode("utf-8")
        ).hexdigest()
        ref = {
            "kind": kind,
            "rule_id": rule.get("id"),
            "task_id": task.get("id"),
            "candidate_id": candidate.get("id"),
            "candidate_generation": candidate.get("candidate_generation"),
            "evidence_id": evidence_id,
            "approver": approver,
            "provider": provider_name,
            "record_sha256": record_sha,
        }
        refs: list[Any] = []
        for ref_key in ("evidence_refs", "evidence"):
            if isinstance(record.get(ref_key), list):
                refs.extend(copy.deepcopy(record[ref_key]))
        refs.append(ref)
        detail = {
            "status": "approved",
            "provider": provider_name,
            "evidence_id": evidence_id,
            "approver": approver,
            "record_sha256": record_sha,
            "binding_checked": sorted(
                key for key in expected_bindings if key in record
            ),
            "static": static,
        }
        return {"verdict": "passed", "evidence_refs": refs, "detail": detail}

    def _evaluate_review(
        self,
        rule: Mapping[str, Any],
        *,
        task: Mapping[str, Any],
        candidate: Mapping[str, Any],
        artifacts: list[Any],
        upstream: list[Any],
        plan: Mapping[str, Any] | None,
        workspace: Any,
        now: Any,
        spec: Mapping[str, Any],
        verification: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        task_copy = copy.deepcopy(dict(task))
        candidate_copy = copy.deepcopy(dict(candidate))
        context: dict[str, Any] = {
            "task": task_copy,
            "task_id": task_copy.get("id"),
            "spec": copy.deepcopy(dict(spec)),
            "candidate": candidate_copy,
            "candidate_id": candidate_copy.get("id"),
            "candidate_generation": candidate_copy.get("candidate_generation"),
            "spec_digest": task_copy.get("spec_digest"),
            "artifacts_digest": candidate_copy.get("artifacts_digest"),
            "plan_version": task_copy.get("plan_version"),
            "artifacts": copy.deepcopy(artifacts),
            "upstream": copy.deepcopy(upstream),
            "plan": copy.deepcopy(dict(plan)) if isinstance(plan, Mapping) else None,
            "workspace": workspace if workspace is not None else getattr(self, "workspace", None),
            "now": now,
            "evidence": {},
            "verification": copy.deepcopy(dict(verification))
            if isinstance(verification, Mapping)
            else None,
            "rule_set_version": task.get("rule_set_version"),
            "verifier_version": task.get("verifier_version"),
        }
        provider = self._review_provider_for(str(rule.get("type")))
        result: Any = None
        provider_name = "none"
        static = False
        if provider is not None:
            try:
                result, provider_name, static = self._invoke_review_provider(
                    provider, rule, context
                )
            except Exception as exc:  # noqa: BLE001 - trusted provider failure fails closed
                return self._review_failure(
                    f"review_provider_error: {type(exc).__name__}: {exc}",
                    {"status": "error", "provider": type(provider).__name__},
                )
        if result is None and self.approvals is not None:
            record = _approval_lookup(self.approvals, rule, task)
            if record is not None:
                if callable(record):
                    try:
                        rule_context = dict(context)
                        rule_context["rule"] = copy.deepcopy(dict(rule))
                        rule_context["rule_id"] = rule.get("id")
                        rule_context["rule_type"] = rule.get("type")
                        result = _call_with_context(record, rule_context)
                    except Exception as exc:  # noqa: BLE001
                        return self._review_failure(
                            f"review_provider_error: {type(exc).__name__}: {exc}",
                            {"status": "error", "provider": "approvals"},
                        )
                    provider_name = "approvals"
                    static = False
                else:
                    result = record
                    provider_name = "approvals"
                    static = True
        if result is None:
            return self._review_failure(
                "pending_review",
                {"status": "pending", "provider": provider_name},
            )
        return self._interpret_review_result(
            result,
            rule,
            task,
            candidate,
            provider_name,
            static=static,
        )

    # ------------------------------------------------------------------
    # Deterministic rules
    # ------------------------------------------------------------------
    def _command_exit_codes(
        self, command_id: Any, rule: Mapping[str, Any]
    ) -> tuple[list[int] | None, str | None]:
        declared = rule.get("expect_exit_codes")
        if declared is not None:
            if (
                not isinstance(declared, list)
                or not declared
                or any(
                    isinstance(code, bool) or not isinstance(code, int)
                    for code in declared
                )
            ):
                return None, "expect_exit_codes_invalid"
        policy_entry = (
            self.trusted_commands.get(command_id)
            if isinstance(self.trusted_commands, Mapping)
            else None
        )
        if isinstance(policy_entry, Mapping) and "expect_exit_codes" in policy_entry:
            policy_codes = policy_entry.get("expect_exit_codes")
            if (
                not isinstance(policy_codes, list)
                or not policy_codes
                or any(
                    isinstance(code, bool) or not isinstance(code, int)
                    for code in policy_codes
                )
            ):
                return None, "exit_policy_mismatch"
            expected = [int(code) for code in policy_codes]
        else:
            expected = [0]
        if declared is not None and sorted(int(code) for code in declared) != sorted(
            expected
        ):
            return None, "exit_policy_mismatch"
        return expected, None

    def _evaluate_command(
        self,
        rule: Mapping[str, Any],
        *,
        plan: Mapping[str, Any] | None,
        root: Path,
    ) -> dict[str, Any]:
        command_id = rule.get("command_id")
        plan_doc = (
            plan.get("plan")
            if isinstance(plan, Mapping) and isinstance(plan.get("plan"), Mapping)
            else None
        )
        if plan_doc is None:
            return self._rule_failure(
                "command_plan_unavailable",
                {"command_id": command_id, "executed": False},
            )
        if not isinstance(command_id, str):
            return self._rule_failure(
                "command_id_invalid",
                {"executed": False},
            )
        try:
            authorized = authorize_command(
                plan_doc, command_id, root, self.trusted_commands
            )
        except ValueError as exc:
            return self._rule_failure(
                f"command_unauthorized: {exc}",
                {"command_id": command_id, "executed": False},
            )
        timeout = authorized.get("timeout_seconds")
        if timeout is None:
            return self._rule_failure(
                "command_timeout_required",
                {"command_id": command_id, "executed": False},
            )
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            return self._rule_failure(
                "command_timeout_invalid",
                {"command_id": command_id, "executed": False},
            )
        if timeout > self.max_command_timeout_seconds:
            return self._rule_failure(
                "command_timeout_exceeds_verifier_limit",
                {
                    "command_id": command_id,
                    "executed": False,
                    "timeout_seconds": timeout,
                },
            )
        expected, exit_policy_error = self._command_exit_codes(command_id, rule)
        if exit_policy_error is not None or expected is None:
            return self._rule_failure(
                exit_policy_error or "exit_policy_mismatch",
                {"command_id": command_id, "executed": False},
            )
        authorization = {
            key: authorized.get(key)
            for key in (
                "command_id",
                "executable",
                "argv",
                "cwd",
                "sha256",
                "timeout_seconds",
            )
        }
        base_detail: dict[str, Any] = {
            "command_id": command_id,
            "authorization": authorization,
            "expected_exit_codes": expected,
            "executed": False,
            "exit_code": None,
            "timed_out": False,
        }
        if _is_batch_executable(authorized.get("executable")):
            return self._rule_failure(
                "command_batch_executable_not_allowed",
                base_detail,
            )
        try:
            completed = subprocess.run(
                list(authorized["argv"]),
                executable=authorized["executable"],
                cwd=authorized["cwd"],
                timeout=float(timeout),
                shell=False,
                check=False,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
            )
        except subprocess.TimeoutExpired:
            base_detail.update({"executed": True, "timed_out": True})
            return self._rule_failure("command_timeout", base_detail)
        except OSError as exc:
            return self._rule_failure(
                f"command_execution_error: {type(exc).__name__}",
                base_detail,
            )
        exit_code = int(completed.returncode)
        base_detail.update({"executed": True, "exit_code": exit_code})
        if exit_code in expected:
            return {
                "verdict": "passed",
                "detail": base_detail,
                "evidence_refs": [],
                "reason": None,
            }
        return self._rule_failure(
            f"unexpected_exit_code: {exit_code}", base_detail
        )

    @staticmethod
    def _rule_failure(
        reason: str,
        detail: Mapping[str, Any] | None = None,
        evidence_refs: list[Any] | None = None,
    ) -> dict[str, Any]:
        return {
            "verdict": "failed",
            "reason": reason,
            "detail": copy.deepcopy(dict(detail or {})),
            "evidence_refs": copy.deepcopy(list(evidence_refs or [])),
        }

    def _evaluate_rule(
        self,
        rule: Mapping[str, Any],
        *,
        task: Mapping[str, Any],
        task_spec: Mapping[str, Any],
        candidate: Mapping[str, Any],
        artifacts: list[Any],
        upstream: list[Any],
        upstream_by_task: Mapping[str, Mapping[str, Any]],
        plan: Mapping[str, Any] | None,
        workspace: Any,
        now: Any,
        root: Path,
        record_ref: Any,
    ) -> dict[str, Any]:
        rid = rule.get("id")
        rtype = rule.get("type")
        if not isinstance(rid, str) or not rid or not isinstance(rtype, str):
            return self._rule_failure("rule_identifier_invalid")
        try:
            if rtype == "file_exists":
                relative = rule.get("path")
                rel, data, digest = _read_regular_file(
                    root, relative, f"rule {rid} path", self.max_file_bytes
                )
                ref = _artifact_ref(rel, digest, len(data))
                record_ref(ref)
                return {
                    "verdict": "passed",
                    "reason": None,
                    "evidence_refs": [ref],
                    "detail": {
                        "path": rel,
                        "exists": True,
                        "regular_file": True,
                        "sha256": digest,
                        "size": len(data),
                    },
                }
            if rtype == "file_hash":
                relative = rule.get("path")
                expected = rule.get("sha256")
                if not isinstance(expected, str) or _SHA256_RE.fullmatch(expected) is None:
                    return self._rule_failure(
                        "file_hash_expectation_invalid",
                        {"path": relative},
                    )
                rel, data, digest = _read_regular_file(
                    root, relative, f"rule {rid} path", self.max_file_bytes
                )
                ref = _artifact_ref(rel, digest, len(data))
                record_ref(ref)
                detail = {
                    "path": rel,
                    "sha256": digest,
                    "expected_sha256": expected,
                    "size": len(data),
                }
                if digest != expected:
                    return self._rule_failure(
                        "file_hash_mismatch", detail, [ref]
                    )
                return {
                    "verdict": "passed",
                    "reason": None,
                    "evidence_refs": [ref],
                    "detail": detail,
                }
            if rtype == "json_schema":
                instance_rel = rule.get("path")
                schema_rel = rule.get("schema")
                rel, data, digest = _read_regular_file(
                    root, instance_rel, f"rule {rid} path", self.max_file_bytes
                )
                instance_ref = _artifact_ref(rel, digest, len(data))
                record_ref(instance_ref)
                schema_rel_resolved, schema_data, schema_digest = _read_regular_file(
                    root, schema_rel, f"rule {rid} schema", self.max_file_bytes
                )
                schema_ref = _artifact_ref(
                    schema_rel_resolved, schema_digest, len(schema_data)
                )
                record_ref(schema_ref)
                detail: dict[str, Any] = {
                    "path": rel,
                    "schema_path": schema_rel_resolved,
                    "instance_sha256": digest,
                    "schema_sha256": schema_digest,
                    "valid": False,
                }
                try:
                    instance = _strict_json(data, f"rule {rid} data")
                    schema = _strict_json(schema_data, f"rule {rid} schema")
                    if not isinstance(schema, (Mapping, bool)):
                        raise ValueError("JSON Schema must be an object or boolean")
                    valid, error_info = _validate_offline_json_schema(instance, schema)
                    detail.update(error_info)
                    detail["valid"] = valid
                except ValueError as exc:
                    return self._rule_failure(
                        str(exc), detail, [instance_ref, schema_ref]
                    )
                if not valid:
                    return self._rule_failure(
                        "json_schema_validation_failed",
                        detail,
                        [instance_ref, schema_ref],
                    )
                return {
                    "verdict": "passed",
                    "reason": None,
                    "evidence_refs": [instance_ref, schema_ref],
                    "detail": detail,
                }
            if rtype == "row_count":
                relative = rule.get("path")
                rel, data, digest = _read_regular_file(
                    root, relative, f"rule {rid} path", self.max_file_bytes
                )
                ref = _artifact_ref(rel, digest, len(data))
                record_ref(ref)
                rows = _count_rows(rel, data)
                equals = rule.get("equals")
                min_rows = rule.get("min_rows")
                max_rows = rule.get("max_rows")
                if (
                    equals is None
                    and min_rows is None
                    and max_rows is None
                ):
                    return self._rule_failure(
                        "row_count_expectation_missing",
                        {"path": rel, "rows": rows},
                        [ref],
                    )
                detail = {
                    "path": rel,
                    "sha256": digest,
                    "size": len(data),
                    "rows": rows,
                    "equals": equals,
                    "min_rows": min_rows,
                    "max_rows": max_rows,
                }
                ok = True
                if equals is not None and rows != equals:
                    ok = False
                if min_rows is not None and rows < min_rows:
                    ok = False
                if max_rows is not None and rows > max_rows:
                    ok = False
                if not ok:
                    return self._rule_failure(
                        "row_count_mismatch", detail, [ref]
                    )
                return {
                    "verdict": "passed",
                    "reason": None,
                    "evidence_refs": [ref],
                    "detail": detail,
                }
            if rtype == "dependency_check":
                dep_id = rule.get("task_id")
                entry = upstream_by_task.get(str(dep_id))
                if entry is None:
                    return self._rule_failure(
                        "upstream_verification_unavailable",
                        {"task_id": dep_id},
                    )
                refs = copy.deepcopy(entry.get("artifact_refs") or [])
                detail = {
                    "task_id": dep_id,
                    "verification_id": entry.get("upstream_verification_id"),
                    "artifact_count": len(refs),
                    "artifact_hashes": sorted(
                        str(ref.get("sha256"))
                        for ref in refs
                        if isinstance(ref, Mapping)
                    ),
                }
                return {
                    "verdict": "passed",
                    "reason": None,
                    "evidence_refs": refs,
                    "detail": detail,
                }
            if rtype == "command_check":
                return self._evaluate_command(rule, plan=plan, root=root)
            if rtype in {"human_review", "agent_review"}:
                review = self._evaluate_review(
                    rule,
                    task=task,
                    candidate=candidate,
                    artifacts=artifacts,
                    upstream=upstream,
                    plan=plan,
                    workspace=os.fspath(root),
                    now=now,
                    spec=task_spec,
                )
                if review["verdict"] == "passed":
                    return {
                        "verdict": "passed",
                        "reason": None,
                        "evidence_refs": review.get("evidence_refs", []),
                        "detail": review.get("detail", {}),
                    }
                return self._rule_failure(
                    str(review.get("reason") or "review_not_approved"),
                    review.get("detail", {}),
                    review.get("evidence_refs", []),
                )
            return self._rule_failure(
                f"unsupported_rule_type: {rtype}", {"rule_id": rid}
            )
        except ValueError as exc:
            return self._rule_failure(str(exc), {"rule_id": rid, "type": rtype})
        except Exception as exc:  # noqa: BLE001 - every file/rule error is a failed check
            return self._rule_failure(
                f"rule_error: {type(exc).__name__}: {exc}",
                {"rule_id": rid, "type": rtype},
            )

    # ------------------------------------------------------------------
    # Verification and artifact checks
    # ------------------------------------------------------------------
    def verify(
        self,
        task: Mapping[str, Any] | None = None,
        candidate: Mapping[str, Any] | None = None,
        evidence: Mapping[str, Any] | None = None,
        attempt: Mapping[str, Any] | None = None,
        origin_attempt: Mapping[str, Any] | None = None,
        artifacts: Any = None,
        rules: Any = None,
        upstream: Any = None,
        plan: Mapping[str, Any] | None = None,
        spec: Mapping[str, Any] | None = None,
        workspace: Any = None,
        now: Any = None,
        **context: Any,
    ) -> dict[str, Any]:
        """Compute the deterministic verdict for the runtime's bound context.

        ``evidence`` is accepted for interface compatibility only and is never
        used as a verdict source.
        """

        task_data: Mapping[str, Any] = task if isinstance(task, Mapping) else {}
        task_copy = copy.deepcopy(dict(task_data))
        spec_data: Mapping[str, Any] = (
            spec
            if isinstance(spec, Mapping)
            else task_data.get("spec", {})
            if isinstance(task_data.get("spec"), Mapping)
            else {}
        )
        spec_copy = copy.deepcopy(dict(spec_data))
        candidate_data: Mapping[str, Any] = (
            candidate if isinstance(candidate, Mapping) else {}
        )
        candidate_copy = copy.deepcopy(dict(candidate_data))
        upstream_list: list[Any] = upstream if isinstance(upstream, list) else []
        rule_list: list[Any] = (
            copy.deepcopy(list(rules))
            if isinstance(rules, list)
            else copy.deepcopy(list(spec_data.get("acceptance", [])))
        )
        artifact_list: Any = artifacts if artifacts is not None else candidate_data.get("artifacts", [])
        if not isinstance(artifact_list, list):
            artifact_list = []
        try:
            root = self._root(workspace if workspace is not None else context.get("workspace"))
        except ValueError as exc:
            rows = [
                {
                    "rule_id": rule.get("id"),
                    "type": rule.get("type"),
                    "verdict": "failed",
                    "evidence_refs": [],
                    "reason": str(exc),
                    "detail": {},
                }
                for rule in rule_list
                if isinstance(rule, Mapping)
            ]
            return {
                "verdict": "failed",
                "passed": False,
                "rule_results": rows,
                "rules": rows,
                "artifact_results": [],
                "upstream_results": [],
                "evidence_inputs": [],
                "failures": [str(exc)],
                "verifier_kind": "deterministic",
                "verifier": "dart_core.verifier.DeterministicVerifier",
                "rule_set_version": self.rule_set_version,
                "verifier_version": self.verifier_version,
            }

        evidence_inputs: dict[tuple[str, str], dict[str, Any]] = {}

        def record_ref(ref: Any) -> None:
            if isinstance(ref, Mapping):
                path = ref.get("path")
                digest = ref.get("sha256")
                if isinstance(path, str) and isinstance(digest, str):
                    evidence_inputs[(path, digest)] = copy.deepcopy(dict(ref))

        failures: list[str] = []
        artifact_results: list[dict[str, Any]] = []
        artifact_ok = True
        for index, artifact in enumerate(artifact_list):
            entry: dict[str, Any] = {
                "index": index,
                "id": artifact.get("id") if isinstance(artifact, Mapping) else None,
                "path": artifact.get("path") if isinstance(artifact, Mapping) else None,
                "expected_sha256": artifact.get("sha256") if isinstance(artifact, Mapping) else None,
                "verdict": "failed",
            }
            try:
                if not isinstance(artifact, Mapping):
                    raise ValueError(f"artifact[{index}] must be an object")
                relative = artifact.get("path")
                expected = artifact.get("sha256")
                if (
                    not isinstance(expected, str)
                    or _SHA256_RE.fullmatch(expected) is None
                ):
                    raise ValueError(
                        f"artifact[{index}] sha256 must be 64 lowercase hex characters"
                    )
                rel, data, digest = _read_regular_file(
                    root, relative, f"artifact[{index}]", self.max_file_bytes
                )
                if digest != expected:
                    raise ValueError(
                        f"artifact[{index}] content digest does not match its immutable reference"
                    )
                ref = _artifact_ref(rel, digest, len(data))
                record_ref(ref)
                entry.update(
                    {
                        "verdict": "passed",
                        "path": rel,
                        "actual_sha256": digest,
                        "size": len(data),
                        "basename": ref["basename"],
                        "relative_path": rel,
                    }
                )
            except Exception as exc:  # noqa: BLE001 - failed artifact check is evidence
                entry["reason"] = str(exc)
                failures.append(f"artifact[{index}]: {entry['reason']}")
                artifact_ok = False
            artifact_results.append(entry)

        upstream_results: list[dict[str, Any]] = []
        upstream_by_task: dict[str, dict[str, Any]] = {}
        upstream_ok = True
        for index, item in enumerate(upstream_list):
            entry = {
                "index": index,
                "task_id": item.get("task_id") if isinstance(item, Mapping) else None,
                "verification_id": item.get("verification_id") if isinstance(item, Mapping) else None,
                "verdict": "failed",
                "artifact_results": [],
            }
            try:
                if not isinstance(item, Mapping):
                    raise ValueError(f"upstream[{index}] must be an object")
                dep_id = item.get("task_id")
                verification_id = item.get("verification_id")
                if not isinstance(dep_id, str) or not dep_id:
                    raise ValueError(f"upstream[{index}] task_id is missing")
                if not isinstance(verification_id, str) or not verification_id:
                    raise ValueError(f"upstream[{index}] verification_id is missing")
                refs = item.get("artifact_refs", [])
                if refs is None:
                    refs = []
                if not isinstance(refs, list):
                    raise ValueError(f"upstream[{index}] artifact_refs must be a list")
                checked_refs: list[dict[str, Any]] = []
                for ref_index, ref in enumerate(refs):
                    if not isinstance(ref, Mapping):
                        raise ValueError(
                            f"upstream[{index}] artifact_refs[{ref_index}] must be an object"
                        )
                    relative = ref.get("path")
                    expected = ref.get("sha256")
                    if (
                        not isinstance(expected, str)
                        or _SHA256_RE.fullmatch(expected) is None
                    ):
                        raise ValueError(
                            f"upstream[{index}] artifact_refs[{ref_index}] sha256 is invalid"
                        )
                    rel, data, digest = _read_regular_file(
                        root,
                        relative,
                        f"upstream[{index}] artifact_refs[{ref_index}]",
                        self.max_file_bytes,
                    )
                    if digest != expected:
                        raise ValueError(
                            f"upstream[{index}] artifact {rel!r} content digest changed"
                        )
                    actual_ref = _artifact_ref(rel, digest, len(data))
                    record_ref(actual_ref)
                    checked_refs.append(actual_ref)
                entry["artifact_results"] = checked_refs
                entry["verdict"] = "passed"
                upstream_by_task[dep_id] = {
                    **copy.deepcopy(dict(item)),
                    "upstream_verification_id": verification_id,
                }
            except Exception as exc:  # noqa: BLE001
                entry["reason"] = str(exc)
                failures.append(f"upstream[{index}]: {entry['reason']}")
                upstream_ok = False
            upstream_results.append(entry)

        rule_results: list[dict[str, Any]] = []
        for rule in rule_list:
            if not isinstance(rule, Mapping):
                rule_results.append(
                    {
                        "rule_id": None,
                        "type": None,
                        "verdict": "failed",
                        "evidence_refs": [],
                        "reason": "rule_must_be_an_object",
                        "detail": {},
                    }
                )
                failures.append("rule must be an object")
                continue
            evaluation = self._evaluate_rule(
                rule,
                task=task_copy,
                task_spec=spec_copy,
                candidate=candidate_copy,
                artifacts=artifact_list,
                upstream=upstream_list,
                upstream_by_task=upstream_by_task,
                plan=plan if isinstance(plan, Mapping) else None,
                workspace=os.fspath(root),
                now=now,
                root=root,
                record_ref=record_ref,
            )
            row: dict[str, Any] = {
                "rule_id": rule.get("id"),
                "type": rule.get("type"),
                "verdict": evaluation["verdict"],
                "evidence_refs": copy.deepcopy(evaluation.get("evidence_refs", [])),
            }
            if evaluation.get("detail") is not None:
                row["detail"] = copy.deepcopy(evaluation["detail"])
            if evaluation.get("reason"):
                row["reason"] = str(evaluation["reason"])
                failures.append(
                    f"rule {rule.get('id')!r}: {evaluation['reason']}"
                )
            if evaluation["verdict"] != "passed" and not evaluation.get("reason"):
                failures.append(f"rule {rule.get('id')!r}: failed")
            rule_results.append(row)

        # Commands run after the immutable references are read; re-check that
        # no check command mutated a candidate artifact before the verdict is
        # issued.
        post_failures: list[str] = []
        for index, artifact in enumerate(artifact_list):
            if not isinstance(artifact, Mapping):
                continue
            relative = artifact.get("path")
            expected = artifact.get("sha256")
            if not isinstance(relative, str) or not isinstance(expected, str):
                continue
            try:
                _, data, digest = _read_regular_file(
                    root, relative, f"post-check artifact[{index}]", self.max_file_bytes
                )
                if digest != expected:
                    raise ValueError(
                        f"artifact[{index}] changed while verification was running"
                    )
            except Exception as exc:  # noqa: BLE001
                message = f"post-check artifact[{index}]: {exc}"
                post_failures.append(message)
                failures.append(message)

        all_rules_passed = bool(rule_list) and all(
            row["verdict"] == "passed" for row in rule_results
        )
        passed = (
            all_rules_passed
            and artifact_ok
            and upstream_ok
            and not post_failures
        )
        return {
            "verdict": "passed" if passed else "failed",
            "passed": passed,
            "rule_results": rule_results,
            "rules": rule_results,
            "artifact_results": artifact_results,
            "upstream_results": upstream_results,
            "evidence_inputs": sorted(
                evidence_inputs.values(),
                key=lambda ref: (str(ref.get("path")), str(ref.get("sha256"))),
            ),
            "failures": failures,
            "verifier_kind": "deterministic",
            "verifier": "dart_core.verifier.DeterministicVerifier",
            "rule_set_version": self.rule_set_version,
            "verifier_version": self.verifier_version,
        }

    def check_candidate_artifacts(
        self,
        artifacts: Any = None,
        workspace: Any = None,
        **context: Any,
    ) -> dict[str, Any]:
        """Re-check candidate artifact refs against actual file content.

        Used by the runtime before new work is scheduled.  It never launches
        commands and never mutates state.
        """

        if workspace is None:
            workspace = context.get("workspace")
        try:
            root = self._root(workspace)
        except ValueError as exc:
            return {
                "ok": False,
                "failures": [str(exc)],
                "checked": [],
                "evidence_inputs": [],
            }
        if not isinstance(artifacts, list):
            return {
                "ok": False,
                "failures": ["artifacts must be a list"],
                "checked": [],
                "evidence_inputs": [],
            }
        failures: list[str] = []
        checked: list[dict[str, Any]] = []
        evidence_inputs: dict[tuple[str, str], dict[str, Any]] = {}
        for index, artifact in enumerate(artifacts):
            if not isinstance(artifact, Mapping):
                failures.append(f"artifact[{index}] must be an object")
                continue
            relative = artifact.get("path")
            expected = artifact.get("sha256")
            try:
                if (
                    not isinstance(expected, str)
                    or _SHA256_RE.fullmatch(expected) is None
                ):
                    raise ValueError(
                        "sha256 must be 64 lowercase hexadecimal characters"
                    )
                rel, data, digest = _read_regular_file(
                    root, relative, f"artifact[{index}]", self.max_file_bytes
                )
                if digest != expected:
                    raise ValueError(
                        f"actual sha256 {digest} does not match immutable ref {expected}"
                    )
                ref = _artifact_ref(rel, digest, len(data))
                checked.append(ref)
                evidence_inputs[(rel, digest)] = ref
            except ValueError as exc:
                failures.append(f"artifact[{index}] {relative!r}: {exc}")
        checked.sort(key=lambda ref: (str(ref.get("path")), str(ref.get("sha256"))))
        return {
            "ok": not failures,
            "failures": failures,
            "checked": checked,
            "evidence_inputs": sorted(
                evidence_inputs.values(),
                key=lambda ref: (str(ref.get("path")), str(ref.get("sha256"))),
            ),
        }

    def revalidate_evidence(
        self,
        verification: Mapping[str, Any] | None = None,
        task: Mapping[str, Any] | None = None,
        candidate: Mapping[str, Any] | None = None,
        spec: Mapping[str, Any] | None = None,
        artifacts: Any = None,
        upstream: Any = None,
        rules: Any = None,
        plan: Mapping[str, Any] | None = None,
        workspace: Any = None,
        now: Any = None,
        **context: Any,
    ) -> dict[str, Any]:
        """Re-check a previously issued Verification without running commands.

        Actual candidate/upstream artifact hashes, every recorded
        ``evidence_inputs`` file (including schema files), and recorded command
        authorizations are re-checked.  Optional review clauses are re-queried
        from the trusted provider/approval mapping.  A missing/changed input or
        a withdrawn trusted authorization fails the revalidation with
        auditable rule outcomes and changed-evidence details.
        """

        verification_data: Mapping[str, Any] = (
            verification if isinstance(verification, Mapping) else {}
        )
        task_data: Mapping[str, Any] = task if isinstance(task, Mapping) else {}
        candidate_data: Mapping[str, Any] = (
            candidate if isinstance(candidate, Mapping) else {}
        )
        spec_data: Mapping[str, Any] = (
            spec
            if isinstance(spec, Mapping)
            else task_data.get("spec", {})
            if isinstance(task_data.get("spec"), Mapping)
            else {}
        )
        upstream_list: list[Any] = upstream if isinstance(upstream, list) else []
        current_by_task = {
            str(item.get("task_id")): item
            for item in upstream_list
            if isinstance(item, Mapping) and item.get("task_id") is not None
        }
        current_rules: list[Any] = (
            copy.deepcopy(list(rules))
            if isinstance(rules, list)
            else copy.deepcopy(list(spec_data.get("acceptance", [])))
        )
        failures: list[str] = []
        changed: list[dict[str, Any]] = []
        evidence_inputs: dict[tuple[str, str], dict[str, Any]] = {}
        try:
            root = self._root(
                workspace if workspace is not None else context.get("workspace")
            )
        except ValueError as exc:
            rows = [
                {
                    "rule_id": rule.get("id"),
                    "type": rule.get("type"),
                    "verdict": "failed",
                    "evidence_refs": [],
                    "reason": str(exc),
                }
                for rule in current_rules
                if isinstance(rule, Mapping)
            ]
            return {
                "verdict": "failed",
                "passed": False,
                "rule_results": rows,
                "rules": rows,
                "evidence_inputs": [],
                "failures": [str(exc)],
                "changed_evidence": [],
                "verifier_kind": "deterministic",
                "rule_set_version": self.rule_set_version,
                "verifier_version": self.verifier_version,
            }

        def record_ref(ref: Mapping[str, Any]) -> None:
            path = ref.get("path")
            digest = ref.get("sha256")
            if isinstance(path, str) and isinstance(digest, str):
                evidence_inputs[(path, digest)] = copy.deepcopy(dict(ref))

        def check_file_ref(ref: Any, field: str) -> dict[str, Any]:
            if not isinstance(ref, Mapping):
                raise ValueError(f"{field}: evidence reference must be an object")
            relative = ref.get("path")
            expected = ref.get("sha256") or ref.get("digest") or ref.get("content_sha256")
            if not isinstance(relative, str) or not relative:
                raise ValueError(f"{field}: evidence path is missing")
            if not isinstance(expected, str) or _SHA256_RE.fullmatch(expected) is None:
                raise ValueError(f"{field}: evidence sha256 is invalid")
            try:
                rel, data, digest = _read_regular_file(
                    root, relative, field, self.max_file_bytes
                )
            except ValueError as exc:
                changed.append(
                    {
                        "path": relative,
                        "expected_sha256": expected,
                        "actual_sha256": None,
                        "error": str(exc),
                    }
                )
                raise
            if digest != expected:
                changed.append(
                    {
                        "path": rel,
                        "expected_sha256": expected,
                        "actual_sha256": digest,
                    }
                )
                raise ValueError(f"{field}: content changed for {rel!r}")
            actual_ref = _artifact_ref(rel, digest, len(data))
            record_ref(actual_ref)
            return actual_ref

        recorded_artifacts = (
            verification_data.get("artifact_refs")
            or verification_data.get("artifacts")
            or []
        )
        if not isinstance(recorded_artifacts, list):
            failures.append("verification artifact_refs is not a list")
            recorded_artifacts = []
        current_artifacts = candidate_data.get("artifacts")
        if isinstance(current_artifacts, list) and current_artifacts != recorded_artifacts:
            failures.append(
                "candidate artifact references no longer match the verification binding"
            )
        for index, ref in enumerate(recorded_artifacts):
            try:
                check_file_ref(ref, f"candidate artifact[{index}]")
            except ValueError as exc:
                failures.append(str(exc))

        recorded_inputs = verification_data.get("evidence_inputs")
        if not isinstance(recorded_inputs, list):
            failures.append(
                "verification has no recorded evidence_inputs for currentness checking"
            )
        else:
            for index, ref in enumerate(recorded_inputs):
                try:
                    check_file_ref(ref, f"evidence input[{index}]")
                except ValueError as exc:
                    failures.append(str(exc))

        recorded_upstream = verification_data.get("upstream") or []
        if not isinstance(recorded_upstream, list):
            recorded_upstream = []
        for index, recorded in enumerate(recorded_upstream):
            if not isinstance(recorded, Mapping):
                failures.append(f"recorded upstream[{index}] is not an object")
                continue
            dep_id = recorded.get("task_id")
            current = current_by_task.get(str(dep_id))
            if (
                current is None
                or current.get("verification_id") != recorded.get("verification_id")
            ):
                failures.append(
                    f"upstream task {dep_id!r} verification is no longer current"
                )
                continue
            if copy.deepcopy(current.get("artifact_refs") or []) != copy.deepcopy(
                recorded.get("artifact_refs") or []
            ):
                failures.append(
                    f"upstream task {dep_id!r} artifact references changed"
                )
                continue
            for ref in recorded.get("artifact_refs") or []:
                try:
                    check_file_ref(ref, f"upstream {dep_id!r} artifact")
                except ValueError as exc:
                    failures.append(str(exc))

        recorded_rows = (
            verification_data.get("rule_results")
            or verification_data.get("rules")
            or []
        )
        row_by_id: dict[str, Mapping[str, Any]] = {}
        if isinstance(recorded_rows, list):
            for row in recorded_rows:
                if isinstance(row, Mapping) and isinstance(row.get("rule_id"), str):
                    row_by_id[row["rule_id"]] = row

        new_rows: list[dict[str, Any]] = []
        plan_doc = (
            plan.get("plan")
            if isinstance(plan, Mapping) and isinstance(plan.get("plan"), Mapping)
            else None
        )
        for rule in current_rules:
            if not isinstance(rule, Mapping):
                continue
            rid = rule.get("id")
            rtype = rule.get("type")
            row: dict[str, Any] = {
                "rule_id": rid,
                "type": rtype,
                "verdict": "failed",
                "evidence_refs": [],
            }
            try:
                old = row_by_id.get(str(rid))
                if old is None:
                    raise ValueError("rule result missing from stored verification")
                if old.get("type") != rtype:
                    raise ValueError("rule type changed")
                if old.get("verdict") != "passed":
                    raise ValueError("stored rule verdict was not passed")
                for ref in old.get("evidence_refs") or []:
                    if (
                        isinstance(ref, Mapping)
                        and isinstance(ref.get("path"), str)
                        and isinstance(ref.get("sha256"), str)
                    ):
                        check_file_ref(ref, f"rule {rid!r} evidence")
                old_detail = (
                    old.get("detail")
                    if isinstance(old.get("detail"), Mapping)
                    else {}
                )
                if rtype in {"file_exists", "file_hash", "json_schema", "row_count"}:
                    row["verdict"] = "passed"
                elif rtype == "dependency_check":
                    dep_id = rule.get("task_id")
                    current = current_by_task.get(str(dep_id))
                    if current is None:
                        raise ValueError(
                            f"upstream dependency {dep_id!r} is not currently valid"
                        )
                    recorded_vid = old_detail.get("verification_id")
                    if (
                        recorded_vid is not None
                        and current.get("verification_id") != recorded_vid
                    ):
                        raise ValueError(
                            f"upstream dependency {dep_id!r} verification changed"
                        )
                    for ref in current.get("artifact_refs") or []:
                        check_file_ref(ref, f"upstream dependency {dep_id!r} artifact")
                    row["verdict"] = "passed"
                elif rtype == "command_check":
                    authorization = old_detail.get("authorization")
                    if not isinstance(authorization, Mapping):
                        raise ValueError(
                            "stored command authorization record is missing"
                        )
                    if plan_doc is None:
                        raise ValueError("plan snapshot with allowed_commands is unavailable")
                    command_id = rule.get("command_id")
                    current_auth = authorize_command(
                        plan_doc, command_id, root, self.trusted_commands
                    )
                    if dict(authorization) != current_auth:
                        raise ValueError(
                            "trusted command authorization changed; execution is required before reuse"
                        )
                    if _is_batch_executable(current_auth.get("executable")):
                        raise ValueError(
                            "Windows batch executables are not allowed in direct mode"
                        )
                    expected, exit_policy_error = self._command_exit_codes(
                        command_id, rule
                    )
                    if exit_policy_error is not None or expected is None:
                        raise ValueError(
                            "trusted exit-code policy does not match the declared expectation"
                        )
                    stored_expected = old_detail.get("expected_exit_codes")
                    if (
                        not isinstance(stored_expected, list)
                        or not stored_expected
                        or any(
                            isinstance(code, bool) or not isinstance(code, int)
                            for code in stored_expected
                        )
                    ):
                        raise ValueError(
                            "stored command exit-code expectation is invalid"
                        )
                    if sorted(int(code) for code in stored_expected) != sorted(expected):
                        raise ValueError("trusted exit-code policy changed")
                    if old_detail.get("timed_out") is True:
                        raise ValueError("stored command check timed out")
                    exit_code = old_detail.get("exit_code")
                    if (
                        isinstance(exit_code, bool)
                        or not isinstance(exit_code, int)
                        or exit_code not in expected
                    ):
                        raise ValueError("stored command exit code is not accepted")
                    row["verdict"] = "passed"
                elif rtype in {"human_review", "agent_review"}:
                    review = self._evaluate_review(
                        rule,
                        task=task_data,
                        candidate=candidate_data,
                        artifacts=recorded_artifacts,
                        upstream=upstream_list,
                        plan=plan if isinstance(plan, Mapping) else None,
                        workspace=os.fspath(root),
                        now=now,
                        spec=spec_data,
                        verification=verification_data,
                    )
                    if review["verdict"] != "passed":
                        row["reason"] = str(
                            review.get("reason") or "review_not_approved"
                        )
                        row["detail"] = copy.deepcopy(review.get("detail", {}))
                        new_rows.append(row)
                        continue
                    row["evidence_refs"] = copy.deepcopy(
                        review.get("evidence_refs", [])
                    )
                    row["detail"] = copy.deepcopy(review.get("detail", {}))
                    row["verdict"] = "passed"
                else:
                    raise ValueError(f"unsupported rule type: {rtype!r}")
                if row["verdict"] == "passed":
                    row["evidence_refs"] = copy.deepcopy(
                        old.get("evidence_refs") or row["evidence_refs"]
                    )
                    if isinstance(old.get("detail"), Mapping):
                        row["detail"] = copy.deepcopy(dict(old["detail"]))
            except Exception as exc:  # noqa: BLE001 - revalidation failure is evidence
                row["verdict"] = "failed"
                row["reason"] = str(exc)
            new_rows.append(row)

        if not current_rules:
            failures.append("no acceptance rules available for revalidation")
        all_rules_passed = bool(current_rules) and all(
            row["verdict"] == "passed" for row in new_rows
        )
        passed = all_rules_passed and not failures
        return {
            "verdict": "passed" if passed else "failed",
            "passed": passed,
            "rule_results": new_rows,
            "rules": new_rows,
            "evidence_inputs": sorted(
                evidence_inputs.values(),
                key=lambda ref: (str(ref.get("path")), str(ref.get("sha256"))),
            ),
            "failures": failures,
            "changed_evidence": changed,
            "verifier_kind": "deterministic",
            "rule_set_version": self.rule_set_version,
            "verifier_version": self.verifier_version,
        }


def collect_artifacts(
    workspace: Any,
    paths: Any,
    *,
    max_bytes: int | None = None,
) -> list[dict[str, Any]]:
    """Return digest-bearing, versioned references for workspace files.

    ``paths`` is an iterable of normalized workspace-relative POSIX paths (a
    single string is accepted as a convenience).  Every path must resolve
    inside the workspace and name an existing bounded regular file.  The
    returned references carry ``id``/``artifact_id``, ``path``/
    ``relative_path``, ``basename``/``name``, actual ``sha256``, ``size`` and a
    ``version`` string, and can be passed directly to
    ``LocalRuntime.submit_candidate``.
    """

    try:
        root = _canonical_workspace(Path(workspace))
    except (TypeError, ValueError, OSError) as exc:
        raise ValueError(f"workspace is not usable: {exc}") from None
    limit = _DEFAULT_MAX_FILE_BYTES if max_bytes is None else max_bytes
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise ValueError("max_bytes must be a positive integer")
    if isinstance(paths, (str, os.PathLike)):
        path_list: list[Any] = [paths]
    else:
        try:
            path_list = list(paths)
        except TypeError:
            raise ValueError("paths must be an iterable of relative paths") from None
    refs: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, value in enumerate(path_list):
        if isinstance(value, os.PathLike):
            raw_value = os.fspath(value)
            if isinstance(raw_value, str) and not os.path.isabs(raw_value):
                value = raw_value.replace(os.sep, "/")
            else:
                value = raw_value
        if not isinstance(value, str):
            raise ValueError(f"paths[{index}] must be a workspace-relative string")
        rel, data, digest = _read_regular_file(
            root, value, f"paths[{index}]", limit
        )
        if rel in seen:
            raise ValueError(f"duplicate artifact path: {rel!r}")
        seen.add(rel)
        refs.append(_artifact_ref(rel, digest, len(data)))
    return refs
