"""Codex native event normalization and audited SQLite ingestion (P3).

This adapter records what the runner actually observed.  It never calls a
model or CLI, configures hooks, creates managed Effects, closes exposures, or
completes a task.  Runner identity (``task_id``, ``attempt_id``,
``candidate_generation``, ``run_id``) is always supplied as explicit keyword
arguments and checked against the stored worker attempt; it is never read from
native event payloads.

Sources
-------
``codex-exec`` (Codex CLI 0.179.0 documented stdout JSONL)
    ``thread.started`` (``thread_id``), ``turn.started``, ``turn.completed``
    (numeric ``usage`` only), ``turn.failed``, ``item.started`` /
    ``item.updated`` / ``item.completed`` (only ``item.id``, ``item.type``,
    ``item.status`` and integer ``item.exit_code``) and ``error`` (event type
    only).  Commands, aggregated output, messages, reasoning and text are
    dropped.

``codex-hook`` (native Hook input already spooled by the caller)
    Known names: ``SessionStart``, ``UserPromptSubmit``, ``PreToolUse``,
    ``PostToolUse``, ``PreModelRequest``, ``PostModelRequest``, ``Stop``,
    ``SubagentStart`` and ``SubagentStop``.  Only bounded id fields,
    ``agent_type`` and standard native ``tool_name`` labels are kept.
    Model-request hooks also keep bounded ``request_id`` / ``thread_id`` /
    ``attempt_number``, native sampling kind mapped to ``sampling_kind``, and
    for ``PostModelRequest`` the model request status and numeric
    ``token_usage`` counters.  Documented
    ``parent_tool_use_id`` / ``parent_agent_id`` are preserved only when
    natively present; no parent is ever inferred.  Prompts, transcripts, tool
    input/output, model content, raw errors and messages are dropped.

Unknown or malformed native events are ignored (``None`` / skipped JSONL
lines).  :func:`ingest_observation` validates a sanitized envelope again and
rejects any field outside the allowlist, so a hand-built envelope cannot
smuggle data into SQLite.  Each accepted observation becomes one
``Store.transact`` event (``source`` verbatim, ``type="codex.<kind>"``,
subject = task + attempt + generation + project + run + observation, sanitized
``data``, ``changes=[]``); the Store adds ``recorded_at`` and the digest chain.
Receipts are stable per ``(source, run_id, observation_id)`` and survive
rebuild/restart.  Reusing an identity for a different envelope or binding is an
idempotency conflict.

Before launching a Codex turn that may call arbitrary tools, call
:func:`register_prelaunch_exposure` (alias :func:`prelaunch_exposure`) to
persist a durable ``side_effect_exposures`` row through the existing runtime.
Observed events never register or close effects/exposures, so a run with zero
Hook and zero CLI receipts keeps the exposure open: recovery reports it, blocks
dispatch/release and never automatically re-runs the worker.

No raw prompt, transcript, reasoning, tool output, command, message or raw
error is returned or persisted by this module.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from collections.abc import Iterable, Iterator
from typing import Any

__all__ = [
    "CODEX_SOURCES",
    "ingest_observation",
    "iter_exec_jsonl",
    "iter_hook_spool",
    "normalize_exec",
    "normalize_hook",
    "prelaunch_exposure",
    "register_prelaunch_exposure",
]

CODEX_SOURCES: tuple[str, ...] = ("codex-exec", "codex-hook")

_EXEC_KINDS = frozenset(
    {
        "thread.started",
        "turn.started",
        "turn.completed",
        "turn.failed",
        "item.started",
        "item.updated",
        "item.completed",
        "error",
    }
)
_ITEM_KINDS = frozenset({"item.started", "item.updated", "item.completed"})
_HOOK_KINDS = frozenset(
    {
        "SessionStart",
        "UserPromptSubmit",
        "PreToolUse",
        "PostToolUse",
        "PreModelRequest",
        "PostModelRequest",
        "Stop",
        "SubagentStart",
        "SubagentStop",
    }
)
_TOOL_HOOK_KINDS = frozenset({"PreToolUse", "PostToolUse"})
_MODEL_HOOK_KINDS = frozenset({"PreModelRequest", "PostModelRequest"})
_STATUSES = frozenset(
    {"in_progress", "completed", "failed", "declined", "cancelled", "canceled"}
)
_MODEL_REQUEST_STATUSES = frozenset({"completed", "failed", "cancelled"})
_SAMPLING_KINDS = frozenset(
    {"sampling", "foreground_compaction", "background_compaction"}
)
_USAGE_KEYS = (
    "input_tokens",
    "cached_input_tokens",
    "output_tokens",
    "reasoning_output_tokens",
    "total_tokens",
)
_HOOK_USAGE_KEYS = _USAGE_KEYS + ("cache_write_input_tokens",)
_HOOK_ID_FIELDS = (
    "session_id",
    "turn_id",
    "tool_use_id",
    "agent_id",
    "parent_tool_use_id",
    "parent_agent_id",
)

# Every persisted or returned string is matched against one of the bounded
# patterns below.  Native payload free text (prompt, command, output, ...) is
# never read by the normalizers.
_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")
_ITEM_TYPE_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")
_AGENT_TYPE_RE = re.compile(r"[A-Za-z][A-Za-z0-9._-]{0,63}")
_SNAKE_TOOL_NAME_RE = re.compile(r"[a-z][a-z0-9]*(?:_[a-z0-9]+)*")
_MCP_TOOL_PART_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
# Canonical capitalized hook labels documented by Codex.  Lowercase local
# function names (apply_patch, update_plan, ...) and mcp__server__tool names
# are covered separately by the bounded patterns above.
_STANDARD_TOOL_NAMES = frozenset(
    {
        "Agent",
        "AskUserQuestion",
        "Bash",
        "BashOutput",
        "Edit",
        "ExitPlanMode",
        "Glob",
        "Grep",
        "KillBash",
        "KillShell",
        "ListMcpResources",
        "MultiEdit",
        "NotebookEdit",
        "NotebookRead",
        "Read",
        "ReadMcpResource",
        "Skill",
        "SlashCommand",
        "Task",
        "TodoWrite",
        "WebFetch",
        "WebSearch",
        "Write",
    }
)

_MAX_COUNT = 10**12
_MIN_EXIT_CODE = -(2**31)
_MAX_EXIT_CODE = 2**32 - 1
_MAX_GENERATION = 2**31 - 1
_MAX_ATTEMPT_NUMBER = 2**32 - 1
_MAX_TOOL_NAME = 128
_MAX_JSONL_LINE = 1_000_000

_EXEC_ALLOWED_KEYS: dict[str, frozenset[str]] = {
    "thread.started": frozenset({"kind", "thread_id"}),
    "turn.started": frozenset({"kind"}),
    "turn.completed": frozenset({"kind", "usage"}),
    "turn.failed": frozenset({"kind"}),
    "item.started": frozenset(
        {"kind", "item_id", "item_type", "status", "exit_code"}
    ),
    "item.updated": frozenset(
        {"kind", "item_id", "item_type", "status", "exit_code"}
    ),
    "item.completed": frozenset(
        {"kind", "item_id", "item_type", "status", "exit_code"}
    ),
    "error": frozenset({"kind"}),
}
_HOOK_COMMON_KEYS = frozenset(
    {
        "kind",
        "session_id",
        "turn_id",
        "tool_use_id",
        "agent_id",
        "agent_type",
        "parent_tool_use_id",
        "parent_agent_id",
    }
)
_HOOK_TOOL_KEYS = _HOOK_COMMON_KEYS | frozenset({"tool_name"})
_HOOK_MODEL_KEYS = _HOOK_COMMON_KEYS | frozenset(
    {"request_id", "thread_id", "attempt_number", "sampling_kind"}
)
_HOOK_POST_MODEL_KEYS = _HOOK_MODEL_KEYS | frozenset({"status", "token_usage"})
_HOOK_ALLOWED_KEYS = _HOOK_COMMON_KEYS | _HOOK_TOOL_KEYS | _HOOK_POST_MODEL_KEYS
_HOOK_FIELDS_BY_KIND = {
    "SessionStart": _HOOK_COMMON_KEYS,
    "UserPromptSubmit": _HOOK_COMMON_KEYS,
    "PreToolUse": _HOOK_TOOL_KEYS,
    "PostToolUse": _HOOK_TOOL_KEYS,
    "PreModelRequest": _HOOK_MODEL_KEYS,
    "PostModelRequest": _HOOK_POST_MODEL_KEYS,
    "Stop": _HOOK_COMMON_KEYS,
    "SubagentStart": _HOOK_COMMON_KEYS,
    "SubagentStop": _HOOK_COMMON_KEYS,
}


# ---------------------------------------------------------------------------
# Bounded field validators
# ---------------------------------------------------------------------------


def _safe_id(value: Any) -> str | None:
    if isinstance(value, str) and _ID_RE.fullmatch(value) is not None:
        return str(value)
    return None


def _safe_token(value: Any, pattern: re.Pattern[str]) -> str | None:
    if isinstance(value, str) and pattern.fullmatch(value) is not None:
        return str(value)
    return None


def _safe_status(value: Any) -> str | None:
    if isinstance(value, str) and value in _STATUSES:
        return str(value)
    return None


def _safe_model_status(value: Any) -> str | None:
    if isinstance(value, str) and value in _MODEL_REQUEST_STATUSES:
        return str(value)
    return None


def _safe_sampling_kind(value: Any) -> str | None:
    if isinstance(value, str) and value in _SAMPLING_KINDS:
        return str(value)
    return None


def _safe_attempt_number(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    if 0 <= value <= _MAX_ATTEMPT_NUMBER:
        return int(value)
    return None


def _safe_tool_name(value: Any) -> str | None:
    if not isinstance(value, str) or not value or len(value) > _MAX_TOOL_NAME:
        return None
    if value in _STANDARD_TOOL_NAMES:
        return str(value)
    if _SNAKE_TOOL_NAME_RE.fullmatch(value) is not None:
        return str(value)
    if value.startswith("mcp__"):
        parts = value.split("__")
        if len(parts) >= 3 and all(
            _MCP_TOOL_PART_RE.fullmatch(part) is not None for part in parts[1:]
        ):
            return str(value)
    return None


def _safe_exit_code(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    if _MIN_EXIT_CODE <= value <= _MAX_EXIT_CODE:
        return int(value)
    return None


def _safe_usage(
    value: Any, keys: tuple[str, ...] = _USAGE_KEYS
) -> dict[str, int] | None:
    """Return only known, bounded non-negative integer token counters."""

    if not isinstance(value, dict):
        return None
    usage: dict[str, int] = {}
    for key in keys:
        if key not in value:
            continue
        raw = value[key]
        if isinstance(raw, bool) or not isinstance(raw, int):
            continue
        if 0 <= raw <= _MAX_COUNT:
            usage[key] = int(raw)
    return usage or None


# ---------------------------------------------------------------------------
# Native normalizers
# ---------------------------------------------------------------------------


def normalize_exec(payload: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize one documented Codex CLI stdout JSON event.

    Returns a fresh sanitized observation with ``kind`` equal to the native
    event type and only allowlisted typed metadata, or ``None`` for an unknown
    or malformed event.  Raw payload fields are never copied.
    """

    if not isinstance(payload, dict):
        return None
    kind = payload.get("type")
    if not isinstance(kind, str) or kind not in _EXEC_KINDS:
        return None
    if kind == "thread.started":
        thread_id = _safe_id(payload.get("thread_id"))
        if thread_id is None:
            return None
        return {"kind": kind, "thread_id": thread_id}
    if kind == "turn.completed":
        observation: dict[str, Any] = {"kind": kind}
        usage = _safe_usage(payload.get("usage"))
        if usage is not None:
            observation["usage"] = usage
        return observation
    if kind in _ITEM_KINDS:
        item = payload.get("item")
        if not isinstance(item, dict):
            return None
        observation = {"kind": kind}
        item_id = _safe_id(item.get("id"))
        if item_id is not None:
            observation["item_id"] = item_id
        item_type = _safe_token(item.get("type"), _ITEM_TYPE_RE)
        if item_type is not None:
            observation["item_type"] = item_type
        status = _safe_status(item.get("status"))
        if status is not None:
            observation["status"] = status
        exit_code = _safe_exit_code(item.get("exit_code"))
        if exit_code is not None:
            observation["exit_code"] = exit_code
        return observation
    # turn.started, turn.failed and error: native type only.  Error text and
    # failure messages are never inspected or returned.
    return {"kind": kind}


def normalize_hook(payload: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize one native Codex Hook input object.

    Returns a fresh sanitized observation with ``kind`` equal to the native
    ``hook_event_name`` and bounded id/token metadata, or ``None`` for an
    unknown or malformed event.  Native parent links are preserved only when
    the payload supplies valid ``parent_tool_use_id``/``parent_agent_id``
    values; no relation is guessed.
    """

    if not isinstance(payload, dict):
        return None
    kind = payload.get("hook_event_name")
    if not isinstance(kind, str) or kind not in _HOOK_KINDS:
        return None
    observation: dict[str, Any] = {"kind": kind}
    for field in ("session_id", "turn_id", "tool_use_id", "agent_id"):
        value = _safe_id(payload.get(field))
        if value is not None:
            observation[field] = value
    agent_type = _safe_token(payload.get("agent_type"), _AGENT_TYPE_RE)
    if agent_type is not None:
        observation["agent_type"] = agent_type
    for field in ("parent_tool_use_id", "parent_agent_id"):
        value = _safe_id(payload.get(field))
        if value is not None:
            observation[field] = value
    if kind in _TOOL_HOOK_KINDS:
        tool_name = _safe_tool_name(payload.get("tool_name"))
        if tool_name is not None:
            observation["tool_name"] = tool_name
    if kind in _MODEL_HOOK_KINDS:
        for field in ("request_id", "thread_id"):
            value = _safe_id(payload.get(field))
            if value is not None:
                observation[field] = value
        attempt_number = _safe_attempt_number(payload.get("attempt_number"))
        if attempt_number is not None:
            observation["attempt_number"] = attempt_number
        # Native payloads carry SamplingKind in ``kind``.  ``sampling_kind`` is
        # the canonical normalized name and is accepted when a sanitized
        # observation is re-normalized (e.g. by the spool's round-trip check).
        raw_sampling = (
            payload.get("kind")
            if "kind" in payload
            else payload.get("sampling_kind")
        )
        sampling_kind = _safe_sampling_kind(raw_sampling)
        if sampling_kind is not None:
            observation["sampling_kind"] = sampling_kind
    if kind == "PostModelRequest":
        status = _safe_model_status(payload.get("status"))
        if status is not None:
            observation["status"] = status
        token_usage = _safe_usage(payload.get("token_usage"), _HOOK_USAGE_KEYS)
        if token_usage is not None:
            observation["token_usage"] = token_usage
    return observation


# ---------------------------------------------------------------------------
# Sink-boundary revalidation (strict: no unknown fields are tolerated)
# ---------------------------------------------------------------------------


def _strict_id(value: Any, field: str) -> str:
    safe = _safe_id(value)
    if safe is None:
        raise ValueError(f"event.{field} must be a bounded identifier")
    return safe


def _strict_usage(
    value: Any, keys: tuple[str, ...] = _USAGE_KEYS
) -> dict[str, int]:
    if not isinstance(value, dict) or not value:
        raise ValueError("event.usage must be a non-empty allowlisted object")
    usage: dict[str, int] = {}
    for key, raw in value.items():
        if not isinstance(key, str) or key not in keys:
            raise ValueError("event.usage contains a field outside the allowlist")
        if (
            isinstance(raw, bool)
            or not isinstance(raw, int)
            or not (0 <= raw <= _MAX_COUNT)
        ):
            raise ValueError(
                "event.usage values must be bounded non-negative integers"
            )
        usage[key] = int(raw)
    return {key: usage[key] for key in keys if key in usage}


def _canonical_observation(source: str, event: Any) -> dict[str, Any]:
    """Rebuild a sanitized observation from the allowlist or raise ValueError."""

    if source not in CODEX_SOURCES:
        raise ValueError("source must be codex-exec or codex-hook")
    if not isinstance(event, dict):
        raise ValueError("event must be a sanitized observation dict")
    kind = event.get("kind")
    if not isinstance(kind, str):
        raise ValueError("event.kind must be a string")

    if source == "codex-exec":
        allowed = _EXEC_ALLOWED_KEYS.get(kind)
        if allowed is None:
            raise ValueError("event.kind is not a known codex-exec observation")
        if any(not isinstance(key, str) or key not in allowed for key in event):
            raise ValueError("event contains fields outside the sanitized allowlist")
        if kind == "thread.started":
            return {
                "kind": kind,
                "thread_id": _strict_id(event.get("thread_id"), "thread_id"),
            }
        if kind == "turn.completed":
            observation: dict[str, Any] = {"kind": kind}
            if "usage" in event:
                observation["usage"] = _strict_usage(event["usage"])
            return observation
        if kind in _ITEM_KINDS:
            observation = {"kind": kind}
            if "item_id" in event:
                observation["item_id"] = _strict_id(event["item_id"], "item_id")
            if "item_type" in event:
                item_type = _safe_token(event["item_type"], _ITEM_TYPE_RE)
                if item_type is None:
                    raise ValueError("event.item_type must be a bounded type token")
                observation["item_type"] = item_type
            if "status" in event:
                status = _safe_status(event["status"])
                if status is None:
                    raise ValueError("event.status is not an allowlisted value")
                observation["status"] = status
            if "exit_code" in event:
                exit_code = _safe_exit_code(event["exit_code"])
                if exit_code is None:
                    raise ValueError("event.exit_code must be a bounded integer")
                observation["exit_code"] = exit_code
            return observation
        # turn.started, turn.failed, error: kind only.
        return {"kind": kind}

    if kind not in _HOOK_KINDS:
        raise ValueError("event.kind is not a known codex-hook observation")
    allowed = _HOOK_FIELDS_BY_KIND[kind]
    if any(not isinstance(key, str) or key not in allowed for key in event):
        raise ValueError("event contains fields outside the sanitized allowlist")
    observation = {"kind": kind}
    for field in ("session_id", "turn_id", "tool_use_id", "agent_id"):
        if field in event:
            observation[field] = _strict_id(event[field], field)
    if "agent_type" in event:
        agent_type = _safe_token(event["agent_type"], _AGENT_TYPE_RE)
        if agent_type is None:
            raise ValueError("event.agent_type must be a bounded type token")
        observation["agent_type"] = agent_type
    for field in ("parent_tool_use_id", "parent_agent_id"):
        if field in event:
            observation[field] = _strict_id(event[field], field)
    if kind in _TOOL_HOOK_KINDS and "tool_name" in event:
        tool_name = _safe_tool_name(event["tool_name"])
        if tool_name is None:
            raise ValueError("event.tool_name must be a bounded native tool name")
        observation["tool_name"] = tool_name
    if kind in _MODEL_HOOK_KINDS:
        for field in ("request_id", "thread_id"):
            if field in event:
                observation[field] = _strict_id(event[field], field)
        if "attempt_number" in event:
            attempt_number = _safe_attempt_number(event["attempt_number"])
            if attempt_number is None:
                raise ValueError("event.attempt_number must be a bounded integer")
            observation["attempt_number"] = attempt_number
        if "sampling_kind" in event:
            sampling_kind = _safe_sampling_kind(event["sampling_kind"])
            if sampling_kind is None:
                raise ValueError("event.sampling_kind is not an allowlisted value")
            observation["sampling_kind"] = sampling_kind
    if kind == "PostModelRequest":
        if "status" in event:
            status = _safe_model_status(event["status"])
            if status is None:
                raise ValueError(
                    "event.status is not an allowlisted model request status"
                )
            observation["status"] = status
        if "token_usage" in event:
            observation["token_usage"] = _strict_usage(
                event["token_usage"], _HOOK_USAGE_KEYS
            )
    return observation


def _require_id_arg(value: Any, field: str) -> str:
    if not isinstance(value, str) or _ID_RE.fullmatch(value) is None:
        raise ValueError(f"{field} must be a bounded identifier")
    return str(value)


def _require_generation(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("candidate_generation must be a bounded non-negative integer")
    if not (0 <= value <= _MAX_GENERATION):
        raise ValueError("candidate_generation must be a bounded non-negative integer")
    return int(value)


def _digest(parts: list[Any]) -> str:
    material = json.dumps(parts, ensure_ascii=True, separators=(",", ":"))
    return hashlib.sha256(material.encode("ascii")).hexdigest()


# ---------------------------------------------------------------------------
# SQLite ingestion
# ---------------------------------------------------------------------------


def _find_worker_binding(
    tx: Any,
    *,
    task_id: str,
    attempt_id: str,
    candidate_generation: int,
) -> str:
    """Validate runner identity against the original worker attempt row.

    Closed or superseded attempts are accepted so late historical observations
    can still be audited; the current task generation/status is deliberately
    not consulted.  The project is read from the stored task row, never from
    the native payload.
    """

    attempt = tx.get("activity_attempts", attempt_id)
    if not isinstance(attempt, dict):
        raise ValueError("unknown activity attempt")
    if (
        attempt.get("id", attempt_id) != attempt_id
        or attempt.get("attempt_id", attempt_id) != attempt_id
    ):
        raise ValueError("activity attempt identity mismatch")
    if attempt.get("kind") != "worker":
        raise ValueError("observation requires a worker attempt")
    if attempt.get("task_id") != task_id:
        raise ValueError("activity attempt does not belong to task")
    attempt_generation = attempt.get("candidate_generation")
    if isinstance(attempt_generation, bool) or not isinstance(attempt_generation, int):
        raise ValueError("worker attempt has no valid candidate generation")
    if attempt_generation != candidate_generation:
        raise ValueError(
            "candidate generation does not match the original worker attempt"
        )
    task = tx.get("tasks", task_id)
    if not isinstance(task, dict) or task.get("id") != task_id:
        raise ValueError("unknown task")
    if task.get("task_id", task_id) != task_id:
        raise ValueError("task identity mismatch")
    project_id = _safe_id(task.get("project_id"))
    if project_id is None:
        raise ValueError("task has no valid project_id")
    if (
        attempt.get("project_id") is not None
        and attempt.get("project_id") != project_id
    ):
        raise ValueError("activity attempt project does not match its task")
    return project_id


def ingest_observation(
    runtime: Any,
    *,
    task_id: str,
    attempt_id: str,
    candidate_generation: int,
    run_id: str,
    source: str,
    observation_id: str,
    event: dict[str, Any],
) -> dict[str, Any]:
    """Append one sanitized Codex observation as an audit-only event.

    ``source`` must be the exact enum string ``"codex-exec"`` or
    ``"codex-hook"``.  Identity comes only from these runner-supplied keyword
    arguments; the event is revalidated against the sink allowlist for its
    source and rejected (``ValueError``) rather than stored if it carries any
    other field or invalid value.  The command key is stable per
    ``(source, run_id, observation_id)``, so repeating the identical call
    returns the stored receipt without appending another event.  Reusing that
    identity with a different envelope or binding raises
    :class:`dart_core.store.IdempotencyConflict`.
    ``observation_id`` is runner-owned and identifies one native event (for
    example a stable spool/stdout ordinal); distinct native events need
    distinct ids.

    Returns the stable receipt dict stored by ``Store.transact``.  The event
    envelope (with Store-generated ``recorded_at``, ``seq`` and digests) is
    available from ``runtime.store.events()``.  No projection row is changed
    and the task is never completed by ingestion.
    """

    store = getattr(runtime, "store", None)
    if store is None or not callable(getattr(store, "transact", None)):
        raise TypeError("runtime must expose an open Store")
    task_arg = _require_id_arg(task_id, "task_id")
    attempt_arg = _require_id_arg(attempt_id, "attempt_id")
    generation_arg = _require_generation(candidate_generation)
    run_arg = _require_id_arg(run_id, "run_id")
    observation_arg = _require_id_arg(observation_id, "observation_id")
    if not isinstance(source, str) or source not in CODEX_SOURCES:
        raise ValueError("source must be codex-exec or codex-hook")
    sanitized = _canonical_observation(source, event)

    key = "codex-observation:" + _digest(
        ["codex-ingest", source, run_arg, observation_arg]
    )
    request = {
        "op": "ingest_codex_observation",
        "task_id": task_arg,
        "attempt_id": attempt_arg,
        "candidate_generation": generation_arg,
        "run_id": run_arg,
        "source": source,
        "observation_id": observation_arg,
        "event": sanitized,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        clean = _canonical_observation(source, sanitized)
        project_id = _find_worker_binding(
            tx,
            task_id=task_arg,
            attempt_id=attempt_arg,
            candidate_generation=generation_arg,
        )
        kind = clean["kind"]
        event_type = f"codex.{kind}"
        record = {
            "type": event_type,
            "source": source,
            "subject": {
                "task_id": task_arg,
                "attempt_id": attempt_arg,
                "candidate_generation": generation_arg,
                "project_id": project_id,
                "run_id": run_arg,
                "observation_id": observation_arg,
                "source": source,
            },
            "data": clean,
            "changes": [],
        }
        receipt = {
            "accepted": True,
            "kind": kind,
            "type": event_type,
            "source": source,
            "task_id": task_arg,
            "project_id": project_id,
            "attempt_id": attempt_arg,
            "candidate_generation": generation_arg,
            "run_id": run_arg,
            "observation_id": observation_arg,
            "changes": 0,
        }
        return [record], receipt

    return store.transact(key, request, decide)


# ---------------------------------------------------------------------------
# Durable prelaunch SideEffectExposure
# ---------------------------------------------------------------------------


def register_prelaunch_exposure(
    runtime: Any,
    *,
    task_id: str,
    attempt_id: str,
    candidate_generation: int,
    run_id: str,
) -> dict[str, Any]:
    """Persist the prelaunch SideEffectExposure for a Codex turn/run.

    Must be called after the worker attempt exists and before launching a
    Codex turn that could call arbitrary tools.  The binding is validated
    against the original stored worker attempt (worker kind, task, original
    candidate generation, project); the actual write goes through
    ``runtime.register_exposure`` so the existing dispatch gate and current
    attempt checks still apply.  The exposure spans every source for the run:
    Hook observations and CLI receipts are audit-only and never close it.
    Zero Hook and zero CLI receipts therefore leave the exposure pending, which
    recovery reports as blocking and which never triggers an automatic re-run.
    Repeating the same call is idempotent; returns the registration view.
    """

    register = getattr(runtime, "register_exposure", None)
    store = getattr(runtime, "store", None)
    if not callable(register) or store is None:
        raise TypeError("runtime must support register_exposure")
    task_arg = _require_id_arg(task_id, "task_id")
    attempt_arg = _require_id_arg(attempt_id, "attempt_id")
    generation_arg = _require_generation(candidate_generation)
    run_arg = _require_id_arg(run_id, "run_id")
    project_id = _find_worker_binding(
        store,
        task_id=task_arg,
        attempt_id=attempt_arg,
        candidate_generation=generation_arg,
    )
    digest = _digest(
        ["codex-prelaunch", task_arg, attempt_arg, generation_arg, run_arg]
    )
    return register(
        f"codex-prelaunch:{digest}",
        attempt_arg,
        f"codex-turn:{digest}",
        tool_name="codex",
        params={
            "run_id": run_arg,
            "candidate_generation": generation_arg,
            "project_id": project_id,
        },
    )


prelaunch_exposure = register_prelaunch_exposure


# ---------------------------------------------------------------------------
# Optional JSONL stream / native Hook spool readers (pure, no persistence)
# ---------------------------------------------------------------------------


def _iter_json_objects(lines: Iterable[str | bytes]) -> Iterator[dict[str, Any]]:
    for line in lines:
        if isinstance(line, (bytes, bytearray)):
            if len(line) > _MAX_JSONL_LINE:
                continue
            try:
                line = bytes(line).decode("utf-8")
            except UnicodeDecodeError:
                continue
        if not isinstance(line, str) or len(line) > _MAX_JSONL_LINE:
            continue
        text = line.strip()
        if not text:
            continue
        try:
            payload = json.loads(text)
        except (ValueError, TypeError, RecursionError):
            continue
        if isinstance(payload, dict):
            yield payload


def iter_exec_jsonl(lines: Iterable[str | bytes]) -> Iterator[dict[str, Any]]:
    """Yield normalized exec observations from JSONL lines, skipping the rest.

    Malformed JSON, oversized lines and unknown kinds are ignored without
    echoing raw content.  Observation identity is assigned by the runner per
    native event (stable across re-delivery), never by this reader.
    """

    if isinstance(lines, (str, bytes, bytearray)):
        raise TypeError("lines must be an iterable of JSONL lines")
    for payload in _iter_json_objects(lines):
        observation = normalize_exec(payload)
        if observation is not None:
            yield observation


def iter_hook_spool(path: str | os.PathLike[str]) -> Iterator[dict[str, Any]]:
    """Yield normalized Hook observations from a UTF-8 JSONL spool file.

    Each non-empty line is one native hook input object already written to
    the caller's spool (for example by a per-hook command on Windows).
    Malformed, oversized and unknown lines are ignored without echoing raw
    content.  Callers pair each yielded observation with a runner-owned stable
    observation id (for example its spool line ordinal) plus the run binding.
    """

    raw_path = os.fspath(path)
    if not isinstance(raw_path, str) or not raw_path:
        raise ValueError("path must be a non-empty filesystem path")
    with open(raw_path, "r", encoding="utf-8-sig", errors="replace") as handle:
        for payload in _iter_json_objects(handle):
            observation = normalize_hook(payload)
            if observation is not None:
                yield observation
