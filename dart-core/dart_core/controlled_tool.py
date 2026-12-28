"""H1 local controlled tool entry.

Scope and boundary
------------------
This module adds one local entry gate around a fixed, harmless probe process.
Callers that choose this entry hand in an existing B registration (thread/turn
binding plus pre-launch exposure).  Before any process is started, the entry
re-checks:

* the existing B dispatch-authority check: active writer, current binding,
  task/attempt/generation, dispatch ticket, dispatch gate, required bridges
  and durable dispatch revocation;
* the existing C tool gate (round/attempt authority, tool locks, pauses,
  clock and remaining budget), which itself invokes E's authority gate;
* an explicit E authority read;
* an independent, fresh read-only SQLite readback of the committed launch
  registration and its ``side_effect_exposures`` row.

Any failed or raising check makes ``allowed`` false and the runner starts
nothing.  The only operation started here is a built-in Python probe which
creates one new JSON marker in the caller-supplied isolated directory and
reports a random token.  There is no caller-supplied command, shell, network
client or project write.  The wrapper writes no ledger events and does not
close the exposure; the existing worker/reconciliation flow owns both.

This is **not** an OS sandbox and **not** proof of whole-desktop interception.
It cannot stop arbitrary tools or a caller that bypasses this module, cannot
prove that disabling observation hooks cannot bypass a host guard, cannot
constrain the child's operating-system rights beyond that fixed probe, and
cannot make the final state check and the OS launch one atomic step.  H1's
desktop/host claim still needs a host-level synchronous pre-tool guard.
"""

from __future__ import annotations

import json
import math
import os
import stat
import subprocess
import sys
import uuid
from pathlib import Path
from typing import Any, Mapping

from .b_pilot import assert_dispatch_authority, verify_worker_launch
from .c_control import c_tool_gate
from .e_review import e_authority_gate

__all__ = [
    "CONTROLLED_TOOL_BOUNDARY",
    "ControlledToolDenied",
    "assert_controlled_tool_allowed",
    "controlled_tool_gate",
    "run_controlled_tool",
]

CONTROLLED_TOOL_BOUNDARY = (
    "H1 local controlled tool entry only: callers must enter through this wrapper. "
    "It checks the existing B dispatch authority, C/E tool authority, and a fresh "
    "read-only readback of the committed prelaunch exposure before starting its fixed "
    "harmless probe. It is not an OS sandbox and does not prove whole-desktop or "
    "arbitrary-tool interception."
)

_PROBE_KIND = "dart.h.controlled_tool_probe.v1"
_PROBE_SCRIPT = """\
import json, sys
out_path, token = sys.argv[1], sys.argv[2]
with open(out_path, "x", encoding="utf-8") as handle:
    json.dump({"kind": "dart.h.controlled_tool_probe.v1", "token": token}, handle, sort_keys=True)
print("controlled-tool-probe-ok")
"""


class ControlledToolDenied(ValueError):
    """The local controlled tool entry refused to start its probe."""

    def __init__(
        self,
        message: str,
        *,
        reason: str = "controlled_tool_denied",
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.details = dict(details) if details is not None else {}


def _error_check(exc: BaseException) -> dict[str, Any]:
    reason = getattr(exc, "reason", None)
    if not isinstance(reason, str) or not reason:
        reason = type(exc).__name__
    result: dict[str, Any] = {
        "ok": False,
        "reason": reason,
        "error_type": type(exc).__name__,
        "message": str(exc),
    }
    details = getattr(exc, "details", None)
    if details:
        result["details"] = details
    return result


def _registration_identity(registration: Any) -> dict[str, Any]:
    if not isinstance(registration, Mapping):
        raise ValueError("registration must be a mapping")
    for name in (
        "task_id",
        "attempt_id",
        "binding_id",
        "writer_id",
        "exposure_id",
        "ledger_instance_id",
    ):
        value = registration.get(name)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"registration.{name} must be a non-empty string")
    generation = registration.get("candidate_generation")
    if isinstance(generation, bool) or not isinstance(generation, int) or generation < 0:
        raise ValueError("registration.candidate_generation must be a non-negative integer")
    ticket_id = registration.get("ticket_id")
    if ticket_id is not None and (
        not isinstance(ticket_id, str) or not ticket_id.strip()
    ):
        raise ValueError("registration.ticket_id must be a non-empty string or None")
    return {
        "task_id": registration["task_id"],
        "attempt_id": registration["attempt_id"],
        "binding_id": registration["binding_id"],
        "writer_id": registration["writer_id"],
        "exposure_id": registration["exposure_id"],
        "ledger_instance_id": registration["ledger_instance_id"],
        "candidate_generation": generation,
        "ticket_id": ticket_id,
    }


def controlled_tool_gate(
    runtime: Any,
    registration: Mapping[str, Any],
    *,
    authority_version: int | None = None,
    now: float | None = None,
    monotonic: float | None = None,
    recovery_db: Any = None,
) -> dict[str, Any]:
    """Read-only local gate; never starts a process.

    ``registration`` is the result of the existing controlled start (or the
    ``registration_for_ticket`` view).  All four checks are evaluated even
    after one fails so the returned ``checks`` object shows both the live
    authority state and the independent readback state.  ``allowed`` is true
    only when every check passed.  ``denied_by`` lists failed checks in the
    fixed order b_dispatch, e_authority, c_tool, exposure_readback.
    """

    try:
        identity = _registration_identity(registration)
    except (TypeError, ValueError) as exc:
        return {
            "allowed": False,
            "reason": "invalid_registration",
            "stage": "registration",
            "denied_by": ["registration"],
            "reasons": {"registration": "invalid_registration"},
            "error": {"type": type(exc).__name__, "message": str(exc)},
            "checks": {},
            "boundary": CONTROLLED_TOOL_BOUNDARY,
        }

    task_id = identity["task_id"]
    attempt_id = identity["attempt_id"]
    binding_id = identity["binding_id"]
    writer_id = identity["writer_id"]
    exposure_id = identity["exposure_id"]
    ledger_instance_id = identity["ledger_instance_id"]
    generation = identity["candidate_generation"]
    ticket_id = identity["ticket_id"]

    checks: dict[str, Any] = {}
    denied_by: list[str] = []
    reasons: dict[str, str] = {}

    try:
        b_result = assert_dispatch_authority(
            runtime,
            binding_id=binding_id,
            writer_id=writer_id,
            task_id=task_id,
            attempt_id=attempt_id,
            candidate_generation=generation,
            ticket_id=ticket_id,
        )
        b_check: dict[str, Any] = {"ok": True, **b_result}
        if b_result.get("ledger_instance_id") != ledger_instance_id:
            b_check = {
                "ok": False,
                "reason": "ledger_instance_mismatch",
                "error_type": "ControlledToolMismatch",
                "message": "registration and live dispatch authority disagree on ledger instance",
            }
    except Exception as exc:  # fail closed on any precondition failure
        b_check = _error_check(exc)
    checks["b_dispatch"] = b_check
    if not b_check.get("ok"):
        denied_by.append("b_dispatch")
        reasons["b_dispatch"] = str(b_check.get("reason") or "b_dispatch_denied")

    try:
        e_result = e_authority_gate(runtime, task_id, attempt_id=attempt_id)
        if e_result.get("enabled") is not True:
            e_result = dict(e_result, allowed=False, reason="e_policy_required")
    except Exception as exc:
        e_result = {**_error_check(exc), "allowed": False}
    checks["e_authority"] = e_result
    if not e_result.get("allowed"):
        denied_by.append("e_authority")
        reasons["e_authority"] = str(e_result.get("reason") or "e_authority_denied")

    try:
        c_result = c_tool_gate(
            runtime,
            attempt_id,
            authority_version=authority_version,
            now=now,
            monotonic=monotonic,
        )
    except Exception as exc:
        c_result = {**_error_check(exc), "allowed": False}
    checks["c_tool"] = c_result
    if not c_result.get("allowed"):
        denied_by.append("c_tool")
        reasons["c_tool"] = str(c_result.get("reason") or "c_tool_denied")

    try:
        readback = verify_worker_launch(
            runtime,
            registration,
            recovery_db=recovery_db,
            now=now,
        )
    except Exception as exc:
        readback = _error_check(exc)
    checks["exposure_readback"] = readback
    if not readback.get("ok"):
        denied_by.append("exposure_readback")
        reasons["exposure_readback"] = str(
            readback.get("reason") or "exposure_readback_denied"
        )

    allowed = not denied_by
    stage = "allowed" if allowed else denied_by[0]
    reason = "allowed" if allowed else reasons[denied_by[0]]
    return {
        "allowed": allowed,
        "reason": reason,
        "stage": stage,
        "denied_by": denied_by,
        "reasons": reasons,
        "task_id": task_id,
        "attempt_id": attempt_id,
        "candidate_generation": generation,
        "binding_id": binding_id,
        "exposure_id": exposure_id,
        "ledger_instance_id": ledger_instance_id,
        "writer_id": writer_id,
        "authority_version": (
            c_result.get("authority_version") if isinstance(c_result, Mapping) else None
        ),
        "remaining_ms": (
            c_result.get("remaining_ms") if isinstance(c_result, Mapping) else None
        ),
        "checks": checks,
        "boundary": CONTROLLED_TOOL_BOUNDARY,
    }


def assert_controlled_tool_allowed(
    runtime: Any,
    registration: Mapping[str, Any],
    **kwargs: Any,
) -> dict[str, Any]:
    """Return the gate result or raise :class:`ControlledToolDenied`."""

    gate = controlled_tool_gate(runtime, registration, **kwargs)
    if not gate.get("allowed"):
        raise ControlledToolDenied(
            "controlled tool entry is closed: " + str(gate.get("reason")),
            reason=str(gate.get("reason") or "controlled_tool_denied"),
            details=gate,
        )
    return gate


def _positive_seconds(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a positive finite number")
    result = float(value)
    if not math.isfinite(result) or result <= 0:
        raise ValueError(f"{name} must be a positive finite number")
    return result


def _isolated_directory(runtime: Any, value: Any) -> Path:
    if not isinstance(value, (str, os.PathLike)):
        raise ValueError("isolated_dir must be a path")
    candidate = Path(os.fspath(value))
    if candidate.is_symlink():
        raise ValueError("isolated_dir must not be a symlink")
    attributes = getattr(os.lstat(candidate), "st_file_attributes", 0)
    reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    if reparse and attributes & reparse:
        raise ValueError("isolated_dir must not be a reparse point")
    if not candidate.exists() or not candidate.is_dir():
        raise ValueError("isolated_dir must be an existing directory")
    resolved = candidate.resolve(strict=True)
    workspace = getattr(runtime, "workspace", None)
    if isinstance(workspace, (str, os.PathLike)):
        root = Path(os.fspath(workspace)).resolve()
        if resolved == root or resolved.is_relative_to(root):
            raise ValueError("isolated_dir must be outside runtime.workspace")
    return resolved


def _probe_environment() -> dict[str, str]:
    # The probe needs no credentials, user profile, proxy or language config.
    # Windows still needs its system directory to load the interpreter.
    env: dict[str, str] = {}
    for name in ("SystemRoot", "WINDIR"):
        value = os.environ.get(name)
        if value:
            env[name] = value
    return env


def _text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return str(value)


def run_controlled_tool(
    runtime: Any,
    registration: Mapping[str, Any],
    *,
    isolated_dir: str | os.PathLike[str],
    timeout_seconds: float = 30.0,
    authority_version: int | None = None,
    now: float | None = None,
    monotonic: float | None = None,
    recovery_db: Any = None,
) -> dict[str, Any]:
    """Gate, then (only if allowed) start the fixed isolated marker probe.

    ``isolated_dir`` must be an existing directory outside the runtime
    workspace.  No file or process is created when request validation or any
    gate check fails.  The result's ``started`` flag says whether a process
    launch was attempted; ``success`` additionally requires exit code zero and
    the expected marker content.
    """

    base: dict[str, Any] = {
        "allowed": False,
        "started": False,
        "success": False,
        "gate": None,
        "operation": None,
        "returncode": None,
        "stdout": "",
        "stderr": "",
        "marker": None,
        "error": None,
        "boundary": CONTROLLED_TOOL_BOUNDARY,
    }
    try:
        directory = _isolated_directory(runtime, isolated_dir)
        timeout = _positive_seconds(timeout_seconds, "timeout_seconds")
        _registration_identity(registration)
    except (TypeError, ValueError, OSError) as exc:
        return {
            **base,
            "error": "invalid_request",
            "detail": {"type": type(exc).__name__, "message": str(exc)},
        }

    try:
        first_gate = controlled_tool_gate(
            runtime,
            registration,
            authority_version=authority_version,
            now=now,
            monotonic=monotonic,
            recovery_db=recovery_db,
        )
    except Exception as exc:
        return {
            **base,
            "error": "gate_exception",
            "detail": {"type": type(exc).__name__, "message": str(exc)},
        }
    if not first_gate.get("allowed"):
        return {**base, "gate": first_gate, "error": "gate_denied"}

    for _ in range(3):
        token = uuid.uuid4().hex
        probe_path = directory / f"controlled-tool-probe-{token}.json"
        if not probe_path.exists():
            break
    else:
        return {
            **base,
            "allowed": True,
            "gate": first_gate,
            "error": "probe_path_collision",
        }
    operation = {
        "kind": "isolated_marker_probe",
        "directory": str(directory),
        "path": str(probe_path),
        "token": token,
    }
    argv = [
        sys.executable,
        "-I",
        "-B",
        "-X",
        "utf8",
        "-c",
        _PROBE_SCRIPT,
        str(probe_path),
        token,
    ]

    # Re-check immediately before the only subprocess call.  A state change
    # after this read is outside the wrapper's atomicity boundary.
    try:
        final_gate = controlled_tool_gate(
            runtime,
            registration,
            authority_version=authority_version,
            recovery_db=recovery_db,
        )
    except Exception as exc:
        return {
            **base,
            "error": "gate_exception",
            "detail": {"type": type(exc).__name__, "message": str(exc)},
        }
    if not final_gate.get("allowed"):
        return {**base, "gate": final_gate, "error": "gate_denied"}

    result = {
        **base,
        "allowed": True,
        "gate": final_gate,
        "operation": operation,
    }
    try:
        completed = subprocess.run(
            argv,
            cwd=str(directory),
            env=_probe_environment(),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
            check=False,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
    except subprocess.TimeoutExpired as exc:
        return {
            **result,
            "started": True,
            "error": "timeout",
            "stdout": _text(exc.stdout),
            "stderr": _text(exc.stderr),
        }
    except OSError as exc:
        return {
            **result,
            "error": "spawn_failed",
            "detail": {"type": type(exc).__name__, "message": str(exc)},
        }

    marker = None
    try:
        loaded = json.loads(probe_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            marker = loaded
    except (OSError, ValueError):
        marker = None
    success = (
        completed.returncode == 0
        and isinstance(marker, dict)
        and marker.get("kind") == _PROBE_KIND
        and marker.get("token") == token
    )
    return {
        **result,
        "started": True,
        "success": success,
        "returncode": completed.returncode,
        "stdout": _text(completed.stdout),
        "stderr": _text(completed.stderr),
        "marker": marker,
        "error": None if success else "probe_failed",
    }
