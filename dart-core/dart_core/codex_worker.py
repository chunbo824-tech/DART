"""Local Codex CLI worker adapter for official ``codex exec --json`` (P3).

This module is deliberately a thin process/audit adapter over the existing
durable Runtime and the public Codex event/Hook APIs.  It does not add a new
task lifecycle, Effect row, approval policy or CLI command language:

* the caller must already have started a worker attempt and supply an explicit
  absolute Codex 0.179.0 binary, a cwd under the runtime workspace, the prompt
  and (optionally) an already configured per-run Hook spool;
* a bounded ``--version`` probe runs first, then a per-attempt claim and
  invocation intent are committed atomically before any model turn is spawned;
* the existing :func:`dart_core.codex_events.register_prelaunch_exposure` path
  persists the run's ``SideEffectExposure`` before ``Popen``;
* stdout JSONL is normalized and ingested line by line while the child is still
  running; stderr is drained and counted, never persisted; optional Hook frames
  are drained through the existing spool reader.

The worker never closes the prelaunch exposure, never calls ``complete`` and
never lets a turn/result/exit status advance the task.  ``submit_candidate`` is
only called when the caller supplies immutable artifact refs *and* the exposure
has already been closed by an independent Runtime reconciliation.  In every
other case the caller gets an observation result and the unresolved exposure
remains for recovery/verification.

Launch examples
---------------
Production controlled run (read-only unless the trusted host explicitly opts
into the workspace-write sandbox)::

    runtime = LocalRuntime(db_path, workspace)
    runtime.load_plan("load-1", plan)
    attempt = runtime.start_worker("worker-1", "task-id")

    worker = CodexWorker(
        runtime,
        binary=r"C:\\Program Files\\Codex\\codex.exe",
        cwd=workspace / "task-dir",
        # sandbox="workspace-write" only from trusted host configuration.
        # hook_spool=fresh_empty_spool,  # optional; one new empty spool per run.
    )
    observation = worker.run(
        task_id="task-id",
        attempt_id=attempt["attempt_id"],
        prompt="Inspect the checkout and report the observed result.",
    )
    # observation["status"] is "observed"; task remains running and the
    # exposure remains pre_registered until an independent reconciliation.

Recovery after a crash/restart (never spawns a process)::

    reopened = LocalRuntime(db_path, workspace)
    recovery = recover_interrupted(reopened, attempt_id=attempt["attempt_id"])
    # Before the attempt deadline this marks the run/exposure unknown and waits;
    # after the deadline it also drives runtime.timeout(...), leaving the task
    # in reconciliation_required for the existing review workflow.

Trusted-process injection
-------------------------
``CodexWorker(..., launcher=...)`` accepts a host-supplied callable with the
same keyword contract as ``subprocess.Popen``.  It is intended for local
supervision, sandbox wrappers or tests; it is never read from plan/spec data.
The default launcher is ``subprocess.Popen`` with ``shell=False``.  The prompt
is written as UTF-8 to the child's stdin and stdin is closed; no prompt is put
in argv.  The observed argv shape is::

    <absolute-codex> -a never exec --json --ephemeral --ignore-user-config
    --disable hooks --no-subagents --sandbox read-only --skip-git-repo-check -

``--disable hooks`` is omitted when a fresh empty per-run ``hook_spool`` is
supplied; the worker claims that spool with an exclusive durable owner marker
before launch and rejects existing valid frames or an existing marker.
``--no-subagents`` is omitted only by explicit host configuration.  The worker
never accepts danger/full-access or hook-trust bypass flags from plan input.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import os
import re
import subprocess
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

from .codex_events import (
    ingest_observation,
    normalize_exec,
    register_prelaunch_exposure,
)
from .codex_hooks import read_hook_spool
from .b_pilot import (
    RegistrationBlocked,
    assert_dispatch_authority,
    consume_dispatch_ticket,
    read_dispatch_ticket,
    read_instance,
    register_worker_launch,
    registration_for_ticket,
    verify_worker_launch,
)
from .recovery_package import recovery_package

__all__ = [
    "CODEX_VERSION",
    "CodexWorker",
    "CodexWorkerError",
    "recover_interrupted",
]

CODEX_VERSION = "0.179.0"
_DEFAULT_RUN_TIMEOUT_SECONDS = 60.0
_DEFAULT_PROBE_TIMEOUT_SECONDS = 10.0
_DEFAULT_TERMINATE_GRACE_SECONDS = 1.0
_DEFAULT_IO_JOIN_SECONDS = 1.0
_DEFAULT_POLL_INTERVAL_SECONDS = 0.02
_DEFAULT_HOOK_DRAIN_SECONDS = 0.05
_DEFAULT_MAX_LINE_BYTES = 1_000_000
_MAX_PROBE_BYTES = 256
_READ_CHUNK_BYTES = 65_536
_RUN_MARKER_KIND = "codex_worker_run"
_RUN_MARKER_PREFIX = "codex_worker_run:"
_SPOOL_OWNER_MARKER = ".dart-codex-worker-spool-owner"
_SPOOL_OWNER_KIND = "dart.codex_worker.spool_owner"
_SPOOL_OWNER_VERSION = 1
_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")
_VERSION_RE = re.compile(
    r"(?:codex(?:-cli)?\s+)?([0-9]+\.[0-9]+\.[0-9]+"
    r"(?:[-+][A-Za-z0-9.-]+)?)"
)
_ALLOWED_SANDBOXES = frozenset({"read-only", "workspace-write"})
_ACTIVE_PHASES = frozenset({"claimed", "prepared", "running"})


class CodexWorkerError(RuntimeError):
    """Fixed, non-sensitive worker validation/probe failure."""


def _is_finite_number(value: Any) -> bool:
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(float(value))
    )


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_json(value: Any) -> str:
    encoded = json.dumps(
        value,
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("ascii")
    return _sha256_bytes(encoded)


def _error_type(exc: BaseException) -> str:
    name = type(exc).__name__
    return name[:64] if isinstance(name, str) and name else "Exception"


def _runtime_clock(runtime: Any) -> float:
    clock = getattr(runtime, "clock", None)
    if not callable(clock):
        clock = getattr(runtime, "_now", None)
    if not callable(clock):
        raise TypeError("runtime must expose a callable clock")
    value = clock()
    if not _is_finite_number(value):
        raise ValueError("runtime clock must return a finite number")
    return float(value)


def _require_identifier(value: Any, label: str) -> str:
    if not isinstance(value, str) or _ID_RE.fullmatch(value) is None:
        raise ValueError(f"{label} must be a bounded identifier")
    return value


def _require_positive_seconds(value: Any, label: str) -> float:
    if not _is_finite_number(value) or float(value) <= 0:
        raise ValueError(f"{label} must be a finite positive number")
    return float(value)


def _require_nonnegative_seconds(value: Any, label: str) -> float:
    if not _is_finite_number(value) or float(value) < 0:
        raise ValueError(f"{label} must be a finite non-negative number")
    return float(value)


def _require_line_limit(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError("max_line_bytes must be a positive integer")
    return value


def _resolve_binary(value: Any) -> Path:
    if not isinstance(value, (str, os.PathLike)):
        raise TypeError("binary must be an absolute filesystem path")
    raw = os.fspath(value)
    if not isinstance(raw, str) or not raw:
        raise ValueError("binary must be a non-empty absolute filesystem path")
    path = Path(raw)
    if not path.is_absolute():
        raise ValueError("binary must be an explicit absolute path")
    try:
        resolved = path.resolve(strict=True)
    except OSError as exc:
        raise ValueError("binary must name an existing file") from exc
    if not resolved.is_file():
        raise ValueError("binary must name an existing file")
    return resolved


def _resolve_cwd(value: Any, workspace: Any) -> tuple[Path, Path]:
    try:
        root = Path(os.fspath(workspace)).resolve(strict=True)
    except (OSError, TypeError, ValueError) as exc:
        raise ValueError("runtime workspace must be an existing directory") from exc
    if not root.is_dir():
        raise ValueError("runtime workspace must be an existing directory")
    if value is None:
        return root, root
    if not isinstance(value, (str, os.PathLike)):
        raise TypeError("cwd must be a filesystem path")
    raw = os.fspath(value)
    if not isinstance(raw, str) or not raw:
        raise ValueError("cwd must be a non-empty filesystem path")
    requested = Path(raw)
    if not requested.is_absolute():
        raise ValueError("cwd must be an explicit absolute path")
    try:
        cwd = requested.resolve(strict=True)
    except OSError as exc:
        raise ValueError("cwd must name an existing directory") from exc
    if not cwd.is_dir():
        raise ValueError("cwd must name an existing directory")
    try:
        cwd.relative_to(root)
    except ValueError as exc:
        raise ValueError("cwd must be inside the runtime workspace") from exc
    return cwd, root


def _validate_hook_spool(spool: Any) -> Path | None:
    if spool is None:
        return None
    path = Path(os.fspath(spool))
    try:
        iterator = read_hook_spool(path)
    except (OSError, TypeError, ValueError) as exc:
        raise ValueError(
            "hook_spool must be an existing private spool directory"
        ) from exc
    close = getattr(iterator, "close", None)
    if callable(close):
        close()
    return path


def _spool_has_valid_frames(spool: Path) -> bool:
    iterator = read_hook_spool(spool)
    try:
        return next(iterator, None) is not None
    finally:
        _close_quietly(iterator)


def _sanitize_version(output: Any) -> str | None:
    if isinstance(output, bytes):
        if len(output) > _MAX_PROBE_BYTES:
            return None
        try:
            text = output.decode("utf-8")
        except UnicodeDecodeError:
            return None
    elif isinstance(output, str):
        if len(output.encode("utf-8", errors="ignore")) > _MAX_PROBE_BYTES:
            return None
        text = output
    else:
        return None
    match = _VERSION_RE.fullmatch(text.strip())
    return match.group(1) if match is not None else None


def _default_version_probe(binary: str, timeout: float) -> str:
    completed = subprocess.run(
        [binary, "--version"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        shell=False,
        check=False,
        timeout=timeout,
    )
    if completed.returncode != 0:
        raise CodexWorkerError("version probe exited non-zero")
    output = completed.stdout
    if not isinstance(output, (bytes, bytearray)):
        raise CodexWorkerError("version probe returned no text")
    data = bytes(output[:_MAX_PROBE_BYTES])
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise CodexWorkerError("version probe returned invalid UTF-8") from exc


def _coerce_returncode(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _coerce_pid(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        return None
    return value


def _initial_process_observation() -> dict[str, Any]:
    return {
        "started": False,
        "pid": None,
        "returncode": None,
        "timed_out": False,
        "terminated": False,
        "killed": False,
        "stdout_lines": 0,
        "exec_observations": 0,
        "hook_observations": 0,
        "ignored_lines": 0,
        "oversized_lines": 0,
        "stderr_bytes": 0,
        "stdin_bytes": 0,
        "stdin_closed": False,
        "stream_errors": 0,
        "ingest_errors": 0,
        "hook_pump_errors": 0,
        "join_timeouts": 0,
        "marker_update_errors": 0,
        "error_type": None,
    }


class _Counters:
    """Thread-safe bounded counters; no raw stream bytes are ever stored."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._values = _initial_process_observation()

    def add(self, key: str, amount: int = 1) -> None:
        with self._lock:
            current = self._values.get(key, 0)
            if isinstance(current, bool) or not isinstance(current, int):
                current = 0
            self._values[key] = current + int(amount)

    def set(self, key: str, value: Any) -> None:
        with self._lock:
            self._values[key] = value

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return copy.deepcopy(self._values)


def _read_some(stream: Any, limit: int) -> bytes:
    """Read one available chunk without waiting to fill a large buffer."""

    if stream is None:
        return b""
    read1 = getattr(stream, "read1", None)
    if callable(read1):
        chunk = read1(limit)
    else:
        readline = getattr(stream, "readline", None)
        if callable(readline):
            chunk = readline(limit)
        else:
            read = getattr(stream, "read", None)
            if not callable(read):
                raise TypeError("stream has no readable method")
            chunk = read(limit)
    if chunk in (None, b"", ""):
        return b""
    if isinstance(chunk, str):
        return chunk.encode("utf-8")
    if not isinstance(chunk, (bytes, bytearray, memoryview)):
        raise TypeError("stream returned a non-text chunk")
    return bytes(chunk)


def _iter_bounded_lines(
    stream: Any, max_bytes: int
) -> Iterable[tuple[int, bytes | None]]:
    """Yield ``(line_number, content_or_None_if_oversized)`` with bounded RAM."""

    buffer = bytearray()
    discarding = False
    line_number = 0
    while True:
        chunk = _read_some(stream, _READ_CHUNK_BYTES)
        if not chunk:
            break
        start = 0
        while start < len(chunk):
            newline = chunk.find(b"\n", start)
            if newline < 0:
                segment = chunk[start:]
                if not discarding:
                    if len(buffer) + len(segment) > max_bytes:
                        buffer.clear()
                        discarding = True
                    else:
                        buffer.extend(segment)
                break
            segment = chunk[start:newline]
            line_number += 1
            if discarding:
                discarding = False
                buffer.clear()
                yield line_number, None
            elif len(buffer) + len(segment) > max_bytes:
                buffer.clear()
                yield line_number, None
            else:
                buffer.extend(segment)
                if buffer.endswith(b"\r"):
                    buffer.pop()
                yield line_number, bytes(buffer)
                buffer.clear()
            start = newline + 1
    if discarding:
        line_number += 1
        yield line_number, None
    elif buffer:
        line_number += 1
        if buffer.endswith(b"\r"):
            buffer.pop()
        yield line_number, bytes(buffer)


def _close_quietly(stream: Any) -> None:
    close = getattr(stream, "close", None)
    if callable(close):
        try:
            close()
        except Exception:
            pass


class CodexWorker:
    """Run one official local Codex turn on an existing worker attempt.

    ``runtime`` must be an open :class:`dart_core.runtime.LocalRuntime` (or a
    compatible runtime exposing the existing store/task/exposure methods).
    ``binary`` must be an explicit absolute path; its ``--version`` probe must
    report exactly ``0.179.0``.  ``cwd`` defaults to the runtime workspace and
    is rejected if it resolves outside that workspace.

    ``sandbox="workspace-write"`` is available only as explicit trusted host
    configuration passed to this constructor (never read from plan/spec
    input).  ``ignore_user_config`` defaults to true.  ``allow_subagents``
    defaults to false (adds ``--no-subagents``); when true the flag is omitted
    so native parent Hook metadata may still be observed.  Supplying a
    ``hook_spool`` enables hooks for the run and drains that existing private
    spool while the process runs and after it exits.  The spool must be new and
    empty for this run: an existing valid frame or durable owner marker is
    rejected, and the per-run owner marker is created exclusively before the
    launcher is called and is never removed or reused.  After a failed run,
    create a different empty spool for manual reconciliation; never rerun an
    already claimed attempt.

    ``launcher`` and ``version_probe`` are trusted host/test injection points.
    The launcher receives ``(argv, **popen_kwargs)`` including ``shell=False``,
    ``stdin/stdout/stderr=subprocess.PIPE`` and the validated ``cwd``.  The
    version probe receives the absolute binary string and returns the CLI's
    version text.  Neither is sourced from a plan or model output.
    """

    def __init__(
        self,
        runtime: Any,
        *,
        binary: Any,
        cwd: Any = None,
        sandbox: str = "read-only",
        ignore_user_config: bool = True,
        allow_subagents: bool = False,
        hook_spool: Any = None,
        run_timeout_seconds: float = _DEFAULT_RUN_TIMEOUT_SECONDS,
        probe_timeout_seconds: float = _DEFAULT_PROBE_TIMEOUT_SECONDS,
        terminate_grace_seconds: float = _DEFAULT_TERMINATE_GRACE_SECONDS,
        io_join_seconds: float = _DEFAULT_IO_JOIN_SECONDS,
        poll_interval_seconds: float = _DEFAULT_POLL_INTERVAL_SECONDS,
        max_line_bytes: int = _DEFAULT_MAX_LINE_BYTES,
        hook_drain_seconds: float = _DEFAULT_HOOK_DRAIN_SECONDS,
        max_hook_frames_per_pump: int = 256,
        env: Mapping[str, str] | None = None,
        launcher: Callable[..., Any] | None = None,
        version_probe: Callable[[str], Any] | None = None,
        binding_id: str | None = None,
        recovery_db: Any = None,
        writer_id: str | None = None,
        ticket_id: str | None = None,
        c_controlled: bool = False,
        c_tree_factory: Callable[[], Any] | None = None,
    ) -> None:
        if runtime is None or not hasattr(runtime, "store"):
            raise TypeError("runtime must expose the existing durable Store")
        if sandbox not in _ALLOWED_SANDBOXES:
            raise ValueError("sandbox must be read-only or workspace-write")
        if not isinstance(ignore_user_config, bool):
            raise TypeError("ignore_user_config must be a bool")
        if not isinstance(allow_subagents, bool):
            raise TypeError("allow_subagents must be a bool")
        if launcher is not None and not callable(launcher):
            raise TypeError("launcher must be callable or None")
        if version_probe is not None and not callable(version_probe):
            raise TypeError("version_probe must be callable or None")
        if env is not None:
            if not isinstance(env, Mapping):
                raise TypeError("env must be a mapping or None")
            clean_env: dict[str, str] | None = {}
            for key, value in env.items():
                if not isinstance(key, str) or not key or not isinstance(value, str):
                    raise ValueError("env keys and values must be strings")
                clean_env[key] = value
        else:
            clean_env = None
        if binding_id is not None and (
            not isinstance(binding_id, str) or not binding_id.strip()
        ):
            raise ValueError("binding_id must be a non-empty string or None")
        if recovery_db is not None:
            recovery_db = Path(recovery_db).resolve()
        if writer_id is not None and (
            not isinstance(writer_id, str) or not writer_id.strip()
        ):
            raise ValueError("writer_id must be a non-empty string or None")
        if ticket_id is not None and (
            not isinstance(ticket_id, str) or not ticket_id.strip()
        ):
            raise ValueError("ticket_id must be a non-empty string or None")
        if not isinstance(c_controlled, bool):
            raise TypeError("c_controlled must be a bool")
        if c_tree_factory is not None and not callable(c_tree_factory):
            raise TypeError("c_tree_factory must be callable or None")
        if c_controlled and launcher is not None:
            raise ValueError(
                "c_controlled uses a ControlledTree launcher; a raw launcher is forbidden"
            )
        if c_tree_factory is not None and not c_controlled:
            raise ValueError("c_tree_factory requires c_controlled=True")

        self.runtime = runtime
        self.binary = _resolve_binary(binary)
        self.cwd, self._workspace = _resolve_cwd(cwd, runtime.workspace)
        self.sandbox = sandbox
        self.ignore_user_config = ignore_user_config
        self.allow_subagents = allow_subagents
        self.hook_spool = _validate_hook_spool(hook_spool)
        self.run_timeout_seconds = _require_positive_seconds(
            run_timeout_seconds, "run_timeout_seconds"
        )
        self.probe_timeout_seconds = _require_positive_seconds(
            probe_timeout_seconds, "probe_timeout_seconds"
        )
        self.terminate_grace_seconds = _require_positive_seconds(
            terminate_grace_seconds, "terminate_grace_seconds"
        )
        self.io_join_seconds = _require_positive_seconds(
            io_join_seconds, "io_join_seconds"
        )
        self.poll_interval_seconds = _require_positive_seconds(
            poll_interval_seconds, "poll_interval_seconds"
        )
        self.max_line_bytes = _require_line_limit(max_line_bytes)
        self.hook_drain_seconds = _require_nonnegative_seconds(
            hook_drain_seconds, "hook_drain_seconds"
        )
        if (
            isinstance(max_hook_frames_per_pump, bool)
            or not isinstance(max_hook_frames_per_pump, int)
            or max_hook_frames_per_pump <= 0
        ):
            raise ValueError("max_hook_frames_per_pump must be a positive integer")
        self.max_hook_frames_per_pump = max_hook_frames_per_pump
        self._env = clean_env
        self._launcher = launcher if launcher is not None else subprocess.Popen
        self._version_probe = version_probe
        self.binding_id = binding_id
        self.recovery_db = recovery_db
        self.writer_id = writer_id
        self.ticket_id = ticket_id
        self.c_controlled = c_controlled
        self._c_tree_factory = c_tree_factory

    # ------------------------------------------------------------------
    # Public helpers
    # ------------------------------------------------------------------
    def _new_c_tree(self) -> Any:
        """Return one fresh ControlledTree (or a host/test injected factory)."""

        if self._c_tree_factory is not None:
            return self._c_tree_factory()
        from .c_tree import ControlledTree

        return ControlledTree()

    def build_argv(self) -> list[str]:
        """Return the exact fixed argument vector; prompt is never included."""

        argv = [
            str(self.binary),
            "-a",
            "never",
            "exec",
            "--json",
            "--ephemeral",
        ]
        if self.ignore_user_config:
            argv.append("--ignore-user-config")
        if self.hook_spool is None:
            argv.extend(["--disable", "hooks"])
        if not self.allow_subagents:
            argv.append("--no-subagents")
        argv.extend(
            [
                "--sandbox",
                self.sandbox,
                "--skip-git-repo-check",
                "-",
            ]
        )
        return argv

    def probe(self) -> dict[str, Any]:
        """Probe the explicit binary with ``--version`` and return bounded data.

        This never starts ``codex exec`` and never returns raw probe output.
        The default probe is a finite-timeout local subprocess; tests/hosts may
        inject ``version_probe``.
        """

        try:
            if self._version_probe is None:
                output = _default_version_probe(
                    str(self.binary), self.probe_timeout_seconds
                )
            else:
                output = self._version_probe(str(self.binary))
        except subprocess.TimeoutExpired:
            return {
                "ok": False,
                "binary": str(self.binary),
                "version": None,
                "expected_version": CODEX_VERSION,
                "reason": "probe_timeout",
                "error_type": "TimeoutExpired",
            }
        except Exception as exc:
            return {
                "ok": False,
                "binary": str(self.binary),
                "version": None,
                "expected_version": CODEX_VERSION,
                "reason": "probe_failed",
                "error_type": _error_type(exc),
            }
        version = _sanitize_version(output)
        ok = version == CODEX_VERSION
        if ok:
            reason = "ok"
        elif version is None:
            reason = "unrecognized_version_output"
        else:
            reason = "version_mismatch"
        return {
            "ok": ok,
            "binary": str(self.binary),
            "version": version,
            "expected_version": CODEX_VERSION,
            "reason": reason,
            "error_type": None,
        }

    def recover_interrupted(
        self, attempt_id: str | None = None, *, task_id: str | None = None
    ) -> dict[str, Any]:
        """Delegate to :func:`recover_interrupted`; never spawns a process."""

        return recover_interrupted(
            self.runtime, attempt_id=attempt_id, task_id=task_id
        )

    # ------------------------------------------------------------------
    # Claim / marker persistence
    # ------------------------------------------------------------------
    @staticmethod
    def _marker_id(attempt_id: str) -> str:
        return f"{_RUN_MARKER_PREFIX}{attempt_id}"

    @staticmethod
    def _run_id_for(attempt_id: str) -> str:
        run_id = f"codex-{attempt_id}"
        if _ID_RE.fullmatch(run_id) is None:
            raise ValueError("attempt_id cannot form a stable run identity")
        return run_id

    def _read_binding(self, task_id: str, attempt_id: str) -> tuple[dict, dict]:
        attempt = self.runtime.get("activity_attempts", attempt_id)
        if not isinstance(attempt, dict) or attempt.get("kind") != "worker":
            raise ValueError(f"unknown worker attempt: {attempt_id!r}")
        if attempt.get("id", attempt_id) != attempt_id:
            raise ValueError("worker attempt identity mismatch")
        if attempt.get("task_id") != task_id:
            raise ValueError("worker attempt does not belong to task")
        task = self.runtime.get("tasks", task_id)
        if not isinstance(task, dict):
            raise ValueError(f"unknown task: {task_id!r}")
        generation = attempt.get("candidate_generation")
        if (
            isinstance(generation, bool)
            or not isinstance(generation, int)
            or generation < 0
        ):
            raise ValueError("worker attempt has no valid candidate generation")
        return attempt, task

    def _finalize_marker(
        self,
        *,
        attempt_id: str,
        phase: str,
        exposure_id: str | None,
        process: Mapping[str, Any],
        counters: _Counters | None = None,
    ) -> None:
        key = f"codex-worker-phase:{attempt_id}:final"
        marker_id = self._marker_id(attempt_id)
        request = {
            "op": "codex_worker_finalize",
            "marker_id": marker_id,
            "phase": phase,
            "exposure_id": exposure_id,
            "process": copy.deepcopy(dict(process)),
        }

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            row = tx.get("runtime_meta", marker_id)
            if not isinstance(row, dict) or row.get("kind") != _RUN_MARKER_KIND:
                raise ValueError("worker claim marker is missing")
            previous_phase = row.get("phase")
            updated = copy.deepcopy(row)
            updated["phase"] = phase
            if exposure_id is not None:
                updated["exposure_id"] = exposure_id
            updated["process"] = copy.deepcopy(dict(process))
            updated["updated_at"] = _runtime_clock(self.runtime)
            event = {
                "type": "codex_worker.finalized",
                "subject": {
                    "task_id": row.get("task_id"),
                    "attempt_id": row.get("attempt_id"),
                    "candidate_generation": row.get("candidate_generation"),
                    "run_id": row.get("run_id"),
                },
                "data": {
                    "phase": phase,
                    "previous_phase": previous_phase,
                    "process": copy.deepcopy(dict(process)),
                },
                "changes": [
                    {
                        "table": "runtime_meta",
                        "id": marker_id,
                        "value": updated,
                    }
                ],
            }
            return [event], {
                "phase": phase,
                "previous_phase": previous_phase,
                "marker_id": marker_id,
            }

        try:
            self.runtime.store.transact(key, request, decide)
        except Exception:
            if counters is not None:
                counters.add("marker_update_errors")
            raise

    def _record_phase(
        self,
        *,
        attempt_id: str,
        suffix: str,
        phase: str,
        exposure_id: str | None,
        process: Mapping[str, Any],
    ) -> None:
        marker_id = self._marker_id(attempt_id)
        key = f"codex-worker-phase:{attempt_id}:{suffix}"
        request = {
            "op": "codex_worker_phase",
            "marker_id": marker_id,
            "phase": phase,
            "exposure_id": exposure_id,
            "process": copy.deepcopy(dict(process)),
        }

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            row = tx.get("runtime_meta", marker_id)
            if not isinstance(row, dict) or row.get("kind") != _RUN_MARKER_KIND:
                raise ValueError("worker claim marker is missing")
            previous_phase = row.get("phase")
            updated = copy.deepcopy(row)
            updated["phase"] = phase
            if exposure_id is not None:
                updated["exposure_id"] = exposure_id
            updated["process"] = copy.deepcopy(dict(process))
            updated["updated_at"] = _runtime_clock(self.runtime)
            event = {
                "type": "codex_worker.phase_changed",
                "subject": {
                    "task_id": row.get("task_id"),
                    "attempt_id": row.get("attempt_id"),
                    "candidate_generation": row.get("candidate_generation"),
                    "run_id": row.get("run_id"),
                },
                "data": {
                    "phase": phase,
                    "previous_phase": previous_phase,
                    "exposure_id": exposure_id,
                    "process": copy.deepcopy(dict(process)),
                },
                "changes": [
                    {
                        "table": "runtime_meta",
                        "id": marker_id,
                        "value": updated,
                    }
                ],
            }
            return [event], {
                "phase": phase,
                "previous_phase": previous_phase,
                "marker_id": marker_id,
            }

        return self.runtime.store.transact(key, request, decide)

    def _claim(
        self,
        *,
        task_id: str,
        attempt_id: str,
        generation: int,
        run_id: str,
        invocation: Mapping[str, Any],
    ) -> tuple[bool, dict[str, Any] | None]:
        """Atomically claim the attempt; a callback-local flag gates Popen.

        The returned receipt must never be used to decide launch permission:
        a cached receipt never invokes ``decide`` and therefore leaves
        ``fresh["value"]`` false.  A durable existing marker also leaves it
        false even if the command receipt was lost.
        """

        marker_id = self._marker_id(attempt_id)
        claim_key = f"codex-worker-claim:{attempt_id}"
        request = {
            "op": "codex_worker_claim",
            "marker_id": marker_id,
            "task_id": task_id,
            "attempt_id": attempt_id,
            "candidate_generation": generation,
            "run_id": run_id,
            "invocation": copy.deepcopy(dict(invocation)),
        }
        fresh = {"value": False}

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            fresh["value"] = False
            existing = tx.get("runtime_meta", marker_id)
            if existing is not None:
                if not isinstance(existing, dict) or existing.get("kind") != _RUN_MARKER_KIND:
                    raise ValueError("worker claim marker conflicts with runtime metadata")
                return [], {
                    "claimed": False,
                    "reason": "already_claimed",
                    "marker_id": marker_id,
                }
            attempt = tx.get("activity_attempts", attempt_id)
            if not isinstance(attempt, dict) or attempt.get("kind") != "worker":
                raise ValueError(f"unknown worker attempt: {attempt_id!r}")
            if attempt.get("task_id") != task_id:
                raise ValueError("worker attempt does not belong to task")
            if attempt.get("candidate_generation") != generation:
                raise ValueError("candidate generation does not match worker attempt")
            if attempt.get("status") != "started":
                raise ValueError("worker attempt is closed; cannot claim a new run")
            task = tx.get("tasks", task_id)
            if not isinstance(task, dict):
                raise ValueError(f"unknown task: {task_id!r}")
            if task.get("status") != "running":
                raise ValueError("task is not running; cannot claim a Codex worker run")
            if (
                task.get("candidate_attempt_id") != attempt_id
                or task.get("candidate_generation") != generation
            ):
                raise ValueError("worker attempt is not the current candidate generation")
            if task.get("active") is False:
                raise ValueError("task is inactive; cannot claim a Codex worker run")
            if task.get("pause_requested") or task.get("cancel_requested"):
                raise ValueError("task control state blocks a Codex worker claim")
            require_control = getattr(self.runtime, "_require_control", None)
            if callable(require_control):
                require_control(tx, task_id)
            now = _runtime_clock(self.runtime)
            process = _initial_process_observation()
            row = {
                "id": marker_id,
                "kind": _RUN_MARKER_KIND,
                "task_id": task_id,
                "attempt_id": attempt_id,
                "candidate_generation": generation,
                "run_id": run_id,
                "phase": "claimed",
                "exposure_id": None,
                "invocation": copy.deepcopy(dict(invocation)),
                "process": process,
                "created_at": now,
                "updated_at": now,
            }
            event = {
                "type": "codex_worker.claimed",
                "subject": {
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                    "candidate_generation": generation,
                    "run_id": run_id,
                },
                "data": {
                    "phase": "claimed",
                    "invocation": copy.deepcopy(dict(invocation)),
                },
                "changes": [
                    {
                        "table": "runtime_meta",
                        "id": marker_id,
                        "value": row,
                    }
                ],
            }
            fresh["value"] = True
            return [event], {
                "claimed": True,
                "marker_id": marker_id,
                "phase": "claimed",
            }

        self.runtime.store.transact(claim_key, request, decide)
        row = self.runtime.get("runtime_meta", marker_id)
        if row is not None and not isinstance(row, dict):
            raise ValueError("worker claim marker is corrupt")
        return bool(fresh["value"]), copy.deepcopy(row) if isinstance(row, dict) else None

    # ------------------------------------------------------------------
    # Process helpers
    # ------------------------------------------------------------------
    def _pump_hooks(
        self,
        *,
        task_id: str,
        attempt_id: str,
        generation: int,
        run_id: str,
        seen: set[str],
        receipts: list[dict[str, Any]],
        counters: _Counters,
        limit: int | None,
    ) -> int:
        if self.hook_spool is None:
            return 0
        added = 0
        iterator: Any = None
        try:
            iterator = read_hook_spool(self.hook_spool)
            for observation_id, event in iterator:
                if observation_id in seen:
                    continue
                try:
                    receipt = ingest_observation(
                        self.runtime,
                        task_id=task_id,
                        attempt_id=attempt_id,
                        candidate_generation=generation,
                        run_id=run_id,
                        source="codex-hook",
                        observation_id=observation_id,
                        event=event,
                    )
                except Exception:
                    counters.add("ingest_errors")
                    continue
                seen.add(observation_id)
                receipts.append(receipt)
                counters.add("hook_observations")
                added += 1
                if limit is not None and added >= limit:
                    break
        except Exception:
            counters.add("hook_pump_errors")
        finally:
            if iterator is not None:
                _close_quietly(iterator)
        return added

    def _read_stdout(
        self,
        stream: Any,
        *,
        task_id: str,
        attempt_id: str,
        generation: int,
        run_id: str,
        counters: _Counters,
        receipts: list[dict[str, Any]],
    ) -> None:
        try:
            if stream is None:
                counters.add("stream_errors")
                return
            for line_number, raw_line in _iter_bounded_lines(
                stream, self.max_line_bytes
            ):
                counters.add("stdout_lines")
                if raw_line is None:
                    counters.add("oversized_lines")
                    counters.add("ignored_lines")
                    continue
                text = raw_line.strip()
                if not text:
                    counters.add("ignored_lines")
                    continue
                try:
                    decoded = text.decode("utf-8-sig")
                    payload = json.loads(decoded)
                except (UnicodeDecodeError, ValueError, TypeError, RecursionError):
                    counters.add("ignored_lines")
                    continue
                if not isinstance(payload, dict):
                    counters.add("ignored_lines")
                    continue
                observation = normalize_exec(payload)
                if observation is None:
                    counters.add("ignored_lines")
                    continue
                try:
                    receipt = ingest_observation(
                        self.runtime,
                        task_id=task_id,
                        attempt_id=attempt_id,
                        candidate_generation=generation,
                        run_id=run_id,
                        source="codex-exec",
                        observation_id=f"exec-{line_number}",
                        event=observation,
                    )
                except Exception:
                    counters.add("ingest_errors")
                    continue
                receipts.append(receipt)
                counters.add("exec_observations")
        except Exception:
            counters.add("stream_errors")
        finally:
            _close_quietly(stream)

    def _drain_stderr(self, stream: Any, counters: _Counters) -> None:
        try:
            if stream is None:
                counters.add("stream_errors")
                return
            total = 0
            while True:
                chunk = _read_some(stream, _READ_CHUNK_BYTES)
                if not chunk:
                    break
                total += len(chunk)
            counters.add("stderr_bytes", total)
        except Exception:
            counters.add("stream_errors")
        finally:
            _close_quietly(stream)

    def _write_stdin(
        self, stdin: Any, prompt_bytes: bytes, counters: _Counters
    ) -> None:
        closed = False
        written = 0
        try:
            if stdin is None:
                raise OSError("child stdin pipe is unavailable")
            view = memoryview(prompt_bytes)
            while view:
                try:
                    count = stdin.write(view)
                except TypeError:
                    count = stdin.write(view.tobytes())
                if count is None:
                    written += len(view)
                    break
                if isinstance(count, bool) or not isinstance(count, int) or count <= 0:
                    raise OSError("child stdin accepted no bytes")
                written += count
                view = view[count:]
            flush = getattr(stdin, "flush", None)
            if callable(flush):
                flush()
        except Exception:
            counters.add("stream_errors")
        finally:
            if stdin is not None:
                _close_quietly(stdin)
                closed = bool(getattr(stdin, "closed", True))
            counters.set("stdin_bytes", written)
            counters.set("stdin_closed", closed)

    def _terminate_owned(
        self, proc: Any, counters: _Counters
    ) -> tuple[int | None, bool, bool]:
        terminated = False
        killed = False
        returncode = _coerce_returncode(proc.poll())
        if returncode is not None:
            return returncode, terminated, killed
        try:
            terminate = getattr(proc, "terminate", None)
            if callable(terminate):
                terminate()
                terminated = True
        except Exception:
            counters.add("stream_errors")
        try:
            returncode = _coerce_returncode(
                proc.wait(timeout=self.terminate_grace_seconds)
            )
        except subprocess.TimeoutExpired:
            returncode = _coerce_returncode(proc.poll())
        except Exception:
            counters.add("stream_errors")
            returncode = _coerce_returncode(proc.poll())
        if returncode is None:
            try:
                kill = getattr(proc, "kill", None)
                if callable(kill):
                    kill()
                    killed = True
            except Exception:
                counters.add("stream_errors")
            try:
                returncode = _coerce_returncode(
                    proc.wait(timeout=self.terminate_grace_seconds)
                )
            except subprocess.TimeoutExpired:
                returncode = _coerce_returncode(proc.poll())
            except Exception:
                counters.add("stream_errors")
                returncode = _coerce_returncode(proc.poll())
        if returncode is None:
            returncode = _coerce_returncode(proc.poll())
        return returncode, terminated, killed

    @staticmethod
    def _join_threads(threads: list[threading.Thread], timeout: float) -> None:
        deadline = time.monotonic() + timeout
        for thread in threads:
            remaining = max(0.0, deadline - time.monotonic())
            thread.join(remaining)

    # ------------------------------------------------------------------
    # Result assembly
    # ------------------------------------------------------------------
    def _status_view(
        self, task_id: str, attempt_id: str, exposure_id: str | None
    ) -> dict[str, Any]:
        task = self.runtime.get("tasks", task_id)
        attempt = self.runtime.get("activity_attempts", attempt_id)
        exposure = (
            self.runtime.get("side_effect_exposures", exposure_id)
            if exposure_id is not None
            else None
        )
        return {
            "task_status": task.get("status") if isinstance(task, dict) else None,
            "attempt_status": attempt.get("status")
            if isinstance(attempt, dict)
            else None,
            "exposure_status": exposure.get("status")
            if isinstance(exposure, dict)
            else None,
            "exposure_outcome": exposure.get("outcome")
            if isinstance(exposure, dict)
            else None,
            "exposure_closed": bool(
                isinstance(exposure, dict)
                and (
                    exposure.get("closed") is True
                    or exposure.get("status") == "closed"
                )
            ),
        }

    def _replay_result(
        self,
        row: Mapping[str, Any] | None,
        *,
        task_id: str,
        attempt_id: str,
        generation: int,
        run_id: str,
    ) -> dict[str, Any]:
        row_dict = copy.deepcopy(dict(row)) if isinstance(row, Mapping) else {}
        exposure_id = row_dict.get("exposure_id")
        if not isinstance(exposure_id, str):
            exposure_id = None
        status = self._status_view(task_id, attempt_id, exposure_id)
        return {
            "status": "already_claimed",
            "outcome": row_dict.get("phase", "unknown"),
            "spawned": False,
            "task_id": task_id,
            "attempt_id": attempt_id,
            "candidate_generation": generation,
            "run_id": run_id,
            "phase": row_dict.get("phase", "unknown"),
            "exposure_id": exposure_id,
            "process": copy.deepcopy(row_dict.get("process", {})),
            "invocation": copy.deepcopy(row_dict.get("invocation", {})),
            "observations": [],
            "hook_observations": [],
            "candidate_submission": None,
            "probe": None,
            "marker": row_dict,
            **status,
        }

    def _make_result(
        self,
        *,
        status: str,
        phase: str,
        spawned: bool,
        task_id: str,
        attempt_id: str,
        generation: int,
        run_id: str,
        exposure_id: str | None,
        process: Mapping[str, Any],
        observations: list[dict[str, Any]],
        hook_observations: list[dict[str, Any]],
        probe_result: Mapping[str, Any] | None,
        candidate_submission: dict[str, Any] | None,
        marker_update_errors: int = 0,
    ) -> dict[str, Any]:
        process_obs = copy.deepcopy(dict(process))
        process_obs["marker_update_errors"] = int(
            process_obs.get("marker_update_errors", 0)
        ) + int(marker_update_errors)
        return {
            "status": status,
            "outcome": phase,
            "spawned": spawned,
            "task_id": task_id,
            "attempt_id": attempt_id,
            "candidate_generation": generation,
            "run_id": run_id,
            "phase": phase,
            "exposure_id": exposure_id,
            "process": process_obs,
            "observations": copy.deepcopy(observations),
            "hook_observations": copy.deepcopy(hook_observations),
            "candidate_submission": copy.deepcopy(candidate_submission),
            "probe": copy.deepcopy(dict(probe_result))
            if probe_result is not None
            else None,
            **self._status_view(task_id, attempt_id, exposure_id),
        }

    # ------------------------------------------------------------------
    # Main entry
    # ------------------------------------------------------------------
    def run_recovery(
        self,
        project_id: str,
        task_id: str,
        attempt_id: str,
        instruction: str,
        *,
        candidate_key: str | None = None,
        candidate_artifacts: Any = None,
    ) -> dict[str, Any]:
        """Start a fresh Codex session for an existing DART worker attempt."""
        if not isinstance(instruction, str) or not instruction.strip():
            raise ValueError("instruction must be a non-empty caller-supplied string")
        package = recovery_package(self.runtime, project_id, task_id=task_id)
        return self.run(
            task_id,
            attempt_id,
            package["context"] + "\n\n" + instruction,
            candidate_key=candidate_key,
            candidate_artifacts=candidate_artifacts,
        )

    def run(
        self,
        task_id: str,
        attempt_id: str,
        prompt: str,
        *,
        candidate_key: str | None = None,
        candidate_artifacts: Any = None,
    ) -> dict[str, Any]:
        """Claim and execute one Codex turn; return an observation result.

        ``prompt`` is caller input and is sent only over stdin, which is
        closed after the write.  No plan/spec text is consulted for flags or
        prompt.  The stable run id is derived from ``attempt_id``; replaying
        this call returns ``status="already_claimed"`` without probing or
        spawning again.

        If both ``candidate_key`` and ``candidate_artifacts`` are supplied,
        ``submit_candidate`` is called only after an independent Runtime
        reconciliation has already closed this run's exposure.  Otherwise the
        result carries only sanitized observations/status and the exposure
        remains unresolved.  This method never completes a task.
        """

        task_arg = _require_identifier(task_id, "task_id")
        attempt_arg = _require_identifier(attempt_id, "attempt_id")
        if not isinstance(prompt, str) or not prompt:
            raise ValueError("prompt must be a non-empty caller-supplied string")
        if (candidate_key is None) != (candidate_artifacts is None):
            raise ValueError(
                "candidate_key and candidate_artifacts must be supplied together"
            )
        if candidate_key is not None:
            _require_identifier(candidate_key, "candidate_key")

        from .c_control import c_policy_enabled

        c_enabled = c_policy_enabled(self.runtime.store, task_arg)
        if c_enabled and not self.c_controlled:
            raise ValueError(
                "task is C-policy managed; a legacy CodexWorker launch is disabled"
            )
        if self.c_controlled and not c_enabled:
            raise ValueError("c_controlled requires an explicitly enabled C task policy")
        ledger_instance = read_instance(self.runtime)
        if self.c_controlled and ledger_instance is None:
            raise RegistrationBlocked(
                "c_controlled requires a B-registered ledger instance",
                reason="ledger_instance_missing",
            )
        if ledger_instance is not None:
            if self.binding_id is None:
                raise RegistrationBlocked(
                    "registered ledger requires an explicit binding_id",
                    reason="binding_id_required",
                )
            if self.writer_id is None:
                raise RegistrationBlocked(
                    "registered ledger requires an explicit writer_id",
                    reason="writer_id_required",
                )
            if self.recovery_db is None:
                raise RegistrationBlocked(
                    "registered ledger requires an explicit recovery_db location",
                    reason="recovery_db_required",
                )
            if not Path(self.recovery_db).is_file():
                raise RegistrationBlocked(
                    "recovery_db location does not exist",
                    reason="recovery_db_missing",
                )
        else:
            if self.ticket_id is not None:
                raise RegistrationBlocked(
                    "dispatch ticket requires a registered ledger instance",
                    reason="ledger_instance_missing",
                )
            if self.binding_id is not None:
                raise RegistrationBlocked(
                    "binding_id requires a registered ledger instance",
                    reason="ledger_instance_missing",
                )

        attempt, task = self._read_binding(task_arg, attempt_arg)
        generation = attempt["candidate_generation"]
        run_id = self._run_id_for(attempt_arg)
        marker_id = self._marker_id(attempt_arg)
        ticket_row: dict[str, Any] | None = None
        if self.ticket_id is not None:
            ticket_row = read_dispatch_ticket(self.runtime, self.ticket_id)
            if (
                ticket_row.get("task_id") != task_arg
                or ticket_row.get("attempt_id") != attempt_arg
                or ticket_row.get("candidate_generation") != generation
                or ticket_row.get("run_id") != run_id
                or ticket_row.get("binding_id") != self.binding_id
            ):
                raise RegistrationBlocked(
                    "dispatch ticket does not match this worker run",
                    reason="ticket_mismatch",
                )

        existing = self.runtime.get("runtime_meta", marker_id)
        if existing is not None:
            if not isinstance(existing, dict) or existing.get("kind") != _RUN_MARKER_KIND:
                raise ValueError("worker claim marker conflicts with runtime metadata")
            if (
                existing.get("task_id") != task_arg
                or existing.get("candidate_generation") != generation
            ):
                raise ValueError("worker claim binding mismatch")
            pending_ticket = (
                ticket_row is not None and ticket_row.get("status") == "pending"
            )
            if not (pending_ticket and existing.get("phase") == "registered"):
                return self._replay_result(
                    existing,
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    generation=generation,
                    run_id=run_id,
                )
        elif ticket_row is not None:
            raise RegistrationBlocked(
                "dispatch ticket has no pre-registered run marker",
                reason="ticket_marker_missing",
            )

        # Read-only preflight: never claim/spawn for a closed or expired attempt.
        if (
            attempt.get("status") != "started"
            or task.get("status") != "running"
            or task.get("candidate_attempt_id") != attempt_arg
            or task.get("candidate_generation") != generation
        ):
            raise ValueError("worker attempt is not open and current")
        deadline = attempt.get("deadline")
        if not _is_finite_number(deadline):
            raise CodexWorkerError("worker attempt has no finite deadline")
        now = _runtime_clock(self.runtime)
        budget_from_attempt = float(deadline) - now
        if budget_from_attempt <= 0:
            raise CodexWorkerError(
                "worker attempt deadline expired; recover_interrupted is required"
            )

        if self.c_controlled:
            from .c_control import c_worker_gate

            c_gate = c_worker_gate(self.runtime, attempt_arg)
            if not c_gate.get("allowed"):
                raise CodexWorkerError(
                    "C worker authority gate is closed: "
                    + str(c_gate.get("reason"))
                )

        if ledger_instance is not None:
            # Entry authority re-check: current binding head, active writer,
            # required bridges, task controls and durable revocations.  This
            # runs before any probe, ticket consumption or process creation.
            assert_dispatch_authority(
                self.runtime,
                binding_id=self.binding_id,
                writer_id=self.writer_id,
                task_id=task_arg,
                attempt_id=attempt_arg,
                candidate_generation=generation,
                ticket_id=self.ticket_id,
            )

        self._validate_hook_spool_for_run()
        probe_result = self.probe()
        if not probe_result.get("ok"):
            raise CodexWorkerError(
                "Codex binary version probe failed: "
                + str(probe_result.get("reason", "unavailable"))
            )

        argv = self.build_argv()
        prompt_bytes = prompt.encode("utf-8")
        hooks_enabled = self.hook_spool is not None
        invocation = {
            "expected_version": CODEX_VERSION,
            "sandbox": self.sandbox,
            "ignore_user_config": self.ignore_user_config,
            "allow_subagents": self.allow_subagents,
            "hooks_enabled": hooks_enabled,
            "argv_sha256": _sha256_json(argv),
            "prompt_sha256": _sha256_bytes(prompt_bytes),
            "cwd_sha256": _sha256_bytes(str(self.cwd).encode("utf-8")),
        }
        invocation["digest"] = _sha256_json(invocation)

        bound_registration: dict[str, Any] | None = None
        bound_readback: dict[str, Any] | None = None

        def registration_blocked_result(exc: Exception) -> dict[str, Any]:
            process = _initial_process_observation()
            process["error_type"] = _error_type(exc)
            result = self._make_result(
                status="prelaunch_failed",
                phase="registration_failed",
                spawned=False,
                task_id=task_arg,
                attempt_id=attempt_arg,
                generation=generation,
                run_id=run_id,
                exposure_id=None,
                process=process,
                observations=[],
                hook_observations=[],
                probe_result=probe_result,
                candidate_submission=None,
                marker_update_errors=0,
            )
            result["registration_error"] = {
                "type": _error_type(exc),
                "reason": getattr(exc, "reason", None),
            }
            return result

        if self.ticket_id is not None:
            # Unified controlled first dispatch: the Attempt, candidate, timer,
            # binding, marker, exposure and pending ticket already committed in
            # ONE transaction.  This worker consumes that ticket exactly once.
            try:
                consumed = consume_dispatch_ticket(
                    self.runtime,
                    self.ticket_id,
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    candidate_generation=generation,
                    binding_id=self.binding_id,
                    run_id=run_id,
                    writer_id=self.writer_id,
                )
            except Exception as exc:
                return registration_blocked_result(exc)
            if not consumed.get("fresh"):
                return self._replay_result(
                    existing,
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    generation=generation,
                    run_id=run_id,
                )
            bound_registration = registration_for_ticket(
                self.runtime, self.ticket_id
            )
            fresh = True
            claim_row = self.runtime.get("runtime_meta", marker_id)
        elif self.binding_id is not None:
            # B controlled continuation path for an already-started attempt:
            # claim marker + exposure + registration are written by ONE
            # Store.transact command.  There is no fallback to the legacy
            # two-transaction claim/exposure sequence.
            try:
                bound_registration = register_worker_launch(
                    self.runtime,
                    binding_id=self.binding_id,
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    candidate_generation=generation,
                    run_id=run_id,
                    invocation=invocation,
                    writer_id=self.writer_id,
                )
            except Exception as exc:
                return registration_blocked_result(exc)
            fresh = True
            claim_row = self.runtime.get("runtime_meta", marker_id)
        else:
            try:
                fresh, claim_row = self._claim(
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    generation=generation,
                    run_id=run_id,
                    invocation=invocation,
                )
            except Exception:
                # An idempotency conflict or a rejected claim never spawns.
                raise
            if not fresh:
                row = claim_row
                if isinstance(row, dict) and row.get("task_id") not in (None, task_arg):
                    raise ValueError("worker claim binding mismatch")
                return self._replay_result(
                    row,
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    generation=generation,
                    run_id=run_id,
                )

        if bound_registration is not None:
            # Independent read-only connection must confirm the committed
            # registration before any launcher call.
            bound_readback = verify_worker_launch(
                self.runtime,
                bound_registration,
                recovery_db=self.recovery_db,
            )
            if not bound_readback.get("ok"):
                exposure_id = bound_registration.get("exposure_id")
                process = _initial_process_observation()
                process["error_type"] = "independent_readback_blocked"
                errors = 0
                try:
                    self._finalize_marker(
                        attempt_id=attempt_arg,
                        phase="prelaunch_failed",
                        exposure_id=exposure_id
                        if isinstance(exposure_id, str)
                        else None,
                        process=process,
                    )
                except Exception:
                    errors += 1
                result = self._make_result(
                    status="prelaunch_failed",
                    phase="independent_readback_failed",
                    spawned=False,
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    generation=generation,
                    run_id=run_id,
                    exposure_id=exposure_id
                    if isinstance(exposure_id, str)
                    else None,
                    process=process,
                    observations=[],
                    hook_observations=[],
                    probe_result=probe_result,
                    candidate_submission=None,
                    marker_update_errors=errors,
                )
                result["readback"] = bound_readback
                return result

        # Claim is durable.  Popen is reachable only in the fresh branch below.
        if bound_registration is not None:
            exposure_id = bound_registration.get("exposure_id")
            if not isinstance(exposure_id, str) or not exposure_id:
                raise ValueError("bound prelaunch registration returned no exposure id")
        else:
            try:
                exposure = register_prelaunch_exposure(
                    self.runtime,
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    candidate_generation=generation,
                    run_id=run_id,
                )
                exposure_id = exposure.get("id") if isinstance(exposure, dict) else None
                if not isinstance(exposure_id, str) or not exposure_id:
                    raise ValueError("prelaunch exposure registration returned no id")
            except Exception as exc:
                process = _initial_process_observation()
                process["error_type"] = _error_type(exc)
                errors = 0
                try:
                    self._finalize_marker(
                        attempt_id=attempt_arg,
                        phase="prelaunch_failed",
                        exposure_id=None,
                        process=process,
                    )
                except Exception:
                    errors += 1
                return self._make_result(
                    status="prelaunch_failed",
                    phase="prelaunch_failed",
                    spawned=False,
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    generation=generation,
                    run_id=run_id,
                    exposure_id=None,
                    process=process,
                    observations=[],
                    hook_observations=[],
                    probe_result=probe_result,
                    candidate_submission=None,
                    marker_update_errors=errors,
                )

        prepared_process = _initial_process_observation()
        try:
            self._record_phase(
                attempt_id=attempt_arg,
                suffix="prepared",
                phase="prepared",
                exposure_id=exposure_id,
                process=prepared_process,
            )
        except Exception as exc:
            prepared_process["error_type"] = _error_type(exc)
            errors = 0
            try:
                self._finalize_marker(
                    attempt_id=attempt_arg,
                    phase="prelaunch_failed",
                    exposure_id=exposure_id,
                    process=prepared_process,
                )
            except Exception:
                errors += 1
            return self._make_result(
                status="prelaunch_failed",
                phase="prelaunch_failed",
                spawned=False,
                task_id=task_arg,
                attempt_id=attempt_arg,
                generation=generation,
                run_id=run_id,
                exposure_id=exposure_id,
                process=prepared_process,
                observations=[],
                hook_observations=[],
                probe_result=probe_result,
                candidate_submission=None,
                marker_update_errors=errors,
            )

        # Re-check the attempt budget immediately before the only Popen call
        # that can launch a model turn.
        try:
            live_attempt, live_task = self._read_binding(task_arg, attempt_arg)
            live_now = _runtime_clock(self.runtime)
            live_deadline = live_attempt.get("deadline")
            if not _is_finite_number(live_deadline):
                raise ValueError("invalid attempt deadline")
            live_budget = float(live_deadline) - live_now
            if self.c_controlled:
                from .c_control import c_worker_gate

                live_gate = c_worker_gate(self.runtime, attempt_arg)
                if not live_gate.get("allowed"):
                    raise ValueError(
                        "C worker authority gate closed before launch: "
                        + str(live_gate.get("reason"))
                    )
            if (
                live_attempt.get("status") != "started"
                or live_task.get("status") != "running"
                or live_task.get("candidate_attempt_id") != attempt_arg
                or live_budget <= 0
            ):
                raise ValueError("attempt no longer launchable")
        except Exception as exc:
            process = _initial_process_observation()
            process["error_type"] = _error_type(exc)
            errors = 0
            try:
                self._finalize_marker(
                    attempt_id=attempt_arg,
                    phase="prelaunch_failed",
                    exposure_id=exposure_id,
                    process=process,
                )
            except Exception:
                errors += 1
            return self._make_result(
                status="prelaunch_failed",
                phase="prelaunch_failed",
                spawned=False,
                task_id=task_arg,
                attempt_id=attempt_arg,
                generation=generation,
                run_id=run_id,
                exposure_id=exposure_id,
                process=process,
                observations=[],
                hook_observations=[],
                probe_result=probe_result,
                candidate_submission=None,
                marker_update_errors=errors,
            )

        if bound_registration is not None:
            # Final authority re-check immediately before the launcher: current
            # binding head, active writer, required bridges, task controls and
            # durable revocations.  A change after entry refuses the launch.
            try:
                assert_dispatch_authority(
                    self.runtime,
                    binding_id=self.binding_id,
                    writer_id=self.writer_id,
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    candidate_generation=generation,
                    ticket_id=self.ticket_id,
                )
            except Exception as exc:
                process = _initial_process_observation()
                process["error_type"] = _error_type(exc)
                errors = 0
                try:
                    self._finalize_marker(
                        attempt_id=attempt_arg,
                        phase="prelaunch_failed",
                        exposure_id=exposure_id,
                        process=process,
                    )
                except Exception:
                    errors += 1
                result = self._make_result(
                    status="prelaunch_failed",
                    phase="authority_recheck_failed",
                    spawned=False,
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    generation=generation,
                    run_id=run_id,
                    exposure_id=exposure_id,
                    process=process,
                    observations=[],
                    hook_observations=[],
                    probe_result=probe_result,
                    candidate_submission=None,
                    marker_update_errors=errors,
                )
                result["authority_error"] = {
                    "type": _error_type(exc),
                    "reason": getattr(exc, "reason", None),
                }
                return result
            # Re-read on a fresh read-only connection at the last gate before
            # the launcher.  New events are acceptable only if the original
            # registration cursor digest still verifies and the task/attempt/
            # binding remain current.
            bound_readback = verify_worker_launch(
                self.runtime,
                bound_registration,
                recovery_db=self.recovery_db,
            )
            if not bound_readback.get("ok"):
                process = _initial_process_observation()
                process["error_type"] = "independent_readback_blocked"
                errors = 0
                try:
                    self._finalize_marker(
                        attempt_id=attempt_arg,
                        phase="prelaunch_failed",
                        exposure_id=exposure_id,
                        process=process,
                    )
                except Exception:
                    errors += 1
                result = self._make_result(
                    status="prelaunch_failed",
                    phase="independent_readback_failed",
                    spawned=False,
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    generation=generation,
                    run_id=run_id,
                    exposure_id=exposure_id,
                    process=process,
                    observations=[],
                    hook_observations=[],
                    probe_result=probe_result,
                    candidate_submission=None,
                    marker_update_errors=errors,
                )
                result["readback"] = bound_readback
                return result

        # The spool is exclusively claimed immediately before the only launcher
        # call.  The durable marker is never removed or reused, even on failure.
        try:
            self._reserve_hook_spool(
                task_id=task_arg,
                attempt_id=attempt_arg,
                generation=generation,
                run_id=run_id,
            )
        except Exception as exc:
            process = _initial_process_observation()
            process["error_type"] = _error_type(exc)
            errors = 0
            try:
                self._finalize_marker(
                    attempt_id=attempt_arg,
                    phase="prelaunch_failed",
                    exposure_id=exposure_id,
                    process=process,
                )
            except Exception:
                errors += 1
            return self._make_result(
                status="prelaunch_failed",
                phase="prelaunch_failed",
                spawned=False,
                task_id=task_arg,
                attempt_id=attempt_arg,
                generation=generation,
                run_id=run_id,
                exposure_id=exposure_id,
                process=process,
                observations=[],
                hook_observations=[],
                probe_result=probe_result,
                candidate_submission=None,
                marker_update_errors=errors,
            )

        if self.c_controlled:
            from .c_control import c_worker_budget

            effective_seconds = c_worker_budget(self.runtime, attempt_arg)
            if effective_seconds <= 0:
                raise CodexWorkerError("C worker has no remaining budget")
        else:
            effective_seconds = min(self.run_timeout_seconds, live_budget)
        monotonic_deadline = time.monotonic() + effective_seconds
        popen_kwargs: dict[str, Any] = {
            "cwd": str(self.cwd),
            "stdin": subprocess.PIPE,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "shell": False,
        }
        if self._env is not None:
            popen_kwargs["env"] = dict(self._env)
        tree = None
        try:
            if self.c_controlled:
                tree = self._new_c_tree()
                proc = tree.launch(argv, **popen_kwargs)
            else:
                proc = self._launcher(argv, **popen_kwargs)
            if proc is None or not callable(getattr(proc, "poll", None)):
                raise TypeError("launcher did not return a Popen-like process")
        except Exception as exc:
            process = _initial_process_observation()
            process["error_type"] = _error_type(exc)
            errors = 0
            try:
                self._finalize_marker(
                    attempt_id=attempt_arg,
                    phase="launch_failed",
                    exposure_id=exposure_id,
                    process=process,
                )
            except Exception:
                errors += 1
            if tree is not None:
                try:
                    tree.stop()
                except Exception:
                    pass
                try:
                    tree.close()
                except Exception:
                    pass
            return self._make_result(
                status="launch_failed",
                phase="launch_failed",
                spawned=False,
                task_id=task_arg,
                attempt_id=attempt_arg,
                generation=generation,
                run_id=run_id,
                exposure_id=exposure_id,
                process=process,
                observations=[],
                hook_observations=[],
                probe_result=probe_result,
                candidate_submission=None,
                marker_update_errors=errors,
            )

        pid = _coerce_pid(getattr(proc, "pid", None))
        counters = _Counters()
        counters.set("started", True)
        counters.set("pid", pid)
        counters.set("stdin_closed", False)
        running_process = counters.snapshot()
        marker_errors = 0
        try:
            self._record_phase(
                attempt_id=attempt_arg,
                suffix="running",
                phase="running",
                exposure_id=exposure_id,
                process=running_process,
            )
        except Exception:
            marker_errors += 1

        exec_receipts: list[dict[str, Any]] = []
        hook_receipts: list[dict[str, Any]] = []
        seen_hooks: set[str] = set()
        stdout_thread = threading.Thread(
            target=self._read_stdout,
            kwargs={
                "stream": getattr(proc, "stdout", None),
                "task_id": task_arg,
                "attempt_id": attempt_arg,
                "generation": generation,
                "run_id": run_id,
                "counters": counters,
                "receipts": exec_receipts,
            },
            name=f"codex-stdout-{attempt_arg}",
            daemon=True,
        )
        stderr_thread = threading.Thread(
            target=self._drain_stderr,
            args=(getattr(proc, "stderr", None), counters),
            name=f"codex-stderr-{attempt_arg}",
            daemon=True,
        )
        stdin_thread = threading.Thread(
            target=self._write_stdin,
            args=(getattr(proc, "stdin", None), prompt_bytes, counters),
            name=f"codex-stdin-{attempt_arg}",
            daemon=True,
        )
        threads = [stdout_thread, stderr_thread, stdin_thread]
        c_tree_receipt: dict[str, Any] | None = None
        c_tree_error: str | None = None

        def _stop_c_tree() -> dict[str, Any]:
            nonlocal c_tree_receipt, c_tree_error
            if not self.c_controlled or tree is None:
                return {}
            if c_tree_receipt is not None:
                return c_tree_receipt
            try:
                receipt = tree.stop()
                if not isinstance(receipt, dict):
                    raise TypeError("ControlledTree.stop() did not return a dict")
                c_tree_receipt = copy.deepcopy(receipt)
            except Exception as exc:
                c_tree_error = _error_type(exc)
                c_tree_receipt = {
                    "stopped": False,
                    "active_processes": -1,
                    "receipt_id": "",
                    "error_type": c_tree_error,
                }
            finally:
                try:
                    tree.close()
                except Exception:
                    pass
            return c_tree_receipt

        started_threads: list[threading.Thread] = []
        try:
            for thread in threads:
                thread.start()
                started_threads.append(thread)
        except Exception as exc:
            counters.add("stream_errors")
            if self.c_controlled:
                _stop_c_tree()
                try:
                    returncode = _coerce_returncode(proc.poll())
                except Exception:
                    returncode = None
                terminated = False
                killed = False
            else:
                returncode, terminated, killed = self._terminate_owned(proc, counters)
            self._join_threads(started_threads, self.io_join_seconds)
            process = counters.snapshot()
            process.update(
                {
                    "returncode": returncode,
                    "timed_out": False,
                    "terminated": terminated,
                    "killed": killed,
                    "error_type": _error_type(exc),
                }
            )
            try:
                self._finalize_marker(
                    attempt_id=attempt_arg,
                    phase="launch_failed",
                    exposure_id=exposure_id,
                    process=process,
                )
            except Exception:
                marker_errors += 1
            process = counters.snapshot()
            process.update(
                {
                    "returncode": returncode,
                    "timed_out": False,
                    "terminated": terminated,
                    "killed": killed,
                    "error_type": _error_type(exc),
                }
            )
            if tree is not None:
                try:
                    tree.close()
                except Exception:
                    pass
            return self._make_result(
                status="launch_failed",
                phase="launch_failed",
                spawned=True,
                task_id=task_arg,
                attempt_id=attempt_arg,
                generation=generation,
                run_id=run_id,
                exposure_id=exposure_id,
                process=process,
                observations=exec_receipts,
                hook_observations=hook_receipts,
                probe_result=probe_result,
                candidate_submission=None,
                marker_update_errors=marker_errors,
            )

        timed_out = False
        terminated = False
        killed = False
        returncode: int | None = None
        started_mono = time.monotonic()
        c_block_reason: str | None = None
        try:
            while True:
                self._pump_hooks(
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    generation=generation,
                    run_id=run_id,
                    seen=seen_hooks,
                    receipts=hook_receipts,
                    counters=counters,
                    limit=self.max_hook_frames_per_pump,
                )
                if self.c_controlled:
                    from .c_control import c_worker_gate

                    gate = c_worker_gate(self.runtime, attempt_arg)
                    if not gate.get("allowed"):
                        c_block_reason = str(gate.get("reason"))
                        break
                try:
                    returncode = _coerce_returncode(proc.poll())
                except Exception:
                    counters.add("stream_errors")
                    returncode = None
                if returncode is not None:
                    break
                now_mono = time.monotonic()
                if now_mono >= monotonic_deadline:
                    timed_out = True
                    if self.c_controlled:
                        c_block_reason = "deadline"
                        break
                    returncode, terminated, killed = self._terminate_owned(
                        proc, counters
                    )
                    break
                time.sleep(
                    min(
                        self.poll_interval_seconds,
                        max(0.001, monotonic_deadline - now_mono),
                    )
                )
        except BaseException:
            if self.c_controlled:
                _stop_c_tree()
            raise

        if self.c_controlled:
            _stop_c_tree()

        self._join_threads(threads, self.io_join_seconds)
        for thread in threads:
            if thread.is_alive():
                counters.add("join_timeouts")

        if self.hook_spool is not None:
            self._pump_hooks(
                task_id=task_arg,
                attempt_id=attempt_arg,
                generation=generation,
                run_id=run_id,
                seen=seen_hooks,
                receipts=hook_receipts,
                counters=counters,
                limit=None,
            )
            if self.hook_drain_seconds > 0:
                time.sleep(self.hook_drain_seconds)
                self._pump_hooks(
                    task_id=task_arg,
                    attempt_id=attempt_arg,
                    generation=generation,
                    run_id=run_id,
                    seen=seen_hooks,
                    receipts=hook_receipts,
                    counters=counters,
                    limit=None,
                )

        candidate_submission: dict[str, Any] | None = None
        c_final: dict[str, Any] | None = None
        c_stop: dict[str, Any] | None = None
        if self.c_controlled:
            from .c_control import (
                read_c_attempt,
                record_c_candidate,
                record_c_stop_proof,
                revoke_c_attempt,
                settle_c_task,
                trusted_c_in_flight_requests,
            )

            clean_exit = (
                returncode is not None and not timed_out and c_block_reason is None
            )
            if candidate_key is not None and clean_exit:
                try:
                    locked = record_c_candidate(
                        self.runtime,
                        key=f"c-worker-candidate:{attempt_arg}",
                        attempt_id=attempt_arg,
                        artifacts=candidate_artifacts,
                    )
                    if not locked.get("locked"):
                        candidate_submission = {
                            "submitted": False,
                            "reason": str(locked.get("outcome") or "candidate_not_locked"),
                        }
                except Exception as exc:
                    candidate_submission = {
                        "submitted": False,
                        "reason": "c_record_candidate_failed",
                        "error_type": _error_type(exc),
                    }
            try:
                settled = settle_c_task(
                    self.runtime,
                    key=f"c-worker-settle:{attempt_arg}",
                    task_id=task_arg,
                )
            except Exception as exc:
                settled = {
                    "outcome": "settle_failed",
                    "error_type": _error_type(exc),
                }
            attempt_state = read_c_attempt(self.runtime, attempt_arg) or {}
            revoked_result: dict[str, Any] | None = None
            if attempt_state.get("authority_status") == "active":
                try:
                    revoked_result = revoke_c_attempt(
                        self.runtime,
                        key=f"c-worker-revoke:{attempt_arg}",
                        attempt_id=attempt_arg,
                        reason=c_block_reason or "worker_exit",
                        source="worker",
                        source_event_id=c_block_reason,
                    )
                except Exception as exc:
                    revoked_result = {
                        "outcome": "revoke_failed",
                        "error_type": _error_type(exc),
                    }
            attempt_state = read_c_attempt(self.runtime, attempt_arg) or {}
            receipt = c_tree_receipt or {}
            proof_error: dict[str, Any] | None = None
            in_flight_attestation: dict[str, Any] | None = None
            revocation = attempt_state.get("revocation")
            tree_proven = (
                isinstance(receipt, Mapping)
                and receipt.get("stopped") is True
                and receipt.get("active_processes") == 0
                and isinstance(receipt.get("receipt_id"), str)
                and bool(receipt.get("receipt_id"))
            )
            if tree_proven and isinstance(revocation, Mapping):
                try:
                    in_flight_attestation = trusted_c_in_flight_requests(
                        self.runtime, attempt_arg
                    )
                except Exception as exc:
                    proof_error = {
                        "type": _error_type(exc),
                        "reason": getattr(exc, "reason", None),
                    }
                    candidate_submission = {
                        "submitted": False,
                        "reason": "in_flight_attestation_failed",
                        "error_type": _error_type(exc),
                    }
                if in_flight_attestation is not None:
                    checkpoint = self.runtime.checkpoint_status()
                    checkpoint_valid = (
                        checkpoint.get("status") == "valid"
                        and isinstance(checkpoint.get("checkpoint_id"), str)
                        and bool(checkpoint.get("checkpoint_id"))
                    )
                    proof: dict[str, Any] = {
                        "instance_id": (ledger_instance or {}).get("instance_id"),
                        "task_id": task_arg,
                        "attempt_id": attempt_arg,
                        "authority_version": attempt_state.get("authority_version"),
                        "revoked_at": revocation.get("revoked_at"),
                        "process_tree": copy.deepcopy(dict(receipt)),
                        "in_flight_requests": copy.deepcopy(
                            in_flight_attestation["in_flight_requests"]
                        ),
                        "in_flight_attestation_id": in_flight_attestation.get(
                            "attestation_id"
                        ),
                        "no_external_tools": bool(
                            in_flight_attestation.get("no_external_tools")
                        ),
                        "executor_receipt_id": receipt.get("receipt_id"),
                        "checkpoint_valid": bool(checkpoint_valid),
                        "checkpoint_digest": str(checkpoint.get("checkpoint_id") or ""),
                        "observed_at": float(self.runtime.clock()),
                    }
                    if isinstance(attempt_state.get("locked_candidate"), Mapping):
                        proof["candidate_digest"] = attempt_state["locked_candidate"].get(
                            "artifacts_digest"
                        )
                    try:
                        c_stop = record_c_stop_proof(
                            self.runtime,
                            key=f"c-worker-stop-proof:{attempt_arg}",
                            attempt_id=attempt_arg,
                            proof=proof,
                        )
                        candidate_submission = {
                            "submitted": bool(c_stop.get("admitted")),
                            "result": copy.deepcopy(c_stop),
                        }
                        if not c_stop.get("admitted"):
                            candidate_submission["reason"] = str(c_stop.get("outcome"))
                    except Exception as exc:
                        proof_error = {
                            "type": _error_type(exc),
                            "reason": getattr(exc, "reason", None),
                        }
                        candidate_submission = {
                            "submitted": False,
                            "reason": "stop_proof_rejected",
                            "error_type": _error_type(exc),
                        }
            elif candidate_submission is None:
                candidate_submission = {
                    "submitted": False,
                    "reason": "stop_not_proven" if isinstance(revocation, Mapping) else "not_revoked",
                }
            c_final = {
                "block_reason": c_block_reason,
                "clean_exit": clean_exit,
                "settled": copy.deepcopy(settled),
                "revoked": copy.deepcopy(revoked_result),
                "tree_stop": copy.deepcopy(receipt),
                "tree_error": c_tree_error,
                "stop_proof": copy.deepcopy(c_stop),
                "proof_error": copy.deepcopy(proof_error),
                "in_flight_attestation": copy.deepcopy(in_flight_attestation),
            }

        phase = "timed_out" if timed_out else "exited"
        process = counters.snapshot()
        process.update(
            {
                "pid": pid,
                "returncode": returncode,
                "timed_out": timed_out,
                "terminated": terminated,
                "killed": killed,
                "duration_seconds": round(max(0.0, time.monotonic() - started_mono), 6),
            }
        )
        try:
            self._finalize_marker(
                attempt_id=attempt_arg,
                phase=phase,
                exposure_id=exposure_id,
                process=process,
            )
        except Exception:
            marker_errors += 1
        final_process = counters.snapshot()
        final_process.update(
            {
                "pid": pid,
                "returncode": returncode,
                "timed_out": timed_out,
                "terminated": terminated,
                "killed": killed,
                "duration_seconds": process["duration_seconds"],
            }
        )

        if not self.c_controlled and candidate_key is not None:
            exposure_row = self.runtime.get("side_effect_exposures", exposure_id)
            independently_closed = bool(
                isinstance(exposure_row, dict)
                and (
                    exposure_row.get("closed") is True
                    or exposure_row.get("status") == "closed"
                )
            )
            if timed_out:
                candidate_submission = {
                    "submitted": False,
                    "reason": "process_timed_out",
                }
            elif not independently_closed:
                candidate_submission = {
                    "submitted": False,
                    "reason": "exposure_not_reconciled",
                }
            else:
                try:
                    submitted = self.runtime.submit_candidate(
                        candidate_key, attempt_arg, candidate_artifacts
                    )
                    candidate_submission = {
                        "submitted": True,
                        "result": submitted,
                    }
                except Exception as exc:
                    candidate_submission = {
                        "submitted": False,
                        "reason": "runtime_rejected",
                        "error_type": _error_type(exc),
                    }

        result = self._make_result(
            status="observed",
            phase=phase,
            spawned=True,
            task_id=task_arg,
            attempt_id=attempt_arg,
            generation=generation,
            run_id=run_id,
            exposure_id=exposure_id,
            process=final_process,
            observations=exec_receipts,
            hook_observations=hook_receipts,
            probe_result=probe_result,
            candidate_submission=candidate_submission,
            marker_update_errors=marker_errors,
        )
        if bound_registration is not None:
            result["binding_id"] = self.binding_id
            result["bound_registration"] = copy.deepcopy(bound_registration)
        if self.c_controlled:
            result["c_control"] = copy.deepcopy(c_final)
            result["c_stop_proof"] = copy.deepcopy(c_stop)
            result["c_tree_stop"] = copy.deepcopy(c_tree_receipt or {})
        if tree is not None:
            try:
                tree.close()
            except Exception:
                pass
        return result

    def _validate_hook_spool_for_run(self) -> None:
        if self.hook_spool is None:
            return
        try:
            has_frames = _spool_has_valid_frames(self.hook_spool)
        except (OSError, TypeError, ValueError) as exc:
            raise ValueError(
                "hook_spool must be an existing private spool directory"
            ) from exc
        if has_frames:
            raise ValueError(
                "hook_spool must be a new empty spool; existing valid frames "
                "belong to another run"
            )
        if os.path.lexists(self.hook_spool / _SPOOL_OWNER_MARKER):
            raise ValueError(
                "hook_spool already has a durable owner marker; use a new empty spool"
            )

    def _reserve_hook_spool(
        self,
        *,
        task_id: str,
        attempt_id: str,
        generation: int,
        run_id: str,
    ) -> Path | None:
        if self.hook_spool is None:
            return None
        self._validate_hook_spool_for_run()
        marker_path = self.hook_spool / _SPOOL_OWNER_MARKER
        payload = {
            "version": _SPOOL_OWNER_VERSION,
            "kind": _SPOOL_OWNER_KIND,
            "task_id": task_id,
            "attempt_id": attempt_id,
            "candidate_generation": generation,
            "run_id": run_id,
        }
        data = (
            json.dumps(
                payload,
                ensure_ascii=True,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )
            + "\n"
        ).encode("ascii")
        flags = (
            os.O_WRONLY
            | os.O_CREAT
            | os.O_EXCL
            | getattr(os, "O_BINARY", 0)
            | getattr(os, "O_NOFOLLOW", 0)
        )
        try:
            fd = os.open(str(marker_path), flags, 0o600)
        except FileExistsError as exc:
            raise CodexWorkerError(
                "hook_spool already has a durable owner marker; use a new empty spool"
            ) from exc
        except OSError as exc:
            raise CodexWorkerError(
                "hook_spool owner marker could not be created exclusively"
            ) from exc
        try:
            view = memoryview(data)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise OSError("short owner marker write")
                view = view[written:]
            os.fsync(fd)
        except Exception as exc:
            # The exclusive marker is intentionally left in place: it is a
            # durable ownership tombstone and must never be auto-reused.
            raise CodexWorkerError(
                "hook_spool owner marker could not be persisted"
            ) from exc
        finally:
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            raced_frames = _spool_has_valid_frames(self.hook_spool)
        except (OSError, TypeError, ValueError) as exc:
            raise CodexWorkerError(
                "hook_spool could not be verified after ownership claim"
            ) from exc
        if raced_frames:
            raise CodexWorkerError(
                "hook_spool received a valid frame before launch"
            )
        return marker_path


def _find_run_exposure(
    runtime: Any, marker: Mapping[str, Any]
) -> str | None:
    exposure_id = marker.get("exposure_id")
    if isinstance(exposure_id, str):
        row = runtime.get("side_effect_exposures", exposure_id)
        if isinstance(row, dict):
            return exposure_id
    attempt_id = marker.get("attempt_id")
    task_id = marker.get("task_id")
    run_id = marker.get("run_id")
    generation = marker.get("candidate_generation")
    matches: list[str] = []
    for row in runtime.items("side_effect_exposures"):
        if not isinstance(row, dict):
            continue
        if row.get("attempt_id") != attempt_id or row.get("task_id") != task_id:
            continue
        params = row.get("params")
        params = params if isinstance(params, Mapping) else {}
        if params.get("run_id") == run_id or row.get("candidate_generation") == generation:
            candidate = row.get("id")
            if isinstance(candidate, str):
                matches.append(candidate)
    return sorted(matches)[-1] if matches else None


def recover_interrupted(
    runtime: Any,
    attempt_id: str | None = None,
    *,
    task_id: str | None = None,
) -> dict[str, Any]:
    """Explicitly reconcile orphaned Worker run markers without spawning.

    This helper scans durable ``codex_worker_run`` markers (or one selected by
    ``attempt_id``/``task_id``), marks the run phase ``interrupted`` with
    ``orphaned=True``, records ``unknown`` against an unresolved prelaunch
    exposure through :meth:`LocalRuntime.close_exposure`, and -- only once the
    stored attempt deadline has been reached -- drives the existing
    :meth:`LocalRuntime.timeout` command.  The resulting task state is normally
    ``reconciliation_required`` while the exposure remains unresolved.  It
    never calls a launcher/probe, never submits a candidate, never completes a
    task and never releases dispatch.  Calling it again is idempotent for the
    run/exposure writes and advances timeout only after the deadline.
    """

    if attempt_id is not None:
        attempt_id = _require_identifier(attempt_id, "attempt_id")
    if task_id is not None:
        task_id = _require_identifier(task_id, "task_id")
    runs: list[dict[str, Any]] = []
    markers = [
        row
        for row in runtime.items("runtime_meta")
        if isinstance(row, dict)
        and row.get("kind") == _RUN_MARKER_KIND
        and (attempt_id is None or row.get("attempt_id") == attempt_id)
        and (task_id is None or row.get("task_id") == task_id)
    ]
    for marker in markers:
        marker_id = marker.get("id")
        attempted = marker.get("attempt_id")
        marked_task = marker.get("task_id")
        generation = marker.get("candidate_generation")
        run_id = marker.get("run_id")
        if (
            not isinstance(marker_id, str)
            or not isinstance(attempted, str)
            or not isinstance(marked_task, str)
        ):
            continue
        previous_phase = marker.get("phase")
        already_orphaned = (
            previous_phase == "interrupted" and marker.get("orphaned") is True
        )
        mark_error: str | None = None
        if not already_orphaned:
            mark_key = f"codex-worker-recover-run:{attempted}"
            mark_request = {
                "op": "codex_worker_recover_mark",
                "marker_id": marker_id,
                "attempt_id": attempted,
                "task_id": marked_task,
                "run_id": run_id,
            }

            def mark_decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
                row = tx.get("runtime_meta", marker_id)
                if not isinstance(row, dict) or row.get("kind") != _RUN_MARKER_KIND:
                    raise ValueError("worker run marker disappeared")
                old_phase = row.get("phase")
                if old_phase == "interrupted" and row.get("orphaned") is True:
                    return [], {"already_orphaned": True, "phase": "interrupted"}
                updated = copy.deepcopy(row)
                updated["phase"] = "interrupted"
                updated["orphaned"] = True
                updated["outcome"] = "unknown"
                updated["previous_phase"] = old_phase
                updated["interruption"] = {
                    "source": "codex_worker",
                    "reason": "recover_interrupted",
                }
                updated["updated_at"] = _runtime_clock(runtime)
                event = {
                    "type": "codex_worker.interrupted",
                    "subject": {
                        "task_id": marked_task,
                        "attempt_id": attempted,
                        "candidate_generation": generation,
                        "run_id": run_id,
                    },
                    "data": {
                        "phase": "interrupted",
                        "previous_phase": old_phase,
                        "orphaned": True,
                        "outcome": "unknown",
                    },
                    "changes": [
                        {
                            "table": "runtime_meta",
                            "id": marker_id,
                            "value": updated,
                        }
                    ],
                }
                return [event], {
                    "already_orphaned": False,
                    "phase": "interrupted",
                    "previous_phase": old_phase,
                }

            try:
                runtime.store.transact(mark_key, mark_request, mark_decide)
            except Exception as exc:
                mark_error = _error_type(exc)

        exposure_id = _find_run_exposure(runtime, marker)
        exposure_result: dict[str, Any] | None = None
        exposure_error: str | None = None
        if exposure_id is not None:
            exposure_now = runtime.get("side_effect_exposures", exposure_id)
            closed_now = bool(
                isinstance(exposure_now, dict)
                and (
                    exposure_now.get("closed") is True
                    or exposure_now.get("status") == "closed"
                )
            )
            if closed_now:
                exposure_result = {
                    "already_closed": True,
                    "status": exposure_now.get("status"),
                    "outcome": exposure_now.get("outcome"),
                }
            else:
                close_key = f"codex-worker-recover-exposure:{attempted}"
                evidence = {
                    "source": "codex_worker",
                    "reason": "orphan_interrupted",
                    "run_id": run_id,
                    "candidate_generation": generation,
                }
                try:
                    exposure_result = runtime.close_exposure(
                        close_key,
                        exposure_id,
                        "unknown",
                        attempt_id=attempted,
                        evidence=evidence,
                    )
                except Exception as exc:
                    exposure_error = _error_type(exc)

        attempt_now = runtime.get("activity_attempts", attempted)
        attempt_now = attempt_now if isinstance(attempt_now, dict) else {}
        deadline = attempt_now.get("deadline")
        deadline_valid = _is_finite_number(deadline)
        now = _runtime_clock(runtime)
        deadline_reached = bool(
            deadline_valid and now >= float(deadline)
        )
        timeout_result: dict[str, Any] | None = None
        timeout_error: str | None = None
        if attempt_now.get("status") == "started" and deadline_reached:
            try:
                timeout_result = runtime.timeout(
                    f"codex-worker-recover-timeout:{attempted}", attempted
                )
            except Exception as exc:
                timeout_error = _error_type(exc)

        marker_after = runtime.get("runtime_meta", marker_id)
        marker_after = marker_after if isinstance(marker_after, dict) else {}
        exposure_after = (
            runtime.get("side_effect_exposures", exposure_id)
            if exposure_id is not None
            else None
        )
        exposure_after = exposure_after if isinstance(exposure_after, dict) else None
        task_after = runtime.get("tasks", marked_task)
        task_after = task_after if isinstance(task_after, dict) else {}
        attempt_after = runtime.get("activity_attempts", attempted)
        attempt_after = attempt_after if isinstance(attempt_after, dict) else {}
        runs.append(
            {
                "task_id": marked_task,
                "attempt_id": attempted,
                "candidate_generation": generation,
                "run_id": run_id,
                "previous_phase": previous_phase,
                "phase": marker_after.get("phase"),
                "orphaned": bool(marker_after.get("orphaned")),
                "outcome": marker_after.get("outcome"),
                "exposure_id": exposure_id,
                "exposure_result": exposure_result,
                "exposure_error": exposure_error,
                "exposure_status": exposure_after.get("status")
                if exposure_after
                else None,
                "exposure_outcome": exposure_after.get("outcome")
                if exposure_after
                else None,
                "exposure_closed": bool(
                    exposure_after
                    and (
                        exposure_after.get("closed") is True
                        or exposure_after.get("status") == "closed"
                    )
                ),
                "deadline": float(deadline) if deadline_valid else None,
                "deadline_reached": deadline_reached,
                "timeout_result": timeout_result,
                "timeout_error": timeout_error,
                "mark_error": mark_error,
                "task_status": task_after.get("status"),
                "attempt_status": attempt_after.get("status"),
                "spawned": False,
            }
        )

    if not runs:
        status = "nothing_to_recover"
    elif any(
        run["mark_error"] is not None
        or run["exposure_error"] is not None
        or run["timeout_error"] is not None
        for run in runs
    ):
        status = "recovery_incomplete"
    elif any(
        run["attempt_status"] == "started" and not run["deadline_reached"]
        for run in runs
    ):
        status = "awaiting_deadline"
    else:
        status = "recovered"
    report: dict[str, Any] = {
        "status": status,
        "spawned": False,
        "runs": runs,
        "run": runs[0] if len(runs) == 1 else None,
    }
    if len(runs) == 1:
        report.update(
            {
                "task_id": runs[0]["task_id"],
                "attempt_id": runs[0]["attempt_id"],
                "task_status": runs[0]["task_status"],
                "attempt_status": runs[0]["attempt_status"],
                "exposure_id": runs[0]["exposure_id"],
                "exposure_status": runs[0]["exposure_status"],
                "exposure_outcome": runs[0]["exposure_outcome"],
                "exposure_closed": runs[0]["exposure_closed"],
            }
        )
    return report
