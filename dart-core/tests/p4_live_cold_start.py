"""Opt-in authenticated P4 live cold-start acceptance fixture.

Run only from the checkout root with a brand-new isolated directory::

    python -B tests/p4_live_cold_start.py --run-dir D:\\path\\to\\new-run-dir

The fixture launches the real installed Codex CLI (version 0.179.0) through
``dart_core.codex_worker.CodexWorker.run`` for twenty ordered, tiny, synthetic
read-only turns.  Each task uses a fresh ephemeral Codex thread, no subagents,
no approval prompts, no user config and no hooks.  The launcher passes the
worker's original argv unchanged and tees the child's native stdout JSONL
stream through unchanged to ``CodexWorker``.  A bounded observer copies that
real stream and, only when a genuine ``turn.completed`` event arrives, writes
the exact agent reply it previously observed in ``item.completed`` /
``agent_message`` to the isolated workspace.  No output-file flag is used and
no expected token is ever written as a substitute for model output.

Tasks 1-8 complete normally.  Task 9 reaches a real process-exit fault boundary
inside its Codex child polling path: a DART-managed local atomic write has been
acknowledged by an independent on-disk external fixture, its DART receipt has
deliberately NOT been recorded, and the worker process calls ``os._exit(91)``
before ``CodexWorker.run`` can return a worker observation or any candidate is
submitted.  A supervisor process then starts a second Python process on the
same SQLite database.  That process recovers the ledger, proves replay is
refused before external evidence, times out the closed origin attempt, reads
back the actual external effect file and hash, records the effective receipt,
reconfirms the exposure closure from read-back evidence, explicitly adopts the
reconciled candidate, verifies task 9 with verification only, launches tasks
10-20 in new Codex threads using
``dart_core.resume.resume_context`` as mechanical prompt context, and checks
that all twenty verification records are still current.

Gate-ordering assumption
------------------------
The existing P3 dispatch gate refuses a managed Effect dispatch while an open
unreconciled SideEffectExposure exists for the same task (and refuses a new
Codex worker claim while an unknown Effect for that task is pending).  To keep
that gate untouched, task 9 closes its own prelaunch exposure from trusted
output read-back *inside the faulting polling callback, before* dispatching
the managed Effect.  The Effect itself is never receipted before the crash and
is the unresolved blocker the recovery process reconciles.  The evidence
labels this ordering explicitly; the fixture never bypasses or weakens DART
gates, and replay is rejected by those production gates.

No raw prompts, Codex JSONL transcripts, stderr, credentials or environment
values are written to evidence; only the exact observed reply is materialized
in the isolated workspace.  The script writes only inside ``--run-dir``
(``-B`` and child processes disable bytecode files).  It never calls the
network itself; the Codex model turn is the only external interaction and is
performed exclusively by the installed Codex process launched by the
production worker.  This file deliberately performs no authenticated run when
imported or when only ``--help``/argument validation is requested.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Invoked as ``python -B tests/p4_live_cold_start.py``: sys.path[0] is tests/,
# so make the checkout's ``dart_core`` package importable without installation.
_CHECKOUT = Path(__file__).resolve().parents[1]
if str(_CHECKOUT) not in sys.path:
    sys.path.insert(0, str(_CHECKOUT))

from dart_core.codex_worker import CODEX_VERSION, CodexWorker  # noqa: E402
from dart_core.resume import resume_context  # noqa: E402
from dart_core.runtime import LocalRuntime  # noqa: E402
from dart_core.store import Store  # noqa: E402
from dart_core.verifier import DeterministicVerifier, collect_artifacts  # noqa: E402


SCHEMA = "dart-p4-live-cold-start/v1"
PROJECT_ID = "dart-p4-live-cold-start"
PLAN_VERSION = 1
TASK_COUNT = 20
CRASH_TASK = 9
TURN_TIMEOUT_SECONDS = 240.0
ATTEMPT_TIMEOUT_SECONDS = 420
MAX_ATTEMPTS = 2
PHASE_A_TIMEOUT_SECONDS = 3000.0
PHASE_B_TIMEOUT_SECONDS = 3900.0
EXIT_OK = 0
EXIT_CRASH = 91
EXIT_FAULT_ERROR = 92
MAX_OUTPUT_BYTES = 64 * 1024
MAX_ACK_BYTES = 64 * 1024
MAX_RESUME_CHARS = 250_000
EFFECT_OPERATION_KEY = "p4-live-task-09-managed-local-atomic-write"
ACK_KIND = "dart-p4-managed-local-write-v1"
ACK_REL = "effects/task-09-ack.json"
ACK_SCHEMA_REL = "effects/task-09-ack.schema.json"
INVOCATIONS_REL = "external/sender-invocations.jsonl"
LEDGER_REL = "external/effect-ledger.json"
PHASE_A_REL = "state/phase-a.json"
PHASE_B_REL = "state/phase-b.json"
RUN_META_REL = "state/run.json"
FAULT_ERROR_REL = "state/fault-error.json"
EVIDENCE_REL = "evidence.json"
_SAFE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_THREAD_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")


class FixtureError(RuntimeError):
    """A fail-closed live fixture error safe to print (never raw output)."""


def _require(condition: Any, message: str) -> None:
    if not condition:
        raise FixtureError(message)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _task_id(index: int) -> str:
    return f"task-{index:02d}"


def _token(index: int) -> str:
    return f"DART_P4_TASK_{index:02d}_OK"


def _output_rel(index: int) -> str:
    return f"outputs/task-{index:02d}.txt"


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_text(text: str) -> str:
    return _sha256_bytes(text.encode("utf-8"))


def _sha256_json(value: Any) -> str:
    encoded = json.dumps(
        value,
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("ascii")
    return _sha256_bytes(encoded)


def _token_sha256(index: int) -> str:
    return _sha256_text(_token(index))


def _is_within(root: Path, target: Path) -> bool:
    try:
        root_text = os.path.normcase(os.fspath(root.resolve(strict=True)))
        target_text = os.path.normcase(os.fspath(target.resolve(strict=True)))
        return os.path.commonpath((root_text, target_text)) == root_text
    except (OSError, ValueError, RuntimeError):
        return False


# ---------------------------------------------------------------------------
# Filesystem helpers (all writes are confined to the caller's run directory)
# ---------------------------------------------------------------------------


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
    fd = os.open(str(temporary), flags, 0o600)
    try:
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short atomic write")
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(str(temporary), str(path))


def _atomic_write_json(path: Path, value: Any) -> None:
    text = json.dumps(value, ensure_ascii=True, sort_keys=True, indent=2, allow_nan=False)
    _atomic_write_bytes(path, (text + "\n").encode("utf-8"))


def _atomic_write_canonical_json(path: Path, value: Any) -> bytes:
    data = (
        json.dumps(
            value,
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")
    _atomic_write_bytes(path, data)
    return data


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise FixtureError(f"cannot read JSON fixture state {path.name}: {type(exc).__name__}") from None


def _read_workspace_file(workspace: Path, relative: str, max_bytes: int) -> bytes:
    _require(
        isinstance(relative, str)
        and relative
        and not relative.startswith("/")
        and "\\" not in relative
        and ":" not in relative
        and ".." not in relative.split("/"),
        "unsafe workspace-relative path in fixture",
    )
    path = workspace / relative
    _require(os.path.lexists(path), f"required file is missing: {relative}")
    _require(not path.is_symlink(), f"artifact must not be a symlink: {relative}")
    _require(_is_within(workspace, path), f"artifact escapes workspace: {relative}")
    _require(path.is_file(), f"artifact is not a regular file: {relative}")
    size = path.stat().st_size
    _require(0 < size <= max_bytes, f"artifact size is outside 1..{max_bytes} bytes: {relative}")
    try:
        data = path.read_bytes()
    except OSError as exc:
        raise FixtureError(f"cannot read artifact {relative}: {type(exc).__name__}") from None
    _require(0 < len(data) <= max_bytes, f"artifact changed size while reading: {relative}")
    return data


def _observe_output(workspace: Path, path: Path, expected_token: str) -> dict[str, Any]:
    """Trusted file observer: exact synthetic token plus immutable byte digest."""
    try:
        relative = path.resolve(strict=True).relative_to(workspace.resolve(strict=True)).as_posix()
    except (OSError, ValueError, RuntimeError):
        raise FixtureError("Codex output file is not inside the task workspace") from None
    raw = _read_workspace_file(workspace, relative, MAX_OUTPUT_BYTES)
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise FixtureError(f"Codex output is not UTF-8: {relative}") from None
    nonempty = [line.strip() for line in text.splitlines() if line.strip()]
    _require(
        len(nonempty) == 1 and nonempty[0] == expected_token and text.strip() == expected_token,
        f"Codex output for {relative} does not match the expected deterministic token",
    )
    return {
        "path": relative,
        "sha256": _sha256_bytes(raw),
        "bytes": len(raw),
        "token_sha256": _sha256_text(nonempty[0]),
        "nonempty_lines": len(nonempty),
    }


def _observe_output_settled(workspace: Path, path: Path, expected_token: str) -> dict[str, Any]:
    """Bounded retry for file visibility immediately after child exit."""
    last: FixtureError | None = None
    for _ in range(40):
        if os.path.lexists(path):
            try:
                return _observe_output(workspace, path, expected_token)
            except FixtureError as exc:
                last = exc
        time.sleep(0.05)
    if last is not None:
        raise last
    raise FixtureError("Codex did not materialize an exact observed reply on turn.completed")


# ---------------------------------------------------------------------------
# Plan, prompts, and Codex launch policy
# ---------------------------------------------------------------------------


def _ack_schema() -> dict[str, Any]:
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "required": [
            "ack",
            "task_id",
            "operation_key",
            "authorization_id",
            "target",
            "candidate_token_sha256",
        ],
        "properties": {
            "ack": {"const": ACK_KIND},
            "task_id": {"const": "task-09"},
            "operation_key": {"const": EFFECT_OPERATION_KEY},
            "authorization_id": {"type": "string", "minLength": 1},
            "target": {"const": ACK_REL},
            "candidate_token_sha256": {
                "type": "string",
                "pattern": "^[a-f0-9]{64}$",
            },
        },
        "additionalProperties": False,
    }


def _task_acceptance(index: int) -> list[dict[str, Any]]:
    rules: list[dict[str, Any]] = [
        {"id": "output_exists", "type": "file_exists", "path": _output_rel(index)},
        {
            "id": "output_single_row",
            "type": "row_count",
            "path": _output_rel(index),
            "equals": 1,
        },
    ]
    if index > 1:
        rules.append(
            {
                "id": "depends_on_previous",
                "type": "dependency_check",
                "task_id": _task_id(index - 1),
            }
        )
    if index == CRASH_TASK:
        rules.extend(
            [
                {"id": "managed_effect_ack_exists", "type": "file_exists", "path": ACK_REL},
                {
                    "id": "managed_effect_ack_schema",
                    "type": "json_schema",
                    "path": ACK_REL,
                    "schema": ACK_SCHEMA_REL,
                },
            ]
        )
    return rules


def build_plan() -> dict[str, Any]:
    tasks: list[dict[str, Any]] = []
    for index in range(1, TASK_COUNT + 1):
        outputs = [_output_rel(index)]
        if index == CRASH_TASK:
            outputs.append(ACK_REL)
        tasks.append(
            {
                "id": _task_id(index),
                "title": f"Synthetic read-only fixture turn {index:02d}",
                "description": (
                    "Ask the installed Codex CLI for one exact synthetic token; "
                    "the trusted launcher tees native JSONL stdout and materializes "
                    "the observed reply on real turn.completed."
                ),
                "type": "agent",
                "worker": "codex",
                "depends_on": [] if index == 1 else [_task_id(index - 1)],
                "inputs": [],
                "outputs": outputs,
                "acceptance": _task_acceptance(index),
                "timeout_seconds": ATTEMPT_TIMEOUT_SECONDS,
                "max_attempts": MAX_ATTEMPTS,
            }
        )
    return {
        "schema_version": "1.0.0",
        "project_id": PROJECT_ID,
        "plan_version": PLAN_VERSION,
        "project": {
            "name": "DART P4 authenticated live cold-start fixture",
            "goal": (
                "Run twenty ordered synthetic read-only Codex turns through the "
                "production DART worker, verify each with deterministic file checks, "
                "and recover task 9 after a real worker-process exit with one lost "
                "managed-Effect receipt."
            ),
            "constraints": [
                "Read-only Codex sandbox, no subagents, no approvals, no hooks, no user config.",
                "All fixture data stays inside the newly created run directory.",
                "No raw transcripts, prompts, credentials, or model output text are persisted as evidence.",
            ],
        },
        "tasks": tasks,
    }


def _task_prompt(index: int) -> str:
    return (
        f"Read-only synthetic fixture task {index:02d}. Do not use tools, do not access "
        f"files, and do not run any commands. Reply with exactly this one line and "
        f"nothing else: {_token(index)}"
    )


def _effect_params() -> dict[str, Any]:
    return {
        "operation": "local_atomic_json_write",
        "target": ACK_REL,
        "task_id": "task-09",
        "ack_kind": ACK_KIND,
        "candidate_output_path": _output_rel(CRASH_TASK),
        "expected_candidate_token_sha256": _token_sha256(CRASH_TASK),
    }


def _resolve_codex_binary() -> tuple[Path, str]:
    found = shutil.which("codex")
    _require(found, "installed codex CLI was not found on PATH")
    try:
        binary = Path(found).resolve(strict=True)
    except OSError:
        raise FixtureError("installed codex CLI path cannot be resolved") from None
    _require(binary.is_file(), "installed codex CLI is not a regular file")
    try:
        digest = _sha256_bytes(binary.read_bytes())
    except OSError as exc:
        raise FixtureError(f"cannot hash installed codex CLI: {type(exc).__name__}") from None
    return binary, digest


def _isolated_codex_env(run_dir: Path) -> dict[str, str]:
    env = dict(os.environ)
    temp = str(run_dir / "tmp")
    env["TMP"] = temp
    env["TEMP"] = temp
    env["TMPDIR"] = temp
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return env


def _validate_base_argv(argv: list[str], binary: Path, workspace: Path) -> None:
    _require(isinstance(argv, list) and len(argv) >= 3, "CodexWorker argv is unexpectedly short")
    _require(Path(argv[0]).resolve() == binary.resolve(), "CodexWorker argv does not use the resolved installed codex")
    _require("exec" in argv, "CodexWorker argv has no exec subcommand")
    _require("resume" not in argv and "fork" not in argv, "CodexWorker argv must not resume or fork a thread")
    for flag in (
        "--json",
        "--ephemeral",
        "--ignore-user-config",
        "--no-subagents",
        "--skip-git-repo-check",
    ):
        _require(flag in argv, f"CodexWorker argv is missing required flag {flag}")
    _require(
        "-a" in argv and argv[argv.index("-a") + 1 : argv.index("-a") + 2] == ["never"],
        "CodexWorker argv must disable approval prompts with -a never",
    )
    _require(
        "--sandbox" in argv and argv[argv.index("--sandbox") + 1 : argv.index("--sandbox") + 2] == ["read-only"],
        "CodexWorker argv must use the read-only sandbox",
    )
    _require("--disable" in argv and "hooks" in argv, "CodexWorker argv must disable hooks")
    _require(argv[-1] == "-", "CodexWorker argv must read the prompt from stdin")
    _require("--output-last-message" not in argv, "unsupported --output-last-message must never be passed to Codex")
    cwd = os.fspath(workspace)
    _require(bool(cwd), "workspace cwd is empty")


class _ObservedReply:
    """Tee the real Codex stdout JSONL and materialize only the observed reply.

    ``read1`` returns every chunk read from the child unchanged.  A bounded
    per-line copy is decoded only to recognise the fixture's native
    ``item.completed`` / ``agent_message`` text and the following real
    ``turn.completed`` event.  The workspace artifact is written from that
    observed text, never from the expected fixture token.  Observation errors
    are recorded for the caller's post-run checks instead of being raised
    inside the worker's reader thread, and bytes always keep flowing through.
    """

    def __init__(self, stream: Any, output_path: Path, expected_reply: str) -> None:
        self.stream = stream
        self.output_path = output_path
        self.expected_reply = expected_reply
        self.pending = bytearray()
        self.observed: str | None = None
        self.agent_message_count = 0
        self.completed = False
        self.materialized = False
        self.materialized_sha256: str | None = None
        self.error: str | None = None
        self.bytes_read = 0

    def _fail(self, message: str) -> None:
        if self.error is None:
            self.error = message

    def _observe_line(self, raw: bytes) -> None:
        if self.completed or self.error is not None or not raw.strip():
            return
        if len(raw) > MAX_OUTPUT_BYTES:
            self._fail("oversized native JSONL event")
            return
        try:
            event = json.loads(raw.decode("utf-8-sig"))
        except (UnicodeDecodeError, ValueError, RecursionError):
            return
        if not isinstance(event, dict):
            return
        kind = event.get("type")
        if kind == "item.completed":
            item = event.get("item")
            if isinstance(item, dict) and item.get("type") == "agent_message":
                text = item.get("text")
                if isinstance(text, str):
                    self.observed = text
                    self.agent_message_count += 1
        elif kind == "turn.completed":
            self.completed = True
            reply = self.observed
            if not isinstance(reply, str) or reply.strip() != self.expected_reply:
                self._fail("real turn.completed arrived without the exact observed agent reply")
                return
            data = reply.strip().encode("utf-8")
            try:
                _atomic_write_bytes(self.output_path, data)
            except OSError as exc:
                self._fail(f"cannot materialize observed reply: {type(exc).__name__}")
                return
            self.materialized_sha256 = _sha256_bytes(data)
            self.materialized = True

    def read1(self, limit: int) -> bytes:
        chunk = self.stream.read1(limit)
        if not chunk:
            if self.pending and not self.completed and self.error is None:
                raw = bytes(self.pending)
                self.pending.clear()
                self._observe_line(raw)
            if not self.completed and self.error is None:
                self._fail("native stdout ended before a real turn.completed")
            return chunk
        self.bytes_read += len(chunk)
        if self.completed or self.error is not None:
            return chunk
        self.pending.extend(chunk)
        while self.error is None and not self.completed:
            newline = self.pending.find(b"\n")
            if newline < 0:
                break
            raw = bytes(self.pending[:newline])
            del self.pending[: newline + 1]
            self._observe_line(raw)
        if len(self.pending) > MAX_OUTPUT_BYTES and self.error is None and not self.completed:
            self._fail("oversized native JSONL line")
            self.pending.clear()
        return chunk

    def close(self) -> None:
        self.stream.close()


def _require_observed_reply(launcher_state: dict[str, Any], context: str) -> _ObservedReply:
    observer = launcher_state.get("observer")
    _require(isinstance(observer, _ObservedReply), f"{context}: native JSONL observer is missing")
    _require(observer.error is None, f"{context}: native JSONL observation failed: {observer.error}")
    _require(
        observer.completed is True and observer.materialized is True,
        f"{context}: real turn.completed did not materialize the observed reply",
    )
    return observer


def _spawn_trusted_codex(
    worker: CodexWorker,
    argv: list[str],
    kwargs: dict[str, Any],
    output_path: Path,
    state: dict[str, Any],
    binary: Path,
    workspace: Path,
) -> subprocess.Popen[Any]:
    """Trusted launcher: keep argv unchanged and tee the native stdout JSONL."""
    _require(state.get("invocations", 0) == 0, "trusted launcher invoked more than once for one attempt")
    expected = worker.build_argv()
    _require(list(argv) == expected, "CodexWorker argv drifted from its fixed build_argv()")
    _validate_base_argv(list(argv), binary, workspace)
    _require(kwargs.get("shell") is False, "Codex must be launched without a shell")
    cwd = kwargs.get("cwd")
    _require(isinstance(cwd, str) and Path(cwd).resolve() == workspace.resolve(), "Codex cwd must be the runtime workspace")
    _require(kwargs.get("stdin") == subprocess.PIPE and kwargs.get("stdout") == subprocess.PIPE, "Codex stdio pipes are required")
    _require(kwargs.get("stderr") == subprocess.PIPE, "Codex stderr pipe is required")
    _require(not os.path.lexists(output_path), "workspace output already exists before launch")
    _require(_is_within(workspace, output_path.parent), "workspace output path escapes the workspace")
    try:
        relative = output_path.resolve().relative_to(workspace.resolve()).as_posix()
    except (OSError, ValueError, RuntimeError):
        raise FixtureError("workspace output path is not relative to the workspace") from None
    expected_replies = {_output_rel(index): _token(index) for index in range(1, TASK_COUNT + 1)}
    _require(relative in expected_replies, "workspace output path is not bound to a fixture task")
    process = subprocess.Popen(argv, **kwargs)
    _require(isinstance(process.pid, int) and process.pid > 0, "Codex child has no valid pid")
    _require(process.pid != os.getpid(), "Codex child pid equals worker pid")
    _require(process.stdout is not None, "Codex stdout pipe is unavailable")
    observer = _ObservedReply(process.stdout, output_path, expected_replies[relative])
    process.stdout = observer  # type: ignore[assignment]
    state.update(
        {
            "invocations": 1,
            "pid": process.pid,
            "started_at": time.time(),
            "argv_digest": _sha256_json(list(argv)),
            "output": str(output_path),
            "output_flag": None,
            "output_source": "captured_native_jsonl",
            "exec_subcommand": True,
            "resume_or_fork": False,
            "observer": observer,
        }
    )
    return process


class _FaultingPopen:
    """Tiny shim around the real Popen that faults exactly when Codex exits."""

    def __init__(self, process: subprocess.Popen[Any], on_exit: Any) -> None:
        self._process = process
        self._on_exit = on_exit
        self._fired = False
        self.pid = process.pid
        self.stdout = process.stdout
        self.stderr = process.stderr
        self.stdin = process.stdin

    def poll(self) -> int | None:
        returncode = self._process.poll()
        if returncode is not None and not self._fired:
            self._fired = True
            self._on_exit(returncode)
        return returncode

    def wait(self, timeout: float | None = None) -> int:
        return self._process.wait(timeout=timeout)

    def terminate(self) -> None:
        self._process.terminate()

    def kill(self) -> None:
        self._process.kill()

    @property
    def returncode(self) -> int | None:
        return self._process.returncode

    def __getattr__(self, name: str) -> Any:
        return getattr(self._process, name)


# ---------------------------------------------------------------------------
# Durable trace, verification, and checkpoint read-back
# ---------------------------------------------------------------------------


def _worker_marker(runtime: LocalRuntime, attempt_id: str) -> dict[str, Any]:
    marker = runtime.get("runtime_meta", f"codex_worker_run:{attempt_id}")
    _require(isinstance(marker, dict) and marker.get("kind") == "codex_worker_run", "durable Codex worker marker is missing")
    return marker


def _codex_trace(runtime: LocalRuntime, attempt_id: str, *, allow_incomplete: bool = False) -> dict[str, Any] | None:
    attempt = runtime.get("activity_attempts", attempt_id)
    _require(isinstance(attempt, dict) and attempt.get("kind") == "worker", "trace requires a known worker attempt")
    task_id = attempt["task_id"]
    generation = attempt["candidate_generation"]
    run_id = f"codex-{attempt_id}"
    events = runtime.store.events()
    threads: list[dict[str, Any]] = []
    turns: list[dict[str, Any]] = []
    starts: list[dict[str, Any]] = []
    for event in events:
        subject = event.get("subject") if isinstance(event.get("subject"), dict) else {}
        if subject.get("attempt_id") != attempt_id:
            continue
        etype = event.get("type")
        if etype == "codex.thread.started":
            threads.append(event)
        elif etype == "codex.turn.completed":
            turns.append(event)
        elif etype == "codex.turn.started":
            starts.append(event)
    if allow_incomplete and (not threads or not turns):
        return None
    _require(len(threads) == 1, "a successful Codex attempt must record exactly one thread.started observation")
    _require(len(turns) >= 1, "a successful Codex attempt must record at least one turn.completed observation")
    for event in [*threads, *turns, *starts]:
        subject = event["subject"]
        _require(
            event.get("source") == "codex-exec"
            and subject.get("task_id") == task_id
            and subject.get("candidate_generation") == generation
            and subject.get("project_id") == PROJECT_ID
            and subject.get("run_id") == run_id,
            "Codex observation is not bound to the expected task/attempt/run",
        )
        _require(isinstance(subject.get("observation_id"), str) and subject["observation_id"], "observation id is missing")
    _require(
        all(event.get("data", {}).get("kind") == "thread.started" for event in threads)
        and all(event.get("data", {}).get("kind") == "turn.completed" for event in turns),
        "Codex trace event kind does not match its ledger type",
    )
    thread_id = threads[0].get("data", {}).get("thread_id")
    _require(isinstance(thread_id, str) and _THREAD_RE.fullmatch(thread_id), "Codex thread id is missing or unsafe")

    def summary(event: dict[str, Any]) -> dict[str, Any]:
        subject = event["subject"]
        return {
            "seq": event["seq"],
            "type": event["type"],
            "source": event["source"],
            "observation_id": subject["observation_id"],
            "task_id": subject["task_id"],
            "attempt_id": subject["attempt_id"],
            "candidate_generation": subject["candidate_generation"],
            "project_id": subject["project_id"],
            "run_id": subject["run_id"],
        }

    return {
        "thread_id": thread_id,
        "thread_started_count": len(threads),
        "turn_started_count": len(starts),
        "turn_completed_count": len(turns),
        "thread_started": summary(threads[0]),
        "turn_completed": summary(turns[-1]),
    }


def _wait_codex_trace(runtime: LocalRuntime, attempt_id: str, timeout: float = 20.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            trace = _codex_trace(runtime, attempt_id, allow_incomplete=True)
            if trace is not None:
                return trace
        except FixtureError as exc:
            last_error = exc
        time.sleep(0.05)
    if last_error is not None:
        raise FixtureError("Codex trace did not settle before the fault boundary") from last_error
    raise FixtureError("Codex thread/turn observations were not durably ingested before the fault boundary")


def _require_checkpoint(runtime: LocalRuntime, context: str) -> dict[str, Any]:
    status = runtime.checkpoint_status()
    _require(
        status.get("status") == "valid",
        f"checkpoint integrity failed at {context}: status={status.get('status')!r} reason={status.get('reason')!r}",
    )
    _require(status.get("cache_matches_ledger") is True, f"projection/receipt cache differs from the event chain at {context}")
    _require(status.get("event_chain_valid") is True, f"event chain is invalid at {context}")
    _require(isinstance(status.get("checkpoint_id"), str) and status["checkpoint_id"], f"valid checkpoint id missing at {context}")
    return {
        "status": status.get("status"),
        "reason": status.get("reason"),
        "checkpoint_id": status.get("checkpoint_id"),
        "seq": status.get("seq"),
        "digest": status.get("digest"),
        "count": status.get("count"),
        "cache_matches_ledger": True,
        "event_chain_valid": True,
    }


def _artifact_summary(artifacts: Any) -> list[dict[str, Any]]:
    _require(isinstance(artifacts, list), "artifact references must be a list")
    result: list[dict[str, Any]] = []
    for item in artifacts:
        _require(isinstance(item, dict), "artifact reference must be an object")
        path = item.get("path")
        digest = item.get("sha256")
        _require(isinstance(path, str) and path and isinstance(digest, str) and len(digest) == 64, "artifact reference lacks path/digest")
        entry: dict[str, Any] = {"path": path, "sha256": digest}
        if isinstance(item.get("size"), int):
            entry["size"] = item["size"]
        if isinstance(item.get("id"), str):
            entry["id"] = item["id"]
        result.append(entry)
    return result


def _artifact_map(artifacts: Any) -> dict[str, str]:
    mapping: dict[str, str] = {}
    for item in _artifact_summary(artifacts):
        _require(item["path"] not in mapping, f"duplicate artifact path in references: {item['path']}")
        mapping[item["path"]] = item["sha256"]
    return mapping


def _verify_verification(
    runtime: LocalRuntime,
    task_id: str,
    verification_id: str,
    expected_artifacts: dict[str, str],
    *,
    expected_generation: int | None = None,
    expected_origin_attempt: str | None = None,
    expected_rules: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    verification = runtime.get("verifications", verification_id)
    _require(isinstance(verification, dict), f"verification row missing for {task_id}")
    _require(verification.get("task_id") == task_id, "verification task binding mismatch")
    _require(verification.get("verdict") == "passed", "verification verdict is not passed")
    _require(verification.get("valid") is True and verification.get("current") is True, "verification is not current and valid")
    _require(verification.get("invalidated_at") is None, "verification has been invalidated")
    _require(verification.get("verifier_kind") == "deterministic", "verification was not issued by deterministic verification")
    _require(verification.get("plan_version") == PLAN_VERSION, "verification plan version mismatch")
    _require(verification.get("project_id") == PROJECT_ID, "verification project mismatch")
    if expected_generation is not None:
        _require(verification.get("candidate_generation") == expected_generation, "verification candidate generation mismatch")
    if expected_origin_attempt is not None:
        _require(verification.get("origin_activity_attempt_id") == expected_origin_attempt, "verification origin attempt mismatch")
    actual_map = _artifact_map(verification.get("artifact_refs"))
    for path, digest in expected_artifacts.items():
        _require(actual_map.get(path) == digest, f"verification artifact digest mismatch for {path}")
    rules = verification.get("rule_results")
    _require(isinstance(rules, list) and rules and all(isinstance(r, dict) for r in rules), "verification has no rule results")
    _require(all(r.get("verdict") == "passed" for r in rules), "a required deterministic rule did not pass")
    if expected_rules is not None:
        _require(
            [r.get("rule_id") for r in rules] == [r["id"] for r in expected_rules],
            "verification rule ids do not match the bound acceptance contract",
        )
    inputs = verification.get("evidence_inputs")
    _require(isinstance(inputs, list) and inputs, "deterministic verification recorded no evidence inputs")
    input_map = {
        item.get("path"): item.get("sha256")
        for item in inputs
        if isinstance(item, dict) and isinstance(item.get("path"), str)
    }
    for path, digest in expected_artifacts.items():
        _require(input_map.get(path) == digest, f"deterministic verifier did not read/record artifact digest for {path}")
    if expected_rules is not None and any(rule["type"] == "json_schema" for rule in expected_rules):
        _require(input_map.get(ACK_SCHEMA_REL) is not None, "deterministic verifier did not record the JSON schema input")
    return {
        "verification_id": verification_id,
        "verdict": verification["verdict"],
        "valid": True,
        "current": True,
        "candidate_id": verification.get("candidate_id"),
        "candidate_generation": verification.get("candidate_generation"),
        "origin_activity_attempt_id": verification.get("origin_activity_attempt_id"),
        "verification_activity_attempt_id": verification.get("verification_activity_attempt_id"),
        "rule_count": len(rules),
        "rule_ids": [r.get("rule_id") for r in rules],
        "verifier_kind": verification.get("verifier_kind"),
        "evidence_input_count": len(inputs),
        "artifact_digests": actual_map,
    }


def _event_count(runtime: LocalRuntime, event_type: str, attempt_id: str) -> int:
    return sum(
        1
        for event in runtime.store.events()
        if event.get("type") == event_type
        and isinstance(event.get("subject"), dict)
        and event["subject"].get("attempt_id") == attempt_id
    )


# ---------------------------------------------------------------------------
# Independent external fixture (never reads the DART SQLite database)
# ---------------------------------------------------------------------------


def _external_sender(run_dir: Path, payload: dict[str, Any]) -> dict[str, Any]:
    """DART-managed local atomic write: independent ack + invocation ledger."""
    run_dir = Path(run_dir)
    _require(isinstance(payload, dict), "sender payload must be an object")
    _require(payload.get("task_id") == "task-09", "sender payload task mismatch")
    _require(payload.get("operation_key") == EFFECT_OPERATION_KEY, "sender payload operation key mismatch")
    authorization_id = payload.get("authorization_id")
    _require(isinstance(authorization_id, str) and _SAFE_ID_RE.fullmatch(authorization_id), "sender payload lacks authorization id")
    _require(payload.get("target") == ACK_REL, "sender payload target mismatch")
    _require(payload.get("expected_token_sha256") == _token_sha256(CRASH_TASK), "sender payload token digest mismatch")
    external_dir = run_dir / "external"
    external_dir.mkdir(exist_ok=True)
    _require(_is_within(run_dir, external_dir), "external fixture directory escapes run dir")
    invocations_path = run_dir / INVOCATIONS_REL
    existing_lines: list[str] = []
    if invocations_path.exists():
        existing_lines = [line for line in invocations_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    invocation = {
        "seq": len(existing_lines) + 1,
        "task_id": "task-09",
        "operation_key": EFFECT_OPERATION_KEY,
        "authorization_id": authorization_id,
        "target": ACK_REL,
        "invoked_at": time.time(),
        "fixture": "dart-p4-external-local-write",
    }
    _require(len(existing_lines) == 0, "external sender would be invoked more than once")
    with open(invocations_path, "a", encoding="utf-8", newline="\n") as handle:
        handle.write(json.dumps(invocation, ensure_ascii=True, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    target = run_dir / "workspace" / ACK_REL
    target.parent.mkdir(parents=True, exist_ok=True)
    _require(_is_within(run_dir, target.parent), "managed Effect target escapes run dir")
    ack_document = {
        "ack": ACK_KIND,
        "task_id": "task-09",
        "operation_key": EFFECT_OPERATION_KEY,
        "authorization_id": authorization_id,
        "target": ACK_REL,
        "candidate_token_sha256": _token_sha256(CRASH_TASK),
    }
    written = _atomic_write_canonical_json(target, ack_document)
    readback = target.read_bytes()
    _require(readback == written, "atomic write read-back bytes differ from the acknowledged payload")
    ack_sha256 = _sha256_bytes(readback)
    ledger = {
        "schema": "dart-p4-external-effect-ledger/v1",
        "entries": [
            {
                "seq": 1,
                "task_id": "task-09",
                "operation_key": EFFECT_OPERATION_KEY,
                "authorization_id": authorization_id,
                "target": ACK_REL,
                "acknowledged_at": time.time(),
                "ack_sha256": ack_sha256,
                "ack_bytes": len(readback),
                "candidate_token_sha256": _token_sha256(CRASH_TASK),
                "acknowledged": True,
            }
        ],
    }
    _atomic_write_json(run_dir / LEDGER_REL, ledger)
    return {
        "acknowledged": True,
        "target": ACK_REL,
        "sha256": ack_sha256,
        "bytes": len(readback),
        "ledger_seq": 1,
        "invocation_seq": 1,
    }


def _read_external_effect(
    run_dir: Path,
    *,
    expected_authorization_id: str | None = None,
    expected_ack_sha256: str | None = None,
) -> dict[str, Any]:
    """Read the independent invocation journal, ledger, and actual ack bytes."""
    invocations_path = run_dir / INVOCATIONS_REL
    ledger_path = run_dir / LEDGER_REL
    _require(invocations_path.is_file(), "external sender invocation journal is missing")
    _require(ledger_path.is_file(), "external effect ledger is missing")
    invocation_lines = [line for line in invocations_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    _require(len(invocation_lines) == 1, "external sender must have been invoked exactly once")
    try:
        invocation = json.loads(invocation_lines[0])
        ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
    except ValueError:
        raise FixtureError("external effect fixture JSON is invalid") from None
    entries = ledger.get("entries") if isinstance(ledger, dict) else None
    _require(isinstance(entries, list) and len(entries) == 1, "external effect ledger must contain exactly one acknowledgement")
    entry = entries[0]
    _require(isinstance(invocation, dict) and isinstance(entry, dict), "external effect records are malformed")
    _require(invocation.get("seq") == 1 and entry.get("seq") == 1, "external effect sequence numbers are not exactly one")
    for record in (invocation, entry):
        _require(record.get("task_id") == "task-09", "external effect task binding mismatch")
        _require(record.get("operation_key") == EFFECT_OPERATION_KEY, "external effect operation key mismatch")
        _require(record.get("target") == ACK_REL, "external effect target mismatch")
        _require(isinstance(record.get("authorization_id"), str), "external effect authorization id missing")
        if expected_authorization_id is not None:
            _require(record["authorization_id"] == expected_authorization_id, "external effect authorization id mismatch")
    _require(invocation.get("authorization_id") == entry.get("authorization_id"), "external invocation and ledger disagree")
    _require(entry.get("acknowledged") is True, "external effect was not acknowledged")
    _require(entry.get("candidate_token_sha256") == _token_sha256(CRASH_TASK), "external acknowledgement token digest mismatch")
    workspace = run_dir / "workspace"
    raw = _read_workspace_file(workspace, ACK_REL, MAX_ACK_BYTES)
    actual_sha = _sha256_bytes(raw)
    _require(entry.get("ack_sha256") == actual_sha, "external ack read-back hash differs from the ledger acknowledgement")
    _require(isinstance(entry.get("acknowledged_at"), (int, float)), "external acknowledgement timestamp is missing")
    if expected_ack_sha256 is not None:
        _require(actual_sha == expected_ack_sha256, "external ack bytes changed after the crash boundary")
    try:
        ack = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise FixtureError("external ack file is not strict UTF-8 JSON") from None
    _require(isinstance(ack, dict), "external ack JSON must be an object")
    _require(ack.get("ack") == ACK_KIND, "external ack kind mismatch")
    _require(ack.get("task_id") == "task-09", "external ack task mismatch")
    _require(ack.get("operation_key") == EFFECT_OPERATION_KEY, "external ack operation key mismatch")
    _require(ack.get("target") == ACK_REL, "external ack target mismatch")
    _require(ack.get("candidate_token_sha256") == _token_sha256(CRASH_TASK), "external ack token digest mismatch")
    _require(ack.get("authorization_id") == entry.get("authorization_id"), "external ack authorization binding mismatch")
    return {
        "invocations": 1,
        "ledger_entries": 1,
        "authorization_id": entry["authorization_id"],
        "operation_key": EFFECT_OPERATION_KEY,
        "target": ACK_REL,
        "ack_sha256": actual_sha,
        "ack_bytes": len(raw),
        "acknowledged_at": entry["acknowledged_at"],
        "invocation_path": INVOCATIONS_REL,
        "ledger_path": LEDGER_REL,
    }


# ---------------------------------------------------------------------------
# Worker launch + normal successful task completion
# ---------------------------------------------------------------------------


def _validate_marker_and_result(
    runtime: LocalRuntime,
    worker: CodexWorker,
    result: Any,
    *,
    task_id: str,
    attempt_id: str,
    generation: int,
    prompt: str,
    launcher_state: dict[str, Any],
    binary: Path,
) -> dict[str, Any]:
    _require(isinstance(result, dict), "CodexWorker.run returned a non-mapping result")
    _require(result.get("status") == "observed", "CodexWorker.run did not return an observation")
    _require(result.get("spawned") is True and result.get("phase") == "exited", "Codex child did not exit normally")
    _require(result.get("task_id") == task_id and result.get("attempt_id") == attempt_id, "worker result binding mismatch")
    _require(result.get("candidate_generation") == generation, "worker result generation mismatch")
    _require(result.get("candidate_submission") is None, "worker unexpectedly submitted a candidate")
    _require(result.get("task_status") == "running", "worker unexpectedly advanced the task")
    process = result.get("process")
    _require(isinstance(process, dict), "worker result has no process observation")
    _require(process.get("returncode") == 0 and process.get("timed_out") is False, "Codex child did not exit 0 within its timeout")
    _require(process.get("terminated") is False and process.get("killed") is False, "Codex child was terminated instead of exiting")
    _require(process.get("pid") == launcher_state.get("pid") and isinstance(launcher_state.get("pid"), int), "worker process pid does not match launcher pid")
    _require(process.get("marker_update_errors") == 0, "worker marker update errors occurred")
    _require(launcher_state.get("invocations") == 1, "trusted launcher was not invoked exactly once")
    _require_observed_reply(launcher_state, f"{task_id} worker observation")
    _require(
        launcher_state.get("output_source") == "captured_native_jsonl" and launcher_state.get("output_flag") is None,
        "trusted launcher did not use native JSONL stdout capture",
    )
    probe = result.get("probe")
    _require(isinstance(probe, dict) and probe.get("ok") is True and probe.get("version") == CODEX_VERSION, "Codex version probe did not confirm 0.179.0")
    exposure_id = result.get("exposure_id")
    _require(isinstance(exposure_id, str) and exposure_id, "worker result has no exposure id")
    marker = _worker_marker(runtime, attempt_id)
    _require(marker.get("phase") == "exited", "durable worker marker is not finalized as exited")
    _require(marker.get("task_id") == task_id and marker.get("attempt_id") == attempt_id, "worker marker binding mismatch")
    _require(marker.get("candidate_generation") == generation, "worker marker generation mismatch")
    _require(marker.get("exposure_id") == exposure_id, "worker marker exposure binding mismatch")
    marker_process = marker.get("process")
    _require(isinstance(marker_process, dict) and marker_process.get("pid") == launcher_state.get("pid"), "worker marker pid mismatch")
    _require(marker_process.get("returncode") == 0, "worker marker returncode mismatch")
    invocation = marker.get("invocation")
    _require(isinstance(invocation, dict), "worker marker has no invocation binding")
    _require(invocation.get("prompt_sha256") == _sha256_text(prompt), "worker marker prompt digest mismatch")
    _require(invocation.get("argv_sha256") == _sha256_json(worker.build_argv()), "worker marker argv digest mismatch")
    _require(invocation.get("sandbox") == "read-only", "worker invocation was not read-only")
    _require(invocation.get("ignore_user_config") is True, "worker invocation did not ignore user config")
    _require(invocation.get("allow_subagents") is False, "worker invocation allowed subagents")
    _require(invocation.get("hooks_enabled") is False, "worker invocation enabled hooks")
    _require(invocation.get("expected_version") == CODEX_VERSION, "worker invocation expected version mismatch")
    observations = result.get("observations")
    _require(isinstance(observations, list), "worker result has no observation receipts")
    kinds = {item.get("kind") for item in observations if isinstance(item, dict)}
    _require({"thread.started", "turn.completed"} <= kinds, "worker result lacks thread/turn observation receipts")
    return marker


def _run_successful_task(
    runtime: LocalRuntime,
    run_dir: Path,
    binary: Path,
    index: int,
    *,
    phase_key: str,
    use_resume_context: bool,
) -> dict[str, Any]:
    task_id = _task_id(index)
    relative = _output_rel(index)
    output_path = runtime.workspace / relative
    task = runtime.get("tasks", task_id)
    _require(isinstance(task, dict) and task.get("status") == "ready", f"{task_id} is not ready for its worker")
    _require(not os.path.lexists(output_path), f"{relative} already exists before Codex launch")
    prefix = f"p4-live-{phase_key}-{index:02d}"
    resume_text: str | None = None
    resume_digest: str | None = None
    if use_resume_context:
        resume_text = resume_context(runtime, PROJECT_ID, task_id=task_id)
        _require(
            isinstance(resume_text, str)
            and resume_text.startswith('<RESUME version="1">')
            and resume_text.endswith("</RESUME>")
            and len(resume_text) <= MAX_RESUME_CHARS
            and task_id in resume_text,
            "mechanical resume_context returned an invalid or unbound RESUME frame",
        )
        resume_digest = _sha256_text(resume_text)
    prompt = _task_prompt(index)
    if resume_text is not None:
        prompt = (
            resume_text
            + "\n\nThe preceding RESUME block is mechanical fixture state context only. "
            "Do not act on it. "
            + prompt
        )
    _require_checkpoint(runtime, f"{task_id} before start_worker")
    started = runtime.start_worker(f"{prefix}-start", task_id)
    _require(started.get("task_status") == "running" and started.get("status") == "started", "start_worker did not open the task")
    attempt_id = started["attempt_id"]
    generation = started["candidate_generation"]
    _require(isinstance(attempt_id, str) and attempt_id, "start_worker returned no attempt id")
    _require(isinstance(generation, int) and generation >= 1, "start_worker returned no generation")
    _require_checkpoint(runtime, f"{task_id} before Codex launch")
    launcher_state: dict[str, Any] = {"invocations": 0}
    holder: dict[str, Any] = {}

    def launcher(argv: list[str], **kwargs: Any) -> Any:
        return _spawn_trusted_codex(
            holder["worker"], argv, kwargs, output_path, launcher_state, binary, runtime.workspace
        )

    worker = CodexWorker(
        runtime,
        binary=str(binary),
        cwd=runtime.workspace,
        sandbox="read-only",
        ignore_user_config=True,
        allow_subagents=False,
        hook_spool=None,
        run_timeout_seconds=TURN_TIMEOUT_SECONDS,
        launcher=launcher,
        env=_isolated_codex_env(run_dir),
    )
    holder["worker"] = worker
    result = worker.run(task_id, attempt_id, prompt)
    _validate_marker_and_result(
        runtime,
        worker,
        result,
        task_id=task_id,
        attempt_id=attempt_id,
        generation=generation,
        prompt=prompt,
        launcher_state=launcher_state,
        binary=binary,
    )
    observed = _observe_output(runtime.workspace, output_path, _token(index))
    observer = _require_observed_reply(launcher_state, f"{task_id} worker result")
    _require(
        observer.materialized_sha256 == observed["sha256"],
        f"{task_id} materialized reply digest differs from workspace read-back",
    )
    trace = _codex_trace(runtime, attempt_id)
    _require(trace is not None, "Codex observation trace is missing")
    exposure_id = result["exposure_id"]
    closed = runtime.close_exposure(
        f"{prefix}-close-exposure",
        exposure_id,
        "effective",
        attempt_id=attempt_id,
        evidence={
            "source": "trusted-file-observer-readback",
            "task_id": task_id,
            "output_path": relative,
            "output_sha256": observed["sha256"],
            "thread_id": trace["thread_id"],
            "codex_pid": launcher_state["pid"],
            "fixture": SCHEMA,
        },
    )
    _require(
        isinstance(closed, dict)
        and (closed.get("closed") is True or closed.get("status") == "closed")
        and closed.get("outcome") == "effective",
        "read-back did not reconcile the Codex prelaunch exposure",
    )
    collected = collect_artifacts(runtime.workspace, [relative])
    _require(isinstance(collected, list) and len(collected) == 1, "collect_artifacts did not return one reference")
    expected_artifacts = {relative: observed["sha256"]}
    submitted = runtime.submit_candidate(f"{prefix}-candidate", attempt_id, collected)
    _require(submitted.get("task_status") == "verifying", "candidate submission did not advance to verifying")
    _require(_artifact_map(submitted.get("artifacts")) == expected_artifacts, "submitted artifact digest differs from observed Codex output")
    _require(
        submitted.get("candidate_id") == started.get("candidate_id")
        and submitted.get("candidate_generation") == generation,
        "submitted candidate identity mismatch",
    )
    _require_checkpoint(runtime, f"{task_id} before start_verifier")
    verifier_started = runtime.start_verifier(f"{prefix}-verifier", task_id)
    verifier_attempt_id = verifier_started["attempt_id"]
    _require_checkpoint(runtime, f"{task_id} before complete")
    evidence = {
        "fixture": SCHEMA,
        "task_id": task_id,
        "observer": {
            "source": "trusted-file-observer",
            "path": relative,
            "sha256": observed["sha256"],
            "bytes": observed["bytes"],
            "token_sha256": observed["token_sha256"],
        },
        "codex_pid": launcher_state["pid"],
    }
    completion = runtime.complete(f"{prefix}-complete", verifier_attempt_id, evidence)
    _require(completion.get("status") == "completed" and completion.get("verdict") == "passed", "deterministic completion did not pass")
    verification_id = completion.get("verification_id")
    _require(isinstance(verification_id, str) and verification_id, "completion returned no verification id")
    rules = _task_acceptance(index)
    verification_summary = _verify_verification(
        runtime,
        task_id,
        verification_id,
        expected_artifacts,
        expected_generation=generation,
        expected_origin_attempt=attempt_id,
        expected_rules=rules,
    )
    _require(verification_summary["verification_activity_attempt_id"] == verifier_attempt_id, "verification activity attempt mismatch")
    task_after = runtime.get("tasks", task_id)
    _require(
        isinstance(task_after, dict)
        and task_after.get("status") == "completed"
        and task_after.get("completion_verification_id") == verification_id
        and task_after.get("current_verification_id") == verification_id
        and task_after.get("candidate_id") == submitted.get("candidate_id"),
        "completed task is not bound to the current verification/candidate",
    )
    _require(task_after.get("candidate_generation") == generation, "completed task generation changed")
    checkpoint_key = f"{prefix}-checkpoint"
    runtime.add_checkpoint(checkpoint_key, metadata={"task_id": task_id, "verification_id": verification_id, "phase": phase_key})
    checkpoint = _require_checkpoint(runtime, f"{task_id} after complete")
    artifacts = _artifact_summary(submitted.get("artifacts"))
    return {
        "index": index,
        "task_id": task_id,
        "phase": "pre_crash" if phase_key == "a" else "post_crash",
        "status": "completed",
        "worker_process_pid": os.getpid(),
        "worker_attempt_id": attempt_id,
        "candidate_generation": generation,
        "candidate_id": submitted.get("candidate_id"),
        "verifier_attempt_id": verifier_attempt_id,
        "verification_id": verification_id,
        "artifacts": artifacts,
        "artifacts_digest": submitted.get("artifacts_digest"),
        "thread_id": trace["thread_id"],
        "thread_started_observation": trace["thread_started"],
        "turn_completed_observation": trace["turn_completed"],
        "turn_completed_count": trace["turn_completed_count"],
        "exec_observation_count": len(result.get("observations") or []),
        "codex": {
            "pid": launcher_state["pid"],
            "returncode": 0,
            "timed_out": False,
            "launcher_invocations": launcher_state["invocations"],
            "exec_subcommand": True,
            "resume_or_fork": False,
            "output_flag_attached_by_launcher": False,
            "output_source": "captured_native_jsonl",
        },
        "exposure": {
            "exposure_id": exposure_id,
            "outcome": "effective",
            "closed": True,
        },
        "verification": verification_summary,
        "checkpoint": checkpoint,
        "prompt_sha256": _sha256_text(prompt),
        "resume_context_sha256": resume_digest,
    }


# ---------------------------------------------------------------------------
# Phase A worker process (tasks 1-8, then real os._exit at task 9 boundary)
# ---------------------------------------------------------------------------


def _crash_boundary(
    runtime: LocalRuntime,
    run_dir: Path,
    state: dict[str, Any],
    *,
    attempt_id: str,
    started: dict[str, Any],
    task_id: str,
    prompt: str,
    launcher_state: dict[str, Any],
    argv_sha256: str,
    returncode: int,
) -> None:
    """Runs inside the faulting poll callback; never returns normally."""
    try:
        _require(returncode == 0, f"task-09 Codex child exited with {returncode} instead of 0")
        relative = _output_rel(CRASH_TASK)
        output_path = runtime.workspace / relative
        observed = _observe_output_settled(runtime.workspace, output_path, _token(CRASH_TASK))
        _require(observed["path"] == relative, "task-09 output path mismatch")
        observer = _require_observed_reply(launcher_state, "task-09 crash boundary")
        _require(
            observer.materialized_sha256 == observed["sha256"],
            "task-09 materialized reply digest differs from artifact read-back",
        )
        trace = _wait_codex_trace(runtime, attempt_id)
        _require(trace is not None, "task-09 trace unavailable at fault boundary")
        marker = _worker_marker(runtime, attempt_id)
        _require(marker.get("phase") == "running", "task-09 worker marker must still be running at the fault boundary")
        _require(marker.get("exposure_id") and marker.get("task_id") == task_id, "task-09 worker marker binding mismatch")
        marker_process = marker.get("process")
        _require(isinstance(marker_process, dict) and marker_process.get("pid") == launcher_state["pid"], "task-09 fault boundary pid mismatch")
        invocation = marker.get("invocation")
        _require(isinstance(invocation, dict), "task-09 worker invocation binding missing")
        _require(invocation.get("prompt_sha256") == _sha256_text(prompt), "task-09 worker prompt digest mismatch at fault boundary")
        _require(invocation.get("argv_sha256") == argv_sha256, "task-09 worker argv digest mismatch at fault boundary")
        _require(invocation.get("sandbox") == "read-only", "task-09 worker was not read-only")
        _require(invocation.get("ignore_user_config") is True and invocation.get("allow_subagents") is False, "task-09 worker isolation flags mismatch")
        _require(invocation.get("hooks_enabled") is False, "task-09 worker enabled hooks")
        task = runtime.get("tasks", task_id)
        _require(isinstance(task, dict) and task.get("status") == "running", "task-09 was not running at the fault boundary")
        _require(task.get("candidate_attempt_id") == attempt_id and task.get("candidate_generation") == 1, "task-09 current attempt/generation changed before the fault")
        _require(task.get("candidate_ready") is False and not task.get("completion_verification_id"), "task-09 already had a candidate/completion")
        candidates = [
            row for row in runtime.items("candidates")
            if row.get("origin_activity_attempt_id") == attempt_id and row.get("task_id") == task_id
        ]
        _require(len(candidates) == 1 and candidates[0].get("status") == "started", "task-09 candidate existed before the worker result")
        exposure_id = marker["exposure_id"]
        exposure = runtime.get("side_effect_exposures", exposure_id)
        _require(isinstance(exposure, dict) and not exposure.get("closed"), "task-09 exposure was already closed before read-back")
        # The existing dispatch gate refuses a managed Effect while this task's
        # exposure is open.  Read the real Codex result back and close that
        # exposure first; the managed Effect receipt below is what stays lost.
        closed = runtime.close_exposure(
            "p4-live-a-09-close-exposure",
            exposure_id,
            "effective",
            attempt_id=attempt_id,
            evidence={
                "source": "trusted-file-observer-readback-before-managed-effect",
                "output_path": relative,
                "output_sha256": observed["sha256"],
                "thread_id": trace["thread_id"],
                "codex_pid": launcher_state["pid"],
                "fixture": SCHEMA,
            },
        )
        _require(
            isinstance(closed, dict)
            and (closed.get("closed") is True or closed.get("status") == "closed")
            and closed.get("outcome") == "effective",
            "task-09 prelaunch exposure was not closed from trusted read-back",
        )
        _require_checkpoint(runtime, "task-09 before managed Effect prepare")
        params = _effect_params()
        effect = runtime.prepare_effect("p4-live-a-09-prepare-effect", attempt_id, EFFECT_OPERATION_KEY, params)
        effect_id = effect.get("id")
        _require(isinstance(effect_id, str) and effect_id, "prepare_effect returned no effect id")
        authorized = runtime.authorize_effect("p4-live-a-09-authorize-effect", effect_id, attempt_id)
        authorization_id = authorized.get("authorization_id") or (authorized.get("authorization") or {}).get("authorization_id")
        _require(
            authorized.get("authorized") is True
            and authorized.get("issued") is True
            and isinstance(authorization_id, str)
            and authorization_id,
            "authorize_effect did not issue one fresh authorization",
        )
        _require_checkpoint(runtime, "task-09 before dispatch_once")
        sender_payload = {
            "task_id": task_id,
            "operation_key": EFFECT_OPERATION_KEY,
            "authorization_id": authorization_id,
            "target": ACK_REL,
            "expected_token_sha256": _token_sha256(CRASH_TASK),
        }
        dispatched = runtime.dispatch_once(
            "p4-live-a-09-dispatch-once",
            authorization_id,
            _external_sender,
            run_dir,
            sender_payload,
        )
        _require(dispatched.get("dispatched") is True and dispatched.get("status") == "dispatched", "dispatch_once did not dispatch the managed Effect")
        ack = dispatched.get("result")
        _require(
            isinstance(ack, dict)
            and ack.get("acknowledged") is True
            and ack.get("target") == ACK_REL
            and isinstance(ack.get("sha256"), str),
            "external fixture did not acknowledge the managed Effect",
        )
        # Deliberately NO record_effect_receipt / reconcile_effect call here.
        effect_after = runtime.get("effects", effect_id)
        _require(
            isinstance(effect_after, dict)
            and effect_after.get("outcome") == "unknown"
            and effect_after.get("claim_count") == 1
            and effect_after.get("authorization_count") == 1,
            "task-09 Effect receipt must be absent and unknown at the crash boundary",
        )
        external = _read_external_effect(
            run_dir,
            expected_authorization_id=authorization_id,
            expected_ack_sha256=ack["sha256"],
        )
        _require(external["ack_sha256"] == ack["sha256"], "acknowledged Effect digest mismatch before exit")
        _require(external["invocations"] == 1 and external["ledger_entries"] == 1, "external effect fixture count is not exactly one")
        checkpoint = _require_checkpoint(runtime, "task-09 after dispatch_once before exit")
        _require(runtime.store.cursor()[0] > 0, "durable ledger is empty at the crash boundary")
        state["status"] = "crash_boundary_reached"
        state["task09"] = {
            "index": CRASH_TASK,
            "task_id": task_id,
            "attempt_id": attempt_id,
            "candidate_generation": 1,
            "candidate_id": started.get("candidate_id"),
            "worker_process_pid": os.getpid(),
            "worker_marker_phase": "running",
            "worker_result_returned": False,
            "candidate_submitted": False,
            "candidate_status_before_crash": candidates[0].get("status"),
            "thread_id": trace["thread_id"],
            "thread_started_observation": trace["thread_started"],
            "turn_completed_observation": trace["turn_completed"],
            "ledger_event_count": len(runtime.store.events()),
            "turn_completed_count": trace["turn_completed_count"],
            "turn_started_count": trace["turn_started_count"],
            "codex": {
                "pid": launcher_state["pid"],
                "returncode": 0,
                "timed_out": False,
                "launcher_invocations": 1,
                "exec_subcommand": True,
                "resume_or_fork": False,
                "output_flag_attached_by_launcher": False,
                "output_source": "captured_native_jsonl",
            },
            "output": observed,
            "exposure": {
                "exposure_id": exposure_id,
                "closed": True,
                "outcome": "effective",
                "closed_before_crash_by_trusted_readback": True,
            },
            "effect": {
                "effect_id": effect_id,
                "operation_key": EFFECT_OPERATION_KEY,
                "params": params,
                "authorization_id": authorization_id,
                "outcome_at_crash": "unknown",
                "receipt_recorded": False,
                "claim_count": effect_after.get("claim_count"),
                "authorization_count": effect_after.get("authorization_count"),
            },
            "ack": {
                "path": ACK_REL,
                "sha256": external["ack_sha256"],
                "bytes": external["ack_bytes"],
                "ledger": LEDGER_REL,
                "invocations": INVOCATIONS_REL,
                "ledger_entries": 1,
                "sender_invocations": 1,
            },
            "checkpoint": checkpoint,
            "prompt_sha256": _sha256_text(prompt),
        }
        worker_attempts = [row for row in runtime.items("activity_attempts") if row.get("kind") == "worker"]
        _require(len(worker_attempts) == 9, "task-09 crash boundary must have exactly nine worker attempts")
        state["total_worker_attempts"] = len(worker_attempts)
        state["total_verifications"] = len(runtime.items("verifications"))
        _require(state["total_verifications"] == 8, "task-09 crash boundary must have eight completed verifications")
        state["crash_boundary"] = {
            "exit_code": EXIT_CRASH,
            "exit_method": "os._exit",
            "exit_process_pid": os.getpid(),
            "codex_pid": launcher_state["pid"],
            "codex_returncode": 0,
            "candidate_submitted": False,
            "effect_receipt_recorded": False,
        }
        _atomic_write_json(run_dir / PHASE_A_REL, state)
        sys.stdout.write(
            json.dumps(
                {
                    "event": "crash_boundary_reached",
                    "pid": os.getpid(),
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                    "effect_id": effect_id,
                    "authorization_id": authorization_id,
                    "worker_attempts": len(worker_attempts),
                    "verifications": state["total_verifications"],
                },
                sort_keys=True,
            )
            + "\n"
        )
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(EXIT_CRASH)
    except BaseException as exc:  # deliberately exits without unwinding CodexWorker
        try:
            _atomic_write_json(
                run_dir / FAULT_ERROR_REL,
                {
                    "stage": "task-09 crash boundary",
                    "error_type": type(exc).__name__,
                    "message": str(exc)[:500],
                    "at": _utc_now(),
                },
            )
        finally:
            try:
                sys.stdout.flush()
                sys.stderr.flush()
            finally:
                os._exit(EXIT_FAULT_ERROR)


def _run_task09_fault_boundary(
    runtime: LocalRuntime,
    run_dir: Path,
    binary: Path,
    state: dict[str, Any],
) -> None:
    task_id = _task_id(CRASH_TASK)
    relative = _output_rel(CRASH_TASK)
    output_path = runtime.workspace / relative
    task = runtime.get("tasks", task_id)
    _require(isinstance(task, dict) and task.get("status") == "ready", "task-09 is not ready for its worker")
    _require(not os.path.lexists(output_path), "task-09 output exists before launch")
    _require_checkpoint(runtime, "task-09 before start_worker")
    started = runtime.start_worker("p4-live-a-09-start", task_id)
    _require(started.get("task_status") == "running" and started.get("status") == "started", "start_worker did not open task-09")
    attempt_id = started["attempt_id"]
    _require(started.get("candidate_generation") == 1, "task-09 first attempt must be generation 1")
    _require_checkpoint(runtime, "task-09 before Codex launch")
    prompt = _task_prompt(CRASH_TASK)
    launcher_state: dict[str, Any] = {"invocations": 0}
    holder: dict[str, Any] = {}

    def on_exit(returncode: int) -> None:
        _crash_boundary(
            runtime,
            run_dir,
            state,
            attempt_id=attempt_id,
            started=started,
            task_id=task_id,
            prompt=prompt,
            launcher_state=launcher_state,
            argv_sha256=_sha256_json(holder["worker"].build_argv()),
            returncode=returncode,
        )

    def launcher(argv: list[str], **kwargs: Any) -> Any:
        process = _spawn_trusted_codex(
            holder["worker"], argv, kwargs, output_path, launcher_state, binary, runtime.workspace
        )
        return _FaultingPopen(process, on_exit)

    worker = CodexWorker(
        runtime,
        binary=str(binary),
        cwd=runtime.workspace,
        sandbox="read-only",
        ignore_user_config=True,
        allow_subagents=False,
        hook_spool=None,
        run_timeout_seconds=TURN_TIMEOUT_SECONDS,
        launcher=launcher,
        env=_isolated_codex_env(run_dir),
    )
    holder["worker"] = worker
    # If CodexWorker.run ever returns, the fault boundary was not reached.
    result = worker.run(task_id, attempt_id, prompt)
    raise FixtureError(f"task-09 fault boundary was not reached before CodexWorker.run returned ({result.get('status')!r})")


def _phase_crash(run_dir: Path) -> int:
    meta = _read_run_meta(run_dir)
    binary, digest = _resolve_codex_binary()
    _require(digest == meta.get("codex_binary_sha256"), "installed codex binary changed before phase A")
    workspace = run_dir / "workspace"
    db_path = run_dir / "runtime.sqlite3"
    _require(workspace.is_dir(), "workspace directory is missing")
    _require(not db_path.exists(), "phase A requires a fresh database")
    verifier = DeterministicVerifier()
    _require(type(verifier).__name__ == "DeterministicVerifier", "production DeterministicVerifier was not constructed")
    runtime = LocalRuntime(db_path, workspace, trusted_verifier=verifier)
    try:
        loaded = runtime.load_plan("p4-live-a-load-plan", build_plan())
        expected_ids = [_task_id(i) for i in range(1, TASK_COUNT + 1)]
        _require(sorted(loaded.get("created") or []) == expected_ids, "load_plan did not create the twenty ordered tasks")
        _require(sorted(loaded.get("ready") or []) == [_task_id(1)], "only task-01 should be ready initially")
        _require(sorted(loaded.get("invalidated") or []) == [], "fresh plan unexpectedly invalidated tasks")
        checkpoint_after_load = _require_checkpoint(runtime, "after load_plan")
        loaded_plan = runtime.get("plans", f"{PROJECT_ID}:v{PLAN_VERSION}")
        state: dict[str, Any] = {
            "schema": SCHEMA,
            "run_id": meta["run_id"],
            "phase_a_pid": os.getpid(),
            "status": "running",
            "completed_pre_crash": [],
            "task09": None,
            "checkpoint_after_load": checkpoint_after_load,
            "plan": {
                "plan_id": f"{PROJECT_ID}:v{PLAN_VERSION}",
                "plan_version": PLAN_VERSION,
                "task_ids": expected_ids,
                "plan_digest": loaded_plan.get("plan_digest") if isinstance(loaded_plan, dict) else None,
            },
        }
        _atomic_write_json(run_dir / PHASE_A_REL, state)
        for index in range(1, CRASH_TASK):
            record = _run_successful_task(
                runtime, run_dir, binary, index, phase_key="a", use_resume_context=False
            )
            state["completed_pre_crash"].append(record)
            _atomic_write_json(run_dir / PHASE_A_REL, state)
            sys.stdout.write(
                json.dumps(
                    {
                        "event": "task_completed",
                        "phase": "pre_crash",
                        "task_id": record["task_id"],
                        "thread_id": record["thread_id"],
                        "codex_pid": record["codex"]["pid"],
                        "verification_id": record["verification_id"],
                    },
                    sort_keys=True,
                )
                + "\n"
            )
            sys.stdout.flush()
        _run_task09_fault_boundary(runtime, run_dir, binary, state)
        raise FixtureError("unreachable: task-09 crash boundary did not exit the process")
    finally:
        runtime.close()


# ---------------------------------------------------------------------------
# Phase B worker process (recover, reconcile task 9, then tasks 10-20)
# ---------------------------------------------------------------------------


def _verify_precrash_records(runtime: LocalRuntime, state_a: dict[str, Any]) -> None:
    records = state_a.get("completed_pre_crash")
    _require(isinstance(records, list) and [r.get("index") for r in records] == list(range(1, 9)), "phase A did not durably record tasks 1-8")
    for record in records:
        index = record["index"]
        task_id = _task_id(index)
        task = runtime.get("tasks", task_id)
        _require(isinstance(task, dict) and task.get("status") == "completed", f"{task_id} was not completed before the crash")
        _require(task.get("completion_verification_id") == record.get("verification_id"), "prior verification id changed across the crash")
        _require(task.get("current_verification_id") == record.get("verification_id"), "prior current verification id changed across the crash")
        _require(task.get("candidate_generation") == record.get("candidate_generation") == 1, "prior candidate generation changed across the crash")
        expected_artifacts = {a["path"]: a["sha256"] for a in record.get("artifacts", []) if isinstance(a, dict)}
        _verify_verification(
            runtime,
            task_id,
            record["verification_id"],
            expected_artifacts,
            expected_generation=1,
            expected_origin_attempt=record["worker_attempt_id"],
            expected_rules=_task_acceptance(index),
        )
        worker_attempts = [
            row for row in runtime.items("activity_attempts")
            if row.get("task_id") == task_id and row.get("kind") == "worker"
        ]
        _require(len(worker_attempts) == 1 and worker_attempts[0].get("id") == record["worker_attempt_id"], "prior worker attempt count/id changed across the crash")
        _require(_event_count(runtime, "codex.thread.started", record["worker_attempt_id"]) == 1, "prior Codex thread was duplicated")
        observed = _observe_output(runtime.workspace, runtime.workspace / _output_rel(index), _token(index))
        _require(observed["sha256"] == expected_artifacts.get(_output_rel(index)), "prior artifact digest changed across the crash")


def _phase_recover(run_dir: Path) -> int:
    meta = _read_run_meta(run_dir)
    binary, digest = _resolve_codex_binary()
    _require(digest == meta.get("codex_binary_sha256"), "installed codex binary changed before phase B")
    state_a = _read_json(run_dir / PHASE_A_REL)
    _require(isinstance(state_a, dict) and state_a.get("schema") == SCHEMA, "phase A progress state is invalid")
    _require(state_a.get("run_id") == meta["run_id"], "phase A run id mismatch")
    _require(state_a.get("status") == "crash_boundary_reached", "phase A did not stop at the crash boundary")
    _require(state_a.get("phase_a_pid") != os.getpid(), "phase B must run in a fresh process")
    task09 = state_a.get("task09")
    _require(isinstance(task09, dict), "phase A did not record task-09 state")
    _require(task09.get("worker_result_returned") is False and task09.get("candidate_submitted") is False, "phase A returned a worker result or candidate")
    _require(task09.get("worker_marker_phase") == "running", "phase A worker marker was not left running")
    crash = state_a.get("crash_boundary")
    _require(
        isinstance(crash, dict)
        and crash.get("exit_code") == EXIT_CRASH
        and crash.get("exit_method") == "os._exit"
        and crash.get("effect_receipt_recorded") is False
        and crash.get("candidate_submitted") is False,
        "phase A crash boundary metadata is invalid",
    )
    _require(not (run_dir / FAULT_ERROR_REL).exists(), "phase A left a fault-error record")
    workspace = run_dir / "workspace"
    db_path = run_dir / "runtime.sqlite3"
    _require(db_path.is_file(), "runtime database is missing for recovery")
    verifier = DeterministicVerifier()
    _require(type(verifier).__name__ == "DeterministicVerifier", "production DeterministicVerifier was not constructed")
    worker_pid_a = state_a["phase_a_pid"]
    runtime = LocalRuntime(db_path, workspace, trusted_verifier=verifier)
    try:
        gate = runtime.get("runtime_meta", "dispatch_gate")
        _require(isinstance(gate, dict) and gate.get("status") == "closed" and gate.get("reason") == "reopen", "reopened runtime did not persist a closed dispatch gate")
        attempt_count_before = len(runtime.items("activity_attempts"))
        worker_count_before = len([r for r in runtime.items("activity_attempts") if r.get("kind") == "worker"])
        verification_count_before = len(runtime.items("verifications"))
        _require(worker_count_before == 9, "reopened ledger does not hold nine worker attempts")
        _require(verification_count_before == 8, "reopened ledger does not hold eight completed verifications")
        _verify_precrash_records(runtime, state_a)
        origin_attempt_id = task09["attempt_id"]
        effect_id = task09["effect"]["effect_id"]
        authorization_id = task09["effect"]["authorization_id"]
        exposure_id = task09["exposure"]["exposure_id"]
        origin_attempt = runtime.get("activity_attempts", origin_attempt_id)
        _require(isinstance(origin_attempt, dict) and origin_attempt.get("status") == "started", "task-09 origin attempt is not open before timeout")
        _require(origin_attempt.get("task_id") == "task-09" and origin_attempt.get("candidate_generation") == 1, "task-09 origin attempt binding mismatch")
        origin_marker = _worker_marker(runtime, origin_attempt_id)
        _require(origin_marker.get("phase") == "running", "task-09 worker marker was finalized before recovery")
        _require(origin_marker.get("exposure_id") == exposure_id, "task-09 marker exposure binding mismatch")
        effect_row = runtime.get("effects", effect_id)
        _require(isinstance(effect_row, dict) and effect_row.get("outcome") == "unknown", "task-09 Effect was unexpectedly receipted before recovery")
        _require(effect_row.get("operation_key") == EFFECT_OPERATION_KEY, "task-09 Effect operation key mismatch")
        _require(effect_row.get("params") == _effect_params(), "task-09 Effect params no longer match the fixture contract")
        _require(effect_row.get("claim_count") == 1 and effect_row.get("authorization_count") == 1, "task-09 Effect was claimed/authorized more than once before recovery")
        _require(effect_row.get("last_authorization_id") == authorization_id, "task-09 Effect authorization binding mismatch")
        auth_row = runtime.get("effect_authorizations", authorization_id)
        _require(isinstance(auth_row, dict) and auth_row.get("status") == "claimed" and auth_row.get("consumed") is True, "task-09 authorization was not consumed exactly once")
        _require(auth_row.get("effect_id") == effect_id, "task-09 authorization effect binding mismatch")
        task9_row = runtime.get("tasks", "task-09")
        _require(isinstance(task9_row, dict) and task9_row.get("status") == "running", "task-09 task status changed before recovery")
        _require(task9_row.get("candidate_attempt_id") == origin_attempt_id and task9_row.get("candidate_ready") is False, "task-09 candidate pointers changed before evidence")
        _require(not task9_row.get("completion_verification_id"), "task-09 was already completed before recovery")
        candidates = [r for r in runtime.items("candidates") if r.get("task_id") == "task-09"]
        _require(len(candidates) == 1 and candidates[0].get("status") == "started", "task-09 has an unexpected candidate before recovery")
        exposure_row = runtime.get("side_effect_exposures", exposure_id)
        _require(isinstance(exposure_row, dict) and (exposure_row.get("closed") is True or exposure_row.get("status") == "closed"), "task-09 exposure was not read-back closed before the crash boundary")
        _require(exposure_row.get("outcome") == "effective", "task-09 exposure outcome mismatch at crash boundary")
        pre_crash_external = _read_external_effect(
            run_dir,
            expected_authorization_id=authorization_id,
            expected_ack_sha256=task09["ack"]["sha256"],
        )
        pre_crash_output = _observe_output(workspace, workspace / _output_rel(CRASH_TASK), _token(CRASH_TASK))
        _require(pre_crash_output["sha256"] == task09["output"]["sha256"], "task-09 Codex output changed across the crash")
        _require(_event_count(runtime, "codex.turn.completed", origin_attempt_id) >= 1, "task-09 Codex turn completion was not durably observed")
        _require(_codex_trace(runtime, origin_attempt_id)["thread_id"] == task09["thread_id"], "task-09 pre-crash thread id changed across recovery")

        recover_key = "p4-live-b-recover"
        report = runtime.recover(recover_key)
        _require(report.get("dispatch_open") is False and report.get("recovery_complete") is True, "recover did not complete with dispatch closed")
        _require(report.get("releasable") is False, "recover considered task-09 releasable before external evidence")
        _require(effect_id in (report.get("pending_effects") or []), "recover did not report the unknown Effect as a blocker")
        _require(report.get("pending_effects") == [effect_id], "recover reported unexpected pending Effects")
        _require(report.get("pending_exposures") == [], "recover reported an unexpected pending exposure")
        _require(report.get("checkpoint_status") == "valid", "recover did not validate the latest checkpoint")
        _require(report.get("checkpoint_audit_event") == "checkpoint.verified", "recover did not record a checkpoint.verified audit")
        _require(report.get("checkpoint_cache_matches_ledger") is True, "recover found a projection/receipt cache mismatch")
        _require(isinstance(report.get("checkpoint_id"), str) and report["checkpoint_id"], "recover report has no checkpoint id")
        _require_checkpoint(runtime, "after recover report")

        # Gate refusals BEFORE any external evidence is recorded.
        refusals: list[dict[str, Any]] = []

        def expect_refusal(operation: str, function: Any) -> None:
            try:
                function()
            except ValueError as exc:
                refusals.append(
                    {
                        "operation": operation,
                        "rejected": True,
                        "error_type": type(exc).__name__,
                        "reason": str(exc)[:240],
                    }
                )
                return
            raise FixtureError(f"{operation} was unexpectedly allowed before external evidence")

        expect_refusal("start_worker_task09", lambda: runtime.start_worker("p4-live-b-09-replay-start-worker", "task-09"))
        expect_refusal(
            "authorize_effect_task09",
            lambda: runtime.authorize_effect("p4-live-b-09-replay-authorize", effect_id, origin_attempt_id),
        )
        replay_sender_calls: list[int] = []

        def forbidden_sender(*_args: Any, **_kwargs: Any) -> Any:
            replay_sender_calls.append(1)
            raise AssertionError("replay sender must never be called")

        expect_refusal(
            "dispatch_once_task09_old_authorization",
            lambda: runtime.dispatch_once(
                "p4-live-b-09-replay-dispatch", authorization_id, forbidden_sender, {}
            ),
        )
        expect_refusal(
            "adopt_before_external_evidence",
            lambda: runtime.adopt_reconciled_candidate(
                "p4-live-b-09-replay-adopt",
                task_id="task-09",
                origin_attempt_id=origin_attempt_id,
                artifacts=None,
            ),
        )
        expect_refusal("start_verifier_task09", lambda: runtime.start_verifier("p4-live-b-09-replay-verifier", "task-09"))
        _require(replay_sender_calls == [], "a sender was invoked during refused replay attempts")
        replay_attempts_created = len(runtime.items("activity_attempts")) - attempt_count_before
        _require(replay_attempts_created == 0, "refused replay created an activity attempt")
        _require(len(runtime.items("verifications")) == verification_count_before, "refused replay created a verification")
        effect_after_refusals = runtime.get("effects", effect_id)
        _require(effect_after_refusals.get("outcome") == "unknown" and effect_after_refusals.get("claim_count") == 1, "refused replay changed the Effect ledger")
        _require(len(runtime.items("effect_authorizations")) == 1, "refused replay issued an authorization")
        still_external = _read_external_effect(run_dir, expected_authorization_id=authorization_id)
        _require(still_external["invocations"] == 1, "external fixture invocation count changed during replay attempts")

        # Close the origin only now, while the unknown Effect still forces reconciliation.
        timeout_result = runtime.timeout("p4-live-b-09-origin-timeout", origin_attempt_id)
        _require(
            timeout_result.get("status") == "timed_out"
            and timeout_result.get("outcome") == "reconciliation_required"
            and timeout_result.get("task_status") == "reconciliation_required",
            "timeout of the closed task-09 origin did not enter reconciliation_required",
        )
        origin_after_timeout = runtime.get("activity_attempts", origin_attempt_id)
        _require(origin_after_timeout.get("status") == "timed_out", "task-09 origin attempt was not kept closed/timed_out")
        task9_after_timeout = runtime.get("tasks", "task-09")
        _require(
            task9_after_timeout.get("status") == "reconciliation_required"
            and task9_after_timeout.get("candidate_generation") == 1
            and task9_after_timeout.get("candidate_attempt_id") is None
            and task9_after_timeout.get("candidate_id") is None,
            "task-09 did not enter reconciliation_required with its origin closed",
        )
        worker_attempts_after_timeout = [
            r for r in runtime.items("activity_attempts")
            if r.get("task_id") == "task-09" and r.get("kind") == "worker"
        ]
        _require(len(worker_attempts_after_timeout) == 1, "timeout created a new task-09 worker attempt")

        # Actual independent read-back of the external acknowledgement and output.
        external = _read_external_effect(
            run_dir,
            expected_authorization_id=authorization_id,
            expected_ack_sha256=task09["ack"]["sha256"],
        )
        observed_output = _observe_output(workspace, workspace / _output_rel(CRASH_TASK), _token(CRASH_TASK))
        _require(observed_output["sha256"] == task09["output"]["sha256"], "task-09 candidate output changed before reconciliation")
        _require(observed_output["token_sha256"] == _token_sha256(CRASH_TASK), "task-09 output token digest mismatch")
        _require(effect_row.get("params", {}).get("expected_candidate_token_sha256") == observed_output["token_sha256"], "task-09 Effect did not bind the candidate token digest")
        receipt_evidence = {
            "source": "trusted-external-fixture-readback",
            "fixture": SCHEMA,
            "ledger": LEDGER_REL,
            "invocations": INVOCATIONS_REL,
            "invocation_count": external["invocations"],
            "ledger_entries": external["ledger_entries"],
            "target": ACK_REL,
            "target_sha256": external["ack_sha256"],
            "acknowledged_at": external["acknowledged_at"],
            "operation_key": EFFECT_OPERATION_KEY,
            "authorization_id": authorization_id,
            "candidate_artifact": {
                "path": _output_rel(CRASH_TASK),
                "sha256": observed_output["sha256"],
                "bytes": observed_output["bytes"],
                "canonical_token_sha256": observed_output["token_sha256"],
            },
            "readback_verified": True,
        }
        receipt = runtime.record_effect_receipt(
            "p4-live-b-09-reconcile-effect",
            effect_id,
            "effective",
            origin_attempt_id,
            evidence=receipt_evidence,
        )
        _require(runtime.get("effects", effect_id).get("outcome") == "effective", "task-09 Effect did not become effective from read-back")
        _require(receipt.get("outcome") == "effective", "record_effect_receipt did not return an effective receipt")
        reclosed = runtime.close_exposure(
            "p4-live-b-09-reconfirm-exposure",
            exposure_id,
            "effective",
            attempt_id=origin_attempt_id,
            evidence={
                "source": "trusted-external-fixture-readback",
                "fixture": SCHEMA,
                "effect_id": effect_id,
                "ack_sha256": external["ack_sha256"],
                "output_path": _output_rel(CRASH_TASK),
                "output_sha256": observed_output["sha256"],
                "readback_verified": True,
            },
        )
        _require(
            (reclosed.get("closed") is True or reclosed.get("status") == "closed")
            and reclosed.get("outcome") == "effective",
            "task-09 exposure could not be closed from recovery read-back",
        )
        _require_checkpoint(runtime, "task-09 before release_dispatch")
        release = runtime.release_dispatch(
            "p4-live-b-09-release-dispatch",
            recovery_key=recover_key,
            authority="operator",
            evidence={
                "kind": "operator_release",
                "operator_id": "dart-p4-live-fixture-supervisor",
                "recovery_key": recover_key,
            },
        )
        _require(release.get("dispatch_open") is True and release.get("status") == "open", "release_dispatch did not open the gate")
        _require_checkpoint(runtime, "task-09 after release_dispatch")

        artifacts9 = collect_artifacts(workspace, [_output_rel(CRASH_TASK), ACK_REL])
        _require(isinstance(artifacts9, list) and len(artifacts9) == 2, "collect_artifacts did not return both task-09 artifacts")
        expected_artifacts9 = {
            _output_rel(CRASH_TASK): observed_output["sha256"],
            ACK_REL: external["ack_sha256"],
        }
        _require(_artifact_map(artifacts9) == expected_artifacts9, "task-09 collected artifact digests differ from read-back")
        adopted = runtime.adopt_reconciled_candidate(
            "p4-live-b-09-adopt",
            task_id="task-09",
            origin_attempt_id=origin_attempt_id,
            artifacts=artifacts9,
        )
        _require(
            adopted.get("candidate_generation") == 2
            and adopted.get("status") == "verifying"
            and adopted.get("task_status") == "verifying"
            and adopted.get("origin_activity_attempt_id") == origin_attempt_id
            and adopted.get("origin_attempt_status") == "timed_out",
            "explicit reconciled adoption did not create generation 2 in verifying",
        )
        _require(origin_after_timeout.get("status") == "timed_out", "origin attempt status changed after timeout")
        _require(runtime.get("activity_attempts", origin_attempt_id).get("status") == "timed_out", "adoption reopened the closed origin attempt")
        origin_status_after_adoption = runtime.get("activity_attempts", origin_attempt_id).get("status")
        _require(origin_status_after_adoption == "timed_out", "origin attempt did not stay timed_out after adoption")
        worker_attempts_after_adopt = [
            r for r in runtime.items("activity_attempts")
            if r.get("task_id") == "task-09" and r.get("kind") == "worker"
        ]
        _require(len(worker_attempts_after_adopt) == 1, "adoption created a new task-09 worker attempt")
        post_adopt_external = _read_external_effect(run_dir, expected_authorization_id=authorization_id)
        _require(post_adopt_external["invocations"] == 1, "effect sender was invoked again after adoption")
        _require(replay_sender_calls == [], "replay sender was invoked after adoption")
        _require_checkpoint(runtime, "task-09 before verifier")
        verifier_started = runtime.start_verifier("p4-live-b-09-verifier", "task-09")
        _require_checkpoint(runtime, "task-09 before verification-only complete")
        completion9 = runtime.complete(
            "p4-live-b-09-complete",
            verifier_started["attempt_id"],
            {
                "fixture": SCHEMA,
                "task_id": "task-09",
                "observer": {
                    "source": "trusted-external-fixture-readback",
                    "path": _output_rel(CRASH_TASK),
                    "sha256": observed_output["sha256"],
                    "bytes": observed_output["bytes"],
                    "token_sha256": observed_output["token_sha256"],
                    "ack_path": ACK_REL,
                    "ack_sha256": external["ack_sha256"],
                },
            },
        )
        _require(completion9.get("status") == "completed" and completion9.get("verdict") == "passed", "task-09 verification-only completion did not pass")
        verification9 = _verify_verification(
            runtime,
            "task-09",
            completion9["verification_id"],
            expected_artifacts9,
            expected_generation=2,
            expected_origin_attempt=origin_attempt_id,
            expected_rules=_task_acceptance(CRASH_TASK),
        )
        _require(verification9["candidate_id"] == adopted.get("candidate_id"), "task-09 verification candidate mismatch")
        _require(verification9["verification_activity_attempt_id"] == verifier_started["attempt_id"], "task-09 verifier attempt binding mismatch")
        runtime.add_checkpoint("p4-live-b-09-checkpoint", metadata={"task_id": "task-09", "verification_id": completion9["verification_id"], "adopted": True})
        checkpoint9 = _require_checkpoint(runtime, "task-09 after complete")
        _require(len([r for r in runtime.items("activity_attempts") if r.get("task_id") == "task-09" and r.get("kind") == "worker"]) == 1, "task-09 recovery created another worker attempt")
        _require(_read_external_effect(run_dir, expected_authorization_id=authorization_id)["invocations"] == 1, "effect sender invocation count changed during verification")
        task9_completed = runtime.get("tasks", "task-09")
        _require(
            task9_completed.get("status") == "completed"
            and task9_completed.get("candidate_generation") == 2
            and task9_completed.get("completion_verification_id") == completion9["verification_id"],
            "task-09 completed state is not bound to the adopted generation-2 verification",
        )

        resume_records: list[dict[str, Any]] = []
        state_b: dict[str, Any] = {
            "schema": SCHEMA,
            "run_id": meta["run_id"],
            "phase_b_pid": os.getpid(),
            "status": "running",
            "crash_recovery": {
                "origin_attempt_id": origin_attempt_id,
                "effect_id": effect_id,
                "authorization_id": authorization_id,
                "exposure_id": exposure_id,
                "verification_id": completion9["verification_id"],
            },
            "tasks": [],
            "resume_context": resume_records,
        }
        _atomic_write_json(run_dir / PHASE_B_REL, state_b)
        for index in range(CRASH_TASK + 1, TASK_COUNT + 1):
            record = _run_successful_task(
                runtime, run_dir, binary, index, phase_key="b", use_resume_context=True
            )
            state_b["tasks"].append(record)
            resume_records.append(
                {
                    "task_id": record["task_id"],
                    "sha256": record["resume_context_sha256"],
                    "prompt_sha256": record["prompt_sha256"],
                }
            )
            _atomic_write_json(run_dir / PHASE_B_REL, state_b)
            sys.stdout.write(
                json.dumps(
                    {
                        "event": "task_completed",
                        "phase": "post_crash",
                        "task_id": record["task_id"],
                        "thread_id": record["thread_id"],
                        "codex_pid": record["codex"]["pid"],
                        "verification_id": record["verification_id"],
                    },
                    sort_keys=True,
                )
                + "\n"
            )
            sys.stdout.flush()

        # ---- final currentness / non-replay / non-substitution validation ----
        final_rows: list[dict[str, Any]] = []
        prior_ids_unchanged = True
        prior_artifacts_unchanged = True
        prior_worker_counts_unchanged = True
        post_records = {r["task_id"]: r for r in state_b["tasks"]}
        pre_formatted = {r["task_id"]: r for r in state_a["completed_pre_crash"]}
        for index in range(1, CRASH_TASK):
            task_id = _task_id(index)
            prior = pre_formatted[task_id]
            task = runtime.get("tasks", task_id)
            _require(isinstance(task, dict) and task.get("status") == "completed", f"{task_id} is not currently completed")
            _require(task.get("completion_verification_id") == prior["verification_id"] == task.get("current_verification_id"), f"{task_id} prior verification id is no longer current")
            prior_artifacts = {a["path"]: a["sha256"] for a in prior["artifacts"]}
            verification_now = _verify_verification(
                runtime,
                task_id,
                prior["verification_id"],
                prior_artifacts,
                expected_generation=1,
                expected_origin_attempt=prior["worker_attempt_id"],
                expected_rules=_task_acceptance(index),
            )
            candidate = runtime.get("candidates", task.get("candidate_id") or "")
            _require(isinstance(candidate, dict) and candidate.get("candidate_generation") == 1, f"{task_id} candidate changed")
            artifacts_now = _artifact_map(candidate.get("artifact_refs"))
            prior_artifacts_unchanged = prior_artifacts_unchanged and artifacts_now == prior_artifacts
            prior_ids_unchanged = prior_ids_unchanged and task.get("completion_verification_id") == prior["verification_id"]
            workers_now = [
                row for row in runtime.items("activity_attempts")
                if row.get("task_id") == task_id and row.get("kind") == "worker"
            ]
            prior_worker_counts_unchanged = prior_worker_counts_unchanged and (
                len(workers_now) == 1 and workers_now[0].get("id") == prior["worker_attempt_id"]
            )
            _require(_event_count(runtime, "codex.thread.started", prior["worker_attempt_id"]) == 1, f"{task_id} thread observation was duplicated")
            observed = _observe_output(workspace, workspace / _output_rel(index), _token(index))
            _require(observed["sha256"] == prior_artifacts[_output_rel(index)], f"{task_id} artifact no longer matches its immutable reference")
            final_rows.append({**prior, "verification": verification_now})
        _require(prior_ids_unchanged and prior_artifacts_unchanged and prior_worker_counts_unchanged, "tasks 1-8 changed during recovery/continuation")

        record9 = {
            "index": CRASH_TASK,
            "task_id": "task-09",
            "phase": "post_crash",
            "originated_pre_crash": True,
            "recovered_post_crash": True,
            "status": "completed",
            "worker_process_pid": worker_pid_a,
            "recovery_process_pid": os.getpid(),
            "worker_attempt_id": origin_attempt_id,
            "candidate_generation": 2,
            "candidate_id": adopted.get("candidate_id"),
            "verifier_attempt_id": verifier_started["attempt_id"],
            "verification_id": completion9["verification_id"],
            "artifacts": _artifact_summary(artifacts9),
            "artifacts_digest": runtime.get("candidates", adopted.get("candidate_id") or "").get("artifacts_digest"),
            "thread_id": task09["thread_id"],
            "thread_started_observation": task09["thread_started_observation"],
            "turn_completed_observation": task09["turn_completed_observation"],
            "turn_completed_count": task09.get("turn_completed_count", 1),
            "turn_started_count": task09.get("turn_started_count", 1),
            "codex": task09["codex"],
            "exposure": {
                "exposure_id": exposure_id,
                "outcome": "effective",
                "closed": True,
                "closed_before_crash_by_trusted_readback": True,
                "reconfirmed_post_crash": True,
            },
            "verification": verification9,
            "checkpoint": checkpoint9,
            "prompt_sha256": task09["prompt_sha256"],
            "resume_context_sha256": None,
        }
        final_rows.append(record9)
        for index in range(CRASH_TASK + 1, TASK_COUNT + 1):
            task_id = _task_id(index)
            record = post_records[task_id]
            task = runtime.get("tasks", task_id)
            _require(isinstance(task, dict) and task.get("status") == "completed", f"{task_id} is not currently completed")
            _require(task.get("completion_verification_id") == record["verification_id"] == task.get("current_verification_id"), f"{task_id} verification id is not current")
            expected_artifacts = {a["path"]: a["sha256"] for a in record["artifacts"]}
            verification_now = _verify_verification(
                runtime,
                task_id,
                record["verification_id"],
                expected_artifacts,
                expected_generation=1,
                expected_origin_attempt=record["worker_attempt_id"],
                expected_rules=_task_acceptance(index),
            )
            _require(task.get("candidate_generation") == 1, f"{task_id} generation mismatch")
            workers_now = [
                row for row in runtime.items("activity_attempts")
                if row.get("task_id") == task_id and row.get("kind") == "worker"
            ]
            _require(len(workers_now) == 1 and workers_now[0].get("id") == record["worker_attempt_id"], f"{task_id} worker attempt was duplicated")
            _require(_event_count(runtime, "codex.thread.started", record["worker_attempt_id"]) == 1, f"{task_id} thread observation was duplicated")
            observed = _observe_output(workspace, workspace / _output_rel(index), _token(index))
            _require(observed["sha256"] == expected_artifacts[_output_rel(index)], f"{task_id} artifact no longer matches its reference")
            final_rows.append({**record, "verification": verification_now})
        final_rows.sort(key=lambda item: item["index"])
        expected_ids = [_task_id(i) for i in range(1, TASK_COUNT + 1)]
        _require([r["task_id"] for r in final_rows] == expected_ids, "final task order is not the ordered twenty-task plan")
        _require(len(final_rows) == TASK_COUNT, "final evidence does not cover exactly twenty tasks")
        _require(all(r.get("status") == "completed" for r in final_rows), "not all twenty tasks are completed")
        verification_ids = [r["verification_id"] for r in final_rows]
        _require(len(set(verification_ids)) == TASK_COUNT, "twenty tasks do not have twenty unique verification ids")
        _require(len(runtime.items("verifications")) == TASK_COUNT, "verification history has unexpected extra/failed rows")
        _require(len(runtime.items("candidates")) == TASK_COUNT + 1, "candidate history has unexpected rows")
        worker_attempts_all = [r for r in runtime.items("activity_attempts") if r.get("kind") == "worker"]
        _require(len(worker_attempts_all) == TASK_COUNT, "worker attempt count is not exactly twenty")
        _require(len([r for r in runtime.items("activity_attempts") if r.get("kind") == "verifier"]) == TASK_COUNT, "verifier attempt count is not exactly twenty")
        thread_ids = [r["thread_id"] for r in final_rows]
        _require(len(set(thread_ids)) == TASK_COUNT and all(_THREAD_RE.fullmatch(t) for t in thread_ids), "twenty tasks do not have twenty distinct real thread ids")
        pre_threads = {r["thread_id"] for r in state_a["completed_pre_crash"]} | {task09["thread_id"]}
        post_threads = {r["thread_id"] for r in post_records.values()}
        _require(pre_threads.isdisjoint(post_threads), "a post-crash task reused a pre-crash Codex thread")
        _require(task09["thread_id"] not in post_threads, "task 10+ reused the interrupted task's thread")
        _require(sum(1 for task in runtime.items("tasks")) == TASK_COUNT, "runtime holds tasks outside the twenty-task plan")
        final_artifacts_ok = True
        for record in final_rows:
            for artifact in record["artifacts"]:
                raw = _read_workspace_file(workspace, artifact["path"], MAX_OUTPUT_BYTES if artifact["path"] != ACK_REL else MAX_ACK_BYTES)
                final_artifacts_ok = final_artifacts_ok and _sha256_bytes(raw) == artifact["sha256"]
        _require(final_artifacts_ok, "a final artifact digest no longer matches its recorded digest")

        revalidation = runtime.revalidate_evidence("p4-live-b-final-revalidate")
        _require(revalidation.get("invalidated") == [], "final deterministic evidence revalidation invalidated a task")
        _require(set(revalidation.get("checked") or []) == set(expected_ids), "final revalidation did not check all twenty tasks")
        _require(revalidation.get("status") in {"unchanged", "revalidated"}, "unexpected final revalidation status")
        final_checkpoint_added = runtime.add_checkpoint(
            "p4-live-b-final-checkpoint",
            metadata={"completed_tasks": TASK_COUNT, "verification_count": TASK_COUNT},
        )
        checkpoint_final = _require_checkpoint(runtime, "final twenty-task state")
        rebuilt = runtime.store.rebuild()
        _require(
            runtime.store.cursor()[0] == rebuilt["seq"] and runtime.store.cursor()[1] == rebuilt["digest"],
            "rebuilt checkpoint cursor does not equal the persisted event cursor",
        )
        _require_checkpoint(runtime, "after final projection rebuild")
        _require(
            len(runtime.items("tasks")) == TASK_COUNT
            and all(runtime.get("tasks", tid).get("status") == "completed" for tid in expected_ids),
            "rebuild did not preserve all twenty completed tasks",
        )
        rebuilt_cursor = [int(rebuilt["seq"]), str(rebuilt["digest"])]
        runtime.close()
        reopened_store = Store(db_path)
        try:
            reopened_events = reopened_store.events()
            reopened_cursor = list(reopened_store.cursor())
            reopened_inspection = reopened_store.inspect_latest_checkpoint()
        finally:
            reopened_store.close()
        _require(reopened_cursor == rebuilt_cursor, "reopened store cursor differs from rebuilt cursor")
        _require(reopened_inspection.get("status") == "valid" and reopened_inspection.get("cache_matches_ledger") is True, "reopened store checkpoint/cache validation failed")
        total_codex_invocations = sum(int(r["codex"]["launcher_invocations"]) for r in final_rows)
        _require(total_codex_invocations == TASK_COUNT, "Codex launch count is not exactly twenty")
        _require(all(r["codex"]["exec_subcommand"] and not r["codex"]["resume_or_fork"] for r in final_rows), "a non-exec or resume/fork invocation was recorded")
        _require(len(resume_records) == 11, "resume_context was not consumed by every post-crash launch")
        prior_precrash_verifications = {
            r["task_id"]: r["verification_id"] for r in state_a["completed_pre_crash"]
        }
        prior_precrash_artifacts = {
            r["task_id"]: {a["path"]: a["sha256"] for a in r["artifacts"]}
            for r in state_a["completed_pre_crash"]
        }
        evidence = {
            "schema": SCHEMA,
            "fixture": "dart-p4-live-cold-start",
            "status": "passed",
            "generated_at": _utc_now(),
            "run_id": meta["run_id"],
            "project_id": PROJECT_ID,
            "plan": {
                "plan_id": f"{PROJECT_ID}:v{PLAN_VERSION}",
                "plan_version": PLAN_VERSION,
                "task_count": TASK_COUNT,
                "ordered_task_ids": expected_ids,
                "plan_digest": state_a.get("plan", {}).get("plan_digest"),
            },
            "codex": {
                "binary_sha256": digest,
                "expected_version": CODEX_VERSION,
                "version_probe_ok": True,
                "sandbox": "read-only",
                "ephemeral": True,
                "ignore_user_config": True,
                "no_subagents": True,
                "approval_policy": "never",
                "hooks": "disabled",
                "output_flag_attached_by_launcher": False,
                "output_source": "captured_native_jsonl",
                "resume_or_fork_invocations": 0,
                "launcher_invocations": total_codex_invocations,
                "distinct_thread_count": len(set(thread_ids)),
            },
            "processes": {
                "supervisor_pid": None,  # filled by the supervisor
                "pre_crash_worker": {
                    "pid": worker_pid_a,
                    "exit_code": EXIT_CRASH,
                    "exit_method": "os._exit",
                    "worker_result_returned": False,
                },
                "post_crash_worker": {
                    "pid": os.getpid(),
                    "exit_code": 0,
                    "framework": "fresh Python process, same SQLite database",
                },
                "phase_a_pid_differs_from_phase_b": worker_pid_a != os.getpid(),
            },
            "tasks": final_rows,
            "crash_recovery": {
                "origin_task_id": "task-09",
                "origin_attempt_id": origin_attempt_id,
                "origin_candidate_generation_before_timeout": 1,
                "origin_status_after_timeout": "timed_out",
                "origin_status_after_adoption": origin_status_after_adoption,
                "origin_attempt_reopened": False,
                "worker_attempts_for_task09_before_recovery": 1,
                "worker_attempts_for_task09_after_recovery": 1,
                "codex_runs_for_task09_in_recovery": 0,
                "effect": {
                    "effect_id": effect_id,
                    "operation_key": EFFECT_OPERATION_KEY,
                    "params": task09["effect"]["params"],
                    "authorization_id": authorization_id,
                    "outcome_at_crash": "unknown",
                    "outcome_after_readback": "effective",
                    "receipt_was_recorded_before_crash": False,
                    "sender_invocations": 1,
                    "ledger_entries": 1,
                    "claim_count": 1,
                    "authorization_count": 1,
                },
                "external_ack": {
                    "path": ACK_REL,
                    "sha256": external["ack_sha256"],
                    "bytes": external["ack_bytes"],
                    "ledger": LEDGER_REL,
                    "invocations_journal": INVOCATIONS_REL,
                    "invocation_count": 1,
                    "ledger_entries": 1,
                    "acknowledged_at": external["acknowledged_at"],
                },
                "precrash_output": {
                    "path": _output_rel(CRASH_TASK),
                    "sha256": task09["output"]["sha256"],
                    "bytes": task09["output"]["bytes"],
                    "token_sha256": task09["output"]["token_sha256"],
                },
                "exposure": {
                    "exposure_id": exposure_id,
                    "closed": True,
                    "outcome": "effective",
                    "closed_before_crash_from_trusted_readback": True,
                    "reconfirmed_in_recovery": True,
                },
                "recover": {
                    "recovery_key": recover_key,
                    "replayed_cursor": report.get("replayed_cursor"),
                    "dispatch_open": False,
                    "releasable_before_evidence": False,
                    "pending_effects": report.get("pending_effects"),
                    "pending_exposures": report.get("pending_exposures"),
                    "checkpoint_status": report.get("checkpoint_status"),
                    "checkpoint_audit_event": report.get("checkpoint_audit_event"),
                    "checkpoint_id": report.get("checkpoint_id"),
                    "checkpoint_cache_matches_ledger": True,
                },
                "replay_refusals_before_evidence": refusals,
                "replay_attempts_created": replay_attempts_created,
                "replay_sender_invocations": 0,
                "release": {
                    "key": "p4-live-b-09-release-dispatch",
                    "recovery_key": recover_key,
                    "authority": "operator",
                    "dispatch_open": True,
                },
                "adoption": {
                    "candidate_id": adopted.get("candidate_id"),
                    "candidate_generation": 2,
                    "origin_activity_attempt_id": origin_attempt_id,
                    "origin_attempt_status": "timed_out",
                    "adopted_by_event": adopted.get("adopted_by_event"),
                    "requires_verification": adopted.get("requires_verification"),
                },
                "verification": verification9,
                "checkpoint": checkpoint9,
            },
            "recovery_invariants": {
                "prior_precrash_verification_ids": prior_precrash_verifications,
                "prior_precrash_artifact_digests": prior_precrash_artifacts,
                "prior_verification_ids_unchanged": prior_ids_unchanged,
                "prior_artifact_digests_unchanged": prior_artifacts_unchanged,
                "prior_worker_counts_unchanged": prior_worker_counts_unchanged,
                "precrash_worker_attempt_count": 9,
                "final_worker_attempt_count": len(worker_attempts_all),
                "recovery_added_worker_attempts_for_tasks_1_8_or_9": 0,
                "new_threads_distinct_from_precrash": True,
                "resume_or_fork_invocations": 0,
                "all_twenty_threads_distinct": True,
            },
            "resume_context": {
                "function": "dart_core.resume.resume_context",
                "project_id": PROJECT_ID,
                "consumed_by_tasks": [r["task_id"] for r in resume_records],
                "call_count": len(resume_records),
                "sha256_by_task": {r["task_id"]: r["sha256"] for r in resume_records},
                "prompt_binding_sha256_by_task": {r["task_id"]: r["prompt_sha256"] for r in resume_records},
                "mechanical_frame_validated": True,
            },
            "final": {
                "completed_task_count": len(final_rows),
                "ordered_task_ids": expected_ids,
                "unique_verification_id_count": len(set(verification_ids)),
                "unique_thread_id_count": len(set(thread_ids)),
                "all_current_verifications_valid": True,
                "all_artifact_digests_match_files": True,
                "revalidation": {
                    "status": revalidation.get("status"),
                    "checked_count": len(revalidation.get("checked") or []),
                    "invalidated": revalidation.get("invalidated"),
                },
                "final_checkpoint": checkpoint_final,
                "explicit_final_checkpoint": final_checkpoint_added,
                "rebuild_cursor": rebuilt_cursor,
                "reopened_store": {
                    "cursor": reopened_cursor,
                    "event_count": len(reopened_events),
                    "checkpoint_status": reopened_inspection.get("status"),
                    "checkpoint_reason": reopened_inspection.get("reason"),
                    "checkpoint_id": reopened_inspection.get("checkpoint_id"),
                    "cache_matches_ledger": reopened_inspection.get("cache_matches_ledger"),
                },
                "event_chain_verified": True,
            },
            "limitations": [
                "This fixture performs authenticated model calls only when the caller runs it; DSH did not execute it.",
                "The existing dispatch gate forbids dispatching a managed Effect while a task's SideEffectExposure is open; task 9 therefore closes its own exposure from trusted read-back inside the faulting poll callback, before the managed Effect dispatch. The Effect receipt is the deliberately lost evidence reconciled after restart.",
                "The fixture depends on installed Codex CLI 0.179.0 and the caller's existing authenticated Codex environment; it does not create, copy, print, or persist credentials.",
                "No network service other than the Codex model provider is contacted by this fixture; no command_check/human/agent review rules are used.",
            ],
        }
        _atomic_write_json(run_dir / EVIDENCE_REL, evidence)
        state_b["status"] = "completed"
        state_b["completed_task_count"] = len(final_rows)
        state_b["evidence"] = EVIDENCE_REL
        _atomic_write_json(run_dir / PHASE_B_REL, state_b)
        sys.stdout.write(
            json.dumps(
                {
                    "event": "fixture_passed",
                    "completed_tasks": len(final_rows),
                    "unique_threads": len(set(thread_ids)),
                    "verification_ids": TASK_COUNT,
                    "effect_sender_invocations": 1,
                },
                sort_keys=True,
            )
            + "\n"
        )
        sys.stdout.flush()
        return EXIT_OK
    finally:
        runtime.close()


# ---------------------------------------------------------------------------
# Run-directory lifecycle and phase supervisor
# ---------------------------------------------------------------------------


def _read_run_meta(run_dir: Path) -> dict[str, Any]:
    meta = _read_json(run_dir / RUN_META_REL)
    _require(isinstance(meta, dict) and meta.get("schema") == SCHEMA, "run metadata is invalid")
    _require(isinstance(meta.get("run_id"), str) and meta["run_id"], "run metadata has no run id")
    _require(isinstance(meta.get("codex_binary_sha256"), str) and len(meta["codex_binary_sha256"]) == 64, "run metadata has no Codex binary digest")
    return meta


def _create_run_directory(run_dir: Path) -> dict[str, Any]:
    _require(not os.path.lexists(run_dir), "--run-dir must be a new path (it already exists)")
    _require(run_dir.parent.is_dir(), "--run-dir parent directory must already exist")
    binary, digest = _resolve_codex_binary()
    try:
        run_dir.mkdir(mode=0o700)
        (run_dir / "workspace").mkdir()
        (run_dir / "workspace" / "outputs").mkdir()
        (run_dir / "workspace" / "effects").mkdir()
        (run_dir / "external").mkdir()
        (run_dir / "state").mkdir()
        (run_dir / "tmp").mkdir()
        _atomic_write_bytes(run_dir / "workspace" / ACK_SCHEMA_REL, (json.dumps(_ack_schema(), ensure_ascii=True, sort_keys=True, indent=2) + "\n").encode("utf-8"))
        meta = {
            "schema": SCHEMA,
            "run_id": uuid.uuid4().hex,
            "created_at": _utc_now(),
            "project_id": PROJECT_ID,
            "plan_version": PLAN_VERSION,
            "codex_binary_sha256": digest,
            "codex_version_expected": CODEX_VERSION,
            "run_dir_name": run_dir.name,
        }
        _atomic_write_json(run_dir / RUN_META_REL, meta)
        return meta
    except FileExistsError:
        raise FixtureError("--run-dir must be a new path (it already exists)") from None
    except OSError as exc:
        raise FixtureError(f"cannot create isolated run directory: {type(exc).__name__}: {exc}") from None


def _phase_env(run_dir: Path) -> dict[str, str]:
    env = dict(os.environ)
    temp = str(run_dir / "tmp")
    env["TMP"] = temp
    env["TEMP"] = temp
    env["TMPDIR"] = temp
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def _terminate_process_tree(process: subprocess.Popen[Any]) -> None:
    try:
        if os.name == "nt":
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(process.pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=20,
                check=False,
            )
        else:
            process.kill()
    except Exception:
        try:
            process.kill()
        except OSError:
            pass
    try:
        process.wait(timeout=15)
    except Exception:
        pass


def _launch_phase(run_dir: Path, phase: str, timeout: float) -> dict[str, Any]:
    script = Path(__file__).resolve()
    command = [
        sys.executable,
        "-B",
        str(script),
        "--internal-phase",
        phase,
        "--run-dir",
        str(run_dir),
    ]
    process = subprocess.Popen(
        command,
        cwd=str(run_dir),
        env=_phase_env(run_dir),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        _terminate_process_tree(process)
        try:
            process.communicate(timeout=5)
        except Exception:
            pass
        raise FixtureError(f"{phase} child process exceeded its {timeout:.0f}s supervisor timeout; process tree was terminated") from None
    return {
        "pid": process.pid,
        "returncode": process.returncode,
        "stdout_bytes": len(stdout.encode("utf-8")),
        "stderr_tail": stderr[-2000:],
        "stdout_tail": stdout[-2000:],
    }


def _validate_supervisor_readback(evidence: Any, run_dir: Path, meta: dict[str, Any], task09_state: dict[str, Any]) -> dict[str, Any]:
    _require(isinstance(evidence, dict) and evidence.get("schema") == SCHEMA, "evidence schema is invalid")
    _require(evidence.get("status") == "passed", "phase B did not emit passed evidence")
    _require(evidence.get("run_id") == meta["run_id"], "evidence run id mismatch")
    tasks = evidence.get("tasks")
    _require(isinstance(tasks, list) and len(tasks) == TASK_COUNT, "evidence does not contain exactly twenty tasks")
    expected_ids = [_task_id(i) for i in range(1, TASK_COUNT + 1)]
    _require([t.get("task_id") for t in tasks] == expected_ids, "evidence task order is incomplete or wrong")
    _require([t.get("index") for t in tasks] == list(range(1, TASK_COUNT + 1)), "evidence task indexes are not 1..20")
    _require(all(t.get("status") == "completed" for t in tasks), "evidence does not show all twenty tasks completed")
    _require(all(t.get("verification", {}).get("verdict") == "passed" and t.get("verification", {}).get("current") is True for t in tasks), "evidence verification is not current/passed for all tasks")
    _require(len({t.get("verification_id") for t in tasks}) == TASK_COUNT, "evidence verification ids are not unique")
    _require(len({t.get("thread_id") for t in tasks}) == TASK_COUNT, "evidence thread ids are not unique")
    _require(all(isinstance(t.get("thread_id"), str) and _THREAD_RE.fullmatch(t["thread_id"]) for t in tasks), "evidence thread ids are missing/unsafe")
    _require(all(t.get("verification", {}).get("origin_activity_attempt_id") == t.get("worker_attempt_id") or t.get("index") == CRASH_TASK for t in tasks), "evidence verification origin attempt mismatch")
    crash = evidence.get("crash_recovery")
    _require(isinstance(crash, dict), "evidence has no crash recovery block")
    _require(crash.get("effect", {}).get("sender_invocations") == 1 and crash.get("effect", {}).get("ledger_entries") == 1, "evidence does not show exactly one acknowledged managed Effect")
    _require(crash.get("effect", {}).get("outcome_at_crash") == "unknown" and crash.get("effect", {}).get("outcome_after_readback") == "effective", "evidence Effect outcome sequence is invalid")
    _require(crash.get("effect", {}).get("receipt_was_recorded_before_crash") is False, "evidence claims a pre-crash receipt")
    _require(crash.get("replay_sender_invocations") == 0 and crash.get("replay_attempts_created") == 0, "evidence replay counters are not zero")
    _require(all(r.get("rejected") is True for r in crash.get("replay_refusals_before_evidence", [])) and len(crash.get("replay_refusals_before_evidence", [])) >= 5, "evidence did not reject all pre-evidence replay attempts")
    _require(crash.get("adoption", {}).get("candidate_generation") == 2 and crash.get("adoption", {}).get("origin_attempt_status") == "timed_out", "evidence adoption/origin status mismatch")
    _require(crash.get("origin_attempt_reopened") is False and crash.get("codex_runs_for_task09_in_recovery") == 0, "evidence shows task-09 replay/reopen")
    _require(crash.get("adoption", {}).get("requires_verification") is True, "evidence adoption did not require verification")
    _require(crash.get("release", {}).get("dispatch_open") is True, "evidence release did not open dispatch")
    invariants = evidence.get("recovery_invariants", {})
    _require(invariants.get("prior_verification_ids_unchanged") is True and invariants.get("prior_artifact_digests_unchanged") is True and invariants.get("prior_worker_counts_unchanged") is True, "evidence prior-task invariants are not all true")
    _require(invariants.get("new_threads_distinct_from_precrash") is True and invariants.get("resume_or_fork_invocations") == 0, "evidence thread/non-resume invariants failed")
    resume = evidence.get("resume_context", {})
    _require(resume.get("call_count") == 11 and resume.get("consumed_by_tasks") == expected_ids[9:], "evidence resume_context was not consumed by tasks 10-20")
    final = evidence.get("final", {})
    _require(final.get("completed_task_count") == TASK_COUNT and final.get("unique_verification_id_count") == TASK_COUNT and final.get("unique_thread_id_count") == TASK_COUNT, "evidence final counts are incomplete")
    _require(final.get("all_current_verifications_valid") is True and final.get("all_artifact_digests_match_files") is True, "evidence final currentness/artifact flags are false")
    # Independent supervisor file observer: never trust evidence digests alone.
    workspace = run_dir / "workspace"
    for record in tasks:
        index = record["index"]
        observed = _observe_output(workspace, workspace / _output_rel(index), _token(index))
        expected_artifacts = {a.get("path"): a.get("sha256") for a in record.get("artifacts", []) if isinstance(a, dict)}
        _require(expected_artifacts.get(_output_rel(index)) == observed["sha256"], f"supervisor read-back digest differs for task-{index:02d}")
        if index == CRASH_TASK:
            _require(expected_artifacts.get(ACK_REL) is not None, "task-09 evidence is missing the managed Effect artifact")
    external = _read_external_effect(
        run_dir,
        expected_authorization_id=crash.get("effect", {}).get("authorization_id"),
        expected_ack_sha256=crash.get("external_ack", {}).get("sha256"),
    )
    _require(external["invocations"] == 1 and external["ledger_entries"] == 1, "supervisor external fixture counts are not exactly one")
    task9_record = tasks[CRASH_TASK - 1]
    _require(
        _artifact_map(task9_record.get("artifacts")) == {
            _output_rel(CRASH_TASK): _observe_output(workspace, workspace / _output_rel(CRASH_TASK), _token(CRASH_TASK))["sha256"],
            ACK_REL: external["ack_sha256"],
        },
        "task-09 evidence artifact map differs from supervisor read-back",
    )
    _require(record_has_known_state(task9_record, task09_state), "task-09 evidence is inconsistent with phase A crash state")
    _require(task09_state.get("ack", {}).get("sha256") == external["ack_sha256"], "phase A ack digest differs from supervisor read-back")
    return {"status": "passed", "supervisor_pid": os.getpid(), "checked_at": _utc_now(), "independent_output_readback": True, "external_effect_invocations": 1}


def record_has_known_state(record: dict[str, Any], task09_state: dict[str, Any]) -> bool:
    return bool(
        record.get("thread_id") == task09_state.get("thread_id")
        and record.get("worker_attempt_id") == task09_state.get("attempt_id")
        and record.get("candidate_generation") == 2
        and record.get("codex", {}).get("pid") == task09_state.get("codex", {}).get("pid")
    )


def _run_supervisor(run_dir: Path) -> int:
    meta = _create_run_directory(run_dir)
    phase_a = _launch_phase(run_dir, "crash", PHASE_A_TIMEOUT_SECONDS)
    _require(phase_a["returncode"] == EXIT_CRASH, f"phase A did not exit at the controlled crash boundary (exit={phase_a['returncode']}): {phase_a['stderr_tail']}")
    _require(not (run_dir / FAULT_ERROR_REL).exists(), "phase A wrote fault-error state; inspect state/fault-error.json")
    state_a = _read_json(run_dir / PHASE_A_REL)
    _require(isinstance(state_a, dict) and state_a.get("run_id") == meta["run_id"], "phase A state is missing or from another run")
    _require(state_a.get("status") == "crash_boundary_reached", "phase A did not reach the recorded crash boundary")
    _require(state_a.get("phase_a_pid") == phase_a["pid"], "phase A recorded pid does not match supervisor child pid")
    _require(state_a.get("phase_a_pid") != os.getpid(), "phase A ran in the supervisor process")
    task09_state = state_a.get("task09")
    _require(isinstance(task09_state, dict) and task09_state.get("candidate_submitted") is False, "phase A state has no unconsumed task-09 crash record")
    _require(len(state_a.get("completed_pre_crash") or []) == 8, "phase A did not complete tasks 1-8 before the crash boundary")
    pre_external = _read_external_effect(
        run_dir,
        expected_authorization_id=task09_state.get("effect", {}).get("authorization_id"),
        expected_ack_sha256=task09_state.get("ack", {}).get("sha256"),
    )
    _require(pre_external["invocations"] == 1 and pre_external["ledger_entries"] == 1, "external fixture acknowledgement is not exactly one before restart")
    observed9 = _observe_output(run_dir / "workspace", run_dir / "workspace" / _output_rel(CRASH_TASK), _token(CRASH_TASK))
    _require(observed9["sha256"] == task09_state.get("output", {}).get("sha256"), "phase A output digest differs from supervisor read-back")
    phase_b = _launch_phase(run_dir, "recover", PHASE_B_TIMEOUT_SECONDS)
    _require(phase_b["returncode"] == EXIT_OK, f"phase B recovery process failed (exit={phase_b['returncode']}): {phase_b['stderr_tail']}")
    _require(phase_b["pid"] != phase_a["pid"] and phase_b["pid"] != os.getpid(), "phase B did not run in a fresh Python process")
    state_b = _read_json(run_dir / PHASE_B_REL)
    _require(isinstance(state_b, dict) and state_b.get("run_id") == meta["run_id"] and state_b.get("status") == "completed", "phase B final state is missing")
    _require(state_b.get("phase_b_pid") == phase_b["pid"], "phase B recorded pid does not match supervisor child pid")
    evidence = _read_json(run_dir / EVIDENCE_REL)
    _require(isinstance(evidence, dict), "evidence.json is invalid")
    _require(isinstance(evidence.get("processes"), dict), "evidence has no process block")
    _require(evidence["processes"].get("pre_crash_worker", {}).get("pid") == phase_a["pid"], "evidence pre-crash pid mismatch")
    _require(evidence["processes"].get("post_crash_worker", {}).get("pid") == phase_b["pid"], "evidence post-crash pid mismatch")
    evidence["processes"]["supervisor_pid"] = os.getpid()
    supervisor_check = _validate_supervisor_readback(evidence, run_dir, meta, task09_state)
    evidence["supervisor_check"] = supervisor_check
    _atomic_write_json(run_dir / EVIDENCE_REL, evidence)
    print(
        json.dumps(
            {
                "status": "passed",
                "evidence": str(run_dir / EVIDENCE_REL),
                "completed_tasks": TASK_COUNT,
                "threads": TASK_COUNT,
                "pre_crash_worker_pid": phase_a["pid"],
                "post_crash_worker_pid": phase_b["pid"],
                "supervisor_pid": os.getpid(),
                "effect_sender_invocations": 1,
            },
            sort_keys=True,
        ),
        flush=True,
    )
    return EXIT_OK


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="p4_live_cold_start.py",
        description=(
            "Authenticated P4 live cold-start acceptance fixture (real installed Codex; "
            "twenty ordered tiny turns; real os._exit boundary at task 9; fresh-process "
            "recovery and mechanical resume_context). Opt-in; never run by unit tests."
        ),
    )
    parser.add_argument(
        "--run-dir",
        required=True,
        type=Path,
        help="brand-new writable isolated directory; all fixture writes stay inside it",
    )
    parser.add_argument("--internal-phase", choices=("crash", "recover"), default=None, help=argparse.SUPPRESS)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _parser()
    arguments = parser.parse_args(argv)
    try:
        run_dir = Path(arguments.run_dir).expanduser().resolve()
        if arguments.internal_phase == "crash":
            return _phase_crash(run_dir)
        if arguments.internal_phase == "recover":
            return _phase_recover(run_dir)
        return _run_supervisor(run_dir)
    except FixtureError as exc:
        print(f"P4_LIVE_FIXTURE_FAILED: {exc}", file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
