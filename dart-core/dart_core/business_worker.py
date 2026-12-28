"""A bounded local business worker that writes one workspace file.

This is a small, real (not simulated) Python subprocess used to connect a
normal file-producing business step to DART's existing first-dispatch, C
candidate/stop and E review domains.  It deliberately does not implement a
new lifecycle or an approval path.

The caller must:

* start a C round through :func:`dart_core.c_control.start_c_round` (or a
  supported continuation), so B has registered a pending dispatch ticket and
  E has an explicit opening authorization;
* pass that start result to :meth:`BusinessWorker.start`;
* call :func:`dart_core.c_control.record_c_candidate` with the returned
  artifacts, then :meth:`BusinessWorker.stop`; and
* obtain every E clause/overall decision from a separately authenticated human
  provider.  This module never calls E's review or approval APIs.

Safety boundary
---------------
The child only receives a fixed Python program, a workspace-confined output
path and bounded UTF-8 content.  No caller command, shell, network client or
user configuration is loaded; the child environment is restricted to the
Windows system directory variables.  Process-tree control uses the existing
``ControlledTree`` Windows Job Object. SQLite writers are fenced during
the last gate check and ``launch``. External clocks can still advance and the local
filesystem is not protected against hostile concurrent writers.  A launch
failure after ticket consumption, and any crash after the child writes but
before candidate lock/stop proof, still require the existing recovery flow.
"""

from __future__ import annotations

import copy
import hashlib
import math
import os
import stat
import subprocess
import sys
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from . import b_pilot, c_control
from .controlled_tool import assert_controlled_tool_allowed

__all__ = [
    "BUSINESS_WORKER_BOUNDARY",
    "BusinessWorker",
    "BusinessWorkerError",
]

BUSINESS_WORKER_BOUNDARY = (
    "Local synthetic business worker only: fixed Python file writer, workspace-confined "
    "artifact, existing B/C/E gates and Windows Job Object stop evidence. It is not an "
    "OS sandbox, a production host adapter, or a substitute for explicit human review."
)

_MAX_CONTENT_BYTES = 8192
_MAX_LINGER_SECONDS = 300.0
_DEFAULT_STARTUP_TIMEOUT_SECONDS = 15.0
_DEFAULT_POLL_INTERVAL_SECONDS = 0.01
_WORKER_SCRIPT = """\
import os
import sys
import time

path = sys.argv[1]
payload = bytes.fromhex(sys.argv[2])
linger = float(sys.argv[3])
parent = os.path.dirname(path)
if parent:
    os.makedirs(parent, exist_ok=True)
temporary = path + ".partial-" + str(os.getpid())
try:
    with open(temporary, "xb") as handle:
        handle.write(payload)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
finally:
    try:
        if os.path.exists(temporary):
            os.remove(temporary)
    except OSError:
        pass
if linger > 0:
    time.sleep(linger)
"""


class BusinessWorkerError(ValueError):
    """Fail-closed local business worker error with a stable reason."""

    def __init__(
        self,
        message: str,
        *,
        reason: str = "business_worker_error",
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.details = copy.deepcopy(dict(details)) if details is not None else {}


def _positive_seconds(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a positive finite number")
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise ValueError(f"{name} must be a positive finite number")
    return number


def _nonnegative_seconds(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite non-negative number")
    number = float(value)
    if not math.isfinite(number) or number < 0 or number > _MAX_LINGER_SECONDS:
        raise ValueError(
            f"{name} must be between 0 and {_MAX_LINGER_SECONDS} seconds"
        )
    return number


def _required_text(dispatch: Mapping[str, Any], name: str) -> str:
    value = dispatch.get(name)
    if not isinstance(value, str) or not value.strip():
        raise BusinessWorkerError(
            f"dispatch.{name} must be a non-empty string",
            reason="dispatch_invalid",
            details={"field": name},
        )
    return value


def _dispatch_identity(dispatch: Mapping[str, Any]) -> dict[str, Any]:
    identity: dict[str, Any] = {}
    for name in (
        "task_id",
        "attempt_id",
        "binding_id",
        "run_id",
        "writer_id",
        "ticket_id",
        "exposure_id",
        "ledger_instance_id",
    ):
        identity[name] = _required_text(dispatch, name)
    generation = dispatch.get("candidate_generation")
    if (
        isinstance(generation, bool)
        or not isinstance(generation, int)
        or generation < 0
    ):
        raise BusinessWorkerError(
            "dispatch.candidate_generation must be a non-negative integer",
            reason="dispatch_invalid",
            details={"field": "candidate_generation"},
        )
    identity["candidate_generation"] = generation
    return identity


def _is_reparse_point(file_stat: os.stat_result) -> bool:
    flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    return bool(flag and getattr(file_stat, "st_file_attributes", 0) & flag)


def _prepare_output_path(root: Path, value: Any) -> tuple[Path, str]:
    """Return an absolute target and a portable, workspace-relative artifact path."""

    if not isinstance(value, (str, os.PathLike)):
        raise BusinessWorkerError(
            "output_path must be a workspace-relative path",
            reason="output_path_invalid",
        )
    raw = os.fspath(value)
    if not isinstance(raw, str) or not raw.strip():
        raise BusinessWorkerError(
            "output_path must be a workspace-relative path",
            reason="output_path_invalid",
        )
    candidate = Path(raw)
    if candidate.is_absolute() or candidate.anchor or candidate.drive:
        raise BusinessWorkerError(
            "output_path must stay inside the runtime workspace",
            reason="output_path_escape",
        )
    parts = [part for part in candidate.parts if part not in ("", ".")]
    if not parts or any(part == ".." for part in parts):
        raise BusinessWorkerError(
            "output_path escapes the runtime workspace",
            reason="output_path_escape",
        )
    current = root
    for part in parts[:-1]:
        current = current / part
        if os.path.lexists(current):
            try:
                file_stat = os.lstat(current)
            except OSError as exc:
                raise BusinessWorkerError(
                    "output_path parent cannot be inspected",
                    reason="output_path_invalid",
                ) from exc
            if stat.S_ISLNK(file_stat.st_mode) or _is_reparse_point(file_stat):
                raise BusinessWorkerError(
                    "output_path contains a link or reparse point",
                    reason="output_path_link",
                )
            if not stat.S_ISDIR(file_stat.st_mode):
                raise BusinessWorkerError(
                    "output_path parent is not a directory",
                    reason="output_path_invalid",
                )
    target = current / parts[-1]
    if os.path.lexists(target):
        raise BusinessWorkerError(
            "output_path already exists; refusing to overwrite it",
            reason="output_exists",
        )
    try:
        resolved_parent = target.parent.resolve(strict=False)
        resolved = root.joinpath(*parts)
        if os.path.commonpath([str(root), str(resolved_parent)]) != str(root):
            raise ValueError("path outside workspace")
        if os.path.commonpath([str(root), str(resolved)]) != str(root):
            raise ValueError("path outside workspace")
    except (OSError, ValueError) as exc:
        raise BusinessWorkerError(
            "output_path escapes the runtime workspace",
            reason="output_path_escape",
        ) from exc
    return resolved, Path(*parts).as_posix()


def _clean_environment() -> dict[str, str]:
    # The fixed child needs no profile, proxy, credential or language config.
    env: dict[str, str] = {}
    for name in ("SystemRoot", "WINDIR"):
        value = os.environ.get(name)
        if value:
            env[name] = value
    return env


class BusinessWorker:
    """Run at most one fixed, harmless file-producing child per C attempt.

    ``tree_factory`` is a host/test injection point for the existing
    ``ControlledTree``-compatible process-tree interface.  The default is the
    real Windows Job Object implementation in :mod:`dart_core.c_tree`.
    """

    def __init__(
        self,
        runtime: Any,
        *,
        tree_factory: Callable[[], Any] | None = None,
        startup_timeout_seconds: float = _DEFAULT_STARTUP_TIMEOUT_SECONDS,
        poll_interval_seconds: float = _DEFAULT_POLL_INTERVAL_SECONDS,
    ) -> None:
        if runtime is None or not hasattr(runtime, "store"):
            raise TypeError("runtime must expose the existing durable Store")
        if tree_factory is not None and not callable(tree_factory):
            raise TypeError("tree_factory must be callable or None")
        workspace = getattr(runtime, "workspace", None)
        try:
            root = Path(os.fspath(workspace)).resolve(strict=True)
        except (TypeError, ValueError, OSError) as exc:
            raise BusinessWorkerError(
                "runtime workspace must be an existing directory",
                reason="workspace_missing",
            ) from exc
        if not root.is_dir():
            raise BusinessWorkerError(
                "runtime workspace must be an existing directory",
                reason="workspace_missing",
            )
        self.runtime = runtime
        self.workspace = root
        self._tree_factory = tree_factory
        self.startup_timeout_seconds = _positive_seconds(
            startup_timeout_seconds, "startup_timeout_seconds"
        )
        self.poll_interval_seconds = _positive_seconds(
            poll_interval_seconds, "poll_interval_seconds"
        )
        self._runs: dict[str, dict[str, Any]] = {}

    def _tree(self) -> Any:
        if self._tree_factory is not None:
            return self._tree_factory()
        from .c_tree import ControlledTree

        return ControlledTree()

    @staticmethod
    def _close_tree_quietly(tree: Any) -> None:
        try:
            close = getattr(tree, "close", None)
            if callable(close):
                close()
        except Exception:
            pass

    def _close_tree(self, run: dict[str, Any]) -> None:
        if not run.get("tree_closed"):
            try:
                close = getattr(run["tree"], "close", None)
                if callable(close):
                    close()
            finally:
                run["tree_closed"] = True

    @staticmethod
    def _validate_process_tree(receipt: Any) -> dict[str, Any]:
        if not isinstance(receipt, Mapping):
            raise BusinessWorkerError(
                "process tree stop did not return a receipt",
                reason="process_tree_receipt_missing",
            )
        clean = copy.deepcopy(dict(receipt))
        active = clean.get("active_processes")
        if (
            clean.get("stopped") is not True
            or isinstance(active, bool)
            or not isinstance(active, int)
            or active != 0
            or not isinstance(clean.get("receipt_id"), str)
            or not clean["receipt_id"].strip()
        ):
            raise BusinessWorkerError(
                "process tree was not proven stopped",
                reason="process_tree_not_stopped",
                details={"receipt": clean},
            )
        return clean

    def _ensure_tree_stopped(self, run: dict[str, Any]) -> dict[str, Any]:
        existing = run.get("tree_receipt")
        if isinstance(existing, Mapping):
            return copy.deepcopy(dict(existing))
        receipt = self._validate_process_tree(run["tree"].stop())
        run["tree_receipt"] = receipt
        return copy.deepcopy(receipt)

    def _confirm_process_exited(self, run: dict[str, Any]) -> None:
        proc = run["proc"]
        if proc.poll() is None:
            try:
                proc.wait(timeout=1.0)
            except subprocess.TimeoutExpired:
                pass
        if proc.poll() is None:
            raise BusinessWorkerError(
                "process is still alive after the trusted tree stop",
                reason="process_still_alive",
            )

    def _stop_process(self, run: dict[str, Any]) -> dict[str, Any]:
        try:
            receipt = self._ensure_tree_stopped(run)
        finally:
            self._close_tree(run)
        self._confirm_process_exited(run)
        return receipt

    def _read_output(self, target: Path, expected: bytes) -> bytes:
        try:
            file_stat = os.lstat(target)
        except FileNotFoundError as exc:
            raise BusinessWorkerError(
                "business worker did not produce its output",
                reason="worker_output_missing",
            ) from exc
        except OSError as exc:
            raise BusinessWorkerError(
                "business worker output cannot be inspected",
                reason="worker_output_invalid",
            ) from exc
        if stat.S_ISLNK(file_stat.st_mode) or _is_reparse_point(file_stat):
            raise BusinessWorkerError(
                "business worker output is a link or reparse point",
                reason="worker_output_link",
            )
        if not stat.S_ISREG(file_stat.st_mode):
            raise BusinessWorkerError(
                "business worker output is not a regular file",
                reason="worker_output_invalid",
            )
        if file_stat.st_size != len(expected):
            raise BusinessWorkerError(
                "business worker output has unexpected content",
                reason="worker_output_mismatch",
            )
        try:
            resolved = target.resolve(strict=True)
            if os.path.commonpath([str(self.workspace), str(resolved)]) != str(
                self.workspace
            ):
                raise ValueError("path outside workspace")
            data = target.read_bytes()
        except (OSError, ValueError) as exc:
            raise BusinessWorkerError(
                "business worker output cannot be read inside the workspace",
                reason="worker_output_invalid",
            ) from exc
        if data != expected:
            raise BusinessWorkerError(
                "business worker output has unexpected content",
                reason="worker_output_mismatch",
            )
        return data

    def _wait_for_output(
        self, target: Path, proc: Any, expected: bytes
    ) -> bytes:
        deadline = time.monotonic() + self.startup_timeout_seconds
        while True:
            if os.path.lexists(target):
                return self._read_output(target, expected)
            returncode = proc.poll()
            if returncode is not None:
                raise BusinessWorkerError(
                    "business worker exited before producing its output",
                    reason="worker_exited",
                    details={"returncode": returncode},
                )
            if time.monotonic() >= deadline:
                raise BusinessWorkerError(
                    "business worker did not produce its output before the timeout",
                    reason="worker_start_timeout",
                )
            time.sleep(self.poll_interval_seconds)

    def start(
        self,
        dispatch: Mapping[str, Any],
        *,
        output_path: str,
        content: str = "dart local business worker output\n",
        linger_seconds: float = 30.0,
    ) -> dict[str, Any]:
        """Consume one dispatch ticket, run the fixed child, and return its file.

        The child writes ``content`` atomically and then waits until
        :meth:`stop` (or ``linger_seconds == 0``).  Nothing is launched when
        request validation or any B/C/E/readback gate fails.  The dispatch
        ticket is consumed before the launch and is never reissued here.
        """

        if not isinstance(dispatch, Mapping):
            raise BusinessWorkerError(
                "dispatch must be the controlled start result",
                reason="dispatch_invalid",
            )
        identity = _dispatch_identity(dispatch)
        attempt_id = identity["attempt_id"]
        if attempt_id in self._runs:
            raise BusinessWorkerError(
                "this attempt already has a business worker run",
                reason="run_already_exists",
                details={"attempt_id": attempt_id},
            )
        target, relative_path = _prepare_output_path(self.workspace, output_path)
        if not isinstance(content, str):
            raise BusinessWorkerError(
                "content must be a string",
                reason="content_invalid",
            )
        payload = content.encode("utf-8")
        if len(payload) > _MAX_CONTENT_BYTES:
            raise BusinessWorkerError(
                f"content must be at most {_MAX_CONTENT_BYTES} UTF-8 bytes",
                reason="content_too_large",
            )
        linger = _nonnegative_seconds(linger_seconds, "linger_seconds")

        # Before ticket consumption the existing full tool gate necessarily
        # denies (its independent readback requires a consumed ticket).  Check
        # B's live dispatch authority and C's tool (including E) authority,
        # then consume, then run the complete gate including fresh readback.
        b_pre = b_pilot.assert_dispatch_authority(
            self.runtime,
            binding_id=identity["binding_id"],
            writer_id=identity["writer_id"],
            task_id=identity["task_id"],
            attempt_id=attempt_id,
            candidate_generation=identity["candidate_generation"],
            ticket_id=identity["ticket_id"],
        )
        if b_pre.get("ledger_instance_id") != identity["ledger_instance_id"]:
            raise BusinessWorkerError(
                "dispatch ledger instance does not match the start result",
                reason="dispatch_instance_mismatch",
            )
        c_pre = c_control.assert_c_tool_allowed(self.runtime, attempt_id)
        authority_version = c_pre.get("authority_version")
        consumed = b_pilot.consume_dispatch_ticket(
            self.runtime,
            identity["ticket_id"],
            task_id=identity["task_id"],
            attempt_id=attempt_id,
            candidate_generation=identity["candidate_generation"],
            binding_id=identity["binding_id"],
            run_id=identity["run_id"],
            writer_id=identity["writer_id"],
        )
        if consumed.get("fresh") is not True:
            raise BusinessWorkerError(
                "dispatch ticket was not freshly consumed",
                reason="ticket_not_fresh",
            )
        from .tool_broker import launch_fence

        argv = [
            str(Path(sys.executable)),
            "-I",
            "-B",
            "-X",
            "utf8",
            "-c",
            _WORKER_SCRIPT,
            str(target),
            payload.hex(),
            str(linger),
        ]
        tree = self._tree()
        try:
            with launch_fence(self.runtime):
                final_gate = assert_controlled_tool_allowed(
                    self.runtime, dispatch, authority_version=authority_version)
                proc = tree.launch(
                    argv, cwd=str(self.workspace), env=_clean_environment(),
                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL, shell=False,
                )
        except BaseException:
            self._close_tree_quietly(tree)
            raise

        run = {
            "attempt_id": attempt_id,
            "task_id": identity["task_id"],
            "identity": identity,
            "tree": tree,
            "proc": proc,
            "tree_closed": False,
            "tree_receipt": None,
            "artifacts": None,
            "stop_result": None,
        }
        self._runs[attempt_id] = run
        try:
            data = self._wait_for_output(target, proc, payload)
            after_gate = c_control.c_tool_gate(
                self.runtime,
                attempt_id,
                authority_version=authority_version,
            )
            if not after_gate.get("allowed"):
                raise BusinessWorkerError(
                    "tool authority closed while the business worker ran: "
                    + str(after_gate.get("reason")),
                    reason="tool_authority_closed_after_write",
                    details=after_gate,
                )
        except BaseException:
            try:
                self._ensure_tree_stopped(run)
            except Exception:
                pass
            try:
                self._close_tree(run)
            except Exception:
                pass
            raise

        digest = hashlib.sha256(data).hexdigest()
        artifacts = [
            {
                "path": relative_path,
                "sha256": digest,
                "size": len(data),
            }
        ]
        run["artifacts"] = copy.deepcopy(artifacts)
        result = {
            "started": True,
            "ticket_consumed": True,
            "task_id": identity["task_id"],
            "attempt_id": attempt_id,
            "candidate_generation": identity["candidate_generation"],
            "pid": proc.pid,
            "process_alive": proc.poll() is None,
            "output_path": relative_path,
            "sha256": digest,
            "artifacts": copy.deepcopy(artifacts),
            "gate": copy.deepcopy(final_gate),
        }
        run["start_result"] = copy.deepcopy(result)
        return result

    def stop(self, attempt_id: str, *, key: str) -> dict[str, Any]:
        """Stop the launched tree and record the C stop proof.

        C must first have locked the candidate with ``record_c_candidate``;
        that operation revokes the attempt and supplies the authority version
        and revocation time required by the proof.  No human review decision
        is made here.
        """

        run = self._runs.get(attempt_id)
        if run is None:
            raise BusinessWorkerError(
                "unknown business worker attempt",
                reason="run_missing",
                details={"attempt_id": attempt_id},
            )
        if run.get("stop_result") is not None:
            return copy.deepcopy(run["stop_result"])
        attempt = c_control.read_c_attempt(self.runtime, attempt_id)
        if (
            not isinstance(attempt, Mapping)
            or not isinstance(attempt.get("locked_candidate"), Mapping)
            or not isinstance(attempt.get("revocation"), Mapping)
        ):
            raise BusinessWorkerError(
                "record_c_candidate must lock the candidate before stopping",
                reason="candidate_not_locked",
                details={"attempt_id": attempt_id},
            )
        tree_receipt = self._stop_process(run)

        # Re-read after stop/checkpoint preparation; the C transaction below
        # remains the authority for whether these facts are accepted.
        attempt = c_control.read_c_attempt(self.runtime, attempt_id)
        if not isinstance(attempt, Mapping):
            raise BusinessWorkerError(
                "C attempt disappeared before stop proof",
                reason="attempt_missing",
            )
        instance = self.runtime.get("runtime_meta", "ledger_instance")
        if not isinstance(instance, Mapping):
            raise BusinessWorkerError(
                "B ledger instance is required for a stop proof",
                reason="ledger_instance_missing",
            )
        in_flight = c_control.trusted_c_in_flight_requests(
            self.runtime, attempt_id
        )
        checkpoint = self.runtime.store.checkpoint()
        locked = attempt.get("locked_candidate")
        proof: dict[str, Any] = {
            "instance_id": instance.get("instance_id"),
            "task_id": attempt.get("task_id"),
            "attempt_id": attempt_id,
            "authority_version": attempt.get("authority_version"),
            "revoked_at": attempt["revocation"].get("revoked_at"),
            "process_tree": copy.deepcopy(tree_receipt),
            "in_flight_requests": copy.deepcopy(
                in_flight.get("in_flight_requests", [])
            ),
            "executor_receipt_id": tree_receipt["receipt_id"],
            "checkpoint_valid": True,
            "checkpoint_digest": checkpoint.get("state_digest"),
            "checkpoint_id": checkpoint.get("checkpoint_id"),
            "observed_at": float(self.runtime.clock()),
        }
        if isinstance(locked, Mapping):
            proof["candidate_digest"] = locked.get("artifacts_digest")
        result = c_control.record_c_stop_proof(
            self.runtime,
            key=key,
            attempt_id=attempt_id,
            proof=proof,
        )
        run["stop_result"] = copy.deepcopy(result)
        return copy.deepcopy(result)

    def close(self) -> None:
        """Best-effort local cleanup; never writes a ledger result."""

        for run in list(self._runs.values()):
            if not run.get("tree_closed"):
                if run.get("tree_receipt") is None:
                    try:
                        self._ensure_tree_stopped(run)
                    except Exception:
                        pass
                try:
                    self._close_tree(run)
                except Exception:
                    pass
            proc = run.get("proc")
            if proc is not None and proc.poll() is None:
                try:
                    proc.wait(timeout=1.0)
                except Exception:
                    pass

    def __enter__(self) -> "BusinessWorker":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> bool:
        self.close()
        return False
