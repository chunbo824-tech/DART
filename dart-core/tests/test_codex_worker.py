"""Focused P3 tests for the CodexWorker process/audit adapter.

Every process is a tiny in-memory Popen-like fake returned by an injected
launcher; the version probe is injected as well.  No Codex CLI or model is
started here.  The main window performs the real controlled CLI smoke test.
"""

from __future__ import annotations

import json
import subprocess
import tempfile
import threading
import time
import unittest
from collections import deque
from pathlib import Path
from unittest import mock

from dart_core import codex_worker as codex_worker_module
from dart_core.codex_events import ingest_observation, normalize_exec
from dart_core.codex_hooks import read_hook_spool, receive_hook
from dart_core.codex_worker import (
    CODEX_VERSION,
    CodexWorker,
    CodexWorkerError,
    recover_interrupted,
)
from dart_core.runtime import LocalRuntime


PROJECT_ID = "codex-worker-tests"
PROMPT = "PROMPT_SECRET_MARKER: inspect and report only."
ARTIFACT = {"path": "out/result.txt", "sha256": "a" * 64}


def make_plan(*, timeout_seconds: int = 30) -> dict:
    def task(task_id: str, output: str) -> dict:
        return {
            "id": task_id,
            "title": f"Produce {output}",
            "type": "script",
            "worker": "fake-worker",
            "depends_on": [],
            "inputs": [],
            "outputs": [output],
            "acceptance": [
                {"id": "exists", "type": "file_exists", "path": output}
            ],
            "timeout_seconds": timeout_seconds,
            "max_attempts": 3,
        }

    return {
        "schema_version": "1.0.0",
        "project_id": PROJECT_ID,
        "plan_version": 1,
        "project": {
            "name": "Codex worker adapter tests",
            "goal": "Exercise local process/audit adapter behavior with fakes.",
            "constraints": ["No model, network or real external side effects."],
        },
        "tasks": [task("work", "out/result.txt"), task("other", "out/other.txt")],
    }


class FakeClock:
    def __init__(self, value: float = 1000.0) -> None:
        self.value = float(value)

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


class FakeVerifier:
    rule_set_version = "1"
    verifier_version = "1"

    def __init__(self) -> None:
        self.calls: list[dict] = []

    def verify(self, *args, **kwargs) -> bool:
        self.calls.append({"called": True})
        return False


def wait_until(predicate, *, timeout: float = 3.0, message: str = "condition") -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.005)
    raise AssertionError(f"timed out waiting for {message}")


class FakeInputStream:
    """Blocking byte stream fed by the test, with real pipe-like EOF."""

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._buffer = bytearray()
        self._ended = False
        self.closed = False

    def feed(self, data: bytes) -> None:
        with self._condition:
            if self.closed or self._ended:
                raise RuntimeError("fake stream is closed")
            self._buffer.extend(data)
            self._condition.notify_all()

    def end(self) -> None:
        with self._condition:
            self._ended = True
            self._condition.notify_all()

    def read1(self, limit: int) -> bytes:
        with self._condition:
            while not self._buffer and not self._ended and not self.closed:
                self._condition.wait(0.1)
            if self._buffer:
                take = min(max(1, limit), len(self._buffer))
                chunk = bytes(self._buffer[:take])
                del self._buffer[:take]
                return chunk
            return b""

    def read(self, limit: int = -1) -> bytes:
        return self.read1(65_536 if limit is None or limit < 0 else limit)

    def close(self) -> None:
        with self._condition:
            self.closed = True
            self._condition.notify_all()


class FakeStdin:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.data = bytearray()
        self.closed = False

    def write(self, data) -> int:
        with self._lock:
            if self.closed:
                raise BrokenPipeError("stdin is closed")
            raw = bytes(data)
            self.data.extend(raw)
            return len(raw)

    def flush(self) -> None:
        return None

    def close(self) -> None:
        with self._lock:
            self.closed = True


class SimulatedCrash(BaseException):
    """Escapes Exception handlers and models an abrupt parent disappearance."""


class FakeProcess:
    _next_pid = 4100

    def __init__(self) -> None:
        type(self)._next_pid += 1
        self.pid = type(self)._next_pid
        self.returncode: int | None = None
        self._done = threading.Event()
        self.stdin = FakeStdin()
        self.stdout = FakeInputStream()
        self.stderr = FakeInputStream()
        self.terminate_calls = 0
        self.kill_calls = 0

    def finish(self, returncode: int = 0, *, end_streams: bool = True) -> None:
        self.returncode = returncode
        self._done.set()
        if end_streams:
            self.stdout.end()
            self.stderr.end()

    def poll(self) -> int | None:
        return self.returncode

    def wait(self, timeout: float | None = None) -> int:
        if not self._done.wait(timeout):
            raise subprocess.TimeoutExpired(["fake-codex"], timeout or 0)
        assert self.returncode is not None
        return self.returncode

    def terminate(self) -> None:
        self.terminate_calls += 1
        self.finish(-15)

    def kill(self) -> None:
        self.kill_calls += 1
        self.finish(-9)


class StubbornProcess(FakeProcess):
    """Ignores terminate once so the adapter must escalate to kill."""

    def terminate(self) -> None:
        self.terminate_calls += 1


class CrashingProcess(FakeProcess):
    """Raises a BaseException from the first poll after the parent spawned it."""

    def __init__(self) -> None:
        super().__init__()
        self._poll_crashed = False

    def poll(self) -> int | None:
        if not self._poll_crashed:
            self._poll_crashed = True
            raise SimulatedCrash("simulated worker-parent crash")
        return self.returncode


class FakeLauncher:
    """Tiny injected launcher; records every Popen-like call."""

    def __init__(
        self,
        processes: list[FakeProcess] | None = None,
        *,
        on_start=None,
        exc: BaseException | None = None,
    ) -> None:
        self.processes = deque(processes or [])
        self.on_start = on_start
        self.exc = exc
        self.calls: list[dict] = []

    def __call__(self, argv, **kwargs):
        self.calls.append({"argv": list(argv), "kwargs": dict(kwargs)})
        if self.exc is not None:
            raise self.exc
        child = self.processes.popleft() if self.processes else FakeProcess()
        if self.on_start is not None:
            self.on_start(child)
        return child


def stdout_line(payload: dict) -> bytes:
    return (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")


def receive_hook_json(spool: Path, payload: dict) -> str | None:
    return receive_hook(
        spool, json.dumps(payload, ensure_ascii=False).encode("utf-8")
    )


class CodexWorkerTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name).resolve()
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        (self.workspace / "subdir").mkdir()
        self.binary_dir = self.root / "bin"
        self.binary_dir.mkdir()
        self.binary = self.binary_dir / "codex.exe"
        self.binary.write_bytes(b"fake-codex-binary")
        self.db_path = self.root / "runtime.sqlite3"
        self.clock = FakeClock()
        self.verifier = FakeVerifier()
        self.runtimes: list[LocalRuntime] = []
        self.spool = self.root / "spool"
        self.spool.mkdir()

    def tearDown(self) -> None:
        for runtime in reversed(self.runtimes):
            runtime.close()

    def open_runtime(self) -> LocalRuntime:
        runtime = LocalRuntime(
            self.db_path,
            self.workspace,
            clock=self.clock,
            trusted_verifier=self.verifier,
        )
        self.runtimes.append(runtime)
        return runtime

    def load_attempt(
        self, *, timeout_seconds: int = 30, task_id: str = "work"
    ) -> tuple[LocalRuntime, dict]:
        runtime = self.open_runtime()
        runtime.load_plan(f"load-{len(self.runtimes)}", make_plan(timeout_seconds=timeout_seconds))
        attempt = runtime.start_worker(
            f"worker-{task_id}-{len(self.runtimes)}", task_id
        )
        return runtime, attempt

    def worker(self, runtime: LocalRuntime, launcher, **overrides) -> CodexWorker:
        options = {
            "binary": self.binary,
            "cwd": self.workspace / "subdir",
            "version_probe": lambda _binary: "codex-cli 0.179.0",
            "launcher": launcher,
            "poll_interval_seconds": 0.005,
            "hook_drain_seconds": 0.0,
            "run_timeout_seconds": 2.0,
        }
        options.update(overrides)
        return CodexWorker(runtime, **options)

    def codex_events(self, runtime: LocalRuntime, event_type: str | None = None) -> list[dict]:
        records = [
            record
            for record in runtime.store.events()
            if record.get("type", "").startswith("codex.")
        ]
        if event_type is not None:
            records = [record for record in records if record["type"] == event_type]
        return records

    # ------------------------------------------------------------------
    # Contract, probe, argv and stdin
    # ------------------------------------------------------------------
    def test_argv_contract_probe_stdin_and_explicit_host_options(self) -> None:
        runtime, attempt = self.load_attempt()
        child = FakeProcess()
        launcher = FakeLauncher([child])
        worker = self.worker(
            runtime,
            launcher,
            cwd=self.workspace / "subdir",
        )
        self.assertEqual(
            worker.build_argv(),
            [
                str(self.binary.resolve()),
                "-a",
                "never",
                "exec",
                "--json",
                "--ephemeral",
                "--ignore-user-config",
                "--disable",
                "hooks",
                "--no-subagents",
                "--sandbox",
                "read-only",
                "--skip-git-repo-check",
                "-",
            ],
        )
        probe = worker.probe()
        self.assertTrue(probe["ok"])
        self.assertEqual(probe["version"], CODEX_VERSION)
        self.assertEqual(probe["expected_version"], "0.179.0")

        child.finish(0)
        result = worker.run(
            task_id="work", attempt_id=attempt["attempt_id"], prompt=PROMPT
        )
        self.assertEqual(len(launcher.calls), 1)
        call = launcher.calls[0]
        self.assertEqual(call["argv"], worker.build_argv())
        self.assertNotIn(PROMPT, " ".join(call["argv"]))
        self.assertIs(call["kwargs"]["shell"], False)
        self.assertEqual(call["kwargs"]["cwd"], str((self.workspace / "subdir").resolve()))
        self.assertIs(call["kwargs"]["stdin"], subprocess.PIPE)
        self.assertIs(call["kwargs"]["stdout"], subprocess.PIPE)
        self.assertIs(call["kwargs"]["stderr"], subprocess.PIPE)
        wait_until(lambda: child.stdin.closed, message="stdin close")
        self.assertEqual(bytes(child.stdin.data), PROMPT.encode("utf-8"))
        self.assertEqual(result["status"], "observed")
        self.assertTrue(result["spawned"])
        self.assertEqual(result["phase"], "exited")
        self.assertEqual(result["process"]["returncode"], 0)
        self.assertTrue(result["process"]["stdin_closed"])
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")
        self.assertEqual(
            runtime.get("activity_attempts", attempt["attempt_id"])["status"],
            "started",
        )
        self.assertEqual(runtime.items("effects"), [])

        explicit = self.worker(
            runtime,
            FakeLauncher(),
            sandbox="workspace-write",
            allow_subagents=True,
            ignore_user_config=False,
            hook_spool=self.spool,
        )
        argv = explicit.build_argv()
        self.assertEqual(argv[:3], [str(self.binary.resolve()), "-a", "never"])
        self.assertIn("--sandbox", argv)
        self.assertEqual(argv[argv.index("--sandbox") + 1], "workspace-write")
        self.assertNotIn("--ignore-user-config", argv)
        self.assertNotIn("--disable", argv)
        self.assertNotIn("hooks", argv)
        self.assertNotIn("--no-subagents", argv)
        for forbidden in (
            "danger-full-access",
            "--dangerously-bypass-approvals-and-sandbox",
            "--dangerously-bypass-hook-trust",
            "--trust",
            "--approve-for-me",
        ):
            self.assertNotIn(forbidden, argv)

        with self.assertRaises(ValueError):
            self.worker(runtime, FakeLauncher(), binary="codex.exe")
        with self.assertRaises(ValueError):
            self.worker(runtime, FakeLauncher(), binary=self.root / "missing.exe")
        with self.assertRaises(ValueError):
            self.worker(runtime, FakeLauncher(), cwd=self.root)
        with self.assertRaises(ValueError):
            self.worker(runtime, FakeLauncher(), cwd="subdir")
        with self.assertRaises(ValueError):
            self.worker(runtime, FakeLauncher(), sandbox="danger-full-access")
        with self.assertRaises(ValueError):
            self.worker(runtime, FakeLauncher(), hook_spool=self.root / "missing-spool")

        other_attempt = runtime.start_worker("worker-other-probe", "other")
        wrong_launcher = FakeLauncher()
        wrong = self.worker(
            runtime,
            wrong_launcher,
            version_probe=lambda _binary: "codex-cli 0.178.0",
        )
        self.assertFalse(wrong.probe()["ok"])
        self.assertEqual(wrong.probe()["version"], "0.178.0")
        with self.assertRaises(CodexWorkerError):
            wrong.run(
                task_id="other",
                attempt_id=other_attempt["attempt_id"],
                prompt=PROMPT,
            )
        self.assertEqual(wrong_launcher.calls, [])
        self.assertNotIn(
            "codex_worker_run:" + other_attempt["attempt_id"],
            {row.get("id") for row in runtime.items("runtime_meta")},
        )

    # ------------------------------------------------------------------
    # Incremental streaming and observation-only semantics
    # ------------------------------------------------------------------
    def test_chunked_stdout_is_ingested_before_exit_and_never_completes_task(self) -> None:
        runtime, attempt = self.load_attempt()
        child = FakeProcess()
        launcher = FakeLauncher([child])
        worker = self.worker(runtime, launcher)
        outcome: dict[str, object] = {}

        def run_worker() -> None:
            try:
                outcome["result"] = worker.run(
                    task_id="work",
                    attempt_id=attempt["attempt_id"],
                    prompt=PROMPT,
                )
            except BaseException as exc:  # pragma: no cover - surfaced below
                outcome["error"] = exc

        runner = threading.Thread(target=run_worker)
        runner.start()
        wait_until(lambda: len(launcher.calls) == 1, message="launcher call")
        first = stdout_line(
            {
                "type": "thread.started",
                "thread_id": "thr-1",
                "raw": "SECRET_STREAM_RAW_THREAD",
            }
        )
        split = len(first) // 2
        child.stdout.feed(first[:split])
        time.sleep(0.03)
        self.assertTrue(runner.is_alive())
        self.assertIsNone(child.returncode)
        self.assertEqual(self.codex_events(runtime), [])
        child.stdout.feed(first[split:])
        wait_until(
            lambda: len(self.codex_events(runtime, "codex.thread.started")) == 1,
            message="first live event",
        )
        self.assertTrue(runner.is_alive())
        self.assertIsNone(child.returncode)
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")
        self.assertEqual(
            runtime.get("activity_attempts", attempt["attempt_id"])["status"],
            "started",
        )
        self.assertEqual(runtime.items("effects"), [])

        second = stdout_line(
            {
                "type": "item.completed",
                "item": {
                    "id": "item-1",
                    "type": "command_execution",
                    "status": "completed",
                    "exit_code": 0,
                    "command": "SECRET_COMMAND_RAW",
                    "aggregated_output": "SECRET_OUTPUT_RAW",
                },
            }
        )
        third = stdout_line(
            {
                "type": "turn.completed",
                "usage": {"input_tokens": 3, "output_tokens": 2},
                "text": "SECRET_TURN_TEXT_RAW",
            }
        )
        child.stdout.feed(second[:11])
        child.stdout.feed(second[11:] + third)
        wait_until(
            lambda: len(self.codex_events(runtime)) == 3,
            message="live item/turn events",
        )
        self.assertTrue(runner.is_alive())
        self.assertEqual(self.codex_events(runtime)[1]["type"], "codex.item.completed")
        child.finish(0)
        runner.join(3.0)
        self.assertFalse(runner.is_alive())
        self.assertNotIn("error", outcome)
        result = outcome["result"]
        assert isinstance(result, dict)
        self.assertEqual(result["status"], "observed")
        self.assertEqual(result["phase"], "exited")
        self.assertEqual(len(result["observations"]), 3)
        self.assertEqual(result["process"]["exec_observations"], 3)
        self.assertEqual(result["process"]["returncode"], 0)
        self.assertEqual(len(launcher.calls), 1)
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")
        self.assertEqual(
            runtime.get("activity_attempts", attempt["attempt_id"])["status"],
            "started",
        )
        exposure = runtime.items("side_effect_exposures")[0]
        self.assertEqual(exposure["status"], "pre_registered")
        self.assertTrue(exposure["open"])
        self.assertEqual(runtime.items("effects"), [])
        marker = runtime.get(
            "runtime_meta", f"codex_worker_run:{attempt['attempt_id']}"
        )
        assert marker is not None
        self.assertEqual(marker["phase"], "exited")
        self.assertEqual(marker["run_id"], result["run_id"])
        persisted = json.dumps(
            {
                "events": runtime.store.events(),
                "marker": marker,
                "result": result,
            }
        )
        for sentinel in (
            PROMPT,
            "SECRET_STREAM_RAW_THREAD",
            "SECRET_COMMAND_RAW",
            "SECRET_OUTPUT_RAW",
            "SECRET_TURN_TEXT_RAW",
        ):
            self.assertNotIn(sentinel, persisted)

    def test_failure_exit_is_observation_only_and_replay_never_spawns(self) -> None:
        runtime, attempt = self.load_attempt()
        child = FakeProcess()
        child.stderr.feed(b"SECRET_STDERR_RAW\n")
        child.stdout.feed(
            stdout_line(
                {
                    "type": "turn.failed",
                    "error": {"message": "SECRET_TURN_ERROR_RAW"},
                }
            )
            + stdout_line({"type": "error", "message": "SECRET_ERROR_RAW"})
        )
        child.finish(2)
        launcher = FakeLauncher([child])
        worker = self.worker(runtime, launcher)
        result = worker.run_recovery(PROJECT_ID, "work", attempt["attempt_id"], PROMPT)
        prompt = child.stdin.data.decode("utf-8")
        self.assertTrue(prompt.startswith('<RESUME version="1">'))
        self.assertTrue(prompt.endswith("</RESUME>\n\n" + PROMPT))
        self.assertEqual(result["status"], "observed")
        self.assertEqual(result["phase"], "exited")
        self.assertEqual(result["process"]["returncode"], 2)
        self.assertEqual(len(result["observations"]), 2)
        self.assertGreater(result["process"]["stderr_bytes"], 0)
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")
        self.assertEqual(
            runtime.get("activity_attempts", attempt["attempt_id"])["status"],
            "started",
        )
        self.assertEqual(
            runtime.items("side_effect_exposures")[0]["status"], "pre_registered"
        )
        self.assertEqual(runtime.items("effects"), [])
        persisted = json.dumps(
            {
                "events": runtime.store.events(),
                "meta": runtime.items("runtime_meta"),
                "result": result,
            }
        )
        for sentinel in (
            "SECRET_STDERR_RAW",
            "SECRET_TURN_ERROR_RAW",
            "SECRET_ERROR_RAW",
            PROMPT,
        ):
            self.assertNotIn(sentinel, persisted)

        cursor = runtime.store.cursor()
        replay = worker.run_recovery(PROJECT_ID, "work", attempt["attempt_id"], PROMPT)
        self.assertEqual(replay["status"], "already_claimed")
        self.assertFalse(replay["spawned"])
        self.assertEqual(replay["phase"], "exited")
        self.assertEqual(len(launcher.calls), 1)
        self.assertEqual(runtime.store.cursor(), cursor)
        with self.assertRaises(ValueError):
            runtime.start_worker("fresh-while-open", "work")

        runtime.close()
        reopened = self.open_runtime()
        replay_launcher = FakeLauncher(
            exc=AssertionError("replay must not probe or launch")
        )
        replay_worker = CodexWorker(
            reopened,
            binary=self.binary,
            cwd=self.workspace,
            launcher=replay_launcher,
            version_probe=lambda _binary: (_ for _ in ()).throw(
                AssertionError("replay must not probe")
            ),
        )
        after_restart = replay_worker.run(
            task_id="work", attempt_id=attempt["attempt_id"], prompt=PROMPT
        )
        self.assertEqual(after_restart["status"], "already_claimed")
        self.assertFalse(after_restart["spawned"])
        self.assertEqual(replay_launcher.calls, [])
        self.assertEqual(reopened.get("tasks", "work")["status"], "running")

    # ------------------------------------------------------------------
    # Bounded failure/timeout/backpressure
    # ------------------------------------------------------------------
    def test_timeout_terminates_only_owned_child_and_recovers_after_deadline(self) -> None:
        runtime, attempt = self.load_attempt()
        stubborn = StubbornProcess()
        unrelated = FakeProcess()
        launcher = FakeLauncher([stubborn])
        worker = self.worker(
            runtime,
            launcher,
            run_timeout_seconds=0.03,
            terminate_grace_seconds=0.02,
            io_join_seconds=0.3,
            poll_interval_seconds=0.005,
        )
        result = worker.run(
            task_id="work", attempt_id=attempt["attempt_id"], prompt=PROMPT
        )
        self.assertEqual(result["status"], "observed")
        self.assertEqual(result["phase"], "timed_out")
        self.assertTrue(result["process"]["timed_out"])
        self.assertTrue(result["process"]["terminated"])
        self.assertTrue(result["process"]["killed"])
        self.assertEqual(stubborn.terminate_calls, 1)
        self.assertEqual(stubborn.kill_calls, 1)
        self.assertEqual(stubborn.returncode, -9)
        self.assertEqual(unrelated.terminate_calls, 0)
        self.assertEqual(unrelated.kill_calls, 0)
        self.assertIsNone(unrelated.returncode)
        self.assertEqual(len(launcher.calls), 1)
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")
        self.assertEqual(
            runtime.get("activity_attempts", attempt["attempt_id"])["status"],
            "started",
        )
        exposure = runtime.items("side_effect_exposures")[0]
        self.assertEqual(exposure["status"], "pre_registered")
        self.assertEqual(runtime.items("effects"), [])

        replay = worker.run(
            task_id="work", attempt_id=attempt["attempt_id"], prompt=PROMPT
        )
        self.assertEqual(replay["status"], "already_claimed")
        self.assertEqual(replay["phase"], "timed_out")
        self.assertEqual(len(launcher.calls), 1)

        with mock.patch(
            "dart_core.codex_worker.subprocess.Popen",
            side_effect=AssertionError("recovery must never spawn"),
        ):
            before_deadline = recover_interrupted(
                runtime, attempt_id=attempt["attempt_id"]
            )
            self.assertEqual(before_deadline["status"], "awaiting_deadline")
            self.assertEqual(before_deadline["run"]["phase"], "interrupted")
            self.assertEqual(before_deadline["run"]["exposure_outcome"], "unknown")
            self.assertFalse(before_deadline["run"]["deadline_reached"])
            self.assertEqual(runtime.get("tasks", "work")["status"], "running")
            self.assertEqual(
                runtime.get("activity_attempts", attempt["attempt_id"])["status"],
                "started",
            )
            again = recover_interrupted(runtime, attempt_id=attempt["attempt_id"])
            self.assertEqual(again["status"], "awaiting_deadline")
            self.assertEqual(
                len(
                    [
                        event
                        for event in runtime.store.events()
                        if event.get("type") == "exposure.reconciliation_recorded"
                    ]
                ),
                1,
            )

            self.clock.advance(31.0)
            after_deadline = recover_interrupted(
                runtime, attempt_id=attempt["attempt_id"]
            )
            self.assertEqual(after_deadline["status"], "recovered")
            self.assertEqual(after_deadline["run"]["phase"], "interrupted")
            self.assertTrue(after_deadline["run"]["deadline_reached"])
            self.assertIsNotNone(after_deadline["run"]["timeout_result"])
            self.assertEqual(
                after_deadline["task_status"], "reconciliation_required"
            )
            self.assertEqual(after_deadline["attempt_status"], "timed_out")
            self.assertEqual(after_deadline["exposure_outcome"], "unknown")
            self.assertEqual(after_deadline["exposure_status"], "reconciliation")
            self.assertEqual(len(launcher.calls), 1)
        self.assertEqual(runtime.items("effects"), [])
        with self.assertRaises(ValueError):
            runtime.start_worker("fresh-after-unknown", "work")
        self.assertEqual(len(launcher.calls), 1)

    def test_oversize_line_malformed_streams_and_stderr_backpressure(self) -> None:
        runtime, attempt = self.load_attempt()
        child = FakeProcess()
        launcher = FakeLauncher([child])
        worker = self.worker(
            runtime,
            launcher,
            max_line_bytes=256,
            poll_interval_seconds=0.002,
            io_join_seconds=1.0,
        )
        outcome: dict[str, object] = {}
        runner = threading.Thread(
            target=lambda: outcome.setdefault(
                "result",
                worker.run(
                    task_id="work",
                    attempt_id=attempt["attempt_id"],
                    prompt=PROMPT,
                ),
            )
        )
        runner.start()
        wait_until(lambda: len(launcher.calls) == 1, message="launcher call")
        child.stdout.feed(b"SECRET_OVERSIZE_START" + b"X" * 20_000 + b"\n")
        child.stdout.feed(b"\xff\xfe\n")
        child.stdout.feed(b"not-json SECRET_BAD_JSON\n")
        child.stdout.feed(
            stdout_line({"type": "future.event", "raw": "SECRET_UNKNOWN_EVENT"})
        )
        child.stdout.feed(
            stdout_line({"type": "thread.started", "thread_id": "thr-bounded"})
        )
        child.stderr.feed(b"SECRET_STDERR_BULK:" + b"E" * 300_000)
        wait_until(
            lambda: len(self.codex_events(runtime, "codex.thread.started")) == 1,
            message="valid line after backpressure",
        )
        child.finish(0)
        runner.join(5.0)
        self.assertFalse(runner.is_alive())
        result = outcome["result"]
        assert isinstance(result, dict)
        self.assertEqual(result["phase"], "exited")
        self.assertEqual(result["process"]["stdout_lines"], 5)
        self.assertEqual(result["process"]["oversized_lines"], 1)
        self.assertEqual(result["process"]["exec_observations"], 1)
        self.assertGreaterEqual(result["process"]["ignored_lines"], 3)
        self.assertGreaterEqual(result["process"]["stderr_bytes"], 300_000)
        self.assertEqual(result["process"]["join_timeouts"], 0)
        persisted = json.dumps(
            {
                "events": runtime.store.events(),
                "marker": runtime.items("runtime_meta"),
                "result": result,
            }
        )
        for sentinel in (
            "SECRET_OVERSIZE_START",
            "SECRET_BAD_JSON",
            "SECRET_UNKNOWN_EVENT",
            "SECRET_STDERR_BULK",
        ):
            self.assertNotIn(sentinel, persisted)
        self.assertEqual(runtime.items("effects"), [])

    # ------------------------------------------------------------------
    # Optional Hook spool and current model-request allowlist contract
    # ------------------------------------------------------------------
    def test_hook_contract_accepts_model_requests_and_worker_pumps_spool(self) -> None:
        # First verify the receiver contract in isolation on its own spool.
        contract_spool = self.root / "contract-spool"
        contract_spool.mkdir()
        pre_id = receive_hook_json(
            contract_spool,
            {
                "hook_event_name": "PreModelRequest",
                "session_id": "sess-worker",
                "request_id": "req-1",
                "thread_id": "thr-1",
                "attempt_number": 1,
                "kind": "sampling",
                "prompt": "SECRET_HOOK_PROMPT_RAW",
            },
        )
        self.assertIsNotNone(pre_id)
        post_id = receive_hook_json(
            contract_spool,
            {
                "hook_event_name": "PostModelRequest",
                "session_id": "sess-worker",
                "request_id": "req-1",
                "thread_id": "thr-1",
                "attempt_number": 1,
                "kind": "sampling",
                "status": "completed",
                "token_usage": {"input_tokens": 5, "output_tokens": 2},
                "response": "SECRET_HOOK_RESPONSE_RAW",
            },
        )
        self.assertIsNotNone(post_id)
        contract_frames = dict(read_hook_spool(contract_spool))
        self.assertEqual(contract_frames[pre_id]["kind"], "PreModelRequest")
        self.assertEqual(contract_frames[pre_id]["sampling_kind"], "sampling")
        self.assertEqual(contract_frames[post_id]["kind"], "PostModelRequest")
        self.assertEqual(contract_frames[post_id]["status"], "completed")
        self.assertEqual(
            contract_frames[post_id]["token_usage"],
            {"input_tokens": 5, "output_tokens": 2},
        )
        self.assertNotIn(
            "SECRET_HOOK_PROMPT_RAW", json.dumps(contract_frames)
        )
        self.assertNotIn(
            "SECRET_HOOK_RESPONSE_RAW", json.dumps(contract_frames)
        )

        # The worker spool is untouched and empty before its own run.
        self.assertEqual(list(self.spool.iterdir()), [])
        runtime, attempt = self.load_attempt()
        child = FakeProcess()
        launch_snapshot: dict[str, object] = {}

        def inspect_at_launch(_child) -> None:
            launch_snapshot["calls"] = len(launcher.calls)
            launch_snapshot["files"] = sorted(p.name for p in self.spool.iterdir())
            launch_snapshot["frames"] = list(read_hook_spool(self.spool))

        launcher = FakeLauncher([child], on_start=inspect_at_launch)
        worker = self.worker(
            runtime,
            launcher,
            hook_spool=self.spool,
            allow_subagents=True,
            hook_drain_seconds=0.08,
            poll_interval_seconds=0.005,
        )
        argv = worker.build_argv()
        self.assertNotIn("--disable", argv)
        self.assertNotIn("--no-subagents", argv)
        outcome: dict[str, object] = {}
        runner = threading.Thread(
            target=lambda: outcome.setdefault(
                "result",
                worker.run(
                    task_id="work",
                    attempt_id=attempt["attempt_id"],
                    prompt=PROMPT,
                ),
            )
        )
        runner.start()
        # Only deliver this run's Hooks after the fake launcher has returned
        # and the worker has connected the child's closed-stdin pump.
        wait_until(lambda: child.stdin.closed, message="launcher returned and stdin closed")
        self.assertEqual(launch_snapshot["calls"], 1)
        self.assertEqual(
            launch_snapshot["files"],
            [codex_worker_module._SPOOL_OWNER_MARKER],
        )
        self.assertEqual(launch_snapshot["frames"], [])
        self.assertEqual(list(read_hook_spool(self.spool)), [])

        session_id = receive_hook_json(
            self.spool,
            {
                "hook_event_name": "SessionStart",
                "session_id": "sess-worker",
                "prompt": "SECRET_HOOK_PROMPT_RAW",
            },
        )
        self.assertIsNotNone(session_id)
        wait_until(
            lambda: len(
                [
                    event
                    for event in runtime.store.events()
                    if event.get("type") == "codex.SessionStart"
                ]
            )
            == 1,
            message="first per-run hook drained while child is running",
        )
        self.assertTrue(runner.is_alive())
        self.assertIsNone(child.returncode)
        child.stdout.feed(
            stdout_line({"type": "thread.started", "thread_id": "thr-hooks"})
        )
        subagent_id = receive_hook_json(
            self.spool,
            {
                "hook_event_name": "SubagentStart",
                "session_id": "sess-worker",
                "agent_id": "agent-child",
                "agent_type": "explorer",
                "parent_tool_use_id": "toolu-parent",
                "parent_agent_id": "agent-parent",
                "prompt": "SECRET_SUBAGENT_PROMPT_RAW",
            },
        )
        self.assertIsNotNone(subagent_id)
        wait_until(
            lambda: len(
                [
                    event
                    for event in runtime.store.events()
                    if event.get("type") == "codex.SubagentStart"
                ]
            )
            == 1,
            message="hook frame drained while child is running",
        )
        self.assertTrue(runner.is_alive())
        self.assertIsNone(child.returncode)

        after_id: dict[str, str | None] = {}

        def write_after_exit() -> None:
            while child.returncode is None:
                time.sleep(0.001)
            after_id["id"] = receive_hook_json(
                self.spool, {"hook_event_name": "Stop", "session_id": "sess-worker"}
            )

        writer = threading.Thread(target=write_after_exit)
        writer.start()
        child.finish(0)
        runner.join(4.0)
        writer.join(2.0)
        self.assertFalse(runner.is_alive())
        self.assertFalse(writer.is_alive())
        result = outcome["result"]
        assert isinstance(result, dict)
        self.assertEqual(result["phase"], "exited")
        self.assertEqual(result["process"]["hook_observations"], 3)
        self.assertEqual(len(result["hook_observations"]), 3)
        hook_ids = {receipt["observation_id"] for receipt in result["hook_observations"]}
        self.assertEqual(hook_ids, {session_id, subagent_id, after_id["id"]})
        self.assertEqual(len(self.codex_events(runtime)), 4)
        subagent_events = self.codex_events(runtime, "codex.SubagentStart")
        self.assertEqual(
            subagent_events[0]["data"]["parent_agent_id"], "agent-parent"
        )
        self.assertEqual(
            subagent_events[0]["data"]["parent_tool_use_id"], "toolu-parent"
        )
        persisted = json.dumps(runtime.store.events())
        for sentinel in (
            "SECRET_HOOK_PROMPT_RAW",
            "SECRET_HOOK_RESPONSE_RAW",
            "SECRET_SUBAGENT_PROMPT_RAW",
        ):
            self.assertNotIn(sentinel, persisted)
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")
        self.assertEqual(runtime.items("effects"), [])
        marker_file = self.spool / codex_worker_module._SPOOL_OWNER_MARKER
        self.assertTrue(marker_file.is_file())

        # A committed attempt replay is still observation-only even though the
        # spool now contains frames plus the durable owner marker.
        replay = worker.run(
            task_id="work", attempt_id=attempt["attempt_id"], prompt=PROMPT
        )
        self.assertEqual(replay["status"], "already_claimed")
        self.assertFalse(replay["spawned"])
        self.assertEqual(len(launcher.calls), 1)

    def test_spool_rejects_existing_frames_holder_and_cross_runtime_reuse(self) -> None:
        old_spool = self.root / "old-frame-spool"
        old_spool.mkdir()
        old_frame_id = receive_hook_json(
            old_spool,
            {"hook_event_name": "Stop", "session_id": "sess-old"},
        )
        self.assertIsNotNone(old_frame_id)
        old_files = sorted(p.name for p in old_spool.iterdir())
        old_frames = dict(read_hook_spool(old_spool))

        runtime, attempt = self.load_attempt()
        old_launcher = FakeLauncher()
        old_probe_calls: list[str] = []
        old_worker = self.worker(
            runtime,
            old_launcher,
            hook_spool=old_spool,
            version_probe=lambda binary: (
                old_probe_calls.append(binary) or "codex-cli 0.179.0"
            ),
        )
        with self.assertRaises(ValueError):
            old_worker.run(
                task_id="work", attempt_id=attempt["attempt_id"], prompt=PROMPT
            )
        self.assertEqual(old_launcher.calls, [])
        self.assertEqual(old_probe_calls, [])
        self.assertEqual(sorted(p.name for p in old_spool.iterdir()), old_files)
        self.assertNotIn(
            codex_worker_module._SPOOL_OWNER_MARKER,
            old_files,
        )
        self.assertEqual(dict(read_hook_spool(old_spool)), old_frames)
        self.assertEqual(runtime.items("side_effect_exposures"), [])
        self.assertEqual(runtime.items("effects"), [])
        self.assertIsNone(
            runtime.get(
                "runtime_meta", f"codex_worker_run:{attempt['attempt_id']}"
            )
        )

        held_spool = self.root / "held-spool"
        held_spool.mkdir()
        held_marker = held_spool / codex_worker_module._SPOOL_OWNER_MARKER
        held_marker.write_bytes(b"EXISTING_DURABLE_OWNER_MARKER")
        held_marker_before = held_marker.read_bytes()
        held_launcher = FakeLauncher()
        held_probe_calls: list[str] = []
        held_worker = self.worker(
            runtime,
            held_launcher,
            hook_spool=held_spool,
            version_probe=lambda binary: (
                held_probe_calls.append(binary) or "codex-cli 0.179.0"
            ),
        )
        with self.assertRaises(ValueError):
            held_worker.run(
                task_id="work", attempt_id=attempt["attempt_id"], prompt=PROMPT
            )
        self.assertEqual(held_launcher.calls, [])
        self.assertEqual(held_probe_calls, [])
        self.assertEqual(held_marker.read_bytes(), held_marker_before)
        self.assertEqual(
            sorted(p.name for p in held_spool.iterdir()),
            [codex_worker_module._SPOOL_OWNER_MARKER],
        )
        self.assertEqual(list(read_hook_spool(held_spool)), [])
        self.assertEqual(runtime.items("side_effect_exposures"), [])
        self.assertEqual(runtime.items("effects"), [])
        self.assertIsNone(
            runtime.get(
                "runtime_meta", f"codex_worker_run:{attempt['attempt_id']}"
            )
        )

        claimed_spool = self.root / "claimed-spool"
        claimed_spool.mkdir()
        first_child = FakeProcess()
        first_child.finish(0)
        first_launcher = FakeLauncher([first_child])
        first_worker = self.worker(
            runtime, first_launcher, hook_spool=claimed_spool
        )
        first_result = first_worker.run(
            task_id="work", attempt_id=attempt["attempt_id"], prompt=PROMPT
        )
        self.assertEqual(first_result["status"], "observed")
        self.assertEqual(len(first_launcher.calls), 1)
        self.assertTrue(
            (claimed_spool / codex_worker_module._SPOOL_OWNER_MARKER).is_file()
        )
        self.assertEqual(list(read_hook_spool(claimed_spool)), [])

        # A different runtime/database cannot reuse the durable spool owner.
        self.db_path = self.root / "reuse-second.sqlite3"
        runtime2, attempt2 = self.load_attempt()
        second_launcher = FakeLauncher()
        second_probe_calls: list[str] = []
        second_worker = self.worker(
            runtime2,
            second_launcher,
            hook_spool=claimed_spool,
            version_probe=lambda binary: (
                second_probe_calls.append(binary) or "codex-cli 0.179.0"
            ),
        )
        with self.assertRaises(ValueError):
            second_worker.run(
                task_id="work", attempt_id=attempt2["attempt_id"], prompt=PROMPT
            )
        self.assertEqual(second_launcher.calls, [])
        self.assertEqual(second_probe_calls, [])
        self.assertEqual(runtime2.items("side_effect_exposures"), [])
        self.assertEqual(runtime2.items("effects"), [])
        self.assertIsNone(
            runtime2.get(
                "runtime_meta", f"codex_worker_run:{attempt2['attempt_id']}"
            )
        )
        replay = first_worker.run(
            task_id="work", attempt_id=attempt["attempt_id"], prompt=PROMPT
        )
        self.assertEqual(replay["status"], "already_claimed")
        self.assertFalse(replay["spawned"])
        self.assertEqual(len(first_launcher.calls), 1)

    def test_concurrent_runtimes_cannot_share_a_fresh_spool(self) -> None:
        shared_spool = self.root / "concurrent-spool"
        shared_spool.mkdir()
        self.db_path = self.root / "concurrent-a.sqlite3"
        runtime_a, attempt_a = self.load_attempt()
        self.db_path = self.root / "concurrent-b.sqlite3"
        runtime_b, attempt_b = self.load_attempt()
        barrier = threading.Barrier(2)

        def simultaneous_probe(_binary: str) -> str:
            barrier.wait(timeout=3.0)
            return "codex-cli 0.179.0"

        started_children: list[FakeProcess] = []

        def record_child(child: FakeProcess) -> None:
            started_children.append(child)

        launcher_a = FakeLauncher([FakeProcess()], on_start=record_child)
        launcher_b = FakeLauncher([FakeProcess()], on_start=record_child)
        worker_a = self.worker(
            runtime_a,
            launcher_a,
            hook_spool=shared_spool,
            version_probe=simultaneous_probe,
            poll_interval_seconds=0.002,
        )
        worker_b = self.worker(
            runtime_b,
            launcher_b,
            hook_spool=shared_spool,
            version_probe=simultaneous_probe,
            poll_interval_seconds=0.002,
        )
        outcomes: dict[str, object] = {}

        def launch(name: str, worker: CodexWorker, attempt: dict) -> None:
            try:
                outcomes[name] = worker.run(
                    task_id="work",
                    attempt_id=attempt["attempt_id"],
                    prompt=PROMPT,
                )
            except BaseException as exc:
                outcomes[name] = exc

        thread_a = threading.Thread(
            target=launch, args=("a", worker_a, attempt_a)
        )
        thread_b = threading.Thread(
            target=launch, args=("b", worker_b, attempt_b)
        )
        thread_a.start()
        thread_b.start()
        wait_until(
            lambda: len(started_children) == 1,
            timeout=3.0,
            message="exactly one runtime claiming the spool",
        )
        started_children[0].finish(0)
        thread_a.join(4.0)
        thread_b.join(4.0)
        self.assertFalse(thread_a.is_alive())
        self.assertFalse(thread_b.is_alive())
        self.assertEqual(set(outcomes), {"a", "b"})
        for value in outcomes.values():
            self.assertIsInstance(value, dict)
        results = [outcomes["a"], outcomes["b"]]
        self.assertEqual(
            sorted(result["status"] for result in results),
            ["observed", "prelaunch_failed"],
        )
        self.assertEqual(
            sum(1 for result in results if result["spawned"]), 1
        )
        self.assertEqual(len(launcher_a.calls) + len(launcher_b.calls), 1)
        self.assertEqual(
            sorted(p.name for p in shared_spool.iterdir()),
            [codex_worker_module._SPOOL_OWNER_MARKER],
        )
        self.assertEqual(list(read_hook_spool(shared_spool)), [])
        for runtime, attempt in (
            (runtime_a, attempt_a),
            (runtime_b, attempt_b),
        ):
            run_row = runtime.get(
                "runtime_meta", f"codex_worker_run:{attempt['attempt_id']}"
            )
            self.assertIsInstance(run_row, dict)
            self.assertIn(run_row["phase"], {"exited", "prelaunch_failed"})
            self.assertEqual(len(runtime.items("side_effect_exposures")), 1)
            self.assertEqual(runtime.items("effects"), [])
        calls_before = len(launcher_a.calls) + len(launcher_b.calls)
        replay_a = worker_a.run(
            task_id="work", attempt_id=attempt_a["attempt_id"], prompt=PROMPT
        )
        replay_b = worker_b.run(
            task_id="work", attempt_id=attempt_b["attempt_id"], prompt=PROMPT
        )
        self.assertEqual(replay_a["status"], "already_claimed")
        self.assertEqual(replay_b["status"], "already_claimed")
        self.assertEqual(
            len(launcher_a.calls) + len(launcher_b.calls), calls_before
        )

    # ------------------------------------------------------------------
    # Candidate submission only after independent reconciliation
    # ------------------------------------------------------------------
    def test_candidate_submission_requires_independent_exposure_closure(self) -> None:
        runtime, attempt = self.load_attempt()
        child = FakeProcess()
        closed: dict[str, object] = {}

        def approve_exposure(_child) -> None:
            exposure = runtime.items("side_effect_exposures")[0]
            closed["result"] = runtime.close_exposure(
                "independent-reconcile",
                exposure["id"],
                "known_ineffective",
                attempt_id=attempt["attempt_id"],
                evidence={"source": "independent-test-ledger", "lookup": "absent"},
                old_cannot_apply=True,
            )

        launcher = FakeLauncher([child], on_start=approve_exposure)
        worker = self.worker(runtime, launcher)
        child.finish(0)
        result = worker.run(
            task_id="work",
            attempt_id=attempt["attempt_id"],
            prompt=PROMPT,
            candidate_key="caller-candidate-work",
            candidate_artifacts=[ARTIFACT],
        )
        self.assertIn("result", closed)
        self.assertTrue(result["candidate_submission"]["submitted"])
        self.assertEqual(runtime.get("tasks", "work")["status"], "verifying")
        self.assertEqual(runtime.get("tasks", "work")["completion_verification_id"], None)
        candidate = runtime.get(
            "tasks", "work"
        )
        self.assertIsNotNone(candidate["candidate_id"])
        self.assertEqual(runtime.get("candidates", candidate["candidate_id"])["status"], "submitted")
        self.assertEqual(runtime.items("effects"), [])
        self.assertEqual(self.verifier.calls, [])

        # Use a fresh database/runtime for the second attempt to keep this task
        # independent and prove the unapproved branch never calls submit_candidate.
        self.db_path = self.root / "runtime-second.sqlite3"
        runtime2, attempt2 = self.load_attempt()
        child2 = FakeProcess()
        child2.finish(0)
        launcher2 = FakeLauncher([child2])
        worker2 = self.worker(runtime2, launcher2)
        unapproved = worker2.run(
            task_id="work",
            attempt_id=attempt2["attempt_id"],
            prompt=PROMPT,
            candidate_key="caller-candidate-unapproved",
            candidate_artifacts=[ARTIFACT],
        )
        self.assertFalse(unapproved["candidate_submission"]["submitted"])
        self.assertEqual(
            unapproved["candidate_submission"]["reason"], "exposure_not_reconciled"
        )
        self.assertEqual(runtime2.get("tasks", "work")["status"], "running")
        self.assertFalse(runtime2.get("tasks", "work")["candidate_ready"])
        self.assertEqual(
            runtime2.items("side_effect_exposures")[0]["status"], "pre_registered"
        )
        self.assertEqual(runtime2.items("effects"), [])
        self.assertFalse(
            any(
                event.get("type") == "candidate.submitted"
                for event in runtime2.store.events()
            )
        )

    # ------------------------------------------------------------------
    # Prelaunch / post-spawn crashes and zero receipt recovery
    # ------------------------------------------------------------------
    def test_crash_before_popen_after_prelaunch_commit_blocks_replay(self) -> None:
        runtime, attempt = self.load_attempt()
        launcher = FakeLauncher(exc=SimulatedCrash("crash after prelaunch commit"))
        worker = self.worker(runtime, launcher)
        with self.assertRaises(SimulatedCrash):
            worker.run(
                task_id="work", attempt_id=attempt["attempt_id"], prompt=PROMPT
            )
        self.assertEqual(len(launcher.calls), 1)
        marker = runtime.get(
            "runtime_meta", f"codex_worker_run:{attempt['attempt_id']}"
        )
        assert marker is not None
        self.assertEqual(marker["phase"], "prepared")
        self.assertIsNotNone(marker["exposure_id"])
        exposure = runtime.get("side_effect_exposures", marker["exposure_id"])
        assert exposure is not None
        self.assertEqual(exposure["status"], "pre_registered")
        self.assertTrue(exposure["open"])
        self.assertEqual(runtime.items("effects"), [])
        self.assertEqual(self.codex_events(runtime), [])

        runtime.close()
        reopened = self.open_runtime()
        replay_launcher = FakeLauncher(
            exc=AssertionError("prelaunch replay must not spawn")
        )
        replay_worker = CodexWorker(
            reopened,
            binary=self.binary,
            cwd=self.workspace,
            launcher=replay_launcher,
            version_probe=lambda _binary: (_ for _ in ()).throw(
                AssertionError("prelaunch replay must not probe")
            ),
        )
        replay = replay_worker.run(
            task_id="work", attempt_id=attempt["attempt_id"], prompt=PROMPT
        )
        self.assertEqual(replay["status"], "already_claimed")
        self.assertEqual(replay["phase"], "prepared")
        self.assertEqual(replay_launcher.calls, [])

        before = recover_interrupted(reopened, attempt_id=attempt["attempt_id"])
        self.assertEqual(before["status"], "awaiting_deadline")
        self.assertEqual(before["run"]["exposure_outcome"], "unknown")
        with self.assertRaises(ValueError):
            reopened.start_worker("fresh-before-timeout", "work")
        self.clock.advance(31.0)
        after = recover_interrupted(reopened, attempt_id=attempt["attempt_id"])
        self.assertEqual(after["status"], "recovered")
        self.assertEqual(after["task_status"], "reconciliation_required")
        self.assertEqual(after["exposure_outcome"], "unknown")
        with self.assertRaises(ValueError):
            reopened.start_worker("fresh-after-timeout", "work")
        self.assertEqual(reopened.items("effects"), [])
        self.assertEqual(replay_launcher.calls, [])

    def test_zero_hook_jsonl_process_crash_then_recovery_and_late_history(self) -> None:
        runtime, attempt = self.load_attempt()
        crashed_child = CrashingProcess()
        launcher = FakeLauncher([crashed_child])
        worker = self.worker(
            runtime,
            launcher,
            hook_spool=self.spool,
            poll_interval_seconds=0.002,
        )
        with self.assertRaises(SimulatedCrash):
            worker.run(
                task_id="work", attempt_id=attempt["attempt_id"], prompt=PROMPT
            )
        # Clean up the simulated child's fake pipes; it produced zero stdout,
        # zero Hook frames, and the parent never observed an exit.
        crashed_child.finish(137)
        wait_until(lambda: crashed_child.stdin.closed, message="stdin close")
        self.assertEqual(len(launcher.calls), 1)
        self.assertEqual(self.codex_events(runtime), [])
        self.assertEqual(list(read_hook_spool(self.spool)), [])
        self.assertTrue(
            (self.spool / codex_worker_module._SPOOL_OWNER_MARKER).is_file()
        )
        self.assertEqual(runtime.items("effects"), [])
        marker = runtime.get(
            "runtime_meta", f"codex_worker_run:{attempt['attempt_id']}"
        )
        assert marker is not None
        self.assertEqual(marker["phase"], "running")
        self.assertTrue(marker["process"]["started"])
        self.assertEqual(runtime.items("side_effect_exposures")[0]["status"], "pre_registered")

        runtime.close()
        reopened = self.open_runtime()
        replay_launcher = FakeLauncher(
            exc=AssertionError("replay after worker crash must not spawn")
        )
        replay_worker = CodexWorker(
            reopened,
            binary=self.binary,
            cwd=self.workspace,
            launcher=replay_launcher,
            version_probe=lambda _binary: (_ for _ in ()).throw(
                AssertionError("replay must not probe")
            ),
        )
        replay = replay_worker.run(
            task_id="work", attempt_id=attempt["attempt_id"], prompt=PROMPT
        )
        self.assertEqual(replay["status"], "already_claimed")
        self.assertEqual(replay["phase"], "running")
        self.assertEqual(replay_launcher.calls, [])

        with mock.patch(
            "dart_core.codex_worker.subprocess.Popen",
            side_effect=AssertionError("recovery must never spawn"),
        ):
            awaiting = recover_interrupted(
                reopened, attempt_id=attempt["attempt_id"]
            )
            self.assertEqual(awaiting["status"], "awaiting_deadline")
            self.assertFalse(awaiting["run"]["deadline_reached"])
            self.assertEqual(awaiting["run"]["phase"], "interrupted")
            self.assertTrue(awaiting["run"]["orphaned"])
            self.assertEqual(awaiting["run"]["outcome"], "unknown")
            self.assertEqual(awaiting["exposure_outcome"], "unknown")
            self.assertFalse(awaiting["exposure_closed"])
            self.assertEqual(awaiting["task_status"], "running")
            with self.assertRaises(ValueError):
                reopened.start_worker("fresh-before-deadline", "work")

            self.clock.advance(31.0)
            recovered = recover_interrupted(
                reopened, attempt_id=attempt["attempt_id"]
            )
            self.assertEqual(recovered["status"], "recovered")
            self.assertEqual(recovered["task_status"], "reconciliation_required")
            self.assertEqual(recovered["attempt_status"], "timed_out")
            self.assertEqual(recovered["exposure_outcome"], "unknown")
            self.assertFalse(recovered["exposure_closed"])
            self.assertEqual(reopened.items("effects"), [])
            with self.assertRaises(ValueError):
                reopened.start_worker("fresh-unknown-exposure", "work")
            with self.assertRaises(ValueError):
                reopened.start_worker("fresh-unknown-exposure-2", "work")
            self.assertEqual(len(replay_launcher.calls), 0)

        report = reopened.recover("worker-zero-recover")
        exposure_id = recovered["exposure_id"]
        self.assertIn(exposure_id, report["pending_exposures"])
        self.assertEqual(report["pending_effects"], [])
        self.assertFalse(report["releasable"])
        self.assertEqual(reopened.items("effects"), [])
        with self.assertRaises(ValueError):
            reopened.start_worker("fresh-after-recover", "work")

        # Historical rows remain ingestible after timeout/recovery/reopen and
        # never resurrect the task or close the exposure.
        before_events = len(reopened.store.events())
        late_exec = ingest_observation(
            reopened,
            task_id="work",
            attempt_id=attempt["attempt_id"],
            candidate_generation=attempt["candidate_generation"],
            run_id=replay["run_id"],
            source="codex-exec",
            observation_id="late-exec-1",
            event=normalize_exec(
                {"type": "turn.completed", "usage": {"input_tokens": 9}}
            ),
        )
        self.assertTrue(late_exec["accepted"])
        late_hook_id = receive_hook_json(
            self.spool,
            {
                "hook_event_name": "Stop",
                "session_id": "sess-late",
                "turn_id": "turn-late",
            },
        )
        self.assertIsNotNone(late_hook_id)
        late_frame = dict(read_hook_spool(self.spool))[late_hook_id]
        late_hook = ingest_observation(
            reopened,
            task_id="work",
            attempt_id=attempt["attempt_id"],
            candidate_generation=attempt["candidate_generation"],
            run_id=replay["run_id"],
            source="codex-hook",
            observation_id=late_hook_id,
            event=late_frame,
        )
        self.assertTrue(late_hook["accepted"])
        self.assertEqual(len(reopened.store.events()), before_events + 2)
        self.assertEqual(
            reopened.get("tasks", "work")["status"], "reconciliation_required"
        )
        self.assertEqual(reopened.items("effects"), [])
        self.assertGreaterEqual(
            len(self.codex_events(reopened, "codex.turn.completed")), 1
        )
        self.assertEqual(len(self.codex_events(reopened, "codex.Stop")), 1)
        self.assertEqual(replay_launcher.calls, [])

        empty_runtime = LocalRuntime(
            self.root / "empty.sqlite3",
            self.workspace,
            clock=self.clock,
        )
        self.runtimes.append(empty_runtime)
        self.assertEqual(
            recover_interrupted(empty_runtime)["status"], "nothing_to_recover"
        )


if __name__ == "__main__":
    unittest.main()
