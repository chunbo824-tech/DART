"""B phase isolated controlled-Worker evidence (M01-M05 + copy/rollback).

All databases are temporary SQLite files.  The only child processes are
harmless ``python -I -B -c`` helpers launched through the real CodexWorker
process path; no Codex model, network, real account, ledger or desktop tool is
used.  The desktop-entry gate is asserted closed throughout.
"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from dart_core.b_pilot import (
    BindingConflictError,
    BridgeUnavailableError,
    InstanceIdentityError,
    MigrationRefused,
    RegistrationBlocked,
    RollbackRefused,
    WriterConflictError,
    assert_dispatch_authority,
    assert_instance,
    bind_thread,
    bridge_report,
    desktop_entry_status,
    hook_summary,
    ingest_thread_observation,
    list_thread_bindings,
    list_unattributed,
    migrate_ledger_copy,
    read_binding,
    read_dispatch_ticket,
    read_instance,
    record_rollback,
    register_bridge,
    register_clone,
    register_instance,
    register_worker_launch,
    release_writer,
    revoke_dispatch_authority,
    resolve_thread_binding,
    restart_check,
    rollback_precheck,
    start_controlled_worker,
    verify_worker_launch,
)
from dart_core.codex_worker import CodexWorker
from dart_core.runtime import LocalRuntime
from dart_core.store import Store


PROJECT_ID = "b-pilot-tests"
_AUTO = object()
SILENT_SCRIPT = "\n".join(
    [
        "import sys",
        "sys.stdin.buffer.read()",
    ]
)
OBSERVE_SCRIPT = "\n".join(
    [
        "import sys",
        "sys.stdin.buffer.read()",
        "print('{\"type\": \"thread.started\", \"thread_id\": \"thr-b-1\"}', flush=True)",
    ]
)
CRASH_SCRIPT = "\n".join(
    [
        "import os",
        "import sys",
        "sys.stdin.buffer.read()",
        "os._exit(7)",
    ]
)


def make_plan(task_ids: tuple[str, ...] = ("work", "other")) -> dict:
    tasks = []
    for task_id in task_ids:
        output = f"out/{task_id}.txt"
        tasks.append(
            {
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
                "timeout_seconds": 600,
                "max_attempts": 3,
            }
        )
    return {
        "schema_version": "1.0.0",
        "project_id": PROJECT_ID,
        "plan_version": 1,
        "project": {
            "name": "B pilot evidence",
            "goal": "Exercise isolated controlled Worker bindings with temp SQLite only.",
            "constraints": ["No model, network, real account or desktop tool."],
        },
        "tasks": tasks,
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

    def verify(self, *args, **kwargs) -> bool:
        return False


def readonly_exposure_snapshot(db_path: Path) -> dict:
    """Read via an independent read-only SQLite connection at launch time."""

    connection = sqlite3.connect(
        db_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0
    )
    try:
        exposure_rows = [
            json.loads(row[0])
            for row in connection.execute(
                "SELECT data FROM side_effect_exposures"
            ).fetchall()
        ]
        marker_rows = [
            json.loads(row[0])
            for row in connection.execute(
                "SELECT data FROM runtime_meta WHERE id LIKE 'codex_worker_run:%'"
            ).fetchall()
        ]
        gate = connection.execute(
            "SELECT data FROM runtime_meta WHERE id = 'dispatch_gate'"
        ).fetchone()
        return {
            "exposure_count": len(exposure_rows),
            "exposure_statuses": [row.get("status") for row in exposure_rows],
            "marker_count": len(marker_rows),
            "marker_phases": [row.get("phase") for row in marker_rows],
            "gate_status": json.loads(gate[0]).get("status") if gate else None,
        }
    finally:
        connection.close()


class RecordingLauncher:
    """Records what an independent connection saw before any child exists."""

    def __init__(self, db_path: Path, script: str) -> None:
        self.db_path = db_path
        self.script = script
        self.calls: list[dict] = []

    def __call__(self, argv, **kwargs):
        snapshot = readonly_exposure_snapshot(self.db_path)
        self.calls.append(
            {
                "argv": list(argv),
                "snapshot": snapshot,
            }
        )
        return subprocess.Popen(
            [sys.executable, "-I", "-B", "-c", self.script],
            stdin=kwargs["stdin"],
            stdout=kwargs["stdout"],
            stderr=kwargs["stderr"],
            cwd=kwargs["cwd"],
            shell=False,
        )


class BPilotTests(unittest.TestCase):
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
        self.binary.write_bytes(b"fake-codex-binary-for-b-tests")
        self.clock = FakeClock()
        self.verifier = FakeVerifier()
        self.runtimes: list[LocalRuntime] = []
        self._case = 0

    def tearDown(self) -> None:
        for runtime in reversed(self.runtimes):
            try:
                runtime.close()
            except Exception:
                pass

    # ------------------------------------------------------------------
    # Fixtures
    # ------------------------------------------------------------------
    def open_runtime(
        self,
        db_path: Path | None = None,
        *,
        workspace: Path | None = None,
        snapshot_restore: bool = False,
    ) -> LocalRuntime:
        runtime = LocalRuntime(
            db_path if db_path is not None else self.root / "unused.sqlite3",
            workspace if workspace is not None else self.workspace,
            clock=self.clock,
            trusted_verifier=self.verifier,
            snapshot_restore=snapshot_restore,
        )
        self.runtimes.append(runtime)
        return runtime

    def worker(
        self,
        runtime: LocalRuntime,
        launcher,
        *,
        binding_id: str | None = None,
        recovery_db: object = _AUTO,
        writer_id: object = _AUTO,
        ticket_id: str | None = None,
        **overrides,
    ) -> CodexWorker:
        options = {
            "binary": self.binary,
            "cwd": Path(runtime.workspace),
            "version_probe": lambda _binary: "codex-cli 0.179.0",
            "launcher": launcher,
            "poll_interval_seconds": 0.005,
            "hook_drain_seconds": 0.0,
            "run_timeout_seconds": 10.0,
        }
        instance = read_instance(runtime)
        if instance is not None:
            if writer_id is _AUTO:
                writer = instance.get("writer")
                if isinstance(writer, dict) and writer.get("status") == "active":
                    writer_id = writer.get("writer_id")
            if recovery_db is _AUTO:
                recovery_db = Path(runtime.db_path)
        options.update(overrides)
        if binding_id is not None:
            options["binding_id"] = binding_id
        if writer_id is not _AUTO and writer_id is not None:
            options["writer_id"] = writer_id
        if recovery_db is not _AUTO and recovery_db is not None:
            options["recovery_db"] = recovery_db
        if ticket_id is not None:
            options["ticket_id"] = ticket_id
        return CodexWorker(runtime, **options)

    def fresh_case(
        self,
        *,
        task_ids: tuple[str, ...] = ("work", "other"),
        bind_task: str = "work",
        thread_id: str = "conversation-1",
        turn_id: str = "turn-1",
        instance_id: str | None = None,
        bridge: bool = True,
    ) -> dict:
        self._case += 1
        number = self._case
        db_path = self.root / f"case-{number}.sqlite3"
        writer_id = f"writer-{number}"
        instance = instance_id or f"ledger-{number}"
        runtime = self.open_runtime(db_path=db_path)
        register_instance(
            runtime,
            project_id=PROJECT_ID,
            writer_id=writer_id,
            instance_id=instance,
            environment="isolated",
        )
        if bridge:
            register_bridge(
                runtime,
                "dart-hook",
                role="required",
                available=True,
                adapter="local-fixture",
            )
        runtime.load_plan(f"load-{number}", make_plan(task_ids))
        attempt = runtime.start_worker(f"worker-{number}-{bind_task}", bind_task)
        bound = bind_thread(
            runtime,
            project_id=PROJECT_ID,
            thread_id=thread_id,
            turn_id=turn_id,
            task_id=bind_task,
            target_session_id=f"session-{number}",
            attempt_id=attempt["attempt_id"],
        )
        return {
            "runtime": runtime,
            "db_path": db_path,
            "attempt": attempt,
            "binding": bound["binding"],
            "writer_id": writer_id,
            "instance_id": instance,
            "thread_id": thread_id,
            "turn_id": turn_id,
        }

    def ready_case(
        self,
        *,
        task_ids: tuple[str, ...] = ("work", "other"),
        bridge: bool = True,
    ) -> dict:
        """A registered ledger with ready tasks and no Attempt yet."""

        self._case += 1
        number = self._case
        db_path = self.root / f"ready-{number}.sqlite3"
        writer_id = f"ready-writer-{number}"
        instance = f"ready-ledger-{number}"
        runtime = self.open_runtime(db_path=db_path)
        register_instance(
            runtime,
            project_id=PROJECT_ID,
            writer_id=writer_id,
            instance_id=instance,
            environment="isolated",
        )
        if bridge:
            register_bridge(
                runtime,
                "dart-hook",
                role="required",
                available=True,
                adapter="local-fixture",
            )
        runtime.load_plan(f"ready-load-{number}", make_plan(task_ids))
        return {
            "runtime": runtime,
            "db_path": db_path,
            "writer_id": writer_id,
            "instance_id": instance,
        }

    # ------------------------------------------------------------------
    # M01 - stale recovery-side cursor blocks wrong binding, zero delivery
    # ------------------------------------------------------------------
    def test_m01_stale_recovery_cursor_blocks_launch(self) -> None:
        case = self.fresh_case(task_ids=("work",))
        runtime = case["runtime"]
        attempt = case["attempt"]
        binding = case["binding"]
        recovery_db = self.root / "m01-stale-recovery.sqlite3"
        stale_cursor = runtime.store.backup(recovery_db)

        launcher = RecordingLauncher(case["db_path"], OBSERVE_SCRIPT)
        worker = self.worker(
            runtime,
            launcher,
            binding_id=binding["binding_id"],
            recovery_db=recovery_db,
        )
        result = worker.run(
            task_id="work", attempt_id=attempt["attempt_id"], prompt="M01 empty"
        )

        self.assertEqual(result["status"], "prelaunch_failed")
        self.assertEqual(result["phase"], "independent_readback_failed")
        self.assertFalse(result["spawned"])
        self.assertEqual(launcher.calls, [])
        readback = result["readback"]
        self.assertFalse(readback["ok"])
        self.assertEqual(readback["reason"], "recovery_behind")
        self.assertEqual(
            readback["execution"]["ledger_instance_id"],
            readback["recovery"]["ledger_instance_id"],
        )
        self.assertGreater(
            readback["execution"]["seq"], readback["recovery"]["seq"]
        )
        self.assertEqual(
            readback["recovery"]["seq"],
            stale_cursor[0],
        )
        self.assertTrue(
            any(item["field"] == "cursor" for item in readback["differences"])
        )
        exposure = runtime.get(
            "side_effect_exposures", result["exposure_id"]
        )
        self.assertIsInstance(exposure, dict)
        self.assertEqual(exposure["status"], "pre_registered")
        self.assertTrue(exposure["open"])
        self.assertFalse(exposure["closed"])
        # The failed readback left the durable marker finalized and no new
        # worker attempt / spawn exists.
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime.items("activity_attempts")
                    if row.get("kind") == "worker"
                ]
            ),
            1,
        )
        self.assertEqual(desktop_entry_status(runtime)["status"], "closed")

    # ------------------------------------------------------------------
    # M02 - digest fork and clone identity reuse
    # ------------------------------------------------------------------
    def test_m02_digest_fork_and_clone_identity(self) -> None:
        case = self.fresh_case(task_ids=("work",))
        runtime = case["runtime"]
        attempt = case["attempt"]
        binding = case["binding"]
        fork_db = self.root / "m02-fork.sqlite3"
        snapshot_cursor = runtime.store.backup(fork_db)

        registration = register_worker_launch(
            runtime,
            binding_id=binding["binding_id"],
            task_id="work",
            attempt_id=attempt["attempt_id"],
            candidate_generation=binding["candidate_generation"],
            run_id=binding["run_id"],
            invocation={"m02": "execution-side"},
        )
        # Opening the snapshot copy appends its own gate-closed event, so the
        # two ledgers share the same seq number but not the same digest chain.
        fork_runtime = self.open_runtime(
            db_path=fork_db, snapshot_restore=True
        )
        self.assertGreater(fork_runtime.store.cursor()[0], snapshot_cursor[0])
        fork_report = verify_worker_launch(
            runtime, registration, recovery_db=fork_db
        )
        self.assertFalse(fork_report["ok"])
        self.assertEqual(fork_report["reason"], "cursor_digest_fork")
        self.assertEqual(
            fork_report["execution"]["seq"], fork_report["recovery"]["seq"]
        )
        self.assertNotEqual(
            fork_report["execution"]["digest"],
            fork_report["recovery"]["digest"],
        )
        self.assertEqual(
            fork_report["execution"]["ledger_instance_id"],
            fork_report["recovery"]["ledger_instance_id"],
        )

        # The copied ledger still carries the source instance identity but now
        # lives at another root/storage: write paths fail closed until cloned.
        with self.assertRaises(InstanceIdentityError) as caught:
            assert_instance(fork_runtime)
        self.assertEqual(caught.exception.reason, "clone_requires_registration")
        self.assertFalse(
            caught.exception.details["storage_matches"]
        )
        with self.assertRaises(InstanceIdentityError) as duplicate:
            register_clone(
                fork_runtime,
                writer_id="clone-writer",
                instance_id=case["instance_id"],
            )
        self.assertEqual(
            duplicate.exception.reason, "duplicate_instance_identity"
        )

        clone = register_clone(
            fork_runtime,
            writer_id="clone-writer",
            project_id=PROJECT_ID,
            instance_id="ledger-m02-clone",
            environment="isolated-clone",
        )
        self.assertTrue(clone["created"])
        self.assertEqual(clone["clone_of"], case["instance_id"])
        self.assertEqual(
            clone["source_cursor"], [snapshot_cursor[0], snapshot_cursor[1]]
        )
        current_clone = assert_instance(fork_runtime)
        self.assertEqual(current_clone["instance_id"], "ledger-m02-clone")
        self.assertEqual(current_clone["clone_of"], case["instance_id"])
        self.assertNotEqual(current_clone["instance_id"], case["instance_id"])
        for binding_row in list_thread_bindings(fork_runtime):
            self.assertEqual(
                binding_row["ledger_instance_id"], case["instance_id"]
            )
        # Binding rows from the source instance are immutable historical data
        # (the copied thread head still names them), but they are not launch
        # authority for the new clone instance.
        with self.assertRaises(RegistrationBlocked) as blocked:
            register_worker_launch(
                fork_runtime,
                binding_id=binding["binding_id"],
                task_id="work",
                attempt_id=attempt["attempt_id"],
                candidate_generation=binding["candidate_generation"],
                run_id=binding["run_id"],
            )
        self.assertIn(
            blocked.exception.reason,
            {"binding_instance_mismatch", "binding_not_current", "binding_mismatch"},
        )
        self.assertEqual(desktop_entry_status(fork_runtime)["status"], "closed")

    # ------------------------------------------------------------------
    # M03 - two same-directory conversations switch; late events stay old
    # ------------------------------------------------------------------
    def test_m03_thread_switch_and_late_events_never_cross_task(self) -> None:
        self._case += 1
        runtime = self.open_runtime(
            db_path=self.root / "case-m03.sqlite3"
        )
        register_instance(
            runtime,
            project_id=PROJECT_ID,
            writer_id="writer-m03",
            instance_id="ledger-m03",
            environment="isolated",
        )
        register_bridge(runtime, "dart-hook", role="required", available=True)
        runtime.load_plan("load-m03", make_plan(("u2", "s1")))
        u2_attempt = runtime.start_worker("worker-u2", "u2")
        s1_attempt = runtime.start_worker("worker-s1", "s1")
        u2_binding = bind_thread(
            runtime,
            project_id=PROJECT_ID,
            thread_id="conversation-1",
            turn_id="u2-turn",
            task_id="u2",
            target_session_id="session-u2",
            attempt_id=u2_attempt["attempt_id"],
        )["binding"]
        s1_thread2_binding = bind_thread(
            runtime,
            project_id=PROJECT_ID,
            thread_id="conversation-2",
            turn_id="s1-other-turn",
            task_id="s1",
            target_session_id="session-s1",
            attempt_id=s1_attempt["attempt_id"],
        )["binding"]
        u2_before = read_binding(runtime, u2_binding["binding_id"])
        switched = bind_thread(
            runtime,
            project_id=PROJECT_ID,
            thread_id="conversation-1",
            turn_id="s1-turn",
            task_id="s1",
            target_session_id="session-s1",
            attempt_id=s1_attempt["attempt_id"],
        )
        self.assertTrue(switched["switched"])
        s1_binding = switched["binding"]
        self.assertEqual(s1_binding["binding_version"], 2)
        # Current lookup is automatic by source thread; with a turn it selects
        # the immutable historical version.
        self.assertEqual(
            resolve_thread_binding(
                runtime,
                project_id=PROJECT_ID,
                thread_id="conversation-1",
            )["task_id"],
            "s1",
        )
        self.assertEqual(
            resolve_thread_binding(
                runtime,
                project_id=PROJECT_ID,
                thread_id="conversation-1",
                turn_id="u2-turn",
            )["task_id"],
            "u2",
        )
        u2_after = read_binding(runtime, u2_binding["binding_id"])
        self.assertEqual(
            {key: value for key, value in u2_before.items() if key != "current"},
            {key: value for key, value in u2_after.items() if key != "current"},
        )
        self.assertFalse(u2_after["current"])
        self.assertTrue(
            read_binding(runtime, s1_binding["binding_id"])["current"]
        )
        self.assertEqual(
            s1_thread2_binding["binding_version"], 1
        )

        old_receipt = ingest_thread_observation(
            runtime,
            project_id=PROJECT_ID,
            thread_id="conversation-1",
            turn_id="u2-turn",
            source="codex-hook",
            observation_id="late-u2-1",
            run_id=u2_binding["run_id"],
            event={
                "kind": "PreToolUse",
                "session_id": "sess-u2",
                "tool_use_id": "tool-u2-1",
                "tool_name": "Bash",
            },
        )
        self.assertTrue(old_receipt["accepted"])
        self.assertTrue(old_receipt["late"])
        self.assertEqual(old_receipt["task_id"], "u2")
        self.assertEqual(old_receipt["binding_id"], u2_binding["binding_id"])
        new_receipt = ingest_thread_observation(
            runtime,
            project_id=PROJECT_ID,
            thread_id="conversation-1",
            turn_id="s1-turn",
            source="codex-hook",
            observation_id="new-s1-1",
            run_id=s1_binding["run_id"],
            event={
                "kind": "PreToolUse",
                "session_id": "sess-s1",
                "tool_use_id": "tool-s1-1",
                "tool_name": "Read",
            },
        )
        self.assertTrue(new_receipt["accepted"])
        self.assertFalse(new_receipt["late"])
        self.assertEqual(new_receipt["task_id"], "s1")
        self.assertEqual(new_receipt["binding_id"], s1_binding["binding_id"])

        unknown = ingest_thread_observation(
            runtime,
            project_id=PROJECT_ID,
            thread_id="conversation-unregistered",
            turn_id="unknown-turn",
            source="codex-hook",
            observation_id="unknown-1",
            run_id=s1_binding["run_id"],
            event={"kind": "Stop", "session_id": "sess-unknown"},
        )
        self.assertFalse(unknown["accepted"])
        self.assertEqual(unknown["status"], "unattributed")
        unattributed_row = runtime.get(
            "runtime_meta", unknown["unattributed_id"]
        )
        self.assertEqual(unattributed_row["status"], "pending_review")
        self.assertEqual(unattributed_row["source_turn_id"], "unknown-turn")
        self.assertEqual(
            [row["id"] for row in list_unattributed(runtime)],
            [unknown["unattributed_id"]],
        )

        events = runtime.store.events()
        cross_task = [
            record
            for record in events
            if record.get("subject", {}).get("task_id") == "s1"
            and record.get("subject", {}).get("source_turn_id") == "u2-turn"
        ]
        self.assertEqual(cross_task, [])
        late_records = [
            record
            for record in events
            if record.get("subject", {}).get("observation_id") == "late-u2-1"
        ]
        self.assertEqual(len(late_records), 1)
        self.assertEqual(late_records[0]["subject"]["task_id"], "u2")
        self.assertTrue(late_records[0]["data"]["late"])
        self.assertEqual(
            hook_summary(runtime, u2_binding["binding_id"])["total"], 1
        )
        self.assertEqual(
            hook_summary(runtime, s1_binding["binding_id"])["total"], 1
        )
        # A superseded binding cannot be used to register a new launch.
        with self.assertRaises(RegistrationBlocked) as blocked:
            register_worker_launch(
                runtime,
                binding_id=u2_binding["binding_id"],
                task_id="u2",
                attempt_id=u2_attempt["attempt_id"],
                candidate_generation=u2_attempt["candidate_generation"],
                run_id=u2_binding["run_id"],
            )
        self.assertEqual(blocked.exception.reason, "binding_not_current")
        old_launcher = RecordingLauncher(Path(runtime.db_path), SILENT_SCRIPT)
        old_worker = self.worker(
            runtime,
            old_launcher,
            binding_id=u2_binding["binding_id"],
            version_probe=lambda _binary: (_ for _ in ()).throw(
                AssertionError("old U2 must be refused before probe")
            ),
        )
        with self.assertRaises(RegistrationBlocked) as blocked_worker:
            old_worker.run(
                task_id="u2",
                attempt_id=u2_attempt["attempt_id"],
                prompt="old U2 direct start must be refused",
            )
        self.assertEqual(blocked_worker.exception.reason, "binding_not_current")
        self.assertEqual(old_launcher.calls, [])
        self.assertEqual(desktop_entry_status(runtime)["status"], "closed")

    # ------------------------------------------------------------------
    # M04a - hook replay (first work, missing Stop, out-of-order, duplicate)
    # ------------------------------------------------------------------
    def test_m04_hooks_rebuild_and_normal_bound_launch(self) -> None:
        case = self.fresh_case(task_ids=("work",))
        runtime = case["runtime"]
        attempt = case["attempt"]
        binding = case["binding"]
        common = {
            "project_id": PROJECT_ID,
            "thread_id": case["thread_id"],
            "turn_id": case["turn_id"],
            "source": "codex-hook",
            "run_id": binding["run_id"],
        }
        first = ingest_thread_observation(
            runtime,
            observation_id="hook-1",
            event={"kind": "SessionStart", "session_id": "sess-1"},
            **common,
        )
        post = ingest_thread_observation(
            runtime,
            observation_id="hook-2",
            event={
                "kind": "PostToolUse",
                "session_id": "sess-1",
                "tool_use_id": "tool-1",
                "tool_name": "Bash",
            },
            **common,
        )
        pre = ingest_thread_observation(
            runtime,
            observation_id="hook-3",
            event={
                "kind": "PreToolUse",
                "session_id": "sess-1",
                "tool_use_id": "tool-1",
                "tool_name": "Bash",
            },
            **common,
        )
        duplicate = ingest_thread_observation(
            runtime,
            observation_id="hook-3",
            event={
                "kind": "PreToolUse",
                "session_id": "sess-1",
                "tool_use_id": "tool-1",
                "tool_name": "Bash",
            },
            **common,
        )
        self.assertTrue(first["accepted"])
        self.assertTrue(post["accepted"])
        self.assertTrue(pre["accepted"])
        self.assertEqual(pre, duplicate)
        summary = hook_summary(runtime, binding["binding_id"])
        self.assertEqual(summary["total"], 3)
        self.assertFalse(summary["stop_observed"])
        self.assertEqual(
            summary["kinds"],
            {"SessionStart": 1, "PostToolUse": 1, "PreToolUse": 1},
        )
        events_before_rebuild = runtime.store.events()
        runtime.store.rebuild()
        self.assertEqual(
            [event["digest"] for event in runtime.store.events()],
            [event["digest"] for event in events_before_rebuild],
        )
        self.assertEqual(
            hook_summary(runtime, binding["binding_id"]), summary
        )
        self.assertFalse(
            any(
                record.get("type") == "task.completed"
                for record in runtime.store.events()
            )
        )

        launcher = RecordingLauncher(case["db_path"], OBSERVE_SCRIPT)
        worker = self.worker(
            runtime, launcher, binding_id=binding["binding_id"]
        )
        result = worker.run(
            task_id="work",
            attempt_id=attempt["attempt_id"],
            prompt="M04 normal bound launch",
        )
        self.assertEqual(result["status"], "observed")
        self.assertTrue(result["spawned"])
        self.assertEqual(len(launcher.calls), 1)
        snapshot = launcher.calls[0]["snapshot"]
        self.assertEqual(snapshot["exposure_count"], 1)
        self.assertEqual(snapshot["exposure_statuses"], ["pre_registered"])
        self.assertEqual(snapshot["marker_count"], 1)
        self.assertEqual(snapshot["marker_phases"], ["prepared"])
        launch_events = [
            record
            for record in runtime.store.events()
            if record.get("type") == "b.worker.launch_registered"
        ]
        self.assertEqual(len(launch_events), 1)
        changed = {
            (change.get("table"), change.get("id"))
            for change in launch_events[0]["changes"]
        }
        self.assertIn(("runtime_meta", result["bound_registration"]["marker_id"]), changed)
        self.assertIn(
            ("side_effect_exposures", result["bound_registration"]["exposure_id"]),
            changed,
        )
        final_readback = verify_worker_launch(
            runtime, result["bound_registration"]
        )
        self.assertTrue(final_readback["ok"], final_readback)
        self.assertEqual(final_readback["cursor_relation"], "ahead")
        self.assertEqual(desktop_entry_status(runtime)["status"], "closed")

    # ------------------------------------------------------------------
    # M04b - lock / exposure write failure / required bridge / optional bridge
    # ------------------------------------------------------------------
    def test_m04_fail_closed_lock_exposure_bridge_and_optional_delegation(self) -> None:
        # (a) ledger write lock: registration transaction cannot commit.
        locked = self.fresh_case(task_ids=("work",))
        runtime = locked["runtime"]
        launcher = RecordingLauncher(locked["db_path"], SILENT_SCRIPT)
        worker = self.worker(
            runtime, launcher, binding_id=locked["binding"]["binding_id"]
        )
        cursor_before = runtime.store.cursor()
        lock = sqlite3.connect(str(locked["db_path"]), timeout=1.0)
        lock.execute("BEGIN IMMEDIATE")
        runtime.store._conn.execute("PRAGMA busy_timeout=50")
        try:
            locked_result = worker.run(
                task_id="work",
                attempt_id=locked["attempt"]["attempt_id"],
                prompt="M04 locked",
            )
        finally:
            lock.rollback()
            lock.close()
            runtime.store._conn.execute("PRAGMA busy_timeout=5000")
        self.assertEqual(locked_result["status"], "prelaunch_failed")
        self.assertEqual(locked_result["phase"], "registration_failed")
        self.assertFalse(locked_result["spawned"])
        self.assertEqual(locked_result["registration_error"]["type"], "OperationalError")
        self.assertEqual(launcher.calls, [])
        self.assertEqual(runtime.store.cursor(), cursor_before)
        self.assertEqual(runtime.items("side_effect_exposures"), [])
        self.assertIsNone(runtime.get("runtime_meta", locked["binding"]["attempt_id"]))
        self.assertIsNone(
            runtime.get(
                "runtime_meta",
                f"codex_worker_run:{locked['attempt']['attempt_id']}",
            )
        )

        # (b) exposure write failure: the entire atomic registration rolls back.
        exposure_case = self.fresh_case(task_ids=("work",))
        runtime = exposure_case["runtime"]
        launcher = RecordingLauncher(exposure_case["db_path"], SILENT_SCRIPT)
        worker = self.worker(
            runtime, launcher, binding_id=exposure_case["binding"]["binding_id"]
        )
        cursor_before = runtime.store.cursor()
        runtime.store._conn.execute("PRAGMA query_only=ON")
        try:
            exposure_result = worker.run(
                task_id="work",
                attempt_id=exposure_case["attempt"]["attempt_id"],
                prompt="M04 exposure write denied",
            )
        finally:
            runtime.store._conn.execute("PRAGMA query_only=OFF")
        self.assertEqual(exposure_result["status"], "prelaunch_failed")
        self.assertEqual(exposure_result["phase"], "registration_failed")
        self.assertFalse(exposure_result["spawned"])
        self.assertEqual(launcher.calls, [])
        self.assertEqual(runtime.store.cursor(), cursor_before)
        self.assertEqual(
            runtime.items("side_effect_exposures"), []
        )
        self.assertIsNone(
            runtime.get(
                "runtime_meta",
                f"codex_worker_run:{exposure_case['attempt']['attempt_id']}",
            )
        )

        # (c) required bridge missing or unavailable: zero launch, zero write.
        missing_bridge = self.fresh_case(task_ids=("work",), bridge=False)
        runtime = missing_bridge["runtime"]
        launcher = RecordingLauncher(missing_bridge["db_path"], SILENT_SCRIPT)
        worker = self.worker(
            runtime, launcher, binding_id=missing_bridge["binding"]["binding_id"]
        )
        cursor_before = runtime.store.cursor()
        with self.assertRaises(BridgeUnavailableError) as missing_error:
            worker.run(
                task_id="work",
                attempt_id=missing_bridge["attempt"]["attempt_id"],
                prompt="M04 required bridge missing",
            )
        self.assertEqual(missing_error.exception.reason, "bridge_unavailable")
        self.assertIn(
            "required_bridge_not_declared",
            missing_error.exception.details["reasons"],
        )
        self.assertEqual(launcher.calls, [])
        self.assertEqual(runtime.store.cursor(), cursor_before)
        self.assertEqual(runtime.items("side_effect_exposures"), [])
        self.assertIn(
            "required_bridge_not_declared",
            bridge_report(runtime)["reasons"],
        )

        unavailable = self.fresh_case(task_ids=("work",))
        runtime = unavailable["runtime"]
        register_bridge(
            runtime, "dart-hook", role="required", available=False
        )
        launcher = RecordingLauncher(unavailable["db_path"], SILENT_SCRIPT)
        worker = self.worker(
            runtime, launcher, binding_id=unavailable["binding"]["binding_id"]
        )
        cursor_before = runtime.store.cursor()
        with self.assertRaises(BridgeUnavailableError) as unavailable_error:
            worker.run(
                task_id="work",
                attempt_id=unavailable["attempt"]["attempt_id"],
                prompt="M04 required bridge unavailable",
            )
        self.assertEqual(unavailable_error.exception.reason, "bridge_unavailable")
        self.assertIn(
            "required_bridge_unavailable:dart-hook",
            unavailable_error.exception.details["reasons"],
        )
        self.assertEqual(launcher.calls, [])
        self.assertEqual(runtime.store.cursor(), cursor_before)
        self.assertEqual(runtime.items("side_effect_exposures"), [])

        # (d) an optional delegation bridge failure never bypasses the DART
        # gate: launch still requires the committed atomic registration and
        # independent readback, seen before Popen on a fresh connection.
        optional = self.fresh_case(task_ids=("work",))
        runtime = optional["runtime"]
        register_bridge(
            runtime, "delegation-bridge", role="optional", available=False
        )
        report = bridge_report(runtime)
        self.assertFalse(report["blocked"])
        self.assertEqual(
            [row["bridge_id"] for row in report["required"]], ["dart-hook"]
        )
        self.assertEqual(
            [row["bridge_id"] for row in report["optional"]],
            ["delegation-bridge"],
        )
        launcher = RecordingLauncher(optional["db_path"], OBSERVE_SCRIPT)
        worker = self.worker(
            runtime, launcher, binding_id=optional["binding"]["binding_id"]
        )
        optional_result = worker.run(
            task_id="work",
            attempt_id=optional["attempt"]["attempt_id"],
            prompt="M04 optional bridge down",
        )
        self.assertEqual(optional_result["status"], "observed")
        self.assertTrue(optional_result["spawned"])
        self.assertEqual(len(launcher.calls), 1)
        snapshot = launcher.calls[0]["snapshot"]
        self.assertEqual(snapshot["exposure_count"], 1)
        self.assertEqual(snapshot["marker_count"], 1)
        self.assertEqual(
            optional_result["bound_registration"]["ledger_instance_id"],
            optional["instance_id"],
        )

    # ------------------------------------------------------------------
    # M05 - zero hooks/receipts then crash: exposure kept, no auto rerun
    # ------------------------------------------------------------------
    def test_m05_crash_zero_receipts_keeps_exposure_no_rerun(self) -> None:
        case = self.fresh_case(task_ids=("work",))
        runtime = case["runtime"]
        attempt = case["attempt"]
        binding = case["binding"]
        launcher = RecordingLauncher(case["db_path"], CRASH_SCRIPT)
        worker = self.worker(
            runtime, launcher, binding_id=binding["binding_id"]
        )
        result = worker.run(
            task_id="work",
            attempt_id=attempt["attempt_id"],
            prompt="M05 crash with no output",
        )
        self.assertEqual(result["status"], "observed")
        self.assertTrue(result["spawned"])
        self.assertEqual(result["observations"], [])
        self.assertEqual(result["hook_observations"], [])
        self.assertEqual(result["process"]["returncode"], 7)
        self.assertEqual(len(launcher.calls), 1)
        exposure_id = result["exposure_id"]
        exposure = runtime.get("side_effect_exposures", exposure_id)
        self.assertEqual(exposure["status"], "pre_registered")
        self.assertTrue(exposure["open"])
        self.assertFalse(exposure["closed"])
        self.assertEqual(exposure["reconciliation_required"], False)

        runtime.close()
        reopened = self.open_runtime(db_path=case["db_path"])
        check = restart_check(reopened, project_id=PROJECT_ID)
        self.assertTrue(check["ok"], check)
        self.assertEqual(check["pending_effects"], [])
        self.assertIn(exposure_id, check["pending_exposures"])
        self.assertEqual(check["gate"]["status"], "closed")
        self.assertEqual(check["desktop_entry"], "closed")
        self.assertEqual(
            check["instance"]["instance_id"], case["instance_id"]
        )
        worker_attempts_before = [
            row
            for row in reopened.items("activity_attempts")
            if row.get("kind") == "worker"
        ]
        self.assertEqual(len(worker_attempts_before), 1)

        recover = reopened.recover("recover-m05")
        self.assertFalse(recover["releasable"])
        self.assertIn(exposure_id, recover["pending_exposures"])
        with self.assertRaises(ValueError):
            reopened.release_dispatch(
                "release-m05-too-early",
                recovery_key="recover-m05",
                authority="operator",
                evidence={
                    "kind": "operator_release",
                    "operator_id": "b-test",
                    "recovery_key": "recover-m05",
                },
            )
        with self.assertRaises(ValueError):
            reopened.start_worker("worker-after-crash", "work")
        # Replaying the Codex run returns already_claimed and never spawns.
        replay_worker = self.worker(
            reopened,
            launcher,
            binding_id=binding["binding_id"],
            version_probe=lambda _binary: (_ for _ in ()).throw(
                AssertionError("replay must not probe")
            ),
        )
        replay = replay_worker.run(
            task_id="work",
            attempt_id=attempt["attempt_id"],
            prompt="M05 replay",
        )
        self.assertEqual(replay["status"], "already_claimed")
        self.assertFalse(replay["spawned"])
        self.assertEqual(len(launcher.calls), 1)
        self.assertEqual(len(reopened.items("activity_attempts")), 1)

        reopened.close_exposure(
            "reconcile-m05",
            exposure_id,
            outcome="effective",
            evidence={"probe": "local harmless child crashed before any output"},
        )
        release = reopened.release_dispatch(
            "release-m05",
            recovery_key="recover-m05",
            authority="operator",
            evidence={
                "kind": "operator_release",
                "operator_id": "b-test",
                "recovery_key": "recover-m05",
            },
        )
        self.assertEqual(release["status"], "open")
        self.assertTrue(
            reopened.get("side_effect_exposures", exposure_id)["closed"]
        )
        self.assertEqual(
            len(reopened.items("activity_attempts")), 1
        )
        self.assertEqual(desktop_entry_status(reopened)["status"], "closed")

    # ------------------------------------------------------------------
    # Copy migration: stop dispatch, no active writer, no timer re-settlement
    # ------------------------------------------------------------------
    def test_copy_migration_quarantines_old_timers(self) -> None:
        case = self.fresh_case(task_ids=("work", "other"))
        runtime = case["runtime"]
        writer_id = case["writer_id"]
        destination = self.root / "migrated-b.sqlite3"
        clone_workspace = self.root / "clone-workspace"
        clone_workspace.mkdir()

        # Gate still open: copy/migration is refused.
        with self.assertRaises(MigrationRefused) as open_error:
            migrate_ledger_copy(
                runtime,
                destination,
                clone_workspace,
                recovery_key="migrate-b",
                operator_id="b-operator",
                writer_id="clone-writer",
            )
        self.assertEqual(open_error.exception.reason, "dispatch_gate_open")
        stop = runtime.recover("stop-source-for-migration")
        self.assertTrue(stop["releasable"])
        # Writer is still active: parallel replace is refused.
        with self.assertRaises(MigrationRefused) as writer_error:
            migrate_ledger_copy(
                runtime,
                destination,
                clone_workspace,
                recovery_key="migrate-b",
                operator_id="b-operator",
                writer_id="clone-writer",
            )
        self.assertEqual(writer_error.exception.reason, "active_writer")
        release_writer(runtime, writer_id)
        with self.assertRaises(WriterConflictError) as no_writer:
            register_worker_launch(
                runtime,
                binding_id=case["binding"]["binding_id"],
                task_id="work",
                attempt_id=case["attempt"]["attempt_id"],
                candidate_generation=case["binding"]["candidate_generation"],
                run_id=case["binding"]["run_id"],
            )
        self.assertEqual(no_writer.exception.reason, "writer_not_active")
        source_cursor_before_copy = runtime.store.cursor()

        copy_runtime, report = migrate_ledger_copy(
            runtime,
            destination,
            clone_workspace,
            recovery_key="migrate-b",
            operator_id="b-operator",
            writer_id="clone-writer",
            instance_id="ledger-b-cloned",
            environment="isolated-clone",
        )
        self.addCleanup(copy_runtime.close)
        clone = read_instance(copy_runtime)
        self.assertEqual(clone["instance_id"], "ledger-b-cloned")
        self.assertEqual(clone["clone_of"], case["instance_id"])
        self.assertEqual(
            clone["source_cursor"], list(report["snapshot_cursor"])
        )
        self.assertEqual(
            copy_runtime.get("runtime_meta", "dispatch_gate")["status"], "open"
        )
        self.assertEqual(desktop_entry_status(copy_runtime)["status"], "closed")
        self.assertEqual(
            report["quarantined_timers"], [case["attempt"]["timeout_timer_id"]]
        )
        timer_id = case["attempt"]["timeout_timer_id"]
        self.assertEqual(
            copy_runtime.get("timers", timer_id)["status"], "quarantined"
        )
        # The copy starts from the same event digest prefix as the source.
        source_events = runtime.store.events()
        copy_events_before_scan = copy_runtime.store.events()
        snapshot_seq = int(report["snapshot_cursor"][0])
        self.assertEqual(
            [event["digest"] for event in copy_events_before_scan[:snapshot_seq]],
            [event["digest"] for event in source_events[:snapshot_seq]],
        )
        self.assertEqual(source_cursor_before_copy[0], snapshot_seq)

        # Advancing beyond the old deadline must not re-settle inherited timer
        # state, in either the copy or the stopped source.
        self.clock.advance(10_000)
        scan = copy_runtime.run_due_timers("scan-after-migration")
        self.assertEqual(scan["fired"], [])
        self.assertEqual(scan["due"], [])
        copy_event_types = [
            event["type"] for event in copy_runtime.store.events()
        ]
        self.assertNotIn("timer.fired", copy_event_types)
        self.assertNotIn(
            "candidate_attempt.timed_out", copy_event_types
        )
        self.assertEqual(
            copy_runtime.get("tasks", "work")["status"], "running"
        )
        self.assertEqual(
            copy_runtime.get("activity_attempts", case["attempt"]["attempt_id"])[
                "status"
            ],
            "started",
        )
        source_scan = runtime.run_due_timers("scan-source-stopped")
        self.assertEqual(source_scan["fired"], [])
        self.assertIn(timer_id, [item["id"] for item in source_scan["blocked"]])
        self.assertEqual(
            runtime.get("timers", timer_id)["status"], "pending"
        )
        self.assertEqual(desktop_entry_status(copy_runtime)["status"], "closed")

    # ------------------------------------------------------------------
    # Rollback: stop first, inventory unknown, keep later history, no overwrite
    # ------------------------------------------------------------------
    def test_rollback_keeps_new_history_and_never_restores_old_snapshot(self) -> None:
        case = self.fresh_case(task_ids=("work", "other"))
        runtime = case["runtime"]
        release_writer(runtime, case["writer_id"])
        runtime.recover("stop-source-for-rollback")
        destination = self.root / "rollback-copy.sqlite3"
        clone_workspace = self.root / "rollback-workspace"
        clone_workspace.mkdir()
        copy_runtime, migration = migrate_ledger_copy(
            runtime,
            destination,
            clone_workspace,
            recovery_key="migrate-rollback",
            operator_id="b-operator",
            writer_id="clone-writer",
            instance_id="ledger-rollback-clone",
        )
        self.addCleanup(copy_runtime.close)
        register_bridge(
            copy_runtime, "dart-hook", role="required", available=True
        )
        old_snapshot = self.root / "old-before-new-work.sqlite3"
        old_cursor = copy_runtime.store.backup(old_snapshot)

        other_attempt = copy_runtime.start_worker(
            "worker-other-after-migration", "other"
        )
        other_binding = bind_thread(
            copy_runtime,
            project_id=PROJECT_ID,
            thread_id="conversation-other",
            turn_id="other-turn",
            task_id="other",
            target_session_id="session-other-clone",
            attempt_id=other_attempt["attempt_id"],
        )["binding"]
        launcher = RecordingLauncher(destination, CRASH_SCRIPT)
        worker = self.worker(
            copy_runtime,
            launcher,
            binding_id=other_binding["binding_id"],
        )
        ran = worker.run(
            task_id="other",
            attempt_id=other_attempt["attempt_id"],
            prompt="rollback probe",
        )
        self.assertTrue(ran["spawned"])
        exposure_id = ran["exposure_id"]
        self.assertEqual(len(launcher.calls), 1)

        # While dispatch is still open a rollback review is refused.
        with self.assertRaises(RollbackRefused) as still_open:
            rollback_precheck(copy_runtime, old_snapshot)
        self.assertEqual(still_open.exception.reason, "dispatch_gate_open")
        stop = copy_runtime.recover(
            "stop-for-rollback",
            snapshot_evidence={
                "kind": "external_reconciliation",
                "adapter": "b.test.rollback",
                "credential": "local-test-evidence",
                "cursor": list(migration["snapshot_cursor"]),
            },
        )
        self.assertFalse(stop["releasable"])
        precheck = rollback_precheck(copy_runtime, old_snapshot)
        self.assertFalse(precheck["safe_to_overwrite"])
        self.assertEqual(
            precheck["reason"],
            "snapshot_is_stale_would_discard_history",
        )
        self.assertGreater(precheck["newer_events"], 0)
        self.assertIn(exposure_id, precheck["unknown_impacts"]["pending_exposures"])
        self.assertEqual(
            precheck["snapshot_cursor"], [old_cursor[0], old_cursor[1]]
        )
        self.assertEqual(
            precheck["current_cursor"], list(copy_runtime.store.cursor())
        )

        events_before = copy_runtime.store.events()
        recorded = record_rollback(
            copy_runtime,
            "rollback-decision-1",
            old_snapshot,
            reason="bounded rollback review after crash",
            operator_id="b-operator",
        )
        events_after = copy_runtime.store.events()
        self.assertEqual(recorded["decision"], "forward_only_preserve_history")
        self.assertFalse(recorded["overwritten"])
        self.assertEqual(len(events_after), len(events_before) + 1)
        self.assertEqual(
            [event["digest"] for event in events_after[: len(events_before)]],
            [event["digest"] for event in events_before],
        )
        self.assertIn(exposure_id, recorded["unknown_impacts"]["pending_exposures"])
        self.assertEqual(
            copy_runtime.get("runtime_meta", "dispatch_gate")["status"],
            "closed",
        )
        # Old snapshot events are still a strict prefix of the preserved chain.
        with Store(old_snapshot, read_only=True) as old_store:
            old_events = old_store.events()
        self.assertEqual(
            [event["digest"] for event in events_after[: len(old_events)]],
            [event["digest"] for event in old_events],
        )
        self.assertGreater(len(events_after), len(old_events))

        # Unknown exposure still blocks release until explicitly reconciled.
        with self.assertRaises(ValueError):
            copy_runtime.release_dispatch(
                "release-rollback-too-early",
                recovery_key="stop-for-rollback",
                authority="operator",
                evidence={
                    "kind": "operator_release",
                    "operator_id": "b-test",
                    "recovery_key": "stop-for-rollback",
                },
            )
        copy_runtime.close_exposure(
            "reconcile-rollback-exposure",
            exposure_id,
            outcome="effective",
            evidence={"probe": "harmless child exited before writing output"},
        )
        release = copy_runtime.release_dispatch(
            "release-rollback",
            recovery_key="stop-for-rollback",
            authority="operator",
            evidence={
                "kind": "operator_release",
                "operator_id": "b-test",
                "recovery_key": "stop-for-rollback",
            },
        )
        self.assertEqual(release["status"], "open")
        final_events = copy_runtime.store.events()
        self.assertGreaterEqual(len(final_events), len(events_after))
        self.assertEqual(
            [event["digest"] for event in final_events[: len(events_after)]],
            [event["digest"] for event in events_after],
        )
        rollback_rows = [
            row
            for row in copy_runtime.items("runtime_meta")
            if row.get("kind") == "dart.b.rollback.v1"
        ]
        self.assertEqual(len(rollback_rows), 1)
        self.assertEqual(
            rollback_rows[0]["decision"], "forward_only_preserve_history"
        )
        self.assertEqual(desktop_entry_status(copy_runtime)["status"], "closed")

    # ------------------------------------------------------------------
    # Planner correction: unified controlled first dispatch, one transaction
    # ------------------------------------------------------------------
    def test_first_dispatch_atomic_transaction_and_ticket_once(self) -> None:
        case = self.ready_case(task_ids=("work", "other"))
        runtime = case["runtime"]
        before = runtime.store.cursor()
        result = start_controlled_worker(
            runtime,
            key="first-work-1",
            task_id="work",
            thread_id="thread-work",
            turn_id="turn-work-1",
            target_session_id="session-work",
            writer_id=case["writer_id"],
        )
        after = runtime.store.cursor()
        self.assertEqual(result["registration_cursor"], list(after))
        new_events = runtime.store.events()[before[0] :]
        self.assertEqual(
            [event["type"] for event in new_events],
            [
                "activity_attempt.started",
                "b.thread_binding.registered",
                "b.worker.launch_registered",
            ],
        )
        self.assertEqual(
            {event["command"]["key"] for event in new_events},
            {result["registration_key"]},
        )
        self.assertEqual(new_events[-1]["digest"], after[1])
        changed = {
            (change.get("table"), change.get("id"))
            for change in new_events[-1]["changes"]
        }
        self.assertIn(("runtime_meta", result["marker_id"]), changed)
        self.assertIn(("side_effect_exposures", result["exposure_id"]), changed)
        self.assertIn(("runtime_meta", result["ticket_id"]), changed)
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "running")
        self.assertEqual(task["candidate_attempt_id"], result["attempt_id"])
        self.assertEqual(
            runtime.get("activity_attempts", result["attempt_id"])["status"],
            "started",
        )
        self.assertIsInstance(runtime.get("candidates", result["candidate_id"]), dict)
        self.assertEqual(
            runtime.get("timers", result["timeout_timer_id"])["status"],
            "pending",
        )
        unified_binding = read_binding(runtime, result["binding_id"])
        self.assertTrue(unified_binding["current"])
        self.assertEqual(unified_binding["round_id"], "turn-work-1")
        ticket = read_dispatch_ticket(runtime, result["ticket_id"])
        self.assertEqual(ticket["status"], "pending")
        self.assertEqual(
            runtime.get("runtime_meta", result["marker_id"])["phase"],
            "registered",
        )
        self.assertEqual(
            runtime.get("side_effect_exposures", result["exposure_id"])["status"],
            "pre_registered",
        )
        with self.assertRaises(RegistrationBlocked) as not_ready:
            start_controlled_worker(
                runtime,
                key="second-start-on-running",
                task_id="work",
                thread_id="thread-work-second",
                turn_id="turn-work-second",
                target_session_id="session-work",
                writer_id=case["writer_id"],
            )
        self.assertEqual(not_ready.exception.reason, "task_not_ready")
        self.assertEqual(runtime.store.cursor(), after)

        launcher = RecordingLauncher(case["db_path"], OBSERVE_SCRIPT)
        worker = self.worker(
            runtime,
            launcher,
            binding_id=result["binding_id"],
            ticket_id=result["ticket_id"],
        )
        ran = worker.run(
            task_id="work",
            attempt_id=result["attempt_id"],
            prompt="controlled first dispatch",
        )
        self.assertEqual(ran["status"], "observed")
        self.assertTrue(ran["spawned"])
        self.assertEqual(len(launcher.calls), 1)
        snapshot = launcher.calls[0]["snapshot"]
        self.assertEqual(snapshot["exposure_count"], 1)
        self.assertEqual(snapshot["exposure_statuses"], ["pre_registered"])
        self.assertEqual(snapshot["marker_count"], 1)
        self.assertEqual(
            read_dispatch_ticket(runtime, result["ticket_id"])["status"],
            "consumed",
        )
        consumed = [
            event
            for event in runtime.store.events()
            if event["type"] == "b.dispatch_ticket.consumed"
        ]
        self.assertEqual(len(consumed), 1)
        readback = verify_worker_launch(runtime, result)
        self.assertTrue(readback["ok"], readback)

        # replay-ticket: no second spawn and no second consume
        replay = worker.run(
            task_id="work",
            attempt_id=result["attempt_id"],
            prompt="controlled first dispatch replay",
        )
        self.assertEqual(replay["status"], "already_claimed")
        self.assertFalse(replay["spawned"])
        self.assertEqual(len(launcher.calls), 1)
        self.assertEqual(
            len(
                [
                    event
                    for event in runtime.store.events()
                    if event["type"] == "b.dispatch_ticket.consumed"
                ]
            ),
            1,
        )
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime.items("activity_attempts")
                    if row.get("kind") == "worker"
                ]
            ),
            1,
        )
        self.assertEqual(desktop_entry_status(runtime)["status"], "closed")

    def test_first_dispatch_exposure_failure_keeps_ready_zero_attempt(self) -> None:
        case = self.ready_case(task_ids=("work",))
        runtime = case["runtime"]
        before = runtime.store.cursor()
        task_before = runtime.get("tasks", "work")
        connection = sqlite3.connect(str(case["db_path"]))
        connection.execute(
            """
            CREATE TRIGGER b_injected_exposure_failure
            BEFORE INSERT ON side_effect_exposures
            BEGIN
                SELECT RAISE(ABORT, 'injected exposure write failure');
            END
            """
        )
        connection.commit()
        connection.close()
        try:
            with self.assertRaises(sqlite3.DatabaseError):
                start_controlled_worker(
                    runtime,
                    key="first-work-failing",
                    task_id="work",
                    thread_id="thread-work",
                    turn_id="turn-work-failing",
                    target_session_id="session-work",
                    writer_id=case["writer_id"],
                )
        finally:
            connection = sqlite3.connect(str(case["db_path"]))
            connection.execute("DROP TRIGGER IF EXISTS b_injected_exposure_failure")
            connection.commit()
            connection.close()
        task_after = runtime.get("tasks", "work")
        self.assertEqual(task_after["status"], "ready")
        self.assertEqual(task_after.get("candidate_attempt_id"), None)
        self.assertEqual(
            task_after.get("candidate_generation"),
            task_before.get("candidate_generation"),
        )
        self.assertEqual(runtime.items("activity_attempts"), [])
        self.assertEqual(runtime.items("candidates"), [])
        self.assertEqual(runtime.items("timers"), [])
        self.assertEqual(list_thread_bindings(runtime), [])
        self.assertEqual(runtime.items("side_effect_exposures"), [])
        self.assertEqual(runtime.store.cursor(), before)
        self.assertFalse(
            any(
                event["type"]
                in {
                    "activity_attempt.started",
                    "b.thread_binding.registered",
                    "b.worker.launch_registered",
                }
                for event in runtime.store.events()
            )
        )
        # The command key was rolled back too: the corrected first dispatch
        # can now commit normally from the same ready state.
        retry = start_controlled_worker(
            runtime,
            key="first-work-failing",
            task_id="work",
            thread_id="thread-work",
            turn_id="turn-work-failing",
            target_session_id="session-work",
            writer_id=case["writer_id"],
        )
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")
        self.assertEqual(
            runtime.get("tasks", "work")["candidate_attempt_id"],
            retry["attempt_id"],
        )
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime.items("activity_attempts")
                    if row.get("kind") == "worker"
                ]
            ),
            1,
        )
        self.assertEqual(
            read_dispatch_ticket(runtime, retry["ticket_id"])["status"], "pending"
        )
        self.assertEqual(desktop_entry_status(runtime)["status"], "closed")

    def test_registered_worker_requires_params_and_rechecks_authority(self) -> None:
        case = self.fresh_case(task_ids=("work", "other"))
        runtime = case["runtime"]
        attempt = case["attempt"]
        binding = case["binding"]
        launcher = RecordingLauncher(case["db_path"], SILENT_SCRIPT)
        cursor_before = runtime.store.cursor()
        refusing_probe = lambda _binary: (_ for _ in ()).throw(
            AssertionError("registered-ledger parameter refusal must precede probe")
        )
        # Missing binding_id.
        worker = self.worker(
            runtime,
            launcher,
            writer_id=case["writer_id"],
            recovery_db=case["db_path"],
            version_probe=refusing_probe,
        )
        with self.assertRaises(RegistrationBlocked) as no_binding:
            worker.run(task_id="work", attempt_id=attempt["attempt_id"], prompt="missing binding")
        self.assertEqual(no_binding.exception.reason, "binding_id_required")
        # Missing writer_id.
        worker = self.worker(
            runtime,
            launcher,
            binding_id=binding["binding_id"],
            writer_id=None,
            recovery_db=case["db_path"],
            version_probe=refusing_probe,
        )
        with self.assertRaises(RegistrationBlocked) as no_writer:
            worker.run(task_id="work", attempt_id=attempt["attempt_id"], prompt="missing writer")
        self.assertEqual(no_writer.exception.reason, "writer_id_required")
        # Missing recovery-side location (and a non-existent location).
        worker = self.worker(
            runtime,
            launcher,
            binding_id=binding["binding_id"],
            writer_id=case["writer_id"],
            recovery_db=None,
            version_probe=refusing_probe,
        )
        with self.assertRaises(RegistrationBlocked) as no_recovery:
            worker.run(task_id="work", attempt_id=attempt["attempt_id"], prompt="missing recovery")
        self.assertEqual(no_recovery.exception.reason, "recovery_db_required")
        worker = self.worker(
            runtime,
            launcher,
            binding_id=binding["binding_id"],
            writer_id=case["writer_id"],
            recovery_db=self.root / "no-such-recovery.sqlite3",
            version_probe=refusing_probe,
        )
        with self.assertRaises(RegistrationBlocked) as missing_recovery:
            worker.run(task_id="work", attempt_id=attempt["attempt_id"], prompt="bad recovery")
        self.assertEqual(missing_recovery.exception.reason, "recovery_db_missing")
        # Wrong writer_id is rejected at entry before probe.
        worker = self.worker(
            runtime,
            launcher,
            binding_id=binding["binding_id"],
            writer_id="wrong-writer",
            recovery_db=case["db_path"],
            version_probe=refusing_probe,
        )
        with self.assertRaises(WriterConflictError) as wrong_writer:
            worker.run(task_id="work", attempt_id=attempt["attempt_id"], prompt="wrong writer")
        self.assertEqual(wrong_writer.exception.reason, "writer_authority_mismatch")
        self.assertEqual(launcher.calls, [])
        self.assertEqual(runtime.store.cursor(), cursor_before)
        self.assertEqual(runtime.items("side_effect_exposures"), [])
        self.assertIsNone(
            runtime.get("runtime_meta", f"codex_worker_run:{attempt['attempt_id']}")
        )

        # A superseded binding cannot start directly (old U2 must not launch
        # after its conversation switched to another task).
        other_attempt = runtime.start_worker("worker-other-stale", "other")
        bind_thread(
            runtime,
            project_id=PROJECT_ID,
            thread_id=case["thread_id"],
            turn_id="turn-other",
            task_id="other",
            target_session_id="session-other",
            attempt_id=other_attempt["attempt_id"],
        )
        stale_cursor = runtime.store.cursor()
        worker = self.worker(
            runtime,
            launcher,
            binding_id=binding["binding_id"],
            writer_id=case["writer_id"],
            recovery_db=case["db_path"],
            version_probe=refusing_probe,
        )
        with self.assertRaises(RegistrationBlocked) as stale:
            worker.run(task_id="work", attempt_id=attempt["attempt_id"], prompt="stale binding")
        self.assertEqual(stale.exception.reason, "binding_not_current")
        self.assertEqual(launcher.calls, [])
        self.assertEqual(runtime.store.cursor(), stale_cursor)
        self.assertEqual(runtime.items("side_effect_exposures"), [])

        # Durable revocation blocks a fresh registered worker at entry; a
        # revocation arriving after entry is still caught before Popen.
        revoked_case = self.fresh_case(task_ids=("work",))
        revoked_runtime = revoked_case["runtime"]
        revoked_attempt = revoked_case["attempt"]
        revoked_binding = revoked_case["binding"]
        revoke_dispatch_authority(
            revoked_runtime,
            attempt_id=revoked_attempt["attempt_id"],
            reason="operator revoked dispatch",
        )
        revoked_cursor = revoked_runtime.store.cursor()
        revoked_launcher = RecordingLauncher(revoked_case["db_path"], SILENT_SCRIPT)
        worker = self.worker(
            revoked_runtime,
            revoked_launcher,
            binding_id=revoked_binding["binding_id"],
            writer_id=revoked_case["writer_id"],
            recovery_db=revoked_case["db_path"],
            version_probe=refusing_probe,
        )
        with self.assertRaises(RegistrationBlocked) as revoked:
            worker.run(
                task_id="work",
                attempt_id=revoked_attempt["attempt_id"],
                prompt="revoked entry",
            )
        self.assertEqual(revoked.exception.reason, "dispatch_revoked")
        self.assertEqual(revoked_launcher.calls, [])
        self.assertEqual(revoked_runtime.store.cursor(), revoked_cursor)

        late_case = self.fresh_case(task_ids=("work",))
        late_runtime = late_case["runtime"]
        late_launcher = RecordingLauncher(late_case["db_path"], SILENT_SCRIPT)

        def revoking_probe(_binary: str) -> str:
            revoke_dispatch_authority(
                late_runtime,
                attempt_id=late_case["attempt"]["attempt_id"],
                reason="revoked during probe",
            )
            return "codex-cli 0.179.0"

        worker = self.worker(
            late_runtime,
            late_launcher,
            binding_id=late_case["binding"]["binding_id"],
            writer_id=late_case["writer_id"],
            recovery_db=late_case["db_path"],
            version_probe=revoking_probe,
        )
        late_result = worker.run(
            task_id="work",
            attempt_id=late_case["attempt"]["attempt_id"],
            prompt="revoked before prelaunch",
        )
        self.assertEqual(late_result["status"], "prelaunch_failed")
        self.assertEqual(late_result["phase"], "authority_recheck_failed")
        self.assertFalse(late_result["spawned"])
        self.assertEqual(late_launcher.calls, [])
        self.assertEqual(
            late_result["authority_error"]["reason"], "dispatch_revoked"
        )
        self.assertEqual(
            late_runtime.get("side_effect_exposures", late_result["exposure_id"])[
                "status"
            ],
            "pre_registered",
        )
        self.assertEqual(desktop_entry_status(late_runtime)["status"], "closed")


if __name__ == "__main__":
    unittest.main()
