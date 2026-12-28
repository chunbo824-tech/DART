"""P3 tests for Codex native event normalization and the audited SQLite sink.

All workers, verifiers and clocks are local fakes.  No Codex CLI, model,
network, Hook configuration or external side effect is used here; the caller's
live controlled smoke is separate.
"""

from __future__ import annotations

import copy
import json
import tempfile
import unittest
from pathlib import Path

from dart_core.codex_events import (
    CODEX_SOURCES,
    ingest_observation,
    iter_exec_jsonl,
    iter_hook_spool,
    normalize_exec,
    normalize_hook,
    prelaunch_exposure,
    register_prelaunch_exposure,
)
from dart_core.runtime import LocalRuntime
from dart_core.store import ALLOWED_TABLES, IdempotencyConflict


PROJECT_ID = "codex-p3-tests"
ARTIFACT = {"path": "out/result.txt", "sha256": "a" * 64}


def make_plan() -> dict:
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
            "timeout_seconds": 30,
            "max_attempts": 3,
        }

    return {
        "schema_version": "1.0.0",
        "project_id": PROJECT_ID,
        "plan_version": 1,
        "project": {
            "name": "Codex event adapter tests",
            "goal": "Exercise sanitized Codex observation ingestion locally.",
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

    def verify(self, task, candidate, evidence, attempt, origin_attempt, artifacts=None):
        self.calls.append({"task_id": task["id"], "attempt_id": attempt["id"]})
        return bool(
            evidence.get("verifier_ok") is True
            and artifacts
            and attempt.get("kind") == "verifier"
            and origin_attempt is not None
            and origin_attempt.get("kind") == "worker"
            and attempt.get("id") != origin_attempt.get("id")
        )


def projections(runtime: LocalRuntime) -> dict:
    return {table: copy.deepcopy(runtime.items(table)) for table in ALLOWED_TABLES}


class CodexEventTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.db_path = self.root / "runtime.sqlite3"
        self.clock = FakeClock()
        self.verifier = FakeVerifier()
        self.runtimes: list[LocalRuntime] = []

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

    def load(self, runtime: LocalRuntime) -> LocalRuntime:
        result = runtime.load_plan("plan-load", make_plan())
        self.assertIn("work", result["ready"])
        self.assertIn("other", result["ready"])
        return runtime

    # ------------------------------------------------------------------
    # Normalization and privacy allowlist
    # ------------------------------------------------------------------
    def test_normalize_exec_metadata_and_ignore_unknown(self) -> None:
        self.assertEqual(
            normalize_exec({"type": "thread.started", "thread_id": "thr-1"}),
            {"kind": "thread.started", "thread_id": "thr-1"},
        )
        self.assertEqual(normalize_exec({"type": "turn.started"}), {"kind": "turn.started"})
        usage = {
            "input_tokens": 12,
            "cached_input_tokens": 3,
            "output_tokens": 5,
            "reasoning_output_tokens": 2,
            "total_tokens": 22,
        }
        self.assertEqual(
            normalize_exec({"type": "turn.completed", "usage": usage}),
            {"kind": "turn.completed", "usage": usage},
        )
        partial = {
            "input_tokens": 7,
            "cached_input_tokens": -1,
            "output_tokens": True,
            "reasoning_output_tokens": "9",
            "total_tokens": 10**13,
            "secret_tokens": 1,
        }
        self.assertEqual(
            normalize_exec({"type": "turn.completed", "usage": partial}),
            {"kind": "turn.completed", "usage": {"input_tokens": 7}},
        )
        self.assertEqual(
            normalize_exec({"type": "turn.completed"}), {"kind": "turn.completed"}
        )
        self.assertEqual(
            normalize_exec(
                {"type": "turn.failed", "error": {"message": "RAW_ERROR_MARKER"}}
            ),
            {"kind": "turn.failed"},
        )
        self.assertEqual(
            normalize_exec({"type": "error", "message": "RAW_ERROR_MARKER"}),
            {"kind": "error"},
        )
        for payload in (
            None,
            "thread.started",
            [],
            {},
            {"type": 1},
            {"type": "future.event", "text": "RAW_ERROR_MARKER"},
            {"type": "THREAD.STARTED", "thread_id": "thr-1"},
            {"type": "thread.started"},
            {"type": "thread.started", "thread_id": "bad id"},
            {"type": "thread.started", "thread_id": "t" * 129},
            {"type": "thread.started", "thread_id": "thr\n1"},
            {"type": "thread.started", "thread_id": 7},
        ):
            self.assertIsNone(normalize_exec(payload))
        self.assertNotIn(
            "RAW_ERROR_MARKER",
            json.dumps(
                normalize_exec({"type": "error", "message": "RAW_ERROR_MARKER"})
            ),
        )

    def test_normalize_exec_item_events_drop_raw_content(self) -> None:
        hostile = "SECRET_RAW_MARKER"
        item = {
            "id": "item_1",
            "type": "command_execution",
            "status": "in_progress",
            "command": f"curl -H 'Authorization: Bearer {hostile}'",
            "aggregated_output": hostile,
            "output": hostile,
            "text": hostile,
            "reasoning": hostile,
            "error": {"message": hostile},
        }
        for native_kind in ("item.started", "item.updated", "item.completed"):
            payload = {
                "type": native_kind,
                "item": dict(item),
                "task_id": "forged-task",
                "attempt_id": "att_forged",
                "project_id": "forged-project",
                "run_id": "forged-run",
                "secret": hostile,
            }
            observation = normalize_exec(payload)
            self.assertEqual(
                observation,
                {
                    "kind": native_kind,
                    "item_id": "item_1",
                    "item_type": "command_execution",
                    "status": "in_progress",
                },
            )
            self.assertNotIn(hostile, json.dumps(observation))

        self.assertEqual(
            normalize_exec(
                {
                    "type": "item.completed",
                    "item": {
                        "id": "item_2",
                        "type": "command_execution",
                        "status": "completed",
                        "exit_code": 0,
                        "command": hostile,
                        "aggregated_output": hostile,
                    },
                }
            ),
            {
                "kind": "item.completed",
                "item_id": "item_2",
                "item_type": "command_execution",
                "status": "completed",
                "exit_code": 0,
            },
        )
        self.assertEqual(
            normalize_exec(
                {
                    "type": "item.completed",
                    "item": {
                        "id": "item_3",
                        "type": "agent_message",
                        "text": hostile,
                        "status": "completed",
                    },
                }
            ),
            {
                "kind": "item.completed",
                "item_id": "item_3",
                "item_type": "agent_message",
                "status": "completed",
            },
        )
        self.assertEqual(
            normalize_exec(
                {
                    "type": "item.completed",
                    "item": {
                        "id": "item_4",
                        "type": "mcp_tool_call",
                        "status": "unexpected-status",
                        "exit_code": True,
                        "result": hostile,
                        "error": {"message": hostile},
                    },
                }
            ),
            {"kind": "item.completed", "item_id": "item_4", "item_type": "mcp_tool_call"},
        )
        dirty = normalize_exec(
            {
                "type": "item.completed",
                "item": {
                    "id": f"bad\n{hostile}",
                    "type": f"Bad Type {hostile}",
                    "status": hostile,
                    "exit_code": 2**40,
                },
            }
        )
        self.assertEqual(dirty, {"kind": "item.completed"})
        self.assertNotIn(hostile, json.dumps(dirty))
        self.assertEqual(
            normalize_exec(
                {
                    "type": "item.completed",
                    "item": {
                        "id": "item_5",
                        "type": "error",
                        "exit_code": -1,
                        "message": hostile,
                    },
                }
            ),
            {"kind": "item.completed", "item_id": "item_5", "item_type": "error", "exit_code": -1},
        )
        self.assertIsNone(normalize_exec({"type": "item.completed"}))
        self.assertIsNone(
            normalize_exec({"type": "item.completed", "item": f"raw text {hostile}"})
        )

    def test_normalize_hook_metadata_and_native_relations(self) -> None:
        hostile = "SECRET_HOOK_MARKER"
        payload = {
            "hook_event_name": "SubagentStart",
            "session_id": "sess-1",
            "turn_id": "turn-1",
            "tool_use_id": "toolu-1",
            "agent_id": "agent-child",
            "agent_type": "explorer",
            "parent_tool_use_id": "toolu-parent",
            "parent_agent_id": "agent-parent",
            "prompt": hostile,
            "transcript_path": hostile,
            "cwd": hostile,
            "tool_input": {"command": hostile},
            "tool_response": hostile,
            "last_assistant_message": hostile,
            "message": hostile,
            "task_id": "forged-task",
            "attempt_id": "forged-attempt",
            "project_id": "forged-project",
            "run_id": "forged-run",
        }
        observation = normalize_hook(payload)
        self.assertEqual(
            observation,
            {
                "kind": "SubagentStart",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "tool_use_id": "toolu-1",
                "agent_id": "agent-child",
                "agent_type": "explorer",
                "parent_tool_use_id": "toolu-parent",
                "parent_agent_id": "agent-parent",
            },
        )
        self.assertNotIn(hostile, json.dumps(observation))

        # Without native parent fields no parent is guessed.
        orphan = normalize_hook(
            {
                "hook_event_name": "SubagentStop",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "agent_id": "agent-child",
                "agent_type": "explorer",
            }
        )
        self.assertEqual(
            orphan,
            {
                "kind": "SubagentStop",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "agent_id": "agent-child",
                "agent_type": "explorer",
            },
        )
        self.assertNotIn("parent_tool_use_id", orphan)
        self.assertNotIn("parent_agent_id", orphan)

        # A hostile relation is dropped, never replaced by a guessed parent.
        bad_parent = normalize_hook(
            {
                "hook_event_name": "SubagentStart",
                "session_id": "sess-1",
                "agent_id": "agent-child",
                "parent_agent_id": f"bad\n{hostile}",
                "parent_tool_use_id": "t" * 129,
            }
        )
        self.assertEqual(
            bad_parent,
            {"kind": "SubagentStart", "session_id": "sess-1", "agent_id": "agent-child"},
        )

        self.assertEqual(
            normalize_hook(
                {
                    "hook_event_name": "PreToolUse",
                    "session_id": "sess-1",
                    "turn_id": "turn-1",
                    "tool_use_id": "toolu-2",
                    "parent_tool_use_id": "toolu-parent",
                    "agent_id": "agent-parent",
                    "agent_type": "worker",
                    "tool_name": hostile,
                    "tool_input": {"cmd": hostile},
                }
            ),
            {
                "kind": "PreToolUse",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "tool_use_id": "toolu-2",
                "agent_id": "agent-parent",
                "agent_type": "worker",
                "parent_tool_use_id": "toolu-parent",
            },
        )
        self.assertEqual(
            normalize_hook(
                {
                    "hook_event_name": "PostToolUse",
                    "session_id": "sess-1",
                    "turn_id": "turn-1",
                    "tool_use_id": "toolu-2",
                    "tool_response": {"output": hostile},
                    "tool_name": hostile,
                }
            ),
            {
                "kind": "PostToolUse",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "tool_use_id": "toolu-2",
            },
        )
        self.assertEqual(
            normalize_hook(
                {
                    "hook_event_name": "UserPromptSubmit",
                    "session_id": "sess-1",
                    "turn_id": "turn-1",
                    "prompt": hostile,
                }
            ),
            {"kind": "UserPromptSubmit", "session_id": "sess-1", "turn_id": "turn-1"},
        )
        self.assertEqual(
            normalize_hook(
                {
                    "hook_event_name": "Stop",
                    "session_id": "sess-1",
                    "turn_id": "turn-1",
                    "last_assistant_message": hostile,
                }
            ),
            {"kind": "Stop", "session_id": "sess-1", "turn_id": "turn-1"},
        )
        for bad in (
            None,
            "PreToolUse",
            [],
            {},
            {"hook_event_name": "FutureHook", "session_id": "sess-1"},
            {"hook_event_name": "pretooluse", "session_id": "sess-1"},
            {"hook_event_name": 7},
            {"type": "PreToolUse", "session_id": "sess-1"},
        ):
            self.assertIsNone(normalize_hook(bad))
        self.assertEqual(
            normalize_hook(
                {
                    "hook_event_name": "SessionStart",
                    "session_id": f"bad {hostile}",
                    "turn_id": "t" * 129,
                    "agent_type": hostile + " has spaces",
                }
            ),
            {"kind": "SessionStart"},
        )

    def test_jsonl_and_hook_spool_readers_skip_malformed_and_unknown(self) -> None:
        hostile = "SECRET_SPOOL_MARKER"
        lines = [
            json.dumps({"type": "thread.started", "thread_id": "thr-1"}),
            "",
            f"not json {hostile}",
            json.dumps({"type": "turn.started", "secret": hostile}),
            json.dumps({"type": "future.event", "secret": hostile}),
            json.dumps(
                {
                    "type": "item.completed",
                    "item": {
                        "id": "item_1",
                        "type": "command_execution",
                        "command": hostile,
                        "status": "completed",
                        "exit_code": 0,
                    },
                }
            ),
            {"not": "a line"},
        ]
        observations = list(iter_exec_jsonl(lines))
        self.assertEqual(
            [item["kind"] for item in observations],
            ["thread.started", "turn.started", "item.completed"],
        )
        self.assertEqual(
            observations[2],
            {
                "kind": "item.completed",
                "item_id": "item_1",
                "item_type": "command_execution",
                "status": "completed",
                "exit_code": 0,
            },
        )
        self.assertNotIn(hostile, json.dumps(observations))
        with self.assertRaises(TypeError):
            list(iter_exec_jsonl("single string is not a line iterable"))

        spool = self.root / "hooks.jsonl"
        spool.write_text(
            "\n".join(
                [
                    json.dumps(
                        {
                            "hook_event_name": "SubagentStart",
                            "session_id": "sess-1",
                            "agent_id": "agent-child",
                            "parent_agent_id": "agent-parent",
                            "prompt": hostile,
                        }
                    ),
                    f"broken line {hostile}",
                    json.dumps(
                        {"hook_event_name": "UnknownHook", "session_id": "sess-1"}
                    ),
                    json.dumps(
                        {
                            "hook_event_name": "PostToolUse",
                            "session_id": "sess-1",
                            "tool_use_id": "toolu-1",
                            "tool_response": hostile,
                        }
                    ),
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        hook_observations = list(iter_hook_spool(spool))
        self.assertEqual(
            [item["kind"] for item in hook_observations],
            ["SubagentStart", "PostToolUse"],
        )
        self.assertEqual(hook_observations[0]["parent_agent_id"], "agent-parent")
        self.assertNotIn(hostile, json.dumps(hook_observations))

    # ------------------------------------------------------------------
    # Audited ingestion, receipts and projection immutability
    # ------------------------------------------------------------------
    def test_ingest_persists_sanitized_audit_event_without_task_advance(self) -> None:
        runtime = self.load(self.open_runtime())
        worker = runtime.start_worker("worker-1", "work")
        before_projections = projections(runtime)
        before_events = runtime.store.events()
        event = normalize_exec({"type": "thread.started", "thread_id": "thr-1"})
        self.assertIsNotNone(event)
        result = ingest_observation(
            runtime,
            task_id="work",
            attempt_id=worker["attempt_id"],
            candidate_generation=1,
            run_id="run-1",
            source="codex-exec",
            observation_id="obs-1",
            event=event,
        )
        self.assertEqual(
            result,
            {
                "accepted": True,
                "kind": "thread.started",
                "type": "codex.thread.started",
                "source": "codex-exec",
                "task_id": "work",
                "project_id": PROJECT_ID,
                "attempt_id": worker["attempt_id"],
                "candidate_generation": 1,
                "run_id": "run-1",
                "observation_id": "obs-1",
                "changes": 0,
            },
        )
        events = runtime.store.events()
        self.assertEqual(len(events), len(before_events) + 1)
        record = events[-1]
        self.assertEqual(record["source"], "codex-exec")
        self.assertEqual(record["type"], "codex.thread.started")
        self.assertEqual(
            record["subject"],
            {
                "task_id": "work",
                "attempt_id": worker["attempt_id"],
                "candidate_generation": 1,
                "project_id": PROJECT_ID,
                "run_id": "run-1",
                "observation_id": "obs-1",
                "source": "codex-exec",
            },
        )
        self.assertEqual(record["data"], {"kind": "thread.started", "thread_id": "thr-1"})
        self.assertEqual(record["changes"], [])
        self.assertIsInstance(record["recorded_at"], str)
        self.assertTrue(record["recorded_at"])
        self.assertNotIn("recorded_at", record["data"])
        self.assertEqual(record["seq"], len(events))
        self.assertEqual(len(record["prev_digest"]), 64)
        self.assertEqual(len(record["digest"]), 64)
        self.assertEqual(projections(runtime), before_projections)
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "running")
        self.assertEqual(task["candidate_generation"], 1)
        self.assertEqual(task["candidate_attempt_id"], worker["attempt_id"])
        self.assertIsNone(task["completion_verification_id"])
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"], "started"
        )
        self.assertEqual(self.verifier.calls, [])

        hook_event = normalize_hook(
            {
                "hook_event_name": "SubagentStart",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "agent_id": "agent-child",
                "agent_type": "explorer",
                "parent_agent_id": "agent-parent",
                "parent_tool_use_id": "toolu-parent",
                "prompt": "SECRET_PROMPT",
            }
        )
        self.assertIsNotNone(hook_event)
        hook_result = ingest_observation(
            runtime,
            task_id="work",
            attempt_id=worker["attempt_id"],
            candidate_generation=1,
            run_id="run-1",
            source="codex-hook",
            observation_id="obs-2",
            event=hook_event,
        )
        self.assertEqual(hook_result["type"], "codex.SubagentStart")
        self.assertEqual(hook_result["source"], "codex-hook")
        hook_record = runtime.store.events()[-1]
        self.assertEqual(hook_record["source"], "codex-hook")
        self.assertEqual(hook_record["type"], "codex.SubagentStart")
        self.assertEqual(hook_record["subject"]["project_id"], PROJECT_ID)
        self.assertEqual(hook_record["subject"]["source"], "codex-hook")
        self.assertEqual(hook_record["data"], hook_event)
        self.assertEqual(hook_record["changes"], [])
        self.assertNotIn("SECRET_PROMPT", json.dumps(runtime.store.events()))
        self.assertEqual(projections(runtime), before_projections)

    def test_ingest_rejects_smuggled_or_invalid_envelopes(self) -> None:
        runtime = self.load(self.open_runtime())
        worker = runtime.start_worker("worker-1", "work")
        cursor = runtime.store.cursor()
        events_before = runtime.store.events()
        base = {
            "task_id": "work",
            "attempt_id": worker["attempt_id"],
            "candidate_generation": 1,
            "run_id": "run-x",
            "source": "codex-exec",
            "observation_id": "obs-x",
        }
        hostile = "SECRET_SMUGGLE"
        raw_payload = {
            "type": "item.completed",
            "item": {
                "id": "item_1",
                "type": "command_execution",
                "status": "completed",
                "exit_code": 0,
                "command": hostile,
                "aggregated_output": hostile,
            },
        }
        bad_events = [
            None,
            hostile,
            [hostile],
            {},
            raw_payload,
            {"kind": "item.completed", "item": {"id": "item_1", "type": "command_execution"}},
            {"kind": "item.completed", "item_id": "item_1", "command": hostile},
            {"kind": "item.completed", "item_id": "item_1", "aggregated_output": hostile},
            {"kind": "item.completed", "item_id": "item_1", "usage": {"input_tokens": 1}},
            {"kind": "thread.started", "thread_id": "thr-1", "message": hostile},
            {"kind": "thread.started"},
            {"kind": "thread.started", "thread_id": "bad thr"},
            {"kind": "thread.started", "thread_id": "t" * 129},
            {"kind": "turn.started", "turn_id": "turn-1"},
            {"kind": "turn.completed", "usage": {"input_tokens": "1"}},
            {"kind": "turn.completed", "usage": {"input_tokens": -1}},
            {"kind": "turn.completed", "usage": {"input_tokens": True}},
            {"kind": "turn.completed", "usage": {"secret_tokens": 1}},
            {"kind": "turn.completed", "usage": {}},
            {"kind": "item.completed", "item_id": "item_1", "status": hostile},
            {"kind": "item.completed", "item_id": "item_1", "item_type": "Command Execution"},
            {"kind": "item.completed", "item_id": "item_1", "exit_code": True},
            {"kind": "item.completed", "item_id": "item_1", "exit_code": 2**40},
            {"kind": "item.completed", "item_id": "item_1", "raw": hostile},
            {"kind": "SubagentStart", "session_id": "sess-1"},
            {"kind": "future.event"},
        ]
        for index, bad in enumerate(bad_events):
            with self.subTest(index=index):
                with self.assertRaises(ValueError):
                    ingest_observation(runtime, event=bad, **base)
        hook_base = dict(base, source="codex-hook")
        bad_hooks = [
            {"kind": "SubagentStart", "tool_input": hostile},
            {"kind": "SubagentStart", "prompt": hostile},
            {"kind": "SubagentStart", "session_id": "bad session"},
            {"kind": "SubagentStart", "agent_type": "contains spaces " + hostile},
            {"kind": "SubagentStart", "parent_agent_id": 17},
            {"kind": "PreToolUse", "item_id": "item_1"},
            {"kind": "item.completed", "item_id": "item_1"},
            {"kind": "pretooluse"},
        ]
        for index, bad in enumerate(bad_hooks):
            with self.subTest(hook_index=index):
                with self.assertRaises(ValueError):
                    ingest_observation(runtime, event=bad, **hook_base)
        self.assertEqual(runtime.store.cursor(), cursor)
        self.assertEqual(runtime.store.events(), events_before)
        self.assertNotIn(hostile, json.dumps(runtime.store.events()))

    def test_ingest_binding_requires_original_worker_attempt_and_generation(self) -> None:
        runtime = self.load(self.open_runtime())
        work = runtime.start_worker("worker-work", "work")
        other = runtime.start_worker("worker-other", "other")
        cursor = runtime.store.cursor()
        events_before = runtime.store.events()
        event = normalize_exec({"type": "turn.started"})
        valid = {
            "task_id": "work",
            "attempt_id": work["attempt_id"],
            "candidate_generation": 1,
            "run_id": "run-1",
            "source": "codex-exec",
            "observation_id": "obs-1",
            "event": event,
        }
        invalid_cases = [
            dict(valid, task_id="missing-task"),
            dict(valid, task_id="other"),
            dict(valid, attempt_id=other["attempt_id"]),
            dict(valid, attempt_id="att_missing"),
            dict(valid, attempt_id=work["attempt_id"] + "x"),
            dict(valid, candidate_generation=0),
            dict(valid, candidate_generation=2),
            dict(valid, candidate_generation=True),
            dict(valid, candidate_generation="1"),
            dict(valid, candidate_generation=1.0),
            dict(valid, source="CODEX-EXEC"),
            dict(valid, source="codex"),
            dict(valid, source="codex_exec"),
            dict(valid, source=""),
            dict(valid, source=None),
            dict(valid, run_id=""),
            dict(valid, run_id="run with space"),
            dict(valid, run_id="r" * 129),
            dict(valid, observation_id=""),
            dict(valid, observation_id="obs\n1"),
            dict(valid, observation_id="o" * 129),
            dict(valid, task_id=""),
            dict(valid, attempt_id=""),
        ]
        for index, kwargs in enumerate(invalid_cases):
            with self.subTest(index=index):
                with self.assertRaises(ValueError):
                    ingest_observation(runtime, **kwargs)
        self.assertEqual(runtime.store.cursor(), cursor)
        self.assertEqual(runtime.store.events(), events_before)

        accepted = ingest_observation(runtime, **valid)
        self.assertEqual(accepted["project_id"], PROJECT_ID)
        accepted_other = ingest_observation(
            runtime,
            **dict(
                valid,
                task_id="other",
                attempt_id=other["attempt_id"],
                observation_id="obs-other",
            ),
        )
        self.assertEqual(accepted_other["task_id"], "other")
        subjects = [record["subject"] for record in runtime.store.events()[-2:]]
        self.assertEqual(
            [subject["attempt_id"] for subject in subjects],
            [work["attempt_id"], other["attempt_id"]],
        )
        self.assertEqual(
            [subject["project_id"] for subject in subjects],
            [PROJECT_ID, PROJECT_ID],
        )

    def test_ingest_receipts_are_stable_across_rebuild_reopen_and_recover(self) -> None:
        runtime = self.load(self.open_runtime())
        worker = runtime.start_worker("worker-1", "work")
        other = runtime.start_worker("worker-other", "other")
        event = normalize_exec(
            {
                "type": "item.completed",
                "item": {
                    "id": "item_1",
                    "type": "command_execution",
                    "status": "completed",
                    "exit_code": 0,
                },
            }
        )
        kwargs = {
            "task_id": "work",
            "attempt_id": worker["attempt_id"],
            "candidate_generation": 1,
            "run_id": "run-r",
            "source": "codex-exec",
            "observation_id": "obs-1",
            "event": event,
        }
        first = ingest_observation(runtime, **kwargs)
        events_after_first = runtime.store.events()
        cursor_after_first = runtime.store.cursor()
        self.assertEqual(ingest_observation(runtime, **kwargs), first)
        self.assertEqual(runtime.store.events(), events_after_first)
        self.assertEqual(runtime.store.cursor(), cursor_after_first)

        changed = dict(event, exit_code=1)
        with self.assertRaises(IdempotencyConflict):
            ingest_observation(runtime, **dict(kwargs, event=changed))
        self.assertEqual(runtime.store.events(), events_after_first)
        with self.assertRaises(IdempotencyConflict):
            ingest_observation(
                runtime,
                task_id="other",
                attempt_id=other["attempt_id"],
                candidate_generation=1,
                run_id="run-r",
                source="codex-exec",
                observation_id="obs-1",
                event=event,
            )
        self.assertEqual(runtime.store.events(), events_after_first)

        hook_event = normalize_hook(
            {"hook_event_name": "Stop", "session_id": "sess-1", "turn_id": "turn-1"}
        )
        hook_kwargs = dict(kwargs, source="codex-hook", event=hook_event)
        hook_result = ingest_observation(runtime, **hook_kwargs)
        self.assertEqual(hook_result["type"], "codex.Stop")
        other_run = ingest_observation(runtime, **dict(kwargs, run_id="run-r2"))
        self.assertEqual(other_run["run_id"], "run-r2")
        events_after_variants = runtime.store.events()
        self.assertEqual(len(events_after_variants), len(events_after_first) + 2)

        runtime.store.rebuild()
        self.assertEqual(runtime.store.events(), events_after_variants)
        self.assertEqual(ingest_observation(runtime, **kwargs), first)
        self.assertEqual(runtime.store.events(), events_after_variants)
        with self.assertRaises(IdempotencyConflict):
            ingest_observation(runtime, **dict(kwargs, event=changed))
        self.assertEqual(runtime.store.events(), events_after_variants)

        runtime.close()
        reopened = self.open_runtime()
        events_after_reopen = reopened.store.events()
        accepted_while_closed = ingest_observation(
            reopened, **dict(kwargs, observation_id="obs-2")
        )
        self.assertEqual(accepted_while_closed["observation_id"], "obs-2")
        self.assertEqual(len(reopened.store.events()), len(events_after_reopen) + 1)
        self.assertEqual(ingest_observation(reopened, **kwargs), first)
        self.assertEqual(ingest_observation(reopened, **hook_kwargs), hook_result)
        self.assertEqual(len(reopened.store.events()), len(events_after_reopen) + 1)
        reopened.recover("recover-1")
        codex_events = [
            record
            for record in reopened.store.events()
            if record["type"].startswith("codex.")
        ]
        self.assertEqual(len(codex_events), 4)
        self.assertEqual(codex_events[0]["data"], event)
        self.assertEqual(codex_events[0]["source"], "codex-exec")
        self.assertEqual(ingest_observation(reopened, **kwargs), first)
        self.assertEqual(ingest_observation(reopened, **hook_kwargs), hook_result)
        self.assertEqual(
            len(
                [
                    record
                    for record in reopened.store.events()
                    if record["type"].startswith("codex.")
                ]
            ),
            4,
        )
        task = reopened.get("tasks", "work")
        self.assertEqual(task["status"], "running")
        self.assertEqual(task["candidate_generation"], 1)
        self.assertEqual(task["candidate_attempt_id"], worker["attempt_id"])

    def test_historical_observations_are_accepted_after_advance_and_completion(self) -> None:
        runtime = self.load(self.open_runtime())
        worker1 = runtime.start_worker("worker-1", "work")
        self.clock.advance(31.0)
        timed_out = runtime.timeout("timeout-1", worker1["attempt_id"])
        self.assertEqual(timed_out["outcome"], "retry_wait")
        self.assertEqual(timed_out["task_status"], "retry_wait")
        worker2 = runtime.start_worker("worker-2", "work")
        self.assertEqual(worker2["candidate_generation"], 2)
        self.assertNotEqual(worker2["attempt_id"], worker1["attempt_id"])
        self.assertEqual(runtime.get("tasks", "work")["candidate_generation"], 2)
        self.assertEqual(
            runtime.get("activity_attempts", worker1["attempt_id"])["status"],
            "timed_out",
        )

        before = projections(runtime)
        late_event = normalize_exec(
            {"type": "turn.completed", "usage": {"input_tokens": 11, "output_tokens": 4}}
        )
        late = ingest_observation(
            runtime,
            task_id="work",
            attempt_id=worker1["attempt_id"],
            candidate_generation=1,
            run_id="run-1",
            source="codex-exec",
            observation_id="late-1",
            event=late_event,
        )
        self.assertEqual(late["attempt_id"], worker1["attempt_id"])
        self.assertEqual(late["candidate_generation"], 1)
        self.assertEqual(late["project_id"], PROJECT_ID)
        self.assertEqual(projections(runtime), before)
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "running")
        self.assertEqual(task["candidate_generation"], 2)
        self.assertEqual(task["candidate_attempt_id"], worker2["attempt_id"])
        self.assertEqual(
            runtime.get("activity_attempts", worker1["attempt_id"])["status"],
            "timed_out",
        )

        for generation in (0, 2):
            with self.assertRaises(ValueError):
                ingest_observation(
                    runtime,
                    task_id="work",
                    attempt_id=worker1["attempt_id"],
                    candidate_generation=generation,
                    run_id="run-1",
                    source="codex-exec",
                    observation_id=f"bad-{generation}",
                    event=late_event,
                )
        with self.assertRaises(ValueError):
            ingest_observation(
                runtime,
                task_id="other",
                attempt_id=worker1["attempt_id"],
                candidate_generation=1,
                run_id="run-1",
                source="codex-exec",
                observation_id="bad-task",
                event=late_event,
            )

        current_event = normalize_hook(
            {
                "hook_event_name": "PreToolUse",
                "session_id": "sess-2",
                "turn_id": "turn-2",
                "tool_use_id": "toolu-2",
            }
        )
        current = ingest_observation(
            runtime,
            task_id="work",
            attempt_id=worker2["attempt_id"],
            candidate_generation=2,
            run_id="run-2",
            source="codex-hook",
            observation_id="cur-1",
            event=current_event,
        )
        self.assertEqual(current["candidate_generation"], 2)

        candidate = runtime.submit_candidate("candidate-2", worker2["attempt_id"], [ARTIFACT])
        self.assertEqual(candidate["task_status"], "verifying")
        verifier = runtime.start_verifier("verifier-2", "work")
        with self.assertRaises(ValueError):
            ingest_observation(
                runtime,
                task_id="work",
                attempt_id=verifier["attempt_id"],
                candidate_generation=2,
                run_id="run-2",
                source="codex-exec",
                observation_id="verifier-obs",
                event=late_event,
            )
        completed = runtime.complete(
            "complete-2", verifier["attempt_id"], {"verifier_ok": True}
        )
        self.assertEqual(completed["task_status"], "completed")
        completed_before = projections(runtime)
        after = ingest_observation(
            runtime,
            task_id="work",
            attempt_id=worker1["attempt_id"],
            candidate_generation=1,
            run_id="run-1",
            source="codex-exec",
            observation_id="late-2",
            event=normalize_exec(
                {"type": "turn.failed", "error": {"message": "SECRET_LATE"}}
            ),
        )
        self.assertEqual(after["candidate_generation"], 1)
        self.assertEqual(after["type"], "codex.turn.failed")
        self.assertEqual(projections(runtime), completed_before)
        self.assertEqual(runtime.get("tasks", "work")["status"], "completed")
        self.assertNotIn("SECRET_LATE", json.dumps(runtime.store.events()))

    def test_full_stream_never_completes_task_or_mutates_projections(self) -> None:
        runtime = self.load(self.open_runtime())
        worker = runtime.start_worker("worker-1", "work")
        before = projections(runtime)
        exec_payloads = [
            {"type": "thread.started", "thread_id": "thr-1"},
            {"type": "turn.started"},
            {
                "type": "item.started",
                "item": {
                    "id": "item_1",
                    "type": "command_execution",
                    "status": "in_progress",
                    "command": "RAW_COMMAND",
                    "aggregated_output": "",
                },
            },
            {
                "type": "item.updated",
                "item": {
                    "id": "item_1",
                    "type": "command_execution",
                    "status": "in_progress",
                    "aggregated_output": "RAW_OUTPUT",
                },
            },
            {
                "type": "item.completed",
                "item": {
                    "id": "item_1",
                    "type": "command_execution",
                    "status": "completed",
                    "exit_code": 0,
                    "aggregated_output": "RAW_OUTPUT",
                },
            },
            {
                "type": "item.completed",
                "item": {"id": "item_2", "type": "reasoning", "text": "RAW_REASONING"},
            },
            {
                "type": "item.completed",
                "item": {"id": "item_3", "type": "agent_message", "text": "RAW_MESSAGE"},
            },
            {
                "type": "turn.completed",
                "usage": {"input_tokens": 20, "cached_input_tokens": 5, "output_tokens": 8},
            },
            {"type": "turn.failed", "error": {"message": "RAW_ERROR"}},
            {"type": "error", "message": "RAW_ERROR"},
        ]
        hook_payloads = [
            {
                "hook_event_name": "SessionStart",
                "session_id": "sess-1",
                "cwd": "C:\\RAW_PATH_MARKER\\dir",
                "transcript_path": "RAW_TRANSCRIPT",
            },
            {
                "hook_event_name": "UserPromptSubmit",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "prompt": "RAW_PROMPT",
            },
            {
                "hook_event_name": "PreToolUse",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "tool_use_id": "toolu-1",
                "tool_input": {"command": "RAW_COMMAND"},
            },
            {
                "hook_event_name": "PostToolUse",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "tool_use_id": "toolu-1",
                "tool_response": "RAW_TOOL_OUTPUT",
            },
            {
                "hook_event_name": "SubagentStart",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "agent_id": "agent-child",
                "agent_type": "explorer",
                "parent_agent_id": "agent-parent",
                "prompt": "RAW_PROMPT",
            },
            {
                "hook_event_name": "SubagentStop",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "agent_id": "agent-child",
                "agent_type": "explorer",
                "parent_agent_id": "agent-parent",
                "last_assistant_message": "RAW_MESSAGE",
            },
            {
                "hook_event_name": "Stop",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "last_assistant_message": "RAW_MESSAGE",
            },
        ]
        for index, payload in enumerate(exec_payloads):
            observation = normalize_exec(payload)
            self.assertIsNotNone(observation)
            result = ingest_observation(
                runtime,
                task_id="work",
                attempt_id=worker["attempt_id"],
                candidate_generation=1,
                run_id="run-full",
                source="codex-exec",
                observation_id=f"exec-{index}",
                event=observation,
            )
            self.assertEqual(result["type"], f"codex.{observation['kind']}")
        for index, payload in enumerate(hook_payloads):
            observation = normalize_hook(payload)
            self.assertIsNotNone(observation)
            result = ingest_observation(
                runtime,
                task_id="work",
                attempt_id=worker["attempt_id"],
                candidate_generation=1,
                run_id="run-full",
                source="codex-hook",
                observation_id=f"hook-{index}",
                event=observation,
            )
            self.assertEqual(result["type"], f"codex.{observation['kind']}")
        records = runtime.store.events()
        codex_records = [record for record in records if record["type"].startswith("codex.")]
        self.assertEqual(len(codex_records), len(exec_payloads) + len(hook_payloads))
        self.assertEqual(projections(runtime), before)
        for record in codex_records:
            self.assertEqual(record["changes"], [])
            self.assertIn(record["source"], CODEX_SOURCES)
            self.assertIsInstance(record["recorded_at"], str)
            self.assertNotIn("recorded_at", record["data"])
        serialized = json.dumps(records)
        for marker in (
            "RAW_COMMAND",
            "RAW_OUTPUT",
            "RAW_PROMPT",
            "RAW_REASONING",
            "RAW_MESSAGE",
            "RAW_ERROR",
            "RAW_TRANSCRIPT",
            "RAW_TOOL_OUTPUT",
            "RAW_PATH_MARKER",
        ):
            self.assertNotIn(marker, serialized)
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "running")
        self.assertEqual(task["candidate_generation"], 1)
        self.assertEqual(task["candidate_attempt_id"], worker["attempt_id"])
        self.assertIsNone(task["completion_verification_id"])
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"], "started"
        )
        self.assertEqual(self.verifier.calls, [])
        self.assertEqual(CODEX_SOURCES, ("codex-exec", "codex-hook"))
        self.assertEqual(runtime.items("side_effect_exposures"), [])
        self.assertEqual(runtime.items("effects"), [])

    # ------------------------------------------------------------------
    # Prelaunch SideEffectExposure and zero-receipt recovery
    # ------------------------------------------------------------------
    def test_prelaunch_exposure_is_durable_and_zero_receipts_block_replay(self) -> None:
        runtime = self.load(self.open_runtime())
        worker = runtime.start_worker("worker-1", "work")
        exposure = register_prelaunch_exposure(
            runtime,
            task_id="work",
            attempt_id=worker["attempt_id"],
            candidate_generation=1,
            run_id="run-zero",
        )
        self.assertEqual(exposure["status"], "pre_registered")
        self.assertTrue(exposure["created"])
        self.assertTrue(exposure["allowed"])
        self.assertEqual(exposure["task_id"], "work")
        self.assertEqual(exposure["attempt_id"], worker["attempt_id"])
        self.assertEqual(exposure["candidate_generation"], 1)
        self.assertEqual(exposure["tool_name"], "codex")
        self.assertEqual(
            exposure["params"],
            {
                "run_id": "run-zero",
                "candidate_generation": 1,
                "project_id": PROJECT_ID,
            },
        )
        self.assertEqual(
            prelaunch_exposure(
                runtime,
                task_id="work",
                attempt_id=worker["attempt_id"],
                candidate_generation=1,
                run_id="run-zero",
            ),
            exposure,
        )
        exposures_snapshot = copy.deepcopy(runtime.items("side_effect_exposures"))
        self.assertEqual(len(exposures_snapshot), 1)
        self.assertEqual(runtime.items("effects"), [])
        self.assertEqual(
            sum(
                1
                for record in runtime.store.events()
                if record["type"] == "exposure.pre_registered"
            ),
            1,
        )
        with self.assertRaises(ValueError):
            runtime.start_worker("worker-extra", "work")

        # Zero Hook and zero CLI receipts: crash/restart with only the exposure.
        runtime.close()
        reopened = self.open_runtime()
        self.assertEqual(reopened.items("effects"), [])
        self.assertEqual(reopened.items("side_effect_exposures"), exposures_snapshot)
        report = reopened.recover("zero-recover")
        self.assertEqual(report["pending_effects"], [])
        self.assertEqual(report["pending_exposures"], [exposure["id"]])
        self.assertFalse(report["releasable"])
        persisted = reopened.get("side_effect_exposures", exposure["id"])
        self.assertEqual(persisted["status"], "pre_registered")
        self.assertEqual(persisted["params"]["run_id"], "run-zero")
        with self.assertRaises(ValueError):
            reopened.release_dispatch(
                "zero-release",
                recovery_key="zero-recover",
                authority="operator",
                evidence={
                    "kind": "operator_release",
                    "operator_id": "test-operator",
                    "recovery_key": "zero-recover",
                },
            )
        with self.assertRaises(ValueError):
            reopened.start_worker("worker-replay", "work")

        self.clock.advance(31.0)
        scan = reopened.run_due_timers("zero-scan")
        self.assertEqual(scan["fired"], [])
        self.assertEqual(
            reopened.get("timers", worker["timeout_timer_id"])["status"], "pending"
        )
        timed_out = reopened.timeout("zero-timeout", worker["attempt_id"])
        self.assertEqual(timed_out["outcome"], "reconciliation_required")
        task = reopened.get("tasks", "work")
        self.assertEqual(task["status"], "reconciliation_required")
        self.assertEqual(task["candidate_generation"], 1)
        self.assertIsNone(task["candidate_attempt_id"])
        self.assertIsNone(task["completion_verification_id"])
        with self.assertRaises(ValueError):
            reopened.start_worker("worker-replay-2", "work")
        worker_attempts = [
            row
            for row in reopened.items("activity_attempts")
            if row.get("task_id") == "work" and row.get("kind") == "worker"
        ]
        self.assertEqual(len(worker_attempts), 1)
        self.assertEqual(worker_attempts[0]["status"], "timed_out")
        self.assertEqual(
            reopened.get("side_effect_exposures", exposure["id"])["status"],
            "pre_registered",
        )
        self.assertEqual(reopened.items("effects"), [])
        self.assertEqual(self.verifier.calls, [])

    def test_prelaunch_exposure_validates_binding_and_deduplicates(self) -> None:
        runtime = self.load(self.open_runtime())
        work = runtime.start_worker("worker-work", "work")
        other = runtime.start_worker("worker-other", "other")
        cursor = runtime.store.cursor()
        invalid = [
            dict(task_id="missing", attempt_id=work["attempt_id"], candidate_generation=1, run_id="run-1"),
            dict(task_id="other", attempt_id=work["attempt_id"], candidate_generation=1, run_id="run-1"),
            dict(task_id="work", attempt_id=other["attempt_id"], candidate_generation=1, run_id="run-1"),
            dict(task_id="work", attempt_id="att_missing", candidate_generation=1, run_id="run-1"),
            dict(task_id="work", attempt_id=work["attempt_id"], candidate_generation=2, run_id="run-1"),
            dict(task_id="work", attempt_id=work["attempt_id"], candidate_generation=True, run_id="run-1"),
            dict(task_id="work", attempt_id=work["attempt_id"], candidate_generation=1, run_id="bad run"),
            dict(task_id="work", attempt_id=work["attempt_id"], candidate_generation=1, run_id="r" * 129),
            dict(task_id="work", attempt_id=work["attempt_id"], candidate_generation=1, run_id=""),
        ]
        for index, kwargs in enumerate(invalid):
            with self.subTest(index=index):
                with self.assertRaises(ValueError):
                    register_prelaunch_exposure(runtime, **kwargs)
        self.assertEqual(runtime.store.cursor(), cursor)
        self.assertEqual(runtime.items("side_effect_exposures"), [])

        first = register_prelaunch_exposure(
            runtime,
            task_id="work",
            attempt_id=work["attempt_id"],
            candidate_generation=1,
            run_id="run-a",
        )
        cursor_after = runtime.store.cursor()
        events_after = runtime.store.events()
        again = register_prelaunch_exposure(
            runtime,
            task_id="work",
            attempt_id=work["attempt_id"],
            candidate_generation=1,
            run_id="run-a",
        )
        self.assertEqual(again, first)
        self.assertEqual(runtime.store.cursor(), cursor_after)
        self.assertEqual(runtime.store.events(), events_after)
        # A new run for the same task is blocked while the first exposure is open.
        with self.assertRaises(ValueError):
            register_prelaunch_exposure(
                runtime,
                task_id="work",
                attempt_id=work["attempt_id"],
                candidate_generation=1,
                run_id="run-b",
            )
        other_exposure = register_prelaunch_exposure(
            runtime,
            task_id="other",
            attempt_id=other["attempt_id"],
            candidate_generation=1,
            run_id="run-c",
        )
        self.assertEqual(other_exposure["task_id"], "other")
        self.assertNotEqual(other_exposure["id"], first["id"])
        self.assertEqual(len(runtime.items("side_effect_exposures")), 2)


if __name__ == "__main__":
    unittest.main()
