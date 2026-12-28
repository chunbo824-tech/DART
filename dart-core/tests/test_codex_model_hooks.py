"""Focused P3 tests for Codex 0.179.0 model-request and tool Hook metadata.

Only local synthetic payloads, a temporary SQLite runtime and in-process fakes
are used.  No model, Codex CLI, network or external side effect is touched.
"""

from __future__ import annotations

import copy
import json
import tempfile
import unittest
from pathlib import Path

from dart_core.codex_events import ingest_observation, normalize_hook
from dart_core.runtime import LocalRuntime
from dart_core.store import ALLOWED_TABLES


PROJECT_ID = "codex-model-hook-tests"
HOSTILE = "SECRET_MODEL_RAW_MARKER"


class FakeVerifier:
    rule_set_version = "1"
    verifier_version = "1"

    def verify(self, *args, **kwargs):
        return False


def make_plan() -> dict:
    return {
        "schema_version": "1.0.0",
        "project_id": PROJECT_ID,
        "plan_version": 1,
        "project": {
            "name": "Codex model Hook normalization tests",
            "goal": "Exercise sanitized model-request Hook ledger metadata.",
            "constraints": ["No model, network or real external side effects."],
        },
        "tasks": [
            {
                "id": "work",
                "title": "Produce result",
                "type": "script",
                "worker": "fake-worker",
                "depends_on": [],
                "inputs": [],
                "outputs": ["out/result.txt"],
                "acceptance": [
                    {
                        "id": "exists",
                        "type": "file_exists",
                        "path": "out/result.txt",
                    }
                ],
                "timeout_seconds": 30,
                "max_attempts": 3,
            }
        ],
    }


class ModelHookTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.runtimes: list[LocalRuntime] = []

    def tearDown(self) -> None:
        for runtime in reversed(self.runtimes):
            runtime.close()

    def open_runtime(self) -> LocalRuntime:
        runtime = LocalRuntime(
            self.root / "runtime.sqlite3",
            self.workspace,
            clock=lambda: 1000.0,
            trusted_verifier=FakeVerifier(),
        )
        self.runtimes.append(runtime)
        return runtime

    # ------------------------------------------------------------------
    # Native normalization allowlists
    # ------------------------------------------------------------------
    def test_pre_model_request_metadata_and_privacy(self) -> None:
        raw = {
            "hook_event_name": "PreModelRequest",
            "session_id": "sess-1",
            "turn_id": "turn-1",
            "thread_id": "thr-1",
            "request_id": "req-1",
            "attempt_number": 2,
            "kind": "foreground_compaction",
            # Native/raw fields that must never be copied into the observation.
            "cwd": f"C:\\work\\{HOSTILE}",
            "model": f"{HOSTILE}-model",
            "transcript_path": f"{HOSTILE}.jsonl",
            "prompt": HOSTILE,
            "error": HOSTILE,
            "tool_input": {"cmd": HOSTILE},
            "tool_response": HOSTILE,
            "response_id": f"{HOSTILE}-response",
            "task_id": "forged-task",
            "attempt_id": "forged-attempt",
            "project_id": "forged-project",
            "run_id": "forged-run",
            "extra": HOSTILE,
        }
        expected = {
            "kind": "PreModelRequest",
            "session_id": "sess-1",
            "turn_id": "turn-1",
            "request_id": "req-1",
            "thread_id": "thr-1",
            "attempt_number": 2,
            "sampling_kind": "foreground_compaction",
        }
        observation = normalize_hook(raw)
        self.assertEqual(observation, expected)
        self.assertNotIn(HOSTILE, json.dumps(observation))

        # The spool validator rebuilds a native payload from the sanitized event;
        # sampling_kind is accepted as the canonical alias in that round-trip.
        native_from_sanitized = {"hook_event_name": observation["kind"]}
        native_from_sanitized.update(
            {key: value for key, value in observation.items() if key != "kind"}
        )
        self.assertEqual(normalize_hook(native_from_sanitized), observation)

        for sampling_kind in (
            "sampling",
            "foreground_compaction",
            "background_compaction",
        ):
            with self.subTest(sampling_kind=sampling_kind):
                self.assertEqual(
                    normalize_hook(
                        {
                            "hook_event_name": "PreModelRequest",
                            "kind": sampling_kind,
                        }
                    ),
                    {
                        "kind": "PreModelRequest",
                        "sampling_kind": sampling_kind,
                    },
                )

        self.assertEqual(
            normalize_hook(
                {
                    "hook_event_name": "PreModelRequest",
                    "request_id": "bad request",
                    "thread_id": "t" * 129,
                    "attempt_number": True,
                    "kind": "future_sampling",
                    "status": "completed",
                    "token_usage": {"input_tokens": 1},
                }
            ),
            {"kind": "PreModelRequest"},
        )
        for bad_attempt in (-1, 2**32, 1.0, "1", False, None, [1]):
            with self.subTest(bad_attempt=bad_attempt):
                observation = normalize_hook(
                    {
                        "hook_event_name": "PreModelRequest",
                        "attempt_number": bad_attempt,
                    }
                )
                self.assertEqual(observation, {"kind": "PreModelRequest"})
        self.assertEqual(
            normalize_hook(
                {"hook_event_name": "PreModelRequest", "attempt_number": 0}
            ),
            {"kind": "PreModelRequest", "attempt_number": 0},
        )
        self.assertEqual(
            normalize_hook(
                {
                    "hook_event_name": "PreModelRequest",
                    "attempt_number": 2**32 - 1,
                }
            ),
            {"kind": "PreModelRequest", "attempt_number": 2**32 - 1},
        )

    def test_post_model_request_status_and_token_usage(self) -> None:
        token_usage = {
            "input_tokens": 120,
            "cached_input_tokens": 40,
            "cache_write_input_tokens": 8,
            "output_tokens": 30,
            "reasoning_output_tokens": 12,
            "total_tokens": 150,
            "secret_tokens": 999,
        }
        raw = {
            "hook_event_name": "PostModelRequest",
            "session_id": "sess-1",
            "turn_id": "turn-1",
            "thread_id": "thr-1",
            "request_id": "req-1",
            "attempt_number": 1,
            "kind": "background_compaction",
            "status": "completed",
            "token_usage": token_usage,
            "response_id": f"{HOSTILE}-response",
            "error": HOSTILE,
            "prompt": HOSTILE,
            "tool_input": {"cmd": HOSTILE},
            "tool_response": HOSTILE,
            "model": HOSTILE,
            "cwd": HOSTILE,
            "transcript_path": HOSTILE,
            "extra": HOSTILE,
        }
        expected_usage = {
            key: token_usage[key]
            for key in (
                "input_tokens",
                "cached_input_tokens",
                "output_tokens",
                "reasoning_output_tokens",
                "total_tokens",
                "cache_write_input_tokens",
            )
        }
        expected = {
            "kind": "PostModelRequest",
            "session_id": "sess-1",
            "turn_id": "turn-1",
            "request_id": "req-1",
            "thread_id": "thr-1",
            "attempt_number": 1,
            "sampling_kind": "background_compaction",
            "status": "completed",
            "token_usage": expected_usage,
        }
        observation = normalize_hook(raw)
        self.assertEqual(observation, expected)
        self.assertNotIn(HOSTILE, json.dumps(observation))

        for status in ("completed", "failed", "cancelled"):
            with self.subTest(status=status):
                self.assertEqual(
                    normalize_hook(
                        {"hook_event_name": "PostModelRequest", "status": status}
                    ),
                    {"kind": "PostModelRequest", "status": status},
                )
        for bad_status in (
            "canceled",
            "in_progress",
            "declined",
            "completed ",
            "CANCELLED",
            7,
            None,
        ):
            with self.subTest(bad_status=bad_status):
                self.assertEqual(
                    normalize_hook(
                        {"hook_event_name": "PostModelRequest", "status": bad_status}
                    ),
                    {"kind": "PostModelRequest"},
                )

        without_cache_write = {
            "input_tokens": 1,
            "cached_input_tokens": 0,
            "output_tokens": 2,
            "reasoning_output_tokens": 0,
            "total_tokens": 3,
        }
        observation = normalize_hook(
            {
                "hook_event_name": "PostModelRequest",
                "token_usage": without_cache_write,
            }
        )
        self.assertEqual(
            observation,
            {"kind": "PostModelRequest", "token_usage": without_cache_write},
        )
        self.assertNotIn("cache_write_input_tokens", observation["token_usage"])

        dirty_usage = {
            "input_tokens": 7,
            "cached_input_tokens": -1,
            "cache_write_input_tokens": 3,
            "output_tokens": True,
            "reasoning_output_tokens": "9",
            "total_tokens": 10**13,
            "secret_tokens": 1,
        }
        self.assertEqual(
            normalize_hook(
                {"hook_event_name": "PostModelRequest", "token_usage": dirty_usage}
            ),
            {
                "kind": "PostModelRequest",
                "token_usage": {"input_tokens": 7, "cache_write_input_tokens": 3},
            },
        )
        for bad_usage in (
            None,
            {},
            {"secret_tokens": 1},
            {"input_tokens": -1},
            {"input_tokens": True},
            {"cache_write_input_tokens": "0"},
            {"cache_write_input_tokens": 10**13},
            [1],
            "token_usage",
        ):
            with self.subTest(bad_usage=bad_usage):
                self.assertEqual(
                    normalize_hook(
                        {
                            "hook_event_name": "PostModelRequest",
                            "token_usage": bad_usage,
                        }
                    ),
                    {"kind": "PostModelRequest"},
                )

        # Status and token usage are PostModelRequest-only metadata.
        self.assertEqual(
            normalize_hook(
                {
                    "hook_event_name": "PreModelRequest",
                    "status": "completed",
                    "token_usage": {"input_tokens": 1},
                }
            ),
            {"kind": "PreModelRequest"},
        )

    def test_tool_hooks_tool_name_and_parent_semantics(self) -> None:
        valid_names = (
            "Bash",
            "apply_patch",
            "Edit",
            "Write",
            "Read",
            "update_plan",
            "spawn_agent",
            "mcp",
            "mcp__fs__read",
            "mcp__filesystem__read_file",
            "mcp__github__create_issue",
            "mcp__my-server__read.file",
        )
        for hook_kind in ("PreToolUse", "PostToolUse"):
            for tool_name in valid_names:
                with self.subTest(hook=hook_kind, tool_name=tool_name):
                    self.assertEqual(
                        normalize_hook(
                            {
                                "hook_event_name": hook_kind,
                                "session_id": "sess-1",
                                "tool_name": tool_name,
                            }
                        ),
                        {
                            "kind": hook_kind,
                            "session_id": "sess-1",
                            "tool_name": tool_name,
                        },
                    )
            for bad_name in (
                "SECRET_HOOK_MARKER",
                "bad tool",
                "Bash\n",
                "Bash;rm",
                "",
                "t" * 129,
                7,
                True,
                None,
                ["Bash"],
                {"name": "Bash"},
            ):
                with self.subTest(hook=hook_kind, bad_name=repr(bad_name)):
                    observation = normalize_hook(
                        {
                            "hook_event_name": hook_kind,
                            "session_id": "sess-1",
                            "tool_name": bad_name,
                        }
                    )
                    self.assertNotIn("tool_name", observation)

        observation = normalize_hook(
            {
                "hook_event_name": "PostToolUse",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "tool_use_id": "toolu-2",
                "agent_id": "agent-parent",
                "agent_type": "worker",
                "parent_tool_use_id": "toolu-parent",
                "tool_name": "apply_patch",
                "tool_input": {"patch": HOSTILE},
                "tool_response": HOSTILE,
            }
        )
        self.assertEqual(
            observation,
            {
                "kind": "PostToolUse",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "tool_use_id": "toolu-2",
                "agent_id": "agent-parent",
                "agent_type": "worker",
                "parent_tool_use_id": "toolu-parent",
                "tool_name": "apply_patch",
            },
        )
        self.assertNotIn(HOSTILE, json.dumps(observation))

        # No parent link is guessed or replaced when natively absent/invalid.
        orphan = normalize_hook(
            {
                "hook_event_name": "PreToolUse",
                "session_id": "sess-1",
                "tool_name": "Bash",
            }
        )
        self.assertEqual(
            orphan,
            {
                "kind": "PreToolUse",
                "session_id": "sess-1",
                "tool_name": "Bash",
            },
        )
        self.assertNotIn("parent_tool_use_id", orphan)
        self.assertNotIn("parent_agent_id", orphan)
        self.assertEqual(
            normalize_hook(
                {
                    "hook_event_name": "PostToolUse",
                    "session_id": "sess-1",
                    "tool_name": "Bash",
                    "parent_tool_use_id": f"bad\n{HOSTILE}",
                }
            ),
            {
                "kind": "PostToolUse",
                "session_id": "sess-1",
                "tool_name": "Bash",
            },
        )

        # tool_name is captured only from the two tool Hook kinds.
        for hook_kind in (
            "PreModelRequest",
            "PostModelRequest",
            "SessionStart",
            "Stop",
            "SubagentStart",
        ):
            with self.subTest(hook_kind=hook_kind):
                self.assertNotIn(
                    "tool_name",
                    normalize_hook(
                        {"hook_event_name": hook_kind, "tool_name": "Bash"}
                    ),
                )

    # ------------------------------------------------------------------
    # Strict sink ingestion
    # ------------------------------------------------------------------
    def test_model_and_tool_hooks_ingest_strictly_into_ledger(self) -> None:
        runtime = self.open_runtime()
        loaded = runtime.load_plan("plan-model-hooks", make_plan())
        self.assertIn("work", loaded["ready"])
        worker = runtime.start_worker("worker-1", "work")
        base = {
            "task_id": "work",
            "attempt_id": worker["attempt_id"],
            "candidate_generation": 1,
            "run_id": "run-1",
            "source": "codex-hook",
        }
        before_projections = {
            table: copy.deepcopy(runtime.items(table)) for table in ALLOWED_TABLES
        }

        events = [
            normalize_hook(
                {
                    "hook_event_name": "PreModelRequest",
                    "session_id": "sess-1",
                    "turn_id": "turn-1",
                    "thread_id": "thr-1",
                    "request_id": "req-pre",
                    "attempt_number": 1,
                    "kind": "sampling",
                    "cwd": f"C:\\work\\{HOSTILE}",
                    "model": HOSTILE,
                    "transcript_path": HOSTILE,
                    "prompt": HOSTILE,
                    "error": HOSTILE,
                    "task_id": "forged-task",
                    "attempt_id": "forged-attempt",
                    "project_id": "forged-project",
                    "run_id": "forged-run",
                }
            ),
            normalize_hook(
                {
                    "hook_event_name": "PostModelRequest",
                    "session_id": "sess-1",
                    "turn_id": "turn-1",
                    "thread_id": "thr-1",
                    "request_id": "req-post",
                    "attempt_number": 2,
                    "kind": "background_compaction",
                    "status": "completed",
                    "token_usage": {
                        "input_tokens": 10,
                        "cached_input_tokens": 4,
                        "cache_write_input_tokens": 1,
                        "output_tokens": 3,
                        "reasoning_output_tokens": 1,
                        "total_tokens": 13,
                    },
                    "response_id": "RESPONSE_RAW",
                    "error": HOSTILE,
                    "prompt": HOSTILE,
                    "tool_input": {"cmd": HOSTILE},
                    "tool_response": HOSTILE,
                    "model": HOSTILE,
                    "task_id": "forged-task",
                    "attempt_id": "forged-attempt",
                    "project_id": "forged-project",
                    "run_id": "forged-run",
                }
            ),
            normalize_hook(
                {
                    "hook_event_name": "PreToolUse",
                    "session_id": "sess-1",
                    "turn_id": "turn-1",
                    "tool_use_id": "toolu-2",
                    "parent_tool_use_id": "toolu-parent",
                    "tool_name": "mcp__fs__read",
                    "tool_input": {"path": HOSTILE},
                    "prompt": HOSTILE,
                }
            ),
        ]
        self.assertTrue(all(event is not None for event in events))
        self.assertEqual(
            [event["kind"] for event in events],
            ["PreModelRequest", "PostModelRequest", "PreToolUse"],
        )
        for index, event in enumerate(events):
            with self.subTest(index=index, hook=event["kind"]):
                receipt = ingest_observation(
                    runtime,
                    **base,
                    observation_id=f"hook-{index}",
                    event=event,
                )
                self.assertEqual(receipt["accepted"], True)
                self.assertEqual(receipt["kind"], event["kind"])
                self.assertEqual(receipt["type"], f"codex.{event['kind']}")
                self.assertEqual(receipt["source"], "codex-hook")
                record = runtime.store.events()[-1]
                self.assertEqual(record["source"], "codex-hook")
                self.assertEqual(record["type"], f"codex.{event['kind']}")
                self.assertEqual(record["data"], event)
                self.assertEqual(record["changes"], [])
                self.assertEqual(
                    record["subject"],
                    {
                        "task_id": "work",
                        "attempt_id": worker["attempt_id"],
                        "candidate_generation": 1,
                        "project_id": PROJECT_ID,
                        "run_id": "run-1",
                        "observation_id": f"hook-{index}",
                        "source": "codex-hook",
                    },
                )

        serialized = json.dumps(runtime.store.events())
        self.assertNotIn(HOSTILE, serialized)
        self.assertNotIn("RESPONSE_RAW", serialized)
        for forged in (
            "forged-task",
            "forged-attempt",
            "forged-project",
            "forged-run",
        ):
            self.assertNotIn(forged, serialized)
        last_records = runtime.store.events()[-3:]
        self.assertEqual(
            last_records[0]["data"],
            {
                "kind": "PreModelRequest",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "request_id": "req-pre",
                "thread_id": "thr-1",
                "attempt_number": 1,
                "sampling_kind": "sampling",
            },
        )
        self.assertEqual(
            last_records[1]["data"],
            {
                "kind": "PostModelRequest",
                "session_id": "sess-1",
                "turn_id": "turn-1",
                "request_id": "req-post",
                "thread_id": "thr-1",
                "attempt_number": 2,
                "sampling_kind": "background_compaction",
                "status": "completed",
                "token_usage": {
                    "input_tokens": 10,
                    "cached_input_tokens": 4,
                    "cache_write_input_tokens": 1,
                    "output_tokens": 3,
                    "reasoning_output_tokens": 1,
                    "total_tokens": 13,
                },
            },
        )
        self.assertEqual(
            last_records[2]["data"]["tool_name"], "mcp__fs__read"
        )
        self.assertEqual(
            last_records[2]["data"]["parent_tool_use_id"], "toolu-parent"
        )
        self.assertEqual(
            {table: copy.deepcopy(runtime.items(table)) for table in ALLOWED_TABLES},
            before_projections,
        )

        cursor = runtime.store.cursor()
        events_before = runtime.store.events()
        bad_events = [
            {"kind": "PreModelRequest", "session_id": "sess-1", "prompt": HOSTILE},
            {"kind": "PostModelRequest", "session_id": "sess-1", "error": HOSTILE},
            {"kind": "PostModelRequest", "response_id": "RESPONSE_RAW"},
            {"kind": "PreModelRequest", "request_id": "bad request"},
            {"kind": "PreModelRequest", "thread_id": "t" * 129},
            {"kind": "PreModelRequest", "attempt_number": True},
            {"kind": "PreModelRequest", "attempt_number": -1},
            {"kind": "PreModelRequest", "attempt_number": 2**32},
            {"kind": "PreModelRequest", "attempt_number": "1"},
            {"kind": "PreModelRequest", "sampling_kind": "other"},
            {"kind": "PreModelRequest", "status": "completed"},
            {"kind": "PreModelRequest", "token_usage": {"input_tokens": 1}},
            {"kind": "PostModelRequest", "status": "canceled"},
            {"kind": "PostModelRequest", "status": "in_progress"},
            {
                "kind": "PostModelRequest",
                "token_usage": {"input_tokens": 1, "secret": 2},
            },
            {"kind": "PostModelRequest", "token_usage": {"input_tokens": -1}},
            {
                "kind": "PostModelRequest",
                "token_usage": {"cache_write_input_tokens": True},
            },
            {"kind": "PostModelRequest", "token_usage": {"input_tokens": "1"}},
            {"kind": "PostModelRequest", "token_usage": {"total_tokens": 10**13}},
            {"kind": "PostModelRequest", "token_usage": {}},
            {"kind": "PostModelRequest", "token_usage": None},
            {"kind": "SessionStart", "tool_name": "Bash"},
            {"kind": "PreModelRequest", "tool_name": "Bash"},
            {"kind": "PreToolUse", "tool_name": "SECRET_HOOK_MARKER"},
            {"kind": "PostToolUse", "tool_name": "bad tool"},
            {"kind": "PreToolUse", "tool_name": "t" * 129},
            {"kind": "PreToolUse", "status": "completed"},
            {"kind": "PreModelRequest", "task_id": "forged-task"},
            {"kind": "PostModelRequest", "response_id": "RESPONSE_RAW"},
        ]
        for index, bad in enumerate(bad_events):
            with self.subTest(bad_index=index, event=str(bad)[:80]):
                with self.assertRaises(ValueError):
                    ingest_observation(
                        runtime,
                        **base,
                        observation_id=f"smuggle-{index}",
                        event=bad,
                    )
        with self.assertRaises(ValueError):
            ingest_observation(
                runtime,
                **dict(base, source="codex-exec"),
                observation_id="wrong-source",
                event=events[1],
            )
        with self.assertRaises(ValueError):
            ingest_observation(
                runtime,
                **dict(base, candidate_generation=2),
                observation_id="wrong-generation",
                event=events[1],
            )
        self.assertEqual(runtime.store.cursor(), cursor)
        self.assertEqual(runtime.store.events(), events_before)

        # cache_write_input_tokens is optional at the strict sink as well.
        optional_usage = normalize_hook(
            {
                "hook_event_name": "PostModelRequest",
                "status": "failed",
                "token_usage": {"input_tokens": 1, "cache_write_input_tokens": 0},
            }
        )
        receipt = ingest_observation(
            runtime,
            **base,
            observation_id="hook-3",
            event=optional_usage,
        )
        self.assertEqual(receipt["type"], "codex.PostModelRequest")
        self.assertEqual(
            runtime.store.events()[-1]["data"],
            {
                "kind": "PostModelRequest",
                "status": "failed",
                "token_usage": {"input_tokens": 1, "cache_write_input_tokens": 0},
            },
        )
        self.assertNotIn(HOSTILE, json.dumps(runtime.store.events()))


if __name__ == "__main__":
    unittest.main()
