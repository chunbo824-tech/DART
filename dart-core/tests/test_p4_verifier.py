"""Focused P4 deterministic acceptance and evidence-currentness tests.

Everything here runs locally through the public ``LocalRuntime`` API with a
controlled clock and temporary SQLite/workspace files.  Command tests launch
only small local Python probe scripts through an explicitly trusted policy;
there is no network, Codex, Temporal, or managed external side effect.
"""

from __future__ import annotations

import copy
import hashlib
import json
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

from dart_core.runtime import LocalRuntime
from dart_core.tasks import VerificationFailed
from dart_core.verifier import DeterministicVerifier, collect_artifacts


class FakeClock:
    def __init__(self, value: float = 1000.0) -> None:
        self.value = float(value)

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


class LegacyVerifier:
    """Minimal custom policy used to prove historical rows keep working."""

    rule_set_version = "1"
    verifier_version = "1"

    def verify(self, task, candidate, evidence, attempt):
        return bool(evidence.get("ok") is True and attempt.get("kind") == "verifier")


def make_task(
    task_id: str,
    acceptance: list[dict],
    *,
    depends_on: list[str] | None = None,
    inputs: list[str] | None = None,
    outputs: list[str] | None = None,
    title: str | None = None,
    description: str | None = None,
    max_attempts: int = 2,
    timeout_seconds: int = 30,
) -> dict:
    task = {
        "id": task_id,
        "title": title or f"Task {task_id}",
        "type": "script",
        "worker": "local-fake-worker",
        "depends_on": list(depends_on or []),
        "inputs": list(inputs or []),
        "outputs": list(outputs or []),
        "acceptance": acceptance,
        "timeout_seconds": timeout_seconds,
        "max_attempts": max_attempts,
    }
    if description is not None:
        task["description"] = description
    return task


def make_plan(
    tasks: list[dict],
    *,
    plan_version: int = 1,
    allowed_commands: dict | None = None,
    project_id: str = "p4-verifier",
) -> dict:
    plan = {
        "schema_version": "1.0.0",
        "project_id": project_id,
        "plan_version": plan_version,
        "project": {
            "name": "DART P4 deterministic verifier tests",
            "goal": "Exercise deterministic acceptance, evidence revalidation and invalidation locally.",
            "constraints": ["No network, Codex, Temporal or external side effects."],
        },
        "tasks": tasks,
    }
    if allowed_commands is not None:
        plan["allowed_commands"] = allowed_commands
    return plan


class P4VerifierTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.db_path = self.root / "runtime.sqlite3"
        self.clock = FakeClock()
        self.runtimes: list[LocalRuntime] = []

    def tearDown(self) -> None:
        for runtime in reversed(self.runtimes):
            runtime.close()

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    def runtime(
        self,
        verifier: object | None = None,
        *,
        name: str = "runtime",
        **options: object,
    ) -> LocalRuntime:
        runtime = LocalRuntime(
            self.root / f"{name}.sqlite3",
            self.workspace,
            clock=self.clock,
            trusted_verifier=verifier if verifier is not None else DeterministicVerifier(),
            **options,
        )
        self.runtimes.append(runtime)
        return runtime

    def write(self, relative: str, content: str | bytes) -> Path:
        path = self.workspace / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            path.write_bytes(content)
        else:
            path.write_text(content, encoding="utf-8")
        return path

    def write_json(self, relative: str, value: object) -> Path:
        return self.write(relative, json.dumps(value, indent=2))

    def sha(self, relative: str) -> str:
        return hashlib.sha256((self.workspace / relative).read_bytes()).hexdigest()

    def complete_flow(
        self,
        runtime: LocalRuntime,
        task_id: str,
        prefix: str,
        artifacts: list[dict],
        *,
        evidence: dict | None = None,
    ) -> tuple[dict, dict, dict, dict]:
        worker = runtime.start_worker(f"{prefix}-worker", task_id)
        candidate = runtime.submit_candidate(
            f"{prefix}-candidate", worker["attempt_id"], artifacts
        )
        verifier = runtime.start_verifier(f"{prefix}-verifier", task_id)
        completed = runtime.complete(
            f"{prefix}-complete",
            verifier["attempt_id"],
            {} if evidence is None else evidence,
        )
        return worker, candidate, verifier, completed

    def latest_verification(self, runtime: LocalRuntime, task_id: str) -> dict:
        rows = [
            row for row in runtime.items("verifications") if row.get("task_id") == task_id
        ]
        self.assertTrue(rows, f"no verification rows for {task_id}")
        rows.sort(key=lambda row: float(row.get("issued_at", 0)))
        return rows[-1]

    # ------------------------------------------------------------------
    # Artifact references
    # ------------------------------------------------------------------
    def test_collect_artifacts_returns_versioned_refs_and_rejects_unsafe_paths(self) -> None:
        self.write("out/result.json", '{"n": 1}\n')
        expected = self.sha("out/result.json")
        refs = collect_artifacts(self.workspace, ["out/result.json"])
        self.assertEqual(len(refs), 1)
        ref = refs[0]
        self.assertEqual(ref["path"], "out/result.json")
        self.assertEqual(ref["relative_path"], "out/result.json")
        self.assertEqual(ref["basename"], "result.json")
        self.assertEqual(ref["name"], "result.json")
        self.assertEqual(ref["sha256"], expected)
        self.assertEqual(ref["version"], f"sha256:{expected}")
        self.assertTrue(ref["id"])
        self.assertEqual(ref["id"], ref["artifact_id"])
        self.assertEqual(
            ref["size"], (self.workspace / "out/result.json").stat().st_size
        )
        # The runtime accepts the returned reference directly.
        runtime = self.runtime(DeterministicVerifier())
        plan = make_plan(
            [
                make_task(
                    "a",
                    [
                        {"id": "exists", "type": "file_exists", "path": "out/result.json"},
                        {
                            "id": "hash",
                            "type": "file_hash",
                            "path": "out/result.json",
                            "sha256": expected,
                        },
                    ],
                    outputs=["out/result.json"],
                )
            ]
        )
        runtime.load_plan("load-artifacts", plan)
        result = self.complete_flow(runtime, "a", "artifacts", refs)
        self.assertEqual(result[3]["status"], "completed")

        for bad in (
            "/etc/passwd",
            "../outside.txt",
            "out\\result.json",
            "./out/result.json",
            "out/../result.json",
        ):
            with self.subTest(path=bad):
                with self.assertRaises(ValueError):
                    collect_artifacts(self.workspace, [bad])
        with self.assertRaises(ValueError):
            collect_artifacts(self.workspace, ["out/missing.txt"])
        with self.assertRaises(ValueError):
            collect_artifacts(self.workspace, ["out"])
        with self.assertRaises(ValueError):
            collect_artifacts(self.workspace, ["out/result.json"], max_bytes=3)
        with self.assertRaises(ValueError):
            collect_artifacts(self.workspace, ["out/result.json", "out/result.json"])
        # Path-like relative inputs use POSIX separators on every platform.
        self.assertEqual(
            collect_artifacts(self.workspace, [Path("out/result.json")])[0]["path"],
            "out/result.json",
        )

    # ------------------------------------------------------------------
    # Deterministic rules
    # ------------------------------------------------------------------
    def test_deterministic_rules_and_dependency_pass_through_public_runtime(self) -> None:
        self.write_json("out/result.json", {"count": 2, "name": "ok"})
        self.write("out/rows.txt", "one\ntwo\nthree\n")
        self.write_json(
            "schemas/result.schema.json",
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "required": ["count", "name"],
                "properties": {
                    "count": {"$ref": "#/$defs/count"},
                    "name": {"type": "string", "minLength": 1},
                },
                "$defs": {"count": {"type": "integer", "minimum": 0}},
                "additionalProperties": False,
            },
        )
        result_hash = self.sha("out/result.json")
        plan = make_plan(
            [
                make_task(
                    "produce",
                    [
                        {"id": "exists", "type": "file_exists", "path": "out/result.json"},
                        {
                            "id": "hash",
                            "type": "file_hash",
                            "path": "out/result.json",
                            "sha256": result_hash,
                        },
                        {
                            "id": "schema",
                            "type": "json_schema",
                            "path": "out/result.json",
                            "schema": "schemas/result.schema.json",
                        },
                        {
                            "id": "rows",
                            "type": "row_count",
                            "path": "out/rows.txt",
                            "equals": 3,
                        },
                    ],
                    outputs=["out/result.json", "out/rows.txt"],
                ),
                make_task(
                    "consume",
                    [
                        {
                            "id": "dep",
                            "type": "dependency_check",
                            "task_id": "produce",
                        },
                        {"id": "exists2", "type": "file_exists", "path": "out/result.json"},
                    ],
                    depends_on=["produce"],
                    inputs=["out/result.json"],
                    outputs=["out/rows.txt"],
                ),
            ]
        )
        verifier = DeterministicVerifier()
        runtime = self.runtime(verifier)
        runtime.load_plan("load-ok", plan)
        artifacts = collect_artifacts(
            self.workspace, ["out/result.json", "out/rows.txt"]
        )
        worker, candidate, verifier_attempt, completed = self.complete_flow(
            runtime, "produce", "produce", artifacts
        )
        self.assertEqual(completed["verdict"], "passed")
        self.assertEqual(completed["status"], "completed")
        task = runtime.get("tasks", "produce")
        self.assertEqual(task["status"], "completed")
        self.assertEqual(task["candidate_generation"], 1)
        verification = runtime.get(
            "verifications", task["completion_verification_id"]
        )
        self.assertIsNotNone(verification)
        assert verification is not None
        self.assertEqual(verification["verdict"], "passed")
        self.assertEqual(verification["valid"], True)
        self.assertEqual(verification["current"], True)
        self.assertEqual(verification["candidate_generation"], 1)
        self.assertEqual(verification["origin_activity_attempt_id"], worker["attempt_id"])
        self.assertEqual(
            verification["verification_activity_attempt_id"],
            verifier_attempt["attempt_id"],
        )
        self.assertEqual(verification["artifact_refs"], artifacts)
        self.assertEqual(verification["verifier_kind"], "deterministic")
        self.assertEqual(
            {row["rule_id"]: row["verdict"] for row in verification["rule_results"]},
            {"exists": "passed", "hash": "passed", "schema": "passed", "rows": "passed"},
        )
        input_hashes = {
            ref["path"]: ref["sha256"] for ref in verification["evidence_inputs"]
        }
        self.assertEqual(input_hashes["out/result.json"], result_hash)
        self.assertEqual(input_hashes["out/rows.txt"], self.sha("out/rows.txt"))
        self.assertEqual(
            input_hashes["schemas/result.schema.json"],
            self.sha("schemas/result.schema.json"),
        )
        schema_rule = next(
            row for row in verification["rule_results"] if row["rule_id"] == "schema"
        )
        self.assertEqual(
            {
                ref["path"]: ref["sha256"]
                for ref in schema_rule["evidence_refs"]
                if isinstance(ref, dict) and "path" in ref
            },
            {
                "out/result.json": result_hash,
                "schemas/result.schema.json": self.sha(
                    "schemas/result.schema.json"
                ),
            },
        )
        self.assertEqual(schema_rule["detail"]["valid"], True)

        _w, _c, _v, completed2 = self.complete_flow(
            runtime, "consume", "consume", collect_artifacts(self.workspace, ["out/rows.txt"])
        )
        self.assertEqual(completed2["status"], "completed")
        consume_verification = runtime.get(
            "verifications",
            runtime.get("tasks", "consume")["completion_verification_id"],
        )
        assert consume_verification is not None
        dep_rule = next(
            row
            for row in consume_verification["rule_results"]
            if row["rule_id"] == "dep"
        )
        self.assertEqual(dep_rule["verdict"], "passed")
        self.assertEqual(dep_rule["detail"]["verification_id"], verification["id"])
        self.assertEqual(consume_verification["upstream"][0]["task_id"], "produce")

    def test_schema_hash_count_and_missing_file_failures_are_audited(self) -> None:
        cases = []
        # Invalid instance JSON
        cases.append(
            (
                "invalid-json",
                [{"id": "schema", "type": "json_schema", "path": "out/data.json", "schema": "schemas/schema.json"}],
                {"out/data.json": "{not-json", "schemas/schema.json": '{"type":"object"}'},
                "invalid JSON",
            )
        )
        # Valid JSON but schema violation
        cases.append(
            (
                "schema-violation",
                [{"id": "schema", "type": "json_schema", "path": "out/data.json", "schema": "schemas/schema.json"}],
                {
                    "out/data.json": '{"n": "wrong"}',
                    "schemas/schema.json": '{"type":"object","required":["n"],"properties":{"n":{"type":"integer"}},"additionalProperties":false}',
                },
                "json_schema_validation_failed",
            )
        )
        # External reference must not be followed/fetched
        cases.append(
            (
                "external-ref",
                [{"id": "schema", "type": "json_schema", "path": "out/data.json", "schema": "schemas/schema.json"}],
                {
                    "out/data.json": '{"n": 1}',
                    "schemas/schema.json": '{"$ref":"https://example.invalid/schema.json"}',
                },
                "external references",
            )
        )
        # Non-2020-12 dialect is rejected
        cases.append(
            (
                "wrong-dialect",
                [{"id": "schema", "type": "json_schema", "path": "out/data.json", "schema": "schemas/schema.json"}],
                {
                    "out/data.json": '{"n": 1}',
                    "schemas/schema.json": '{"$schema":"http://json-schema.org/draft-07/schema#","type":"object"}',
                },
                "Draft 2020-12",
            )
        )
        # Duplicate object keys are not strict JSON
        cases.append(
            (
                "duplicate-keys",
                [{"id": "schema", "type": "json_schema", "path": "out/data.json", "schema": "schemas/schema.json"}],
                {
                    "out/data.json": '{"n": 1, "n": 2}',
                    "schemas/schema.json": '{"type":"object"}',
                },
                "duplicate JSON object key",
            )
        )
        # Invalid schema shape
        cases.append(
            (
                "invalid-schema",
                [{"id": "schema", "type": "json_schema", "path": "out/data.json", "schema": "schemas/schema.json"}],
                {
                    "out/data.json": '{"n": 1}',
                    "schemas/schema.json": '{"type": 5}',
                },
                "invalid JSON Schema",
            )
        )
        # file_hash mismatch
        cases.append(
            (
                "hash-mismatch",
                [{"id": "hash", "type": "file_hash", "path": "out/data.txt", "sha256": "0" * 64}],
                {"out/data.txt": "content"},
                "file_hash_mismatch",
            )
        )
        # row_count mismatch
        cases.append(
            (
                "row-mismatch",
                [{"id": "rows", "type": "row_count", "path": "out/rows.txt", "equals": 5}],
                {"out/rows.txt": "a\nb\n"},
                "row_count_mismatch",
            )
        )
        # Missing file
        cases.append(
            (
                "missing-file",
                [{"id": "exists", "type": "file_exists", "path": "out/missing.txt"}],
                {},
                "cannot access",
            )
        )
        # A directory is not a regular file
        cases.append(
            (
                "directory",
                [{"id": "exists", "type": "file_exists", "path": "out"}],
                {"out/nested/file.txt": "x"},
                "not a regular file",
            )
        )
        for index, (name, acceptance, files, expected_reason) in enumerate(cases):
            with self.subTest(case=name):
                sub_workspace = self.root / f"case-{index}"
                sub_workspace.mkdir()
                old_workspace = self.workspace
                self.workspace = sub_workspace
                try:
                    for relative, content in files.items():
                        self.write(relative, content)
                    runtime = LocalRuntime(
                        self.root / f"case-{index}.sqlite3",
                        self.workspace,
                        clock=self.clock,
                        trusted_verifier=DeterministicVerifier(),
                    )
                    self.runtimes.append(runtime)
                    runtime.load_plan(f"load-{name}", make_plan([make_task("t", acceptance)]))
                    worker = runtime.start_worker(f"w-{name}", "t")
                    runtime.submit_candidate(f"c-{name}", worker["attempt_id"], [])
                    v = runtime.start_verifier(f"v-{name}", "t")
                    with self.assertRaises(VerificationFailed) as caught:
                        runtime.complete(f"done-{name}", v["attempt_id"], {})
                    self.assertIsInstance(caught.exception, ValueError)
                    self.assertEqual(caught.exception.verification_id is not None, True)
                    task = runtime.get("tasks", "t")
                    self.assertEqual(task["status"], "verifying")
                    self.assertEqual(task["candidate_generation"], 1)
                    self.assertIsNone(task["completion_verification_id"])
                    row = self.latest_verification(runtime, "t")
                    self.assertEqual(row["verdict"], "failed")
                    self.assertEqual(row["valid"], False)
                    self.assertEqual(row["current"], False)
                    self.assertEqual(row["rule_results"][0]["verdict"], "failed")
                    reason_text = json.dumps(row["rule_results"], ensure_ascii=False)
                    self.assertIn(expected_reason, reason_text)
                    self.assertEqual(
                        [event["type"] for event in runtime.store.events()][-1],
                        "verification.failed",
                    )
                finally:
                    self.workspace = old_workspace

    # ------------------------------------------------------------------
    # Current evidence / invalidation
    # ------------------------------------------------------------------
    def test_changed_candidate_artifact_invalidates_completed_and_downstream_recursively(self) -> None:
        self.write("out/a.txt", "alpha\n")
        self.write("out/b.txt", "beta\n")
        plan = make_plan(
            [
                make_task(
                    "a",
                    [
                        {"id": "exists-a", "type": "file_exists", "path": "out/a.txt"},
                    ],
                    outputs=["out/a.txt"],
                ),
                make_task(
                    "b",
                    [
                        {"id": "exists-b", "type": "file_exists", "path": "out/b.txt"},
                        {"id": "dep", "type": "dependency_check", "task_id": "a"},
                    ],
                    depends_on=["a"],
                    inputs=["out/a.txt"],
                    outputs=["out/b.txt"],
                ),
            ]
        )
        runtime = self.runtime(DeterministicVerifier())
        runtime.load_plan("load-chain", plan)
        self.complete_flow(
            runtime, "a", "a1", collect_artifacts(self.workspace, ["out/a.txt"])
        )
        self.complete_flow(
            runtime, "b", "b1", collect_artifacts(self.workspace, ["out/b.txt"])
        )
        a_before = runtime.get("tasks", "a")
        b_before = runtime.get("tasks", "b")
        a_verif_id = a_before["completion_verification_id"]
        b_verif_id = b_before["completion_verification_id"]
        self.assertEqual(a_before["candidate_generation"], 1)
        self.assertEqual(b_before["candidate_generation"], 1)
        self.assertEqual(runtime.items("effects"), [])
        self.assertEqual(runtime.items("effect_authorizations"), [])

        # Change the actual content behind A's immutable candidate reference.
        self.write("out/a.txt", "alpha changed\n")
        report = runtime.revalidate_evidence("revalidate-1")
        self.assertEqual(report["status"], "revalidated")
        self.assertEqual(report["invalidated"], ["a", "b"])
        self.assertEqual(report["direct_invalidated"], ["a"])
        self.assertEqual(report["invalidated_by_upstream"], ["b"])
        a_after = runtime.get("tasks", "a")
        b_after = runtime.get("tasks", "b")
        self.assertEqual(a_after["candidate_generation"], 1)
        self.assertEqual(b_after["candidate_generation"], 1)
        self.assertEqual(a_after["status"], "ready")
        self.assertEqual(b_after["status"], "blocked")
        self.assertEqual(b_after["blocked_reason"], "upstream_invalidated")
        self.assertIsNone(a_after["completion_verification_id"])
        self.assertIsNone(b_after["completion_verification_id"])
        a_verif = runtime.get("verifications", a_verif_id)
        b_verif = runtime.get("verifications", b_verif_id)
        assert a_verif is not None and b_verif is not None
        self.assertEqual(a_verif["verdict"], "passed")  # history retained
        self.assertEqual(b_verif["verdict"], "passed")
        self.assertFalse(a_verif["valid"])
        self.assertFalse(a_verif["current"])
        self.assertFalse(b_verif["valid"])
        self.assertEqual(a_verif["invalidated_reason"], "evidence_changed")
        self.assertEqual(b_verif["invalidated_reason"], "upstream_invalidated")
        self.assertEqual(a_verif["revalidation"]["changed_evidence"][0]["path"], "out/a.txt")
        self.assertEqual(
            {c["status"] for c in runtime.items("candidates")},
            {"invalidated"},
        )
        self.assertTrue(
            all(
                attempt["status"] != "started"
                for attempt in runtime.items("activity_attempts")
            )
        )
        invalidation_events = [
            event
            for event in runtime.store.events()
            if event["type"] == "acceptance.invalidated"
        ]
        self.assertGreaterEqual(len(invalidation_events), 2)
        self.assertTrue(
            all(
                event["data"]["candidate_generation_unchanged"] is True
                for event in invalidation_events
            )
        )
        self.assertEqual(runtime.items("effects"), [])
        self.assertEqual(runtime.items("effect_authorizations"), [])
        # The invalidation is durable event-ledger state, not a transient
        # in-memory flag: a projection rebuild reproduces it.
        runtime.store.rebuild()
        self.assertEqual(runtime.get("tasks", "a")["status"], "ready")
        self.assertEqual(runtime.get("tasks", "b")["status"], "blocked")
        self.assertFalse(runtime.get("verifications", a_verif_id)["valid"])
        self.assertFalse(runtime.get("verifications", b_verif_id)["valid"])
        # Old ingress is closed and downstream cannot start while A is invalid.
        with self.assertRaises(ValueError):
            runtime.submit_candidate(
                "late-old-candidate", runtime.get("tasks", "a")["last_candidate_attempt_id"], collect_artifacts(self.workspace, ["out/a.txt"])
            )
        with self.assertRaises(ValueError):
            runtime.start_verifier("old-b-verifier", "b")
        with self.assertRaises(ValueError):
            runtime.start_worker("new-b-blocked", "b")
        # New work for A creates the next generation only when dispatched.
        worker_a2 = runtime.start_worker("a2-worker", "a")
        self.assertEqual(worker_a2["candidate_generation"], 2)
        runtime.submit_candidate(
            "a2-candidate",
            worker_a2["attempt_id"],
            collect_artifacts(self.workspace, ["out/a.txt"]),
        )
        v_a2 = runtime.start_verifier("a2-verifier", "a")
        runtime.complete("a2-complete", v_a2["attempt_id"], {})
        b_ready = runtime.get("tasks", "b")
        self.assertEqual(b_ready["status"], "ready")
        self.assertEqual(b_ready["candidate_generation"], 1)
        worker_b2 = runtime.start_worker("b2-worker", "b")
        self.assertEqual(worker_b2["candidate_generation"], 2)
        runtime.submit_candidate(
            "b2-candidate",
            worker_b2["attempt_id"],
            collect_artifacts(self.workspace, ["out/b.txt"]),
        )
        v_b2 = runtime.start_verifier("b2-verifier", "b")
        completed_b = runtime.complete("b2-complete", v_b2["attempt_id"], {})
        self.assertEqual(completed_b["status"], "completed")
        self.assertEqual(runtime.get("tasks", "b")["candidate_generation"], 2)

    def test_revalidation_detects_changed_schema_and_rule_read_files(self) -> None:
        self.write_json("out/data.json", {"n": 1})
        self.write_json("schemas/schema.json", {"type": "object", "required": ["n"]})
        self.write("out/rows.txt", "a\nb\n")
        plan = make_plan(
            [
                make_task(
                    "t",
                    [
                        {
                            "id": "schema",
                            "type": "json_schema",
                            "path": "out/data.json",
                            "schema": "schemas/schema.json",
                        },
                        {
                            "id": "rows",
                            "type": "row_count",
                            "path": "out/rows.txt",
                            "min_rows": 1,
                        },
                    ],
                )
            ]
        )
        runtime = self.runtime(DeterministicVerifier())
        runtime.load_plan("load-schema", plan)
        self.complete_flow(
            runtime, "t", "t1", collect_artifacts(self.workspace, ["out/data.json"])
        )
        # Changing only the schema file invalidates even though the candidate
        # artifact and still-valid schema would pass a fresh check.
        self.write_json(
            "schemas/schema.json",
            {"type": "object", "required": ["n"], "description": "changed"},
        )
        report = runtime.revalidate_evidence("revalidate-schema")
        self.assertEqual(report["invalidated"], ["t"])
        row = self.latest_verification(runtime, "t")
        self.assertEqual(row["verdict"], "passed")  # historical verdict kept
        self.assertFalse(row["valid"])
        self.assertEqual(row["invalidated_reason"], "evidence_changed")
        self.assertIn(
            "schemas/schema.json",
            [item["path"] for item in row["revalidation"]["changed_evidence"]],
        )
        self.assertEqual(runtime.get("tasks", "t")["candidate_generation"], 1)
        self.assertEqual(runtime.get("tasks", "t")["status"], "ready")

    def test_scheduling_hook_persists_invalidation_even_when_new_work_is_rejected(self) -> None:
        self.write("out/a.txt", "a1\n")
        self.write("out/b.txt", "b1\n")
        plan = make_plan(
            [
                make_task(
                    "a",
                    [
                        {"id": "exists-a", "type": "file_exists", "path": "out/a.txt"},
                        {
                            "id": "hash-a",
                            "type": "file_hash",
                            "path": "out/a.txt",
                            "sha256": self.sha("out/a.txt"),
                        },
                    ],
                    outputs=["out/a.txt"],
                ),
                make_task(
                    "b",
                    [
                        {"id": "exists-b", "type": "file_exists", "path": "out/b.txt"},
                        {"id": "dep", "type": "dependency_check", "task_id": "a"},
                    ],
                    depends_on=["a"],
                    inputs=["out/a.txt"],
                    outputs=["out/b.txt"],
                ),
            ]
        )
        runtime = self.runtime(DeterministicVerifier())
        runtime.load_plan("load-hook", plan)
        self.complete_flow(
            runtime, "a", "a1", collect_artifacts(self.workspace, ["out/a.txt"])
        )
        self.complete_flow(
            runtime, "b", "b1", collect_artifacts(self.workspace, ["out/b.txt"])
        )
        self.write("out/a.txt", "changed before scheduling\n")
        # No explicit revalidate call: normal scheduling checks currentness
        # first, commits invalidation, then rejects the now-blocked dispatch.
        with self.assertRaises(ValueError):
            runtime.start_worker("hook-new-b", "b")
        a = runtime.get("tasks", "a")
        b = runtime.get("tasks", "b")
        self.assertEqual(a["status"], "ready")
        self.assertEqual(b["status"], "blocked")
        self.assertEqual(a["candidate_generation"], 1)
        self.assertEqual(b["candidate_generation"], 1)
        self.assertIsNone(b["candidate_id"])
        self.assertFalse(
            runtime.get("verifications", a["last_verification_id"])["valid"]
        )
        self.assertFalse(
            runtime.get("verifications", b["last_verification_id"])["valid"]
        )

    def test_verifying_candidate_change_is_invalidated_before_verifier_and_completion(self) -> None:
        self.write("out/data.txt", "v1\n")
        plan = make_plan(
            [
                make_task(
                    "t",
                    [
                        {"id": "exists", "type": "file_exists", "path": "out/data.txt"},
                        {
                            "id": "hash",
                            "type": "file_hash",
                            "path": "out/data.txt",
                            "sha256": self.sha("out/data.txt"),
                        },
                    ],
                )
            ]
        )
        runtime = self.runtime(DeterministicVerifier())
        runtime.load_plan("load-verifying", plan)
        worker = runtime.start_worker("w1", "t")
        runtime.submit_candidate(
            "c1", worker["attempt_id"], collect_artifacts(self.workspace, ["out/data.txt"])
        )
        self.assertEqual(runtime.get("tasks", "t")["status"], "verifying")
        self.write("out/data.txt", "v1 changed\n")
        with self.assertRaises(ValueError):
            runtime.start_verifier("v-stale", "t")
        task = runtime.get("tasks", "t")
        self.assertEqual(task["status"], "ready")
        self.assertEqual(task["candidate_generation"], 1)
        self.assertIsNone(task["candidate_id"])
        self.assertEqual(
            runtime.get("candidates", runtime.items("candidates")[0]["id"])["status"],
            "invalidated",
        )
        # New generation with the new content, then mutate after the verifier
        # attempt started and before completion.
        worker2 = runtime.start_worker("w2", "t")
        self.assertEqual(worker2["candidate_generation"], 2)
        runtime.submit_candidate(
            "c2", worker2["attempt_id"], collect_artifacts(self.workspace, ["out/data.txt"])
        )
        verifier = runtime.start_verifier("v2", "t")
        self.write("out/data.txt", "v2 changed while verifying\n")
        with self.assertRaises(ValueError):
            runtime.complete("complete-stale", verifier["attempt_id"], {})
        task2 = runtime.get("tasks", "t")
        self.assertNotEqual(task2["status"], "completed")
        self.assertEqual(task2["candidate_generation"], 2)
        self.assertIsNone(task2["candidate_id"])
        self.assertEqual(
            runtime.get("activity_attempts", verifier["attempt_id"])["status"],
            "cancelled",
        )

    # ------------------------------------------------------------------
    # Commands
    # ------------------------------------------------------------------
    def _command_policy(
        self,
        script: str,
        *args: str,
        timeout_seconds: int = 10,
        cwd: str = ".",
        argv: list[str] | None = None,
        executable_sha: str | None = None,
        expect_exit_codes: list[int] | None = None,
    ) -> dict:
        exe = str(Path(sys.executable).resolve(strict=True))
        policy = {
            "executable": exe,
            "argv": argv if argv is not None else [exe, script, *args],
            "cwd": cwd,
            "sha256": executable_sha
            or hashlib.sha256(Path(exe).read_bytes()).hexdigest(),
            "timeout_seconds": timeout_seconds,
        }
        if expect_exit_codes is not None:
            policy["expect_exit_codes"] = expect_exit_codes
        return policy

    def _write_probe_script(self) -> None:
        self.write(
            "tools/check.py",
            textwrap.dedent(
                """
                import pathlib
                import sys
                import time

                out = pathlib.Path("out")
                out.mkdir(exist_ok=True)
                runs = out / "runs.txt"
                runs.write_text((runs.read_text(encoding="utf-8") if runs.exists() else "") + "run\\n", encoding="utf-8")
                print("RAW_SECRET_STDOUT_SENTINEL")
                print("RAW_SECRET_STDERR_SENTINEL", file=sys.stderr)
                mode = sys.argv[1] if len(sys.argv) > 1 else "ok"
                if mode == "sleep":
                    time.sleep(10)
                if mode == "exit3":
                    sys.exit(3)
                if mode == "exit2":
                    sys.exit(2)
                if mode == "arg":
                    (out / "arg.txt").write_text(sys.argv[2], encoding="utf-8")
                sys.exit(0)
                """
            ),
        )

    def _runs(self) -> int:
        path = self.workspace / "out" / "runs.txt"
        if not path.exists():
            return 0
        return len(
            [
                line
                for line in path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
        )

    def test_command_check_denied_never_executes_and_approval_is_single_execution(self) -> None:
        self._write_probe_script()
        plan_argv = [str(Path(sys.executable).resolve(strict=True)), "tools/check.py"]
        allowed = {"check": {"argv": plan_argv, "cwd": ".", "timeout_seconds": 10}}
        plan = make_plan(
            [
                make_task(
                    "cmd",
                    [
                        {
                            "id": "runs",
                            "type": "command_check",
                            "command_id": "check",
                            "expect_exit_codes": [0],
                        }
                    ],
                )
            ],
            allowed_commands=allowed,
        )
        good_policy = self._command_policy("tools/check.py", argv=plan_argv)
        denied_policies = [
            {},
            {**good_policy, "argv": [good_policy["executable"], "tools/other.py"]},
            {**good_policy, "cwd": "out"},
            {**good_policy, "sha256": "0" * 64},
            {**good_policy, "timeout_seconds": 9},
        ]
        for index, policy in enumerate(denied_policies):
            with self.subTest(policy=index):
                verifier = DeterministicVerifier(trusted_commands={"check": policy} if policy else {})
                runtime = self.runtime(verifier, name=f"cmd-denied-{index}")
                runtime.load_plan(f"load-denied-{index}", plan)
                worker = runtime.start_worker(f"w-denied-{index}", "cmd")
                runtime.submit_candidate(f"c-denied-{index}", worker["attempt_id"], [])
                v = runtime.start_verifier(f"v-denied-{index}", "cmd")
                with self.assertRaises(VerificationFailed):
                    runtime.complete(f"done-denied-{index}", v["attempt_id"], {})
                self.assertEqual(self._runs(), 0)
                row = self.latest_verification(runtime, "cmd")
                self.assertEqual(row["verdict"], "failed")
                self.assertFalse(row["valid"])
                self.assertEqual(row["rule_results"][0]["verdict"], "failed")
                self.assertIn("command_", row["rule_results"][0]["reason"])
                self.assertEqual(runtime.get("tasks", "cmd")["status"], "verifying")
                self.assertEqual(runtime.get("tasks", "cmd")["candidate_generation"], 1)

        # Same runtime verifier now has the exact trusted policy: a fresh
        # verifier attempt on the still-current candidate passes.
        verifier = DeterministicVerifier(trusted_commands={"check": good_policy})
        runtime = self.runtime(verifier, name="cmd-approved")
        runtime.load_plan("load-approved", plan)
        worker = runtime.start_worker("w-approved", "cmd")
        candidate = runtime.submit_candidate("c-approved", worker["attempt_id"], [])
        v = runtime.start_verifier("v-approved", "cmd")
        completed = runtime.complete("done-approved", v["attempt_id"], {})
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(completed["verdict"], "passed")
        self.assertEqual(self._runs(), 1)
        task = runtime.get("tasks", "cmd")
        self.assertEqual(task["candidate_generation"], 1)
        row = runtime.get("verifications", task["completion_verification_id"])
        assert row is not None
        detail = row["rule_results"][0]["detail"]
        self.assertTrue(detail["executed"])
        self.assertEqual(detail["exit_code"], 0)
        self.assertFalse(detail["timed_out"])
        self.assertNotIn("stdout", detail)
        self.assertNotIn("stderr", detail)
        self.assertEqual(detail["authorization"]["sha256"], good_policy["sha256"])
        self.assertEqual(detail["authorization"]["argv"], plan_argv)
        serialized = json.dumps(
            {"events": runtime.store.events(), "verifications": runtime.items("verifications")}
        )
        self.assertNotIn("RAW_SECRET_STDOUT_SENTINEL", serialized)
        self.assertNotIn("RAW_SECRET_STDERR_SENTINEL", serialized)
        self.assertEqual(candidate["artifacts"], [])
        # Revalidation never executes the command again; when the trusted
        # policy is revoked, the command rule fails closed without execution.
        report = runtime.revalidate_evidence("cmd-revalidate-ok")
        self.assertEqual(report["invalidated"], [])
        self.assertEqual(self._runs(), 1)
        verifier.trusted_commands = {}
        report = runtime.revalidate_evidence("cmd-revalidate-revoked")
        self.assertEqual(report["invalidated"], ["cmd"])
        self.assertEqual(self._runs(), 1)
        invalidated = runtime.get("verifications", row["id"])
        assert invalidated is not None
        self.assertFalse(invalidated["valid"])
        self.assertEqual(invalidated["invalidated_reason"], "evidence_changed")

    def test_command_check_exit_codes_direct_invocation_and_timeout(self) -> None:
        self._write_probe_script()
        exe = str(Path(sys.executable).resolve(strict=True))
        script = "tools/check.py"

        def run_command(
            name: str,
            args: list[str],
            *,
            expect_exit_codes: list[int] | None = None,
            policy_expect: list[int] | None = None,
            expected: str = "passed",
        ) -> dict:
            argv = [exe, script, *args]
            rule: dict = {"id": "cmd", "type": "command_check", "command_id": "check"}
            if expect_exit_codes is not None:
                rule["expect_exit_codes"] = expect_exit_codes
            timeout = 1 if args and args[0] == "sleep" else 10
            policy = self._command_policy(
                script,
                timeout_seconds=timeout,
                argv=argv,
                expect_exit_codes=policy_expect,
            )
            plan = make_plan(
                [make_task("cmd", [rule])],
                allowed_commands={
                    "check": {"argv": argv, "cwd": ".", "timeout_seconds": timeout}
                },
            )
            runtime = self.runtime(
                DeterministicVerifier(trusted_commands={"check": policy}), name=name
            )
            runtime.load_plan(f"load-{name}", plan)
            worker = runtime.start_worker(f"w-{name}", "cmd")
            runtime.submit_candidate(f"c-{name}", worker["attempt_id"], [])
            v = runtime.start_verifier(f"v-{name}", "cmd")
            if expected == "passed":
                result = runtime.complete(f"done-{name}", v["attempt_id"], {})
                self.assertEqual(result["status"], "completed")
                return self.latest_verification(runtime, "cmd")
            with self.assertRaises(VerificationFailed):
                runtime.complete(f"done-{name}", v["attempt_id"], {})
            return self.latest_verification(runtime, "cmd")

        row = run_command("exit3", ["exit3"], expect_exit_codes=[3], policy_expect=[3])
        self.assertEqual(row["verdict"], "passed")
        self.assertEqual(row["rule_results"][0]["detail"]["exit_code"], 3)

        row = run_command("exit2-fail", ["exit2"], expected="failed")
        self.assertEqual(row["verdict"], "failed")
        self.assertEqual(row["rule_results"][0]["detail"]["exit_code"], 2)
        self.assertIn("unexpected_exit_code", row["rule_results"][0]["reason"])

        row = run_command("timeout", ["sleep"], expected="failed")
        self.assertEqual(row["verdict"], "failed")
        self.assertTrue(row["rule_results"][0]["detail"]["timed_out"])
        self.assertIn("command_timeout", row["rule_results"][0]["reason"])
        # Direct invocation: shell metacharacters stay literal argv data and
        # are never interpreted by a shell.
        literal = "; echo INJECTED > out/injected.txt"
        row = run_command("literal-arg", ["arg", literal])
        self.assertEqual(row["verdict"], "passed")
        self.assertEqual(
            (self.workspace / "out" / "arg.txt").read_text(encoding="utf-8"),
            literal,
        )
        self.assertFalse((self.workspace / "out" / "injected.txt").exists())

    def test_command_exit_code_policy_is_operator_owned_and_revalidated_without_rerun(self) -> None:
        self._write_probe_script()
        exe = str(Path(sys.executable).resolve(strict=True))
        script = "tools/check.py"

        def prepare(
            name: str,
            *,
            rule_expect: list[int] | None,
            policy_expect: list[int] | None,
        ) -> tuple[LocalRuntime, DeterministicVerifier, dict]:
            argv = [exe, script, "exit3"]
            rule: dict = {
                "id": "cmd",
                "type": "command_check",
                "command_id": "check",
            }
            if rule_expect is not None:
                rule["expect_exit_codes"] = rule_expect
            policy = self._command_policy(
                script,
                argv=argv,
                expect_exit_codes=policy_expect,
            )
            plan = make_plan(
                [make_task("cmd", [rule])],
                allowed_commands={
                    "check": {"argv": argv, "cwd": ".", "timeout_seconds": 10}
                },
            )
            verifier = DeterministicVerifier(trusted_commands={"check": policy})
            runtime = self.runtime(verifier, name=name)
            runtime.load_plan(f"load-{name}", plan)
            worker = runtime.start_worker(f"w-{name}", "cmd")
            runtime.submit_candidate(f"c-{name}", worker["attempt_id"], [])
            return runtime, verifier, policy

        before = self._runs()
        runtime, _, _ = prepare(
            "exit-plan-only", rule_expect=[3], policy_expect=None
        )
        attempt = runtime.start_verifier("v-exit-plan-only", "cmd")
        with self.assertRaises(VerificationFailed):
            runtime.complete("done-exit-plan-only", attempt["attempt_id"], {})
        self.assertEqual(self._runs(), before)
        row = self.latest_verification(runtime, "cmd")
        self.assertEqual(row["verdict"], "failed")
        self.assertEqual(row["rule_results"][0]["reason"], "exit_policy_mismatch")
        self.assertFalse(row["rule_results"][0]["detail"]["executed"])

        before = self._runs()
        runtime, _, _ = prepare(
            "exit-declared-mismatch", rule_expect=[0], policy_expect=[3]
        )
        attempt = runtime.start_verifier("v-exit-declared-mismatch", "cmd")
        with self.assertRaises(VerificationFailed):
            runtime.complete(
                "done-exit-declared-mismatch", attempt["attempt_id"], {}
            )
        self.assertEqual(self._runs(), before)
        row = self.latest_verification(runtime, "cmd")
        self.assertEqual(row["verdict"], "failed")
        self.assertEqual(row["rule_results"][0]["reason"], "exit_policy_mismatch")
        self.assertFalse(row["rule_results"][0]["detail"]["executed"])

        before = self._runs()
        runtime, verifier, policy = prepare(
            "exit-explicit", rule_expect=[3], policy_expect=[3]
        )
        attempt = runtime.start_verifier("v-exit-explicit", "cmd")
        completed = runtime.complete("done-exit-explicit", attempt["attempt_id"], {})
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(self._runs(), before + 1)
        row = self.latest_verification(runtime, "cmd")
        self.assertEqual(row["verdict"], "passed")
        detail = row["rule_results"][0]["detail"]
        self.assertTrue(detail["executed"])
        self.assertEqual(detail["exit_code"], 3)
        self.assertEqual(detail["expected_exit_codes"], [3])
        report = runtime.revalidate_evidence("revalidate-exit-explicit")
        self.assertEqual(report["invalidated"], [])
        self.assertEqual(self._runs(), before + 1)
        verifier.trusted_commands = {
            "check": {
                key: value
                for key, value in policy.items()
                if key != "expect_exit_codes"
            }
        }
        report = runtime.revalidate_evidence("revalidate-exit-policy-withdrawn")
        self.assertEqual(report["invalidated"], ["cmd"])
        self.assertEqual(self._runs(), before + 1)
        invalidated = runtime.get("verifications", row["id"])
        self.assertFalse(invalidated["valid"])
        self.assertEqual(invalidated["invalidated_reason"], "evidence_changed")

        before = self._runs()
        runtime, _, _ = prepare(
            "exit-inherit", rule_expect=None, policy_expect=[3]
        )
        attempt = runtime.start_verifier("v-exit-inherit", "cmd")
        completed = runtime.complete("done-exit-inherit", attempt["attempt_id"], {})
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(self._runs(), before + 1)
        row = self.latest_verification(runtime, "cmd")
        self.assertEqual(row["rule_results"][0]["detail"]["expected_exit_codes"], [3])
        report = runtime.revalidate_evidence("revalidate-exit-inherit")
        self.assertEqual(report["invalidated"], [])
        self.assertEqual(self._runs(), before + 1)

    def test_command_check_refuses_batch_executable_before_execution(self) -> None:
        for extension in ("cmd", "bat"):
            with self.subTest(extension=extension):
                marker = f"batch-{extension}-ran.txt"
                batch = self.write(
                    f"tools/check.{extension}",
                    f"@echo off\r\n> {marker} echo ran\r\nexit /b 0\r\n",
                )
                executable = str(batch.resolve(strict=True))
                argv = [executable]
                policy = {
                    "executable": executable,
                    "argv": argv,
                    "cwd": ".",
                    "sha256": hashlib.sha256(batch.read_bytes()).hexdigest(),
                    "timeout_seconds": 10,
                }
                rule = {
                    "id": "cmd",
                    "type": "command_check",
                    "command_id": "check",
                }
                plan = make_plan(
                    [make_task("cmd", [rule])],
                    allowed_commands={
                        "check": {
                            "argv": argv,
                            "cwd": ".",
                            "timeout_seconds": 10,
                        }
                    },
                )
                runtime = self.runtime(
                    DeterministicVerifier(trusted_commands={"check": policy}),
                    name=f"batch-{extension}",
                )
                runtime.load_plan(f"load-batch-{extension}", plan)
                worker = runtime.start_worker(f"w-batch-{extension}", "cmd")
                runtime.submit_candidate(
                    f"c-batch-{extension}", worker["attempt_id"], []
                )
                attempt = runtime.start_verifier(f"v-batch-{extension}", "cmd")
                with self.assertRaises(VerificationFailed):
                    runtime.complete(
                        f"done-batch-{extension}", attempt["attempt_id"], {}
                    )
                row = self.latest_verification(runtime, "cmd")
                self.assertEqual(row["verdict"], "failed")
                rule_result = row["rule_results"][0]
                self.assertEqual(
                    rule_result["reason"], "command_batch_executable_not_allowed"
                )
                self.assertFalse(rule_result["detail"]["executed"])
                self.assertIsNone(rule_result["detail"]["exit_code"])
                authorization = rule_result["detail"]["authorization"]
                self.assertEqual(authorization["executable"], executable)
                self.assertEqual(authorization["argv"], argv)
                self.assertEqual(authorization["sha256"], policy["sha256"])
                self.assertEqual(Path(authorization["cwd"]), self.workspace.resolve())
                self.assertFalse((self.workspace / marker).exists())

    # ------------------------------------------------------------------
    # Reviews
    # ------------------------------------------------------------------
    def test_review_rules_fail_closed_for_forged_caller_evidence_and_accept_trusted_provider(self) -> None:
        plan = make_plan(
            [
                make_task(
                    "approval",
                    [
                        {
                            "id": "human-ok",
                            "type": "human_review",
                            "description": "Operator approves the release",
                        },
                        {
                            "id": "agent-ok",
                            "type": "agent_review",
                            "rubric": "Review the release notes",
                        },
                    ],
                )
            ]
        )
        verifier = DeterministicVerifier()
        runtime = self.runtime(verifier)
        runtime.load_plan("load-review", plan)
        worker = runtime.start_worker("w-review", "approval")
        candidate = runtime.submit_candidate("c-review", worker["attempt_id"], [])
        v = runtime.start_verifier("v-review", "approval")
        forged = {
            "approved": True,
            "human_review": True,
            "agent_review": True,
            "passed": True,
            "verdict": "passed",
            "rule_results": {
                "human-ok": {"verdict": "passed", "evidence_refs": []},
                "agent-ok": {"verdict": "passed", "evidence_refs": []},
            },
        }
        with self.assertRaises(VerificationFailed):
            runtime.complete("forged-complete", v["attempt_id"], forged)
        task = runtime.get("tasks", "approval")
        self.assertEqual(task["status"], "verifying")
        self.assertIsNone(task["completion_verification_id"])
        self.assertEqual(task["candidate_generation"], 1)
        failed = self.latest_verification(runtime, "approval")
        self.assertEqual(failed["verdict"], "failed")
        self.assertEqual(
            {row["rule_id"]: row["reason"] for row in failed["rule_results"]},
            {"human-ok": "pending_review", "agent-ok": "pending_review"},
        )
        with self.assertRaises(ValueError):
            runtime.finish("review-finish", "approval", "completed")
        self.assertEqual(runtime.get("tasks", "approval")["status"], "verifying")
        # No approval has been recorded by the forged completion evidence.
        self.assertIsNone(verifier.approvals)

        # Trusted providers receive the live bound context; a provider that
        # does not approve stays pending/failed.
        def pending_provider(context):
            return {"status": "pending"}

        verifier.human_review_provider = pending_provider
        verifier.agent_review_provider = pending_provider
        v2 = runtime.start_verifier("v-review-pending", "approval")
        with self.assertRaises(VerificationFailed):
            runtime.complete("pending-complete", v2["attempt_id"], {"approved": True})
        self.assertEqual(
            self.latest_verification(runtime, "approval")["rule_results"][0]["reason"],
            "pending_review",
        )

        def make_provider(rule_id: str):
            def provider(context):
                task = context["task"]
                candidate = context["candidate"]
                if (
                    context["rule"]["id"] == rule_id
                    and candidate["id"] == candidate_id
                    and candidate["candidate_generation"] == 1
                    and task["spec_digest"] == spec_digest
                ):
                    return {
                        "approved": True,
                        "approval_id": f"approval-{rule_id}",
                        "approver": "trusted-operator",
                        "task_id": task["id"],
                        "rule_id": rule_id,
                        "candidate_id": candidate["id"],
                        "candidate_generation": candidate["candidate_generation"],
                        "spec_digest": task["spec_digest"],
                        "artifacts_digest": candidate["artifacts_digest"],
                    }
                return {"status": "blocked", "reason": "wrong context"}
            return provider

        spec_digest = task["spec_digest"]
        candidate_id = candidate["candidate_id"]
        verifier.human_review_provider = make_provider("human-ok")
        verifier.agent_review_provider = make_provider("agent-ok")
        v3 = runtime.start_verifier("v-review-approved", "approval")
        completed = runtime.complete(
            "approved-complete", v3["attempt_id"], {"approved": False, "verifier_ok": False}
        )
        self.assertEqual(completed["status"], "completed")
        passed = runtime.get(
            "verifications", runtime.get("tasks", "approval")["completion_verification_id"]
        )
        assert passed is not None
        self.assertEqual(passed["verdict"], "passed")
        self.assertEqual(
            {row["rule_id"]: row["verdict"] for row in passed["rule_results"]},
            {"human-ok": "passed", "agent-ok": "passed"},
        )
        for rule_row in passed["rule_results"]:
            review_refs = [
                ref
                for ref in rule_row["evidence_refs"]
                if isinstance(ref, dict) and ref.get("kind") in {"human_review", "agent_review"}
            ]
            self.assertEqual(len(review_refs), 1)
            self.assertTrue(review_refs[0]["record_sha256"])
            self.assertIn("provider", review_refs[0]["provider"])
        # Revalidation re-queries the live trusted provider.
        report = runtime.revalidate_evidence("review-revalidate")
        self.assertEqual(report["invalidated"], [])
        verifier.agent_review_provider = pending_provider
        report = runtime.revalidate_evidence("review-revalidate-withdrawn")
        self.assertEqual(report["invalidated"], ["approval"])
        self.assertEqual(runtime.get("tasks", "approval")["status"], "ready")

    def test_approvals_mapping_is_trusted_evidence_and_checks_optional_binding(self) -> None:
        plan = make_plan(
            [
                make_task(
                    "approval",
                    [
                        {
                            "id": "human-ok",
                            "type": "human_review",
                            "description": "Operator approves the artifact",
                        }
                    ],
                )
            ]
        )
        verifier = DeterministicVerifier()
        runtime = self.runtime(verifier)
        runtime.load_plan("load-approvals", plan)
        worker = runtime.start_worker("w-approvals", "approval")
        candidate = runtime.submit_candidate("c-approvals", worker["attempt_id"], [])
        task = runtime.get("tasks", "approval")
        # Wrong binding must fail.
        verifier.approvals = {
            "human-ok": {
                "approved": True,
                "approval_id": "apr-wrong",
                "task_id": "approval",
                "rule_id": "human-ok",
                "candidate_generation": 999,
            }
        }
        v = runtime.start_verifier("v-approvals-wrong", "approval")
        with self.assertRaises(VerificationFailed):
            runtime.complete("done-approvals-wrong", v["attempt_id"], {"approved": True})
        self.assertIn(
            "review_binding_mismatch",
            json.dumps(self.latest_verification(runtime, "approval")["rule_results"]),
        )
        # A matching operator-owned approval record is accepted as clause
        # evidence; the verifier still issues the unified Verification.
        verifier.approvals = {
            ("approval", "human-ok"): {
                "approved": True,
                "approval_id": "apr-1",
                "approver": "operator",
                "task_id": "approval",
                "rule_id": "human-ok",
                "candidate_id": candidate["candidate_id"],
                "candidate_generation": candidate["candidate_generation"],
                "spec_digest": task["spec_digest"],
                "artifacts_digest": candidate["artifacts_digest"],
            }
        }
        v2 = runtime.start_verifier("v-approvals-ok", "approval")
        completed = runtime.complete(
            "done-approvals-ok", v2["attempt_id"], {"approved": False}
        )
        self.assertEqual(completed["status"], "completed")
        passed = runtime.get(
            "verifications", runtime.get("tasks", "approval")["completion_verification_id"]
        )
        assert passed is not None
        self.assertEqual(passed["verdict"], "passed")
        self.assertEqual(passed["rule_results"][0]["detail"]["evidence_id"], "apr-1")
        report = runtime.revalidate_evidence("approvals-revalidate")
        self.assertEqual(report["invalidated"], [])
        # Removing the operator approval invalidates the completed task on
        # revalidation (trusted evidence withdrawn).
        verifier.approvals = {}
        report = runtime.revalidate_evidence("approvals-withdrawn")
        self.assertEqual(report["invalidated"], ["approval"])
        self.assertEqual(runtime.get("tasks", "approval")["status"], "ready")

    # ------------------------------------------------------------------
    # Plan revision / version propagation
    # ------------------------------------------------------------------
    def test_plan_revision_carry_force_reverify_contract_and_version_upgrade(self) -> None:
        self.write("out/data.txt", "stable\n")
        hash_v1 = self.sha("out/data.txt")
        base_acceptance = [
            {"id": "exists", "type": "file_exists", "path": "out/data.txt"},
            {"id": "hash", "type": "file_hash", "path": "out/data.txt", "sha256": hash_v1},
        ]
        verifier = DeterministicVerifier()
        runtime = self.runtime(verifier)
        runtime.load_plan(
            "load-v1",
            make_plan(
                [
                    make_task(
                        "t",
                        base_acceptance,
                        outputs=["out/data.txt"],
                        title="Original title",
                        max_attempts=10,
                    )
                ],
                plan_version=1,
            ),
        )
        refs = collect_artifacts(self.workspace, ["out/data.txt"])
        self.complete_flow(runtime, "t", "v1", refs)
        self.assertEqual(runtime.get("tasks", "t")["status"], "completed")
        first_verif = runtime.get("tasks", "t")["completion_verification_id"]

        # D01: title/description-only plan revision is carried forward.
        revision = runtime.load_plan(
            "load-v2",
            make_plan(
                [
                    make_task(
                        "t",
                        base_acceptance,
                        outputs=["out/data.txt"],
                        title="Renamed title",
                        description="Only explanatory text changed.",
                        max_attempts=10,
                    )
                ],
                plan_version=2,
            ),
        )
        self.assertEqual(revision["carried_forward"], ["t"])
        self.assertEqual(revision["invalidated"], [])
        self.assertEqual(runtime.get("tasks", "t")["status"], "completed")
        self.assertEqual(runtime.get("tasks", "t")["completion_verification_id"], first_verif)
        self.assertTrue(runtime.get("verifications", first_verif)["valid"])
        self.assertTrue(
            any(
                event["type"] == "acceptance.carried_forward"
                for event in runtime.store.events()
            )
        )

        # D04: force_reverify invalidates even an unchanged contract.
        revision = runtime.load_plan(
            "load-v3",
            make_plan(
                [
                    make_task(
                        "t",
                        base_acceptance,
                        outputs=["out/data.txt"],
                        title="Renamed title",
                        description="Only explanatory text changed.",
                        max_attempts=10,
                    )
                ],
                plan_version=3,
            ),
            force_reverify=["t"],
        )
        self.assertEqual(revision["invalidated"], ["t"])
        task = runtime.get("tasks", "t")
        self.assertEqual(task["candidate_generation"], 1)
        self.assertEqual(task["status"], "ready")
        self.assertFalse(runtime.get("verifications", first_verif)["valid"])
        self.complete_flow(runtime, "t", "v3", refs)
        self.assertEqual(runtime.get("tasks", "t")["status"], "completed")
        second_verif = runtime.get("tasks", "t")["completion_verification_id"]

        # D02: changing a proof-relevant acceptance rule invalidates.
        changed_acceptance = [
            *base_acceptance,
            {"id": "rows", "type": "row_count", "path": "out/data.txt", "min_rows": 1},
        ]
        revision = runtime.load_plan(
            "load-v4",
            make_plan(
                [
                    make_task(
                        "t",
                        changed_acceptance,
                        outputs=["out/data.txt"],
                        title="Renamed title",
                        max_attempts=10,
                    )
                ],
                plan_version=4,
            ),
        )
        self.assertEqual(revision["invalidated"], ["t"])
        task = runtime.get("tasks", "t")
        self.assertEqual(task["candidate_generation"], 2)
        self.assertEqual(task["status"], "ready")
        self.assertFalse(runtime.get("verifications", second_verif)["valid"])
        self.complete_flow(runtime, "t", "v4", refs)
        self.assertEqual(runtime.get("tasks", "t")["status"], "completed")
        third_verif = runtime.get("tasks", "t")["completion_verification_id"]

        # D05: semantic verifier version upgrade invalidates unchanged tasks.
        verifier.verifier_version = "2"
        revision = runtime.load_plan(
            "load-v5",
            make_plan(
                [
                    make_task(
                        "t",
                        changed_acceptance,
                        outputs=["out/data.txt"],
                        title="Renamed title",
                        max_attempts=10,
                    )
                ],
                plan_version=5,
            ),
        )
        self.assertEqual(revision["invalidated"], ["t"])
        task = runtime.get("tasks", "t")
        self.assertEqual(task["candidate_generation"], 3)
        self.assertEqual(task["rule_set_version"], "1")
        self.assertEqual(task["verifier_version"], "2")
        self.assertEqual(task["status"], "ready")
        old = runtime.get("verifications", third_verif)
        assert old is not None
        self.assertEqual(old["verdict"], "passed")
        self.assertFalse(old["valid"])
        self.assertEqual(old["invalidated_reason"], "rule_or_verifier_version_changed")
        self.complete_flow(runtime, "t", "v5", refs)
        latest_task = runtime.get("tasks", "t")
        self.assertEqual(latest_task["status"], "completed")
        self.assertEqual(latest_task["candidate_generation"], 4)
        new_verification = runtime.get(
            "verifications", latest_task["completion_verification_id"]
        )
        assert new_verification is not None
        self.assertEqual(new_verification["verifier_version"], "2")
        self.assertEqual(new_verification["verdict"], "passed")
        # A further semantic upgrade is detected even when the same immutable
        # plan snapshot/version is reloaded (no duplicate plan row created).
        verifier.verifier_version = "3"
        same_snapshot_revision = runtime.load_plan(
            "load-v5-same-version",
            make_plan(
                [
                    make_task(
                        "t",
                        changed_acceptance,
                        outputs=["out/data.txt"],
                        title="Renamed title",
                        max_attempts=10,
                    )
                ],
                plan_version=5,
            ),
        )
        self.assertEqual(same_snapshot_revision["invalidated"], ["t"])
        task_after_upgrade = runtime.get("tasks", "t")
        self.assertEqual(task_after_upgrade["status"], "ready")
        self.assertEqual(task_after_upgrade["candidate_generation"], 4)
        self.assertEqual(task_after_upgrade["rule_set_version"], "1")
        self.assertEqual(task_after_upgrade["verifier_version"], "3")
        self.assertEqual(len(runtime.items("plans")), 5)

    # ------------------------------------------------------------------
    # Compatibility and Effect safety
    # ------------------------------------------------------------------
    def test_historical_custom_policy_rows_survive_deterministic_policy_and_revalidation(self) -> None:
        self.write("out/real.txt", "real\n")
        legacy_plan = make_plan(
            [make_task("legacy", [{"id": "exists", "type": "file_exists", "path": "out/real.txt"}], outputs=["out/real.txt"])]
        )
        legacy = self.runtime(LegacyVerifier(), name="legacy")
        legacy.load_plan("legacy-load", legacy_plan)
        fake_ref = {"path": "out/does-not-exist.txt", "sha256": "a" * 64}
        self.complete_flow(legacy, "legacy", "legacy", [fake_ref], evidence={"ok": True})
        legacy_task = legacy.get("tasks", "legacy")
        self.assertEqual(legacy_task["status"], "completed")
        legacy_verif_id = legacy_task["completion_verification_id"]
        self.assertIsNone(legacy.get("verifications", legacy_verif_id)["verifier_kind"])
        legacy.close()

        # Reopen the same ledger with a deterministic policy and a new plan
        # version.  The old custom-policy row is carried forward and is not
        # invalidated by deterministic revalidation (it has no deterministic
        # evidence to reinterpret); a new deterministic task still works.
        deterministic = self.runtime(DeterministicVerifier(), name="legacy")
        deterministic.recover("legacy-recover")
        deterministic.release_dispatch(
            "legacy-release",
            recovery_key="legacy-recover",
            authority="operator",
            evidence={
                "kind": "operator_release",
                "operator_id": "test-operator",
                "recovery_key": "legacy-recover",
            },
        )
        deterministic.load_plan(
            "legacy-v2-load",
            make_plan(
                [
                    make_task(
                        "legacy",
                        [{"id": "exists", "type": "file_exists", "path": "out/real.txt"}],
                        outputs=["out/real.txt"],
                    ),
                    make_task(
                        "new-task",
                        [{"id": "exists-new", "type": "file_exists", "path": "out/real.txt"}],
                        outputs=["out/real.txt"],
                    ),
                ],
                plan_version=2,
            ),
        )
        self.assertEqual(deterministic.get("tasks", "legacy")["status"], "completed")
        report = deterministic.revalidate_evidence("legacy-revalidate")
        self.assertEqual(report["invalidated"], [])
        self.assertEqual(report["checked"], [])
        self.assertEqual(deterministic.get("tasks", "legacy")["completion_verification_id"], legacy_verif_id)
        self.assertTrue(deterministic.get("verifications", legacy_verif_id)["valid"])
        self.complete_flow(
            deterministic,
            "new-task",
            "new",
            collect_artifacts(self.workspace, ["out/real.txt"]),
        )
        self.assertEqual(deterministic.get("tasks", "new-task")["status"], "completed")

    def test_invalidation_closes_effect_ingress_without_opening_or_reauthorizing_effects(self) -> None:
        self.write("out/a.txt", "a1\n")
        self.write("out/b.txt", "b1\n")
        plan = make_plan(
            [
                make_task(
                    "a",
                    [
                        {
                            "id": "hash-a",
                            "type": "file_hash",
                            "path": "out/a.txt",
                            "sha256": self.sha("out/a.txt"),
                        }
                    ],
                    outputs=["out/a.txt"],
                ),
                make_task(
                    "b",
                    [{"id": "exists-b", "type": "file_exists", "path": "out/b.txt"}],
                    depends_on=["a"],
                    inputs=["out/a.txt"],
                    outputs=["out/b.txt"],
                ),
            ]
        )
        verifier = DeterministicVerifier()
        runtime = self.runtime(verifier)
        runtime.load_plan("load-effect-safe", plan)
        self.complete_flow(
            runtime, "a", "a1", collect_artifacts(self.workspace, ["out/a.txt"])
        )
        worker_b = runtime.start_worker("b1-worker", "b")
        effect = runtime.prepare_effect(
            "b1-prepare", worker_b["attempt_id"], "op-b", {"value": 1}
        )
        auth = runtime.authorize_effect(
            "b1-authorize",
            effect["id"],
            worker_b["attempt_id"],
            dedupe_until=self.clock.value + 60,
            acceptance_deadline=self.clock.value + 50,
        )
        self.assertTrue(auth.get("authorized", True))
        effect_before = runtime.get("effects", effect["id"])
        auths_before = runtime.items("effect_authorizations")
        self.assertEqual(len(auths_before), 1)
        self.assertEqual(effect_before["outcome"], "unknown")
        # Upstream evidence changes while B is running with an authorized but
        # not-yet-dispatched Effect.
        self.write("out/a.txt", "a2\n")
        report = runtime.revalidate_evidence("revalidate-effect-safe")
        self.assertEqual(report["invalidated"], ["a", "b"])
        task_b = runtime.get("tasks", "b")
        self.assertEqual(task_b["status"], "blocked")
        self.assertEqual(task_b["blocked_reason"], "upstream_invalidated")
        self.assertEqual(task_b["candidate_generation"], 1)
        self.assertIsNone(task_b["candidate_attempt_id"])
        self.assertEqual(
            runtime.get("activity_attempts", worker_b["attempt_id"])["status"],
            "cancelled",
        )
        # Effects/authorizations are never automatically opened, consumed or
        # reauthorized by invalidation; the old authorization cannot be claimed.
        self.assertEqual(runtime.get("effects", effect["id"]), effect_before)
        self.assertEqual(runtime.items("effect_authorizations"), auths_before)
        called: list[str] = []

        def sender() -> dict:
            called.append("sent")
            return {"ok": True}

        with self.assertRaises(ValueError):
            runtime.claim_dispatch(
                "old-auth-claim",
                auth["authorization_id"],
                acceptance_deadline=self.clock.value + 50,
            )
        self.assertEqual(called, [])
        self.assertEqual(runtime.items("effects"), [effect_before])
        self.assertEqual(runtime.items("effect_authorizations"), auths_before)
        self.assertEqual(
            runtime.get("effects", effect["id"])["outcome"],
            "unknown",
        )

    def test_completion_transaction_guards_c07_c08_c01_still_hold(self) -> None:
        self.write("out/data.txt", "guard\n")
        hash_value = self.sha("out/data.txt")
        plan = make_plan(
            [
                make_task(
                    "t",
                    [
                        {"id": "exists", "type": "file_exists", "path": "out/data.txt"},
                        {
                            "id": "hash",
                            "type": "file_hash",
                            "path": "out/data.txt",
                            "sha256": hash_value,
                        },
                    ],
                    outputs=["out/data.txt"],
                )
            ]
        )
        # C07: unresolved Effect blocks completion even if deterministic rules pass.
        verifier = DeterministicVerifier()
        runtime = self.runtime(verifier, name="guard-c07")
        runtime.load_plan("load-c07", plan)
        worker = runtime.start_worker("w-c07", "t")
        effect = runtime.prepare_effect(
            "prep-c07", worker["attempt_id"], "op-guard", {"n": 1}
        )
        runtime.authorize_effect(
            "auth-c07",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=self.clock.value + 60,
            acceptance_deadline=self.clock.value + 50,
        )
        runtime.submit_candidate(
            "c-c07", worker["attempt_id"], collect_artifacts(self.workspace, ["out/data.txt"])
        )
        v = runtime.start_verifier("v-c07", "t")
        with self.assertRaises(ValueError):
            runtime.complete("done-c07", v["attempt_id"], {})
        self.assertEqual(runtime.get("tasks", "t")["status"], "verifying")
        self.assertIsNone(runtime.get("tasks", "t")["completion_verification_id"])
        self.assertEqual(runtime.get("effects", effect["id"])["outcome"], "unknown")

        # C08: cancellation submitted before completion wins.
        runtime2 = self.runtime(DeterministicVerifier(), name="guard-c08")
        runtime2.load_plan("load-c08", plan)
        worker2 = runtime2.start_worker("w-c08", "t")
        runtime2.submit_candidate(
            "c-c08", worker2["attempt_id"], collect_artifacts(self.workspace, ["out/data.txt"])
        )
        v2 = runtime2.start_verifier("v-c08", "t")
        runtime2.request_cancel("cancel-c08", "t")
        with self.assertRaises(ValueError):
            runtime2.complete("done-c08", v2["attempt_id"], {})
        self.assertEqual(runtime2.get("tasks", "t")["status"], "verifying")
        self.assertTrue(runtime2.get("tasks", "t")["cancel_requested"])
        self.assertIsNone(runtime2.get("tasks", "t")["completion_verification_id"])

        # C01: policy/verifier version mismatch prevents a passed completion.
        verifier3 = DeterministicVerifier()
        runtime3 = self.runtime(verifier3, name="guard-c01")
        runtime3.load_plan("load-c01", plan)
        worker3 = runtime3.start_worker("w-c01", "t")
        runtime3.submit_candidate(
            "c-c01", worker3["attempt_id"], collect_artifacts(self.workspace, ["out/data.txt"])
        )
        v3 = runtime3.start_verifier("v-c01", "t")
        verifier3.verifier_version = "9"
        with self.assertRaises(ValueError):
            runtime3.complete("done-c01", v3["attempt_id"], {})
        self.assertEqual(runtime3.get("tasks", "t")["status"], "verifying")
        self.assertIsNone(runtime3.get("tasks", "t")["completion_verification_id"])
        self.assertEqual(
            [
                row
                for row in runtime3.items("verifications")
                if row.get("task_id") == "t" and row.get("verdict") == "passed"
            ],
            [],
        )


if __name__ == "__main__":
    unittest.main()
