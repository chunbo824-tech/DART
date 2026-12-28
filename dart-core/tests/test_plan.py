"""Focused tests for frozen plan validation and operator command approval."""

from __future__ import annotations

import copy
import hashlib
import importlib.resources
import json
import os
import tempfile
import unittest
from pathlib import Path

from dart_core import authorize_command, validate_plan


SCHEMA_SHA256 = "39fc1962614b2cebff23bc28513a186c1295eff5740d6d6d5be9dd52fd0385e3"


def make_plan() -> dict:
    return {
        "schema_version": "1.0.0",
        "project_id": "demo",
        "plan_version": 1,
        "project": {
            "name": "DART plan test",
            "goal": "Validate a small local plan without executing commands.",
            "constraints": ["No real workers."],
        },
        "tasks": [
            {
                "id": "build",
                "title": "Build output",
                "type": "script",
                "worker": "fake-worker",
                "depends_on": [],
                "inputs": ["src/input.txt"],
                "outputs": ["out/result.txt"],
                "acceptance": [
                    {"id": "exists", "type": "file_exists", "path": "out/result.txt"}
                ],
                "timeout_seconds": 30,
                "max_attempts": 2,
            },
            {
                "id": "check",
                "title": "Check output",
                "type": "approval",
                "depends_on": ["build"],
                "inputs": ["out/result.txt"],
                "outputs": ["out/checked.txt"],
                "acceptance": [
                    {"id": "dep", "type": "dependency_check", "task_id": "build"}
                ],
                "timeout_seconds": 30,
                "max_attempts": 1,
            },
        ],
        "allowed_commands": {
            "verify": {
                "argv": ["verify-tool", "--check", "out/result.txt"],
                "cwd": ".",
                "timeout_seconds": 10,
            }
        },
    }


class PlanTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.workspace = Path(self.tmp.name)
        self.plan = make_plan()

    def assertInvalid(self, plan: dict, *, workspace: Path | None = None) -> None:
        with self.assertRaises(ValueError):
            validate_plan(plan, workspace or self.workspace)

    def test_frozen_schema_is_packaged_and_valid(self) -> None:
        resource = importlib.resources.files("dart_core").joinpath("plan.schema.json")
        raw = resource.read_bytes()
        self.assertEqual(hashlib.sha256(raw).hexdigest(), SCHEMA_SHA256)
        schema = json.loads(raw)
        self.assertEqual(schema["$schema"], "https://json-schema.org/draft/2020-12/schema")
        self.assertEqual(schema["$id"], "urn:dart:schema:plan:1.0.0")

    def test_valid_plan_is_returned_as_an_independent_copy(self) -> None:
        before = copy.deepcopy(self.plan)
        result = validate_plan(self.plan, self.workspace)
        self.assertEqual(result, before)
        self.assertIsNot(result, self.plan)
        self.assertEqual(self.plan, before)

    def test_schema_rejects_wrong_shape_and_runtime_fields(self) -> None:
        self.assertInvalid({"schema_version": "1.0.0"})
        extra = copy.deepcopy(self.plan)
        extra["tasks"][0]["status"] = "completed"
        self.assertInvalid(extra)
        no_worker = copy.deepcopy(self.plan)
        del no_worker["tasks"][0]["worker"]
        self.assertInvalid(no_worker)
        invalid_id = copy.deepcopy(self.plan)
        invalid_id["tasks"][0]["id"] = "1bad"
        self.assertInvalid(invalid_id)

    def test_task_and_per_task_acceptance_ids_are_unique(self) -> None:
        duplicate_task = copy.deepcopy(self.plan)
        duplicate_task["tasks"][1]["id"] = "build"
        duplicate_task["tasks"][1]["depends_on"] = []
        duplicate_task["tasks"][1]["acceptance"] = [
            {"id": "ok", "type": "human_review", "description": "Review it."}
        ]
        self.assertInvalid(duplicate_task)

        duplicate_rule = copy.deepcopy(self.plan)
        duplicate_rule["tasks"][0]["acceptance"].append(
            {"id": "exists", "type": "human_review", "description": "Review it."}
        )
        self.assertInvalid(duplicate_rule)

        shared_rule_name = copy.deepcopy(self.plan)
        shared_rule_name["tasks"][1]["acceptance"] = [
            {"id": "exists", "type": "dependency_check", "task_id": "build"}
        ]
        validate_plan(shared_rule_name, self.workspace)

    def test_dependencies_must_exist_and_form_a_dag(self) -> None:
        missing = copy.deepcopy(self.plan)
        missing["tasks"][0]["depends_on"] = ["missing"]
        self.assertInvalid(missing)

        self_dependency = copy.deepcopy(self.plan)
        self_dependency["tasks"][0]["depends_on"] = ["build"]
        self.assertInvalid(self_dependency)

        cycle = copy.deepcopy(self.plan)
        cycle["tasks"][0]["depends_on"] = ["check"]
        self.assertInvalid(cycle)

    def test_acceptance_references_are_checked(self) -> None:
        unknown_task = copy.deepcopy(self.plan)
        unknown_task["tasks"][1]["acceptance"][0]["task_id"] = "unknown"
        self.assertInvalid(unknown_task)

        undeclared_dependency = copy.deepcopy(self.plan)
        undeclared_dependency["tasks"][1]["depends_on"] = []
        self.assertInvalid(undeclared_dependency)

        unknown_command = copy.deepcopy(self.plan)
        unknown_command["tasks"][0]["acceptance"] = [
            {"id": "cmd", "type": "command_check", "command_id": "missing"}
        ]
        self.assertInvalid(unknown_command)

    def test_paths_must_be_normalized_workspace_relative_and_checked(self) -> None:
        bad_paths = [
            "C:/outside/x",
            "C:relative/x",
            "../outside",
            "a/../outside",
            "./a",
            "a/./b",
            "/absolute",
            "\\absolute",
            "a//b",
            "a\\b",
            ".",
            "a/\n/../x",
            "bad\x00name",
            "trailing.",
            "trailing ",
            "CON",
            "nul.txt",
            "folder/COM1.log",
            "folder/LPT9",
        ]
        for bad in bad_paths:
            with self.subTest(path=bad):
                plan = copy.deepcopy(self.plan)
                plan["tasks"][0]["inputs"] = [bad]
                self.assertInvalid(plan)

        for slot in ("outputs", "acceptance", "cwd"):
            with self.subTest(slot=slot):
                plan = copy.deepcopy(self.plan)
                if slot == "outputs":
                    plan["tasks"][0]["outputs"] = ["../escape"]
                elif slot == "acceptance":
                    plan["tasks"][0]["acceptance"][0]["path"] = "NUL.json"
                else:
                    plan["allowed_commands"]["verify"]["cwd"] = "../escape"
                self.assertInvalid(plan)

    def test_path_resolution_rejects_an_escaping_symlink(self) -> None:
        outside = self.workspace.parent / (self.workspace.name + "-outside")
        outside.mkdir()
        self.addCleanup(outside.rmdir)
        link = self.workspace / "linked"
        try:
            os.symlink(outside, link, target_is_directory=True)
        except (OSError, NotImplementedError) as exc:
            if os.name != "nt":
                self.skipTest(f"directory symlinks unavailable: {exc}")
            try:
                import _winapi

                _winapi.CreateJunction(str(outside), str(link))
            except (ImportError, OSError) as junction_exc:
                self.skipTest(f"directory links unavailable: {junction_exc}")
        plan = copy.deepcopy(self.plan)
        plan["tasks"][0]["outputs"] = ["linked/result.txt"]
        self.assertInvalid(plan)


class AuthorizationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.workspace = Path(self.tmp.name)
        self.plan = make_plan()
        self.executable = self.workspace / "verify-tool.exe"
        self.executable.write_bytes(b"fake worker bytes; never executed")
        self.plan["tasks"][0]["acceptance"] = [
            {"id": "cmd", "type": "command_check", "command_id": "verify"}
        ]
        self.plan["allowed_commands"]["verify"] = {
            "argv": [str(self.executable), "--check", "out/result.txt"],
            "cwd": ".",
            "timeout_seconds": 10,
        }
        self.policy = {
            "verify": {
                "executable": str(self.executable),
                "argv": list(self.plan["allowed_commands"]["verify"]["argv"]),
                "cwd": ".",
                "sha256": hashlib.sha256(self.executable.read_bytes()).hexdigest(),
                "timeout_seconds": 10,
            }
        }

    def test_exact_trusted_policy_returns_canonical_authorization(self) -> None:
        result = authorize_command(
            self.plan, "verify", self.workspace, self.policy
        )
        self.assertEqual(result["command_id"], "verify")
        self.assertEqual(result["executable"], str(self.executable.resolve()))
        self.assertEqual(result["argv"], self.policy["verify"]["argv"])
        self.assertEqual(result["cwd"], str(self.workspace.resolve()))
        self.assertEqual(result["sha256"], self.policy["verify"]["sha256"])
        self.assertEqual(result["timeout_seconds"], 10)
        self.assertFalse((self.workspace / "marker").exists())

    def test_plan_alone_or_missing_policy_never_authorizes(self) -> None:
        with self.assertRaises(ValueError):
            authorize_command(self.plan, "verify", self.workspace, {})
        with self.assertRaises(ValueError):
            authorize_command(self.plan, "unknown", self.workspace, self.policy)
        with self.assertRaises(ValueError):
            authorize_command(self.plan, "verify", self.workspace, [])

    def test_every_policy_binding_mismatch_is_rejected(self) -> None:
        wrong_executable = self.workspace / "other-tool.exe"
        wrong_executable.write_bytes(b"other fake bytes")
        changes = {
            "argv": ["--check", "out/result.txt"],
            "cwd": "other",
            "executable": "verify-tool.exe",
            "sha256": "0" * 64,
            "timeout_seconds": 11,
        }
        for key, value in changes.items():
            with self.subTest(key=key):
                policy = copy.deepcopy(self.policy)
                policy["verify"][key] = value
                with self.assertRaises(ValueError):
                    authorize_command(self.plan, "verify", self.workspace, policy)

        policy = copy.deepcopy(self.policy)
        policy["verify"]["executable"] = str(wrong_executable)
        with self.assertRaises(ValueError):
            authorize_command(self.plan, "verify", self.workspace, policy)

    def test_cwd_must_exist_and_argv0_must_name_the_executable(self) -> None:
        missing_cwd = copy.deepcopy(self.plan)
        missing_cwd["allowed_commands"]["verify"]["cwd"] = "missing"
        policy = copy.deepcopy(self.policy)
        policy["verify"]["cwd"] = "missing"
        with self.assertRaises(ValueError):
            authorize_command(missing_cwd, "verify", self.workspace, policy)

        wrong_argv0 = copy.deepcopy(self.plan)
        wrong_argv0["allowed_commands"]["verify"]["argv"][0] = "not-the-tool"
        policy = copy.deepcopy(self.policy)
        policy["verify"]["argv"][0] = "not-the-tool"
        with self.assertRaises(ValueError):
            authorize_command(wrong_argv0, "verify", self.workspace, policy)


if __name__ == "__main__":
    unittest.main()
