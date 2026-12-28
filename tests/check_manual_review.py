"""Isolated checks for the single human_review control action.

Every test uses a temporary Manager home, project root and SQLite ledger.
The real %LOCALAPPDATA% DART state and real project ledgers are never touched.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "runtime"), str(ROOT / "dart-core")]

import control  # noqa: E402
import manual_review  # noqa: E402
from dart_core.runtime import LocalRuntime  # noqa: E402
from dart_core.store import Store  # noqa: E402


def _task(identifier: str, output: str, *, human: int = 1, extra=()):
    return {
        "id": identifier,
        "title": f"Task {identifier}",
        "type": "agent",
        "worker": "manual",
        "depends_on": [],
        "inputs": [],
        "outputs": [output],
        "acceptance": [
            *[
                {
                    "id": f"review-{index + 1}",
                    "type": "human_review",
                    "description": f"Review {output} ({index + 1})",
                }
                for index in range(human)
            ],
            *extra,
        ],
        "timeout_seconds": 7200,
        "max_attempts": 1,
    }


class ManualReviewChecks(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="dart-manual-review-")
        self.addCleanup(self._tmp.cleanup)
        base = Path(self._tmp.name)
        self.manager = base / "Manager"
        self.project = base / "Project"
        self.project.mkdir()
        self._saved = {
            name: getattr(control, name)
            for name in ("HOME", "CONFIG", "PROJECTS", "HOOK", "STATE")
        }
        self.addCleanup(self._restore)
        control.HOME = self.manager
        control.CONFIG = self.manager / "config"
        control.PROJECTS = control.CONFIG / "projects.json"
        control.HOOK = control.CONFIG / "hook.json"
        control.STATE = self.manager / "state"
        plan = {
            "schema_version": "1.0.0",
            "project_id": "manual-review-isolated",
            "plan_version": 1,
            "project": {
                "name": "Manual review isolated checks",
                "goal": "Verify real approve/reject wiring on a temporary ledger.",
                "constraints": ["No real account, user configuration or external effect."],
            },
            "tasks": [
                _task("Approve", "approve.md"),
                _task("Reject", "reject.md"),
                _task("Multiple", "multiple.md", human=2),
                _task(
                    "Gated",
                    "gated.md",
                    extra=[
                        {
                            "id": "needs-file",
                            "type": "file_exists",
                            "path": "required.txt",
                        }
                    ],
                ),
                _task("Other", "other.md"),
            ],
        }
        (self.project / "plan.v1.json").write_text(
            json.dumps(plan, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        self.pid = control.command(
            {"action": "bind", "root": str(self.project)}
        )["id"]

    def _restore(self):
        for name, value in self._saved.items():
            setattr(control, name, value)

    def binding(self):
        return control.load(control.PROJECTS, {})[self.pid]

    def inspect(self, **extra):
        return control.command({"action": "inspect", "id": self.pid, **extra})

    def ledger(self):
        binding = self.binding()
        with Store(binding["database"], read_only=True) as store:
            state = store.read_consistent_state()
        return state, state["tables"]

    def task_row(self, tables, task_id):
        return next(row for row in tables["tasks"] if row.get("id") == task_id)

    def candidate_row(self, tables, task_id):
        task = self.task_row(tables, task_id)
        return next(
            row for row in tables["candidates"] if row.get("id") == task["candidate_id"]
        )

    def begin_and_candidate(self, task_id, output, data=None):
        snap = control.command(
            {
                "action": "begin",
                "id": self.pid,
                "task": task_id,
                "session": "session-" + task_id.lower(),
            }
        )
        active = snap["active"]
        self.assertEqual(task_id, active["task"])
        data = data if data is not None else f"artifact for {task_id}\n".encode("utf-8")
        target = self.project / output
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        snap = control.command(
            {"action": "candidate", "id": self.pid, "run": active["run"]}
        )
        return snap, hashlib.sha256(data).hexdigest()

    def review(self, task_id, candidate_id, decision, reason=""):
        args = {
            "action": "review",
            "id": self.pid,
            "task": task_id,
            "candidateId": candidate_id,
            "decision": decision,
            "reason": reason,
        }
        return control.command(args)

    def assertReviewError(self, code, task_id, candidate_id, decision, reason=""):
        with self.assertRaises(ValueError) as caught:
            self.review(task_id, candidate_id, decision, reason)
        self.assertEqual(code, str(caught.exception))

    def decisions(self, tables):
        return [
            row
            for row in tables["runtime_meta"]
            if row.get("kind") == manual_review.REVIEW_KIND
        ]

    def gate(self, tables):
        return next(
            row for row in tables["runtime_meta"] if row.get("id") == "dispatch_gate"
        )

    # ------------------------------------------------------------------
    def test_revalidate_carried_approval(self):
        self._check_carried_approval(False)

    def test_carried_approval_cannot_hide_changed_file(self):
        self._check_carried_approval(True)

    def _check_carried_approval(self, tamper):
        snap, _ = self.begin_and_candidate("Approve", "approve.md")
        self.review("Approve", snap["review"]["candidateId"], "approve", "verified")
        ps = control.load(control.PROJECTS)
        b = ps[self.pid]
        plan = control.project_state(b)["tables"]["plans"][0]["plan"]
        plan["plan_version"] = 2
        plan["tasks"].append(dict(_task("Next", "next.md"), depends_on=["Approve"]))
        rt = control.execution(b)
        try:
            rt.load_plan("revision", plan)
            rt.store.checkpoint()
        finally:
            rt.close()
        b["version"] = 2
        control.save(control.PROJECTS, ps)
        snap, _ = self.begin_and_candidate("Next", "next.md")
        if tamper:
            (self.project / "approve.md").write_text("different", encoding="utf-8")
            self.assertReviewError("REVIEW_CONFLICT", "Next", snap["review"]["candidateId"], "approve", "verified")
            self.assertFalse(any(t["status"] == "completed" for t in self.inspect()["tasks"]))
            return
        self.review("Next", snap["review"]["candidateId"], "approve", "verified")
        self.assertEqual(["completed", "completed"], sorted(t["status"] for t in self.inspect()["tasks"]
                         if t["id"] in ("Approve", "Next")))

    def test_approve_tamper_duplicate_and_no_other_dispatch(self):
        initial = self.inspect()
        self.assertIsNone(initial["review"])
        self.assertEqual(
            "ready", next(t["status"] for t in initial["tasks"] if t["id"] == "Approve")
        )

        snap, digest = self.begin_and_candidate("Approve", "approve.md")
        _, tables = self.ledger()
        task = self.task_row(tables, "Approve")
        candidate = self.candidate_row(tables, "Approve")
        self.assertEqual("verifying", task["status"])
        review = snap["review"]
        self.assertIsNotNone(review)
        self.assertEqual("Approve", review["task"])
        self.assertEqual(candidate["id"], review["candidateId"])
        self.assertEqual(
            [{"path": "approve.md", "sha256": digest}], review["artifacts"]
        )
        self.assertEqual("review-1", review["ruleId"])

        # Stale / mismatched arguments and invalid decisions leave no records.
        self.assertReviewError(
            "REVIEW_STALE", "Approve", "cand_missing", "approve", "ok"
        )
        self.assertReviewError(
            "REVIEW_STALE", "Other", candidate["id"], "approve", "ok"
        )
        self.assertReviewError(
            "REVIEW_DECISION", "Approve", candidate["id"], "maybe", "ok"
        )
        self.assertReviewError(
            "REVIEW_REASON_REQUIRED", "Approve", candidate["id"], "approve", "   "
        )
        self.assertReviewError(
            "REVIEW_REASON_REQUIRED", "Approve", candidate["id"], "approve", ""
        )
        _, unchanged = self.ledger()
        self.assertEqual([], unchanged["verifications"])
        self.assertEqual([], self.decisions(unchanged))

        # Tampered content cannot be approved and does not start verification.
        target = self.project / "approve.md"
        original = target.read_bytes()
        target.write_bytes(original + b"tampered")
        self.assertReviewError(
            "REVIEW_ARTIFACT", "Approve", candidate["id"], "approve", "looks good"
        )
        _, tampered = self.ledger()
        self.assertEqual([], tampered["verifications"])
        self.assertEqual([], self.decisions(tampered))
        self.assertEqual("verifying", self.task_row(tampered, "Approve")["status"])
        self.assertIsNotNone(self.inspect()["review"])

        # Restored evidence is approved through real core verification.
        target.write_bytes(original)
        snap = self.review("Approve", candidate["id"], "approve", "looks good")
        self.assertIsNone(snap["review"])
        self.assertEqual(
            "completed",
            next(t["status"] for t in snap["tasks"] if t["id"] == "Approve"),
        )
        self.assertEqual(
            "ready", next(t["status"] for t in snap["tasks"] if t["id"] == "Other")
        )
        _, tables = self.ledger()
        task = self.task_row(tables, "Approve")
        self.assertEqual("completed", task["status"])
        verifications = [
            row for row in tables["verifications"] if row.get("task_id") == "Approve"
        ]
        self.assertEqual(1, len(verifications))
        verification = verifications[0]
        self.assertEqual(task["completion_verification_id"], verification["id"])
        self.assertEqual("passed", verification["verdict"])
        self.assertEqual("deterministic", verification["verifier_kind"])
        human = [
            row for row in verification["rule_results"] if row["rule_id"] == "review-1"
        ]
        self.assertEqual(1, len(human))
        self.assertEqual("passed", human[0]["verdict"])
        refs = human[0]["evidence_refs"]
        auto = [row for row in refs if row.get("kind") == "human_review"]
        manual = [row for row in refs if row.get("kind") == "manual_review_decision"]
        self.assertEqual(1, len(auto))
        self.assertEqual(candidate["id"], auto[0]["candidate_id"])
        self.assertEqual("Approve", auto[0]["task_id"])
        self.assertRegex(auto[0]["record_sha256"], r"^[a-f0-9]{64}$")
        self.assertEqual(manual_review.REVIEWER, auto[0]["approver"])
        self.assertEqual(1, len(manual))
        self.assertEqual("approve", manual[0]["decision"])
        self.assertEqual("looks good", manual[0]["reason"])
        self.assertEqual(
            [{"path": "approve.md", "sha256": digest}], manual[0]["artifacts"]
        )

        decisions = self.decisions(tables)
        self.assertEqual(1, len(decisions))
        row = decisions[0]
        self.assertEqual("approve", row["decision"])
        self.assertEqual("looks good", row["reason"])
        self.assertEqual(candidate["id"], row["candidate_id"])
        self.assertEqual("Approve", row["task_id"])
        self.assertEqual(review["ruleId"], row["rule_id"])
        self.assertEqual(candidate["artifacts_digest"], row["artifacts_digest"])
        self.assertEqual([{"path": "approve.md", "sha256": digest}], row["artifacts"])

        # No other task is dispatched, and the gate is closed again afterwards.
        self.assertEqual("closed", self.gate(tables)["status"])
        self.assertEqual(
            [],
            [
                attempt
                for attempt in tables["activity_attempts"]
                if attempt.get("task_id") == "Other"
            ],
        )
        self.assertEqual(
            1,
            len(
                [
                    attempt
                    for attempt in tables["activity_attempts"]
                    if attempt.get("task_id") == "Approve"
                    and attempt.get("kind") == "worker"
                ]
            ),
        )
        self.assertEqual(
            1,
            len(
                [
                    attempt
                    for attempt in tables["activity_attempts"]
                    if attempt.get("task_id") == "Approve"
                    and attempt.get("kind") == "verifier"
                ]
            ),
        )

        # Repeating either decision must not add records or attempts.
        self.assertReviewError(
            "REVIEW_ALREADY_DECIDED",
            "Approve",
            candidate["id"],
            "approve",
            "looks good",
        )
        self.assertReviewError(
            "REVIEW_ALREADY_DECIDED",
            "Approve",
            candidate["id"],
            "reject",
            "changed mind",
        )
        self.assertReviewError(
            "REVIEW_STALE", "Approve", "cand_old", "approve", "looks good"
        )
        _, repeated = self.ledger()
        self.assertEqual(
            len(tables["verifications"]), len(repeated["verifications"])
        )
        self.assertEqual(
            len(tables["activity_attempts"]), len(repeated["activity_attempts"])
        )
        self.assertEqual(self.decisions(tables), self.decisions(repeated))

        # The durable decision is live trusted evidence for core revalidation
        # and a later content change is still detected by the core.
        binding = self.binding()
        runtime = LocalRuntime(Path(binding["database"]), Path(binding["root"]))
        try:
            runtime.trusted_verifier = manual_review.build_verifier(
                runtime, runtime.get("tasks", "Approve")
            )
            report = runtime.revalidate_evidence("manual-review-revalidate-ok")
            self.assertEqual([], report["invalidated"])
            target.write_bytes(original + b"later")
            report = runtime.revalidate_evidence("manual-review-revalidate-tampered")
            self.assertEqual(["Approve"], report["invalidated"])
        finally:
            runtime.close()

    def test_reject_is_a_real_failed_verification_and_is_final(self):
        snap, _ = self.begin_and_candidate("Reject", "reject.md")
        _, tables = self.ledger()
        task = self.task_row(tables, "Reject")
        candidate = self.candidate_row(tables, "Reject")
        self.assertEqual("Reject", snap["review"]["task"])
        self.assertEqual(candidate["id"], snap["review"]["candidateId"])

        target = self.project / "reject.md"
        original = target.read_bytes()
        target.write_bytes(b"changed before reject")
        self.assertReviewError(
            "REVIEW_ARTIFACT", "Reject", candidate["id"], "reject", "not acceptable"
        )
        _, tampered = self.ledger()
        self.assertEqual([], tampered["verifications"])
        self.assertEqual([], self.decisions(tampered))
        target.write_bytes(original)

        self.assertReviewError(
            "REVIEW_REASON_REQUIRED", "Reject", candidate["id"], "reject", "   "
        )
        _, unchanged = self.ledger()
        self.assertEqual([], unchanged["verifications"])
        self.assertEqual([], self.decisions(unchanged))

        snap = self.review(
            "Reject", candidate["id"], "reject", "missing evidence"
        )
        self.assertIsNone(snap["review"])
        self.assertEqual(
            "verifying",
            next(t["status"] for t in snap["tasks"] if t["id"] == "Reject"),
        )
        self.assertEqual(
            "ready", next(t["status"] for t in snap["tasks"] if t["id"] == "Other")
        )
        _, tables = self.ledger()
        task = self.task_row(tables, "Reject")
        self.assertEqual("verifying", task["status"])
        self.assertIsNone(task.get("completion_verification_id"))
        verifications = [
            row for row in tables["verifications"] if row.get("task_id") == "Reject"
        ]
        self.assertEqual(1, len(verifications))
        verification = verifications[0]
        self.assertEqual("failed", verification["verdict"])
        human = [
            row for row in verification["rule_results"] if row["rule_id"] == "review-1"
        ]
        self.assertEqual(1, len(human))
        self.assertEqual("failed", human[0]["verdict"])
        self.assertEqual("blocked_review", human[0]["reason"])
        self.assertEqual("rejected", human[0]["detail"]["status"])
        decisions = self.decisions(tables)
        self.assertEqual(1, len(decisions))
        self.assertEqual("reject", decisions[0]["decision"])
        self.assertEqual("missing evidence", decisions[0]["reason"])
        self.assertEqual("closed", self.gate(tables)["status"])
        self.assertEqual(
            [],
            [
                attempt
                for attempt in tables["activity_attempts"]
                if attempt.get("task_id") == "Other"
            ],
        )

        self.assertReviewError(
            "REVIEW_ALREADY_DECIDED",
            "Reject",
            candidate["id"],
            "reject",
            "missing evidence",
        )
        self.assertReviewError(
            "REVIEW_ALREADY_DECIDED",
            "Reject",
            candidate["id"],
            "approve",
            "changed mind",
        )
        _, repeated = self.ledger()
        self.assertEqual(len(tables["verifications"]), len(repeated["verifications"]))
        self.assertEqual(
            len(tables["activity_attempts"]), len(repeated["activity_attempts"])
        )
        self.assertEqual(self.decisions(tables), self.decisions(repeated))

    def test_multiple_human_rules_are_not_silently_collapsed(self):
        snap, _ = self.begin_and_candidate("Multiple", "multiple.md")
        self.assertIsNone(snap["review"])
        _, tables = self.ledger()
        candidate = self.candidate_row(tables, "Multiple")
        self.assertReviewError(
            "REVIEW_RULE", "Multiple", candidate["id"], "approve", "ok"
        )
        _, unchanged = self.ledger()
        self.assertEqual([], unchanged["verifications"])
        self.assertEqual([], self.decisions(unchanged))
        self.assertEqual("verifying", self.task_row(unchanged, "Multiple")["status"])

    def test_approve_cannot_bypass_other_failing_acceptance_rules(self):
        self.begin_and_candidate("Gated", "gated.md")
        _, tables = self.ledger()
        candidate = self.candidate_row(tables, "Gated")
        self.assertReviewError(
            "REVIEW_FAILED", "Gated", candidate["id"], "approve", "human ok"
        )
        snap = self.inspect()
        self.assertIsNone(snap["review"])
        self.assertEqual(
            "verifying",
            next(t["status"] for t in snap["tasks"] if t["id"] == "Gated"),
        )
        _, tables = self.ledger()
        task = self.task_row(tables, "Gated")
        self.assertEqual("verifying", task["status"])
        self.assertIsNone(task.get("completion_verification_id"))
        verification = next(
            row for row in tables["verifications"] if row.get("task_id") == "Gated"
        )
        self.assertEqual("failed", verification["verdict"])
        rules = {row["rule_id"]: row for row in verification["rule_results"]}
        self.assertEqual("passed", rules["review-1"]["verdict"])
        self.assertEqual("failed", rules["needs-file"]["verdict"])
        self.assertEqual("closed", self.gate(tables)["status"])
        self.assertReviewError(
            "REVIEW_ALREADY_DECIDED", "Gated", candidate["id"], "approve", "human ok"
        )

    def test_interrupted_review_resumes_same_decision_and_blocks_flip(self):
        self.begin_and_candidate("Approve", "approve.md")
        _, tables = self.ledger()
        candidate = self.candidate_row(tables, "Approve")
        original = LocalRuntime.complete

        def interrupted(self, *args, **kwargs):
            raise RuntimeError("injected interruption before completion")

        LocalRuntime.complete = interrupted
        try:
            with self.assertRaises(RuntimeError):
                self.review("Approve", candidate["id"], "approve", "looks good")
        finally:
            LocalRuntime.complete = original

        interrupted_snap = self.inspect()
        self.assertIsNotNone(interrupted_snap["review"])
        _, partial = self.ledger()
        task = self.task_row(partial, "Approve")
        self.assertEqual("verifying", task["status"])
        self.assertEqual([], partial["verifications"])
        self.assertEqual(1, len(self.decisions(partial)))
        self.assertEqual(
            1,
            len(
                [
                    attempt
                    for attempt in partial["activity_attempts"]
                    if attempt.get("task_id") == "Approve"
                    and attempt.get("kind") == "verifier"
                ]
            ),
        )
        self.assertEqual("closed", self.gate(partial)["status"])
        self.assertReviewError(
            "REVIEW_ALREADY_DECIDED",
            "Approve",
            candidate["id"],
            "reject",
            "flip after interruption",
        )

        snap = self.review("Approve", candidate["id"], "approve", "looks good")
        self.assertIsNone(snap["review"])
        self.assertEqual(
            "completed",
            next(t["status"] for t in snap["tasks"] if t["id"] == "Approve"),
        )
        _, final = self.ledger()
        self.assertEqual(1, len(self.decisions(final)))
        self.assertEqual(
            1,
            len(
                [
                    attempt
                    for attempt in final["activity_attempts"]
                    if attempt.get("task_id") == "Approve"
                    and attempt.get("kind") == "verifier"
                ]
            ),
        )
        self.assertEqual(
            1,
            len(
                [
                    row
                    for row in final["verifications"]
                    if row.get("task_id") == "Approve"
                ]
            ),
        )
        self.assertEqual("closed", self.gate(final)["status"])

    def test_review_keeps_another_active_attempt_and_does_not_dispatch_it(self):
        _, digest = self.begin_and_candidate("Approve", "approve.md")
        _, tables = self.ledger()
        candidate = self.candidate_row(tables, "Approve")
        started = control.command(
            {
                "action": "begin",
                "id": self.pid,
                "task": "Other",
                "session": "session-other",
            }
        )
        active = started["active"]
        self.assertEqual("Other", active["task"])
        self.assertEqual("Approve", started["review"]["task"])
        snap = self.review("Approve", candidate["id"], "approve", "looks good")
        self.assertIsNone(snap["review"])
        statuses = {task["id"]: task["status"] for task in snap["tasks"]}
        self.assertEqual("completed", statuses["Approve"])
        self.assertEqual("running", statuses["Other"])
        self.assertEqual(active, snap["active"])
        self.assertEqual(active, self.binding()["active"])
        _, tables = self.ledger()
        other_attempts = [
            attempt
            for attempt in tables["activity_attempts"]
            if attempt.get("task_id") == "Other"
        ]
        self.assertEqual(1, len(other_attempts))
        self.assertEqual("worker", other_attempts[0]["kind"])
        self.assertEqual("started", other_attempts[0]["status"])
        self.assertEqual("closed", self.gate(tables)["status"])
        decision = self.decisions(tables)[0]
        self.assertEqual(candidate["artifacts_digest"], decision["artifacts_digest"])
        self.assertEqual(
            [{"path": "approve.md", "sha256": digest}], decision["artifacts"]
        )

    def test_cli_script_layout_uses_the_same_review_contract(self):
        base = Path(self._tmp.name) / "cli"
        layout = base / "Manager" / "versions" / "test"
        layout.mkdir(parents=True)
        for name in ("control.py", "manual_review.py", "codex_config.py"):
            shutil.copy2(ROOT / "runtime" / name, layout / name)
        shutil.copytree(ROOT / "dart-core" / "dart_core", layout / "dart_core")
        project = base / "Project"
        project.mkdir()
        shutil.copy2(self.project / "plan.v1.json", project / "plan.v1.json")

        def cli(payload):
            proc = subprocess.run(
                [sys.executable, "-B", "-c", "import sys,runpy;sys.path.insert(0,sys.argv[1]);runpy.run_path(sys.argv[1]+'/control.py',run_name='__main__')", str(layout)],
                input=json.dumps(payload),
                capture_output=True,
                text=True,
                encoding="utf-8",
                timeout=120,
            )
            self.assertEqual(0, proc.returncode, proc.stderr)
            return json.loads(proc.stdout)

        bound = cli({"action": "bind", "root": str(project)})
        self.assertNotIn("error", bound)
        project_id = bound["result"]["id"]
        started = cli(
            {
                "action": "begin",
                "id": project_id,
                "task": "Approve",
                "session": "session-cli",
            }
        )
        self.assertNotIn("error", started)
        active = started["result"]["active"]
        data = b"cli artifact\n"
        (project / "approve.md").write_bytes(data)
        snap = cli(
            {
                "action": "candidate",
                "id": project_id,
                "run": active["run"],
            }
        )
        self.assertNotIn("error", snap)
        review = snap["result"]["review"]
        self.assertEqual("Approve", review["task"])
        self.assertEqual(
            [{"path": "approve.md", "sha256": hashlib.sha256(data).hexdigest()}],
            review["artifacts"],
        )
        missing_reason = cli(
            {
                "action": "review",
                "id": project_id,
                "task": "Approve",
                "candidateId": review["candidateId"],
                "decision": "approve",
                "reason": " ",
                "confirm": True,
            }
        )
        self.assertEqual("REVIEW_REASON_REQUIRED", missing_reason["error"])
        approved = cli(
            {
                "action": "review",
                "id": project_id,
                "task": "Approve",
                "candidateId": review["candidateId"],
                "decision": "approve",
                "reason": "checked via cli",
                "confirm": True,
            }
        )
        self.assertNotIn("error", approved)
        self.assertIsNone(approved["result"]["review"])
        self.assertEqual(
            "completed",
            next(
                task["status"]
                for task in approved["result"]["tasks"]
                if task["id"] == "Approve"
            ),
        )
        duplicate = cli(
            {
                "action": "review",
                "id": project_id,
                "task": "Approve",
                "candidateId": review["candidateId"],
                "decision": "approve",
                "reason": "checked via cli",
                "confirm": True,
            }
        )
        self.assertEqual("REVIEW_ALREADY_DECIDED", duplicate["error"])
        inspected = cli({"action": "inspect", "id": project_id})
        self.assertNotIn("error", inspected)
        self.assertIsNone(inspected["result"]["review"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
