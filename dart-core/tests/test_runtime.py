"""Public-API tests for the composed local P2 runtime.

All workers and verifiers are local fakes; the only side effect is an
in-process, inspectable list representing an external system.
"""

from __future__ import annotations

import copy
import shutil
import tempfile
import unittest
from pathlib import Path

from dart_core.base import RuntimeBase
from dart_core.dispatch import DispatchMixin, DispatchPermit
from dart_core.runtime import LocalRuntime
from dart_core.tasks import TasksMixin


ARTIFACT = {"path": "out/result.txt", "sha256": "a" * 64}


def make_plan() -> dict:
    return {
        "schema_version": "1.0.0",
        "project_id": "p2-local",
        "plan_version": 1,
        "project": {
            "name": "DART P2 local runtime tests",
            "goal": "Exercise fake workers, verifier, recovery and children locally.",
            "constraints": ["No real external systems."],
        },
        "tasks": [
            {
                "id": "work",
                "title": "Produce a candidate artifact",
                "type": "script",
                "worker": "fake-worker",
                "depends_on": [],
                "inputs": [],
                "outputs": ["out/result.txt"],
                "acceptance": [
                    {"id": "exists", "type": "file_exists", "path": "out/result.txt"}
                ],
                "timeout_seconds": 30,
                "max_attempts": 2,
            }
        ],
    }


class FakeClock:
    def __init__(self, value: float = 1000.0) -> None:
        self.value = float(value)

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


class FakeVerifier:
    """Independent verifier policy: never relies on caller verdicts alone."""

    rule_set_version = "1"
    verifier_version = "1"

    def __init__(self) -> None:
        self.calls: list[dict] = []

    def verify(self, task, candidate, evidence, attempt, origin_attempt, artifacts=None):
        self.calls.append(
            {
                "task_id": task["id"],
                "attempt_id": attempt["id"],
                "attempt_kind": attempt.get("kind"),
                "origin_attempt_id": origin_attempt["id"] if origin_attempt else None,
                "origin_kind": origin_attempt.get("kind") if origin_attempt else None,
                "origin_status": origin_attempt.get("status") if origin_attempt else None,
                "candidate_id": candidate["id"],
                "candidate_generation": candidate.get("candidate_generation"),
                "artifacts": copy.deepcopy(artifacts),
            }
        )
        return bool(
            evidence.get("verifier_ok") is True
            and artifacts
            and attempt.get("kind") == "verifier"
            and origin_attempt is not None
            and origin_attempt.get("kind") == "worker"
            and attempt["id"] != origin_attempt.get("id")
        )


class LocalRuntimeTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.db_path = self.root / "runtime.sqlite3"
        self.clock = FakeClock()
        self.verifier = FakeVerifier()
        self.external_calls: list[str] = []
        self.runtimes: list[LocalRuntime] = []

    def tearDown(self) -> None:
        for runtime in reversed(self.runtimes):
            runtime.close()

    def runtime(
        self, *, db_path: Path | None = None, snapshot_restore: bool = False
    ) -> LocalRuntime:
        runtime = LocalRuntime(
            db_path or self.db_path,
            self.workspace,
            clock=self.clock,
            trusted_verifier=self.verifier,
            snapshot_restore=snapshot_restore,
        )
        self.runtimes.append(runtime)
        return runtime

    def external_sender(self) -> dict:
        self.external_calls.append("commit")
        return {"committed": True, "reference": f"ext-{len(self.external_calls)}"}

    def load(self, runtime: LocalRuntime, prefix: str = "plan") -> LocalRuntime:
        result = runtime.load_plan(f"{prefix}-load", make_plan())
        self.assertIn("work", result["ready"])
        return runtime

    def release_operator(self, runtime: LocalRuntime, key: str, recovery_key: str) -> dict:
        return runtime.release_dispatch(
            key,
            recovery_key=recovery_key,
            authority="operator",
            evidence={
                "kind": "operator_release",
                "operator_id": "test-operator",
                "recovery_key": recovery_key,
            },
        )

    def start_verifying(
        self, runtime: LocalRuntime, prefix: str
    ) -> tuple[dict, dict, dict]:
        worker = runtime.start_worker(f"{prefix}-worker", "work")
        candidate = runtime.submit_candidate(
            f"{prefix}-candidate", worker["attempt_id"], [ARTIFACT]
        )
        verifier = runtime.start_verifier(f"{prefix}-verifier", "work")
        return worker, candidate, verifier

    def finish_verifying(
        self, runtime: LocalRuntime, prefix: str
    ) -> tuple[dict, dict, dict, dict]:
        worker, candidate, verifier = self.start_verifying(runtime, prefix)
        completed = runtime.complete(
            f"{prefix}-complete", verifier["attempt_id"], {"verifier_ok": True}
        )
        return worker, candidate, verifier, completed

    # ------------------------------------------------------------------
    # Public entry and ordinary task lifecycle
    # ------------------------------------------------------------------
    def test_public_entry_composes_all_three_mixins(self) -> None:
        runtime = self.runtime()
        self.assertIsInstance(runtime, LocalRuntime)
        self.assertIsInstance(runtime, RuntimeBase)
        self.assertIsInstance(runtime, TasksMixin)
        self.assertIsInstance(runtime, DispatchMixin)
        for name in (
            "recover",
            "release_dispatch",
            "run_due_timers",
            "load_plan",
            "start_worker",
            "submit_candidate",
            "start_verifier",
            "complete",
            "pause",
            "resume",
            "request_cancel",
            "confirm_cancel",
            "dispatch_once",
            "record_effect_receipt",
            "start_workflow",
            "start_child",
            "wait",
            "finish",
        ):
            self.assertTrue(callable(getattr(runtime, name, None)), name)

    def test_task_worker_candidate_independent_verifier_to_completed(self) -> None:
        runtime = self.load(self.runtime())
        worker = runtime.start_worker("worker-1", "work")
        self.assertEqual(worker["task_status"], "running")
        candidate = runtime.submit_candidate(
            "candidate-1", worker["attempt_id"], [ARTIFACT]
        )
        self.assertEqual(candidate["task_status"], "verifying")
        verifier = runtime.start_verifier("verifier-1", "work")
        self.assertEqual(verifier["status"], "started")
        task = runtime.get("tasks", "work")
        self.assertEqual(task["candidate_generation"], 1)
        self.assertEqual(task["verifier_attempt_id"], verifier["attempt_id"])
        self.assertNotEqual(verifier["attempt_id"], worker["attempt_id"])
        completed = runtime.complete(
            "complete-1", verifier["attempt_id"], {"verifier_ok": True}
        )
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(completed["verdict"], "passed")
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "completed")
        verification = runtime.get("verifications", completed["verification_id"])
        self.assertEqual(verification["verdict"], "passed")
        self.assertEqual(verification["candidate_id"], candidate["candidate_id"])
        self.assertEqual(verification["candidate_generation"], 1)
        self.assertEqual(verification["origin_activity_attempt_id"], worker["attempt_id"])
        self.assertEqual(
            verification["verification_activity_attempt_id"], verifier["attempt_id"]
        )
        self.assertEqual(verification["task_spec_digest"], task["spec_digest"])
        self.assertEqual(len(self.verifier.calls), 1)
        call = self.verifier.calls[0]
        self.assertEqual(call["attempt_id"], verifier["attempt_id"])
        self.assertEqual(call["attempt_kind"], "verifier")
        self.assertEqual(call["origin_attempt_id"], worker["attempt_id"])
        self.assertEqual(call["origin_kind"], "worker")
        # Same public commands replay their receipts without new work.
        cursor = runtime.store.cursor()
        self.assertEqual(runtime.start_worker("worker-1", "work"), worker)
        self.assertEqual(
            runtime.complete("complete-1", verifier["attempt_id"], {"verifier_ok": True}),
            completed,
        )
        self.assertEqual(runtime.store.cursor(), cursor)
        self.assertEqual(len(self.verifier.calls), 1)
        with self.assertRaises(ValueError):
            runtime.start_worker("worker-after-complete", "work")

    def test_cancel_request_before_completion_closes_completion_entry(self) -> None:
        runtime = self.load(self.runtime())
        worker, candidate, verifier = self.start_verifying(runtime, "cancel-first")
        requested = runtime.request_cancel("cancel-request-1", "work")
        self.assertEqual(requested["status"], "cancel_requested")
        with self.assertRaises(ValueError):
            runtime.complete(
                "complete-after-cancel", verifier["attempt_id"], {"verifier_ok": True}
            )
        self.assertEqual(runtime.get("tasks", "work")["status"], "verifying")
        self.assertEqual(runtime.items("verifications"), [])
        self.assertEqual(self.verifier.calls, [])
        confirmed = runtime.confirm_cancel("cancel-confirm-1", "work")
        self.assertEqual(confirmed["status"], "cancelled")
        self.assertEqual(runtime.get("tasks", "work")["status"], "cancelled")
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"], "succeeded"
        )
        self.assertEqual(
            runtime.get("activity_attempts", verifier["attempt_id"])["status"], "cancelled"
        )
        self.assertEqual(
            runtime.get("candidates", candidate["candidate_id"])["status"], "cancelled"
        )
        with self.assertRaises(ValueError):
            runtime.complete(
                "complete-after-confirm", verifier["attempt_id"], {"verifier_ok": True}
            )

    def test_completion_before_cancel_is_kept_and_late_cancel_is_too_late(self) -> None:
        runtime = self.load(self.runtime())
        _, _, _, completed = self.finish_verifying(runtime, "complete-first")
        task = runtime.get("tasks", "work")
        completed_at = task["completed_at"]
        late = runtime.request_cancel("cancel-late", "work")
        self.assertEqual(late["status"], "too_late")
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "completed")
        self.assertEqual(task["completed_at"], completed_at)
        self.assertEqual(task["completion_verification_id"], completed["verification_id"])
        self.assertFalse(task["cancel_requested"])
        self.assertIsNone(task["cancel_confirmed_at"])
        with self.assertRaises(ValueError):
            runtime.confirm_cancel("cancel-confirm-late", "work")

    def test_pause_blocks_new_dispatch_and_resume_revalidates_candidate(self) -> None:
        runtime = self.load(self.runtime())
        paused = runtime.pause("pause-ready", "work")
        self.assertTrue(paused["pause_requested"])
        with self.assertRaises(ValueError):
            runtime.start_worker("worker-while-paused", "work")
        resumed = runtime.resume("resume-ready", "work")
        self.assertFalse(resumed["pause_requested"])
        self.assertEqual(runtime.get("tasks", "work")["status"], "ready")
        worker = runtime.start_worker("worker-1", "work")
        effect = runtime.prepare_effect(
            "prep-1", worker["attempt_id"], "op-commit", {"amount": 7}
        )
        auth = runtime.authorize_effect(
            "auth-1",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=self.clock.value + 60,
            acceptance_deadline=self.clock.value + 50,
        )
        dispatched = runtime.dispatch_once(
            "send-1", auth["authorization_id"], self.external_sender
        )
        self.assertTrue(dispatched["dispatched"])
        self.assertEqual(len(self.external_calls), 1)
        second_effect = runtime.prepare_effect(
            "prep-2", worker["attempt_id"], "op-paused", {"amount": 8}
        )
        runtime.pause("pause-running", "work")
        with self.assertRaises(ValueError):
            runtime.authorize_effect("auth-2", second_effect["id"], worker["attempt_id"])
        receipt = runtime.record_effect_receipt(
            "receipt-1",
            effect["id"],
            "effective",
            worker["attempt_id"],
            evidence={"external_ref": "ext-1"},
        )
        self.assertEqual(receipt["outcome"], "effective")
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")
        candidate = runtime.submit_candidate(
            "candidate-1", worker["attempt_id"], [ARTIFACT]
        )
        self.assertFalse(candidate["advanced"])
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "running")
        self.assertTrue(task["candidate_ready"])
        with self.assertRaises(ValueError):
            runtime.start_verifier("verifier-while-paused", "work")
        resumed = runtime.resume("resume-running", "work")
        self.assertEqual(resumed["task_status"], "verifying")
        verifier = runtime.start_verifier("verifier-1", "work")
        completed = runtime.complete(
            "complete-1", verifier["attempt_id"], {"verifier_ok": True}
        )
        self.assertEqual(completed["status"], "completed")

    # ------------------------------------------------------------------
    # Parent/child workflow records and waits
    # ------------------------------------------------------------------
    def test_workflow_parent_waits_for_child_before_finish(self) -> None:
        runtime = self.runtime()
        parent = runtime.start_workflow("wf-parent-start", workflow_id="parent")
        self.assertEqual(parent["status"], "running")
        child = runtime.start_child("wf-child-start", "parent", "child")
        self.assertEqual(child["parent_workflow_id"], "parent")
        waiting = runtime.wait("wf-parent-wait", "parent")
        self.assertEqual(waiting["waiting_on"], ["child"])
        self.assertTrue(waiting["workflow_status"] == "waiting")
        with self.assertRaises(ValueError):
            runtime.finish("wf-parent-too-soon", "parent", "completed", {"ok": True})
        self.assertEqual(runtime.get("workflow_executions", "parent")["status"], "waiting")
        runtime.finish("wf-child-finish", "child", "completed", {"value": 1})
        parent_row = runtime.get("workflow_executions", "parent")
        self.assertEqual(parent_row["waiting_on"], [])
        self.assertFalse(parent_row["waiting_for_children"])
        self.assertEqual(parent_row["status"], "running")
        finished = runtime.finish("wf-parent-finish", "parent", "completed", {"value": 2})
        self.assertEqual(finished["status"], "completed")
        self.assertEqual(
            runtime.get("workflow_executions", "child")["status"], "completed"
        )
        self.assertEqual(
            runtime.get("workflow_executions", "parent")["result"], {"value": 2}
        )

    def test_task_parent_waits_for_child_workflow_then_becomes_ready(self) -> None:
        runtime = self.load(self.runtime())
        child = runtime.start_child("task-child-start", "work", "work-child")
        self.assertEqual(child["parent_task_id"], "work")
        self.assertTrue(child["activity_attempt_id"])
        waiting = runtime.wait("task-parent-wait", "work")
        self.assertEqual(waiting["status"], "blocked")
        self.assertEqual(waiting["waiting_for"], ["work-child"])
        task = runtime.get("tasks", "work")
        self.assertEqual(task["blocked_reason"], "waiting_for_child")
        self.assertEqual(task["waiting_for_children"], ["work-child"])
        with self.assertRaises(ValueError):
            runtime.start_worker("worker-too-soon", "work")
        runtime.finish("task-child-finish", "work-child", "completed", {"ok": True})
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "ready")
        self.assertIsNone(task["blocked_reason"])
        self.assertEqual(task["waiting_for_children"], [])
        self.assertEqual(
            runtime.get("activity_attempts", child["activity_attempt_id"])["status"],
            "succeeded",
        )
        # finish() never fabricates task completion authority.
        with self.assertRaises(ValueError):
            runtime.finish("task-finish-without-verifier", "work", "completed")
        worker = runtime.start_worker("worker-after-child", "work")
        self.assertEqual(worker["task_status"], "running")

    # ------------------------------------------------------------------
    # Six P2 recovery scenarios
    # ------------------------------------------------------------------
    def test_recovery_1_authorization_before_dispatch_reconciles_then_reauthorizes(self) -> None:
        runtime = self.load(self.runtime())
        worker = runtime.start_worker("worker-1", "work")
        effect = runtime.prepare_effect(
            "prep-1", worker["attempt_id"], "op-charge", {"amount": 10}
        )
        old_auth = runtime.authorize_effect(
            "auth-1",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=self.clock.value + 60,
            acceptance_deadline=self.clock.value + 50,
        )
        self.assertTrue(old_auth["authorized"])
        self.assertEqual(self.external_calls, [])
        runtime.close()
        runtime = self.runtime()  # restart: persisted gate is closed
        with self.assertRaises(ValueError):
            runtime.start_worker("worker-while-closed", "work")
        report = runtime.recover("recover-1")
        self.assertTrue(report["dispatch_closed"])
        self.assertEqual(report["pending_effects"], [effect["id"]])
        self.assertEqual(report["pending_exposures"], [])
        self.assertFalse(report["releasable"])
        with self.assertRaises(ValueError):
            self.release_operator(runtime, "release-too-early", "recover-1")
        with self.assertRaises(ValueError):
            runtime.dispatch_once(
                "send-before-reconcile", old_auth["authorization_id"], self.external_sender
            )
        self.assertEqual(self.external_calls, [])
        receipt = runtime.record_effect_receipt(
            "receipt-known-ineffective",
            effect["id"],
            "known_ineffective",
            worker["attempt_id"],
            evidence={"ledger": "not_found", "old_authorization": "cannot_apply"},
            old_cannot_apply=True,
        )
        self.assertTrue(receipt["old_cannot_apply"])
        self.assertEqual(
            runtime.get("effect_authorizations", old_auth["authorization_id"])["status"],
            "voided",
        )
        released = self.release_operator(runtime, "release-1", "recover-1")
        self.assertEqual(released["status"], "open")
        new_auth = runtime.authorize_effect(
            "auth-2",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=self.clock.value + 60,
            acceptance_deadline=self.clock.value + 50,
        )
        self.assertTrue(new_auth["authorized"])
        self.assertNotEqual(new_auth["authorization_id"], old_auth["authorization_id"])
        dispatched = runtime.dispatch_once(
            "send-2", new_auth["authorization_id"], self.external_sender
        )
        self.assertTrue(dispatched["dispatched"])
        self.assertEqual(len(self.external_calls), 1)
        replay = runtime.dispatch_once(
            "send-2", new_auth["authorization_id"], self.external_sender
        )
        self.assertFalse(replay["dispatched"])
        self.assertEqual(len(self.external_calls), 1)

    def test_recovery_2_effective_external_op_with_lost_receipt_is_reconciled(self) -> None:
        runtime = self.load(self.runtime())
        worker = runtime.start_worker("worker-1", "work")
        effect = runtime.prepare_effect(
            "prep-1", worker["attempt_id"], "op-charge", {"amount": 20}
        )
        auth = runtime.authorize_effect(
            "auth-1",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=self.clock.value + 60,
            acceptance_deadline=self.clock.value + 50,
        )
        dispatched = runtime.dispatch_once(
            "send-1", auth["authorization_id"], self.external_sender
        )
        self.assertTrue(dispatched["dispatched"])
        self.assertEqual(len(self.external_calls), 1)
        candidate = runtime.submit_candidate(
            "candidate-1", worker["attempt_id"], [ARTIFACT]
        )
        self.assertEqual(candidate["task_status"], "verifying")
        # Crash after the external side effect succeeded; no receipt was stored.
        runtime.close()
        runtime = self.runtime()
        with self.assertRaises(ValueError):
            runtime.start_verifier("verifier-before-release", "work")
        report = runtime.recover("recover-1")
        self.assertEqual(report["pending_effects"], [effect["id"]])
        self.assertFalse(report["releasable"])
        with self.assertRaises(ValueError):
            self.release_operator(runtime, "release-too-early", "recover-1")
        reconciled = runtime.record_effect_receipt(
            "reconcile-effective",
            effect["id"],
            "effective",
            worker["attempt_id"],
            evidence={"external_ref": "ext-1", "query": "read_only_ledger"},
        )
        self.assertEqual(reconciled["outcome"], "effective")
        self.assertEqual(runtime.get("tasks", "work")["status"], "verifying")
        self.assertEqual(runtime.items("verifications"), [])
        released = self.release_operator(runtime, "release-1", "recover-1")
        self.assertEqual(released["status"], "open")
        verifier = runtime.start_verifier("verifier-1", "work")
        completed = runtime.complete(
            "complete-1", verifier["attempt_id"], {"verifier_ok": True}
        )
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(len(self.external_calls), 1)

    def test_recovery_3_old_worker_timeout_then_late_report_needs_explicit_adoption(self) -> None:
        runtime = self.load(self.runtime())
        worker = runtime.start_worker("worker-1", "work")
        effect = runtime.prepare_effect(
            "prep-1", worker["attempt_id"], "op-charge", {"amount": 30}
        )
        auth = runtime.authorize_effect(
            "auth-1",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=self.clock.value + 60,
            acceptance_deadline=self.clock.value + 50,
        )
        dispatched = runtime.dispatch_once(
            "send-1", auth["authorization_id"], self.external_sender
        )
        self.assertTrue(dispatched["dispatched"])
        original_candidate = runtime.get(
            "candidates", runtime.get("tasks", "work")["candidate_id"]
        )
        self.clock.advance(31)
        timed_out = runtime.timeout("timeout-1", worker["attempt_id"])
        self.assertEqual(timed_out["outcome"], "reconciliation_required")
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "reconciliation_required")
        self.assertEqual(task["candidate_generation"], 1)
        self.assertEqual(task["last_candidate_attempt_id"], worker["attempt_id"])
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"], "timed_out"
        )
        self.assertEqual(
            runtime.get("candidates", original_candidate["id"])["status"], "timed_out"
        )
        # The old worker cannot submit a candidate or complete anything now.
        with self.assertRaises(ValueError):
            runtime.submit_candidate("late-candidate", worker["attempt_id"], [ARTIFACT])
        with self.assertRaises(ValueError):
            runtime.start_verifier("verifier-too-soon", "work")
        receipt = runtime.record_effect_receipt(
            "late-effective-receipt",
            effect["id"],
            "effective",
            worker["attempt_id"],
            evidence={"external_ref": "ext-1", "late_report": True},
        )
        self.assertEqual(receipt["outcome"], "effective")
        self.assertEqual(runtime.get("tasks", "work")["status"], "reconciliation_required")
        self.assertEqual(len(self.verifier.calls), 0)
        adopted = runtime.adopt_reconciled_candidate(
            "adopt-1", "work", worker["attempt_id"], [ARTIFACT]
        )
        self.assertEqual(adopted["status"], "verifying")
        self.assertEqual(adopted["candidate_generation"], 2)
        self.assertEqual(adopted["origin_attempt_status"], "timed_out")
        self.assertNotEqual(adopted["candidate_id"], original_candidate["id"])
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"], "timed_out"
        )
        task = runtime.get("tasks", "work")
        self.assertEqual(task["candidate_generation"], 2)
        self.assertEqual(task["candidate_id"], adopted["candidate_id"])
        verifier = runtime.start_verifier("verifier-1", "work")
        completed = runtime.complete(
            "complete-1", verifier["attempt_id"], {"verifier_ok": True}
        )
        self.assertEqual(completed["status"], "completed")
        verification = runtime.get("verifications", completed["verification_id"])
        self.assertEqual(verification["candidate_generation"], 2)
        self.assertEqual(verification["candidate_id"], adopted["candidate_id"])
        self.assertEqual(verification["origin_activity_attempt_id"], worker["attempt_id"])
        self.assertEqual(len(self.external_calls), 1)

    def test_recovery_4_timers_due_during_downtime_fire_once(self) -> None:
        runtime = self.load(self.runtime())
        worker = runtime.start_worker("worker-1", "work")
        timer_id = worker["timeout_timer_id"]
        self.assertEqual(runtime.get("timers", timer_id)["status"], "pending")
        self.clock.advance(31)
        runtime.close()
        runtime = self.runtime()
        report = runtime.recover("recover-1")
        self.assertIn(timer_id, report["due_timers"])
        self.assertEqual(report["pending_effects"], [])
        self.assertTrue(report["releasable"])
        blocked = runtime.run_due_timers("timer-scan-closed")
        self.assertEqual(blocked["fired"], [])
        self.assertEqual([item["id"] for item in blocked["blocked"]], [timer_id])
        self.assertEqual(runtime.get("timers", timer_id)["status"], "pending")
        released = self.release_operator(runtime, "release-1", "recover-1")
        self.assertEqual(released["status"], "open")
        first = runtime.run_due_timers("timer-scan-1")
        self.assertEqual(first["due"], [timer_id])
        self.assertEqual(first["fired"], [timer_id])
        self.assertEqual(len(first["drained"]), 1)
        timer = runtime.get("timers", timer_id)
        self.assertEqual(timer["status"], "fired")
        self.assertEqual(timer["fired_at"], self.clock.value)
        attempt = runtime.get("activity_attempts", worker["attempt_id"])
        self.assertEqual(attempt["status"], "timed_out")
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "retry_wait")
        self.assertEqual(task["retry_at"], self.clock.value)
        deliveries = runtime.items("outbox")
        self.assertEqual(len(deliveries), 1)
        delivery = deliveries[0]
        self.assertEqual(delivery["status"], "completed")
        self.assertEqual(delivery["timer_id"], timer_id)
        self.assertEqual(delivery["attempt_id"], worker["attempt_id"])
        self.assertEqual(delivery["outcome"], "retry_wait")
        self.assertEqual(delivery["task_status"], "retry_wait")
        self.assertEqual(delivery["attempt_status"], "timed_out")
        retry_timer_id = delivery["result"]["retry_timer_id"]
        self.assertEqual(runtime.get("timers", retry_timer_id)["status"], "pending")
        second = runtime.run_due_timers("timer-scan-2")
        self.assertEqual(second["fired"], [retry_timer_id])
        self.assertEqual(second["drained"], [])
        self.assertEqual(
            len(
                [
                    event
                    for event in runtime.store.events()
                    if event.get("type") == "candidate_attempt.timed_out"
                ]
            ),
            1,
        )
        runtime.close()
        runtime = self.runtime()
        report2 = runtime.recover("recover-2")
        self.assertEqual(report2["due_timers"], [])
        self.release_operator(runtime, "release-2", "recover-2")
        third = runtime.run_due_timers("timer-scan-3")
        self.assertEqual(third["fired"], [])
        self.assertEqual(third["drained"], [])
        self.assertEqual(runtime.get("timers", timer_id)["status"], "fired")
        self.assertEqual(runtime.get("tasks", "work")["status"], "retry_wait")
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"],
            "timed_out",
        )
        self.assertEqual(runtime.items("outbox")[0]["status"], "completed")
        self.assertEqual(
            len(
                [
                    event
                    for event in runtime.store.events()
                    if event.get("type") == "timer.fired"
                    and event.get("subject", {}).get("timer_id") == timer_id
                ]
            ),
            1,
        )

    def test_due_timer_public_scan_times_out_attempt_and_completes_delivery(self) -> None:
        runtime = self.load(self.runtime())
        worker = runtime.start_worker("worker-1", "work")
        timer_id = worker["timeout_timer_id"]
        original_candidate_id = runtime.get("tasks", "work")["candidate_id"]
        self.clock.advance(31.0)
        report = runtime.run_due_timers("timer-scan-1")
        self.assertEqual(report["fired"], [timer_id])
        self.assertEqual(len(report["drained"]), 1)
        deliveries = runtime.items("outbox")
        self.assertEqual(len(deliveries), 1)
        delivery = deliveries[0]
        delivery_id = report["drained"][0]
        self.assertEqual(delivery["id"], delivery_id)
        self.assertEqual(delivery["kind"], "attempt_timeout")
        self.assertEqual(delivery["status"], "completed")
        self.assertEqual(delivery["timer_id"], timer_id)
        self.assertEqual(delivery["attempt_id"], worker["attempt_id"])
        self.assertEqual(delivery["candidate_generation"], 1)
        self.assertIn(timer_id, delivery_id)
        self.assertIn(worker["attempt_id"], delivery_id)
        self.assertIn(":g1", delivery_id)
        self.assertEqual(delivery["command_key"], f"timer-timeout:{delivery_id}")
        self.assertEqual(delivery["completed_at"], self.clock.value)
        self.assertEqual(delivery["outcome"], "retry_wait")
        self.assertEqual(delivery["task_status"], "retry_wait")
        self.assertEqual(delivery["attempt_status"], "timed_out")
        self.assertEqual(delivery["result"]["attempt_id"], worker["attempt_id"])
        self.assertEqual(delivery["result"]["outcome"], "retry_wait")
        attempt = runtime.get("activity_attempts", worker["attempt_id"])
        self.assertEqual(attempt["status"], "timed_out")
        self.assertEqual(attempt["ended_reason"], "deadline_expired")
        candidate = runtime.get("candidates", original_candidate_id)
        self.assertEqual(candidate["status"], "timed_out")
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "retry_wait")
        self.assertEqual(task["retry_at"], self.clock.value)
        self.assertEqual(task["candidate_generation"], 1)
        # The timeout creates only the ordinary retry timer; no new worker is
        # dispatched implicitly.
        worker_attempts = [
            row
            for row in runtime.items("activity_attempts")
            if row.get("task_id") == "work" and row.get("kind") == "worker"
        ]
        self.assertEqual(len(worker_attempts), 1)
        retry_timer_id = delivery["result"]["retry_timer_id"]
        self.assertEqual(runtime.get("timers", retry_timer_id)["status"], "pending")
        # Repeating the scan may advance the retry timer, but never repeats the
        # timeout or the delivery writeback.
        second = runtime.run_due_timers("timer-scan-2")
        self.assertEqual(second["fired"], [retry_timer_id])
        self.assertEqual(second["drained"], [])
        self.assertEqual(runtime.get("activity_attempts", worker["attempt_id"])["ended_at"], attempt["ended_at"])
        self.assertEqual(runtime.items("outbox")[0]["completed_at"], delivery["completed_at"])
        self.assertEqual(
            len(
                [
                    event
                    for event in runtime.store.events()
                    if event.get("type") == "candidate_attempt.timed_out"
                ]
            ),
            1,
        )
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime.items("activity_attempts")
                    if row.get("task_id") == "work" and row.get("kind") == "worker"
                ]
            ),
            1,
        )
        # A caller can explicitly dispatch the next worker after retry_wait;
        # this is not part of the timer drain.
        next_worker = runtime.start_worker("worker-2", "work")
        self.assertEqual(next_worker["candidate_generation"], 2)
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")

    def test_base_fire_delivery_survives_restart_and_is_consumed_once_after_release(self) -> None:
        runtime = self.load(self.runtime())
        worker = runtime.start_worker("worker-1", "work")
        timer_id = worker["timeout_timer_id"]
        self.clock.advance(31.0)
        # Simulate a crash after only the Base-level timer transaction committed:
        # timer.fired and its outbox delivery exist, but LocalRuntime's drain did
        # not get to run.
        base_report = RuntimeBase.run_due_timers(runtime, "base-scan-1")
        self.assertEqual(base_report["fired"], [timer_id])
        self.assertEqual(runtime.get("timers", timer_id)["status"], "fired")
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"], "started"
        )
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")
        deliveries = runtime.items("outbox")
        self.assertEqual(len(deliveries), 1)
        pending_delivery = deliveries[0]
        delivery_id = pending_delivery["id"]
        command_key = pending_delivery["command_key"]
        self.assertEqual(pending_delivery["status"], "pending")
        self.assertEqual(pending_delivery["timer_id"], timer_id)
        self.assertEqual(pending_delivery["attempt_id"], worker["attempt_id"])
        self.assertEqual(pending_delivery["candidate_generation"], 1)
        self.assertEqual(command_key, f"timer-timeout:{delivery_id}")
        self.assertEqual(len(self.verifier.calls), 0)
        runtime.close()
        runtime = self.runtime()
        # The closed recovery gate is read-only: neither scan nor drain advances.
        cursor_before = runtime.store.cursor()
        closed_scan = runtime.run_due_timers("closed-scan")
        self.assertEqual(closed_scan["fired"], [])
        self.assertEqual(closed_scan["drained"], [])
        self.assertEqual(closed_scan["pending_deliveries"], [delivery_id])
        self.assertEqual(runtime.store.cursor(), cursor_before)
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"], "started"
        )
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")
        pending = runtime.get("outbox", delivery_id)
        self.assertEqual(pending["status"], "pending")
        self.assertEqual(pending["command_key"], command_key)
        # Recovery replays the ledger without invoking any timer handler.
        report = runtime.recover("recover-1")
        self.assertEqual(report["pending_effects"], [])
        self.assertEqual(report["pending_exposures"], [])
        self.assertTrue(report["releasable"])
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"], "started"
        )
        self.assertEqual(runtime.get("outbox", delivery_id)["status"], "pending")
        self.assertEqual(
            [
                event
                for event in runtime.store.events()
                if event.get("type") == "candidate_attempt.timed_out"
            ],
            [],
        )
        self.release_operator(runtime, "release-1", "recover-1")
        scan = runtime.run_due_timers("public-after-recovery")
        self.assertEqual(scan["fired"], [])
        self.assertEqual(scan["drained"], [delivery_id])
        self.assertEqual(scan["pending_deliveries"], [])
        attempt = runtime.get("activity_attempts", worker["attempt_id"])
        self.assertEqual(attempt["status"], "timed_out")
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "retry_wait")
        delivery = runtime.get("outbox", delivery_id)
        self.assertEqual(delivery["status"], "completed")
        self.assertEqual(delivery["command_key"], command_key)
        self.assertEqual(delivery["outcome"], "retry_wait")
        self.assertEqual(delivery["task_status"], "retry_wait")
        self.assertEqual(delivery["attempt_status"], "timed_out")
        self.assertEqual(delivery["completed_at"], self.clock.value)
        timed_out_events = [
            event
            for event in runtime.store.events()
            if event.get("type") == "candidate_attempt.timed_out"
        ]
        self.assertEqual(len(timed_out_events), 1)
        # Another scan does not repeat the timeout or delivery completion.
        again = runtime.run_due_timers("scan-after-drain")
        self.assertEqual(again["drained"], [])
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["ended_at"],
            attempt["ended_at"],
        )
        self.assertEqual(
            runtime.get("outbox", delivery_id)["completed_at"], delivery["completed_at"]
        )
        self.assertEqual(
            len(
                [
                    event
                    for event in runtime.store.events()
                    if event.get("type") == "candidate_attempt.timed_out"
                ]
            ),
            1,
        )
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime.items("activity_attempts")
                    if row.get("task_id") == "work" and row.get("kind") == "worker"
                ]
            ),
            1,
        )

    def test_recovery_5_dedupe_window_expired_before_acceptance_blocks_send(self) -> None:
        runtime = self.load(self.runtime())
        worker = runtime.start_worker("worker-1", "work")
        effect = runtime.prepare_effect(
            "prep-1", worker["attempt_id"], "op-queued", {"amount": 40}
        )
        first_auth = runtime.authorize_effect(
            "auth-1",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=1110.0,
            acceptance_deadline=1105.0,
        )
        first_send = runtime.dispatch_once(
            "send-1", first_auth["authorization_id"], self.external_sender
        )
        self.assertTrue(first_send["dispatched"])
        self.assertEqual(len(self.external_calls), 1)
        # The first delivery's outcome is unknown, but the external system
        # still guarantees same-key dedupe until 1110 for acceptance <= 1105.
        unknown = runtime.record_effect_receipt(
            "receipt-unknown-1",
            effect["id"],
            "unknown",
            worker["attempt_id"],
            evidence={"reason": "response_lost"},
            dedupe_until=1110.0,
            acceptance_deadline=1105.0,
        )
        self.assertEqual(unknown["outcome"], "unknown")
        self.assertTrue(unknown["reconciliation_required"])
        retry_auth = runtime.authorize_effect(
            "auth-2",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=1110.0,
            acceptance_deadline=1105.0,
        )
        self.assertTrue(retry_auth["authorized"])
        self.assertTrue(retry_auth["dedupe_required"])
        self.assertEqual(retry_auth["outcome"], "unknown")
        auth_id = retry_auth["authorization_id"]
        # Queued beyond the trusted acceptance bound: the nominal dedupe
        # window still exists until 1110, but actual acceptance is no longer
        # provably covered, so no second send is allowed.
        self.clock.value = 1106.0
        with self.assertRaises(ValueError):
            runtime.dispatch_once(
                "send-after-dedupe-expiry",
                auth_id,
                self.external_sender,
            )
        with self.assertRaises(ValueError):
            runtime.dispatch_once(
                "send-with-extended-deadline",
                auth_id,
                self.external_sender,
                acceptance_deadline=1110.0,
            )
        self.assertEqual(len(self.external_calls), 1)
        self.assertEqual(
            runtime.get("effect_authorizations", auth_id)["status"], "issued"
        )
        receipt = runtime.record_effect_receipt(
            "receipt-reconcile",
            effect["id"],
            "unknown",
            worker["attempt_id"],
            evidence={"reason": "dedupe_window_expired_before_acceptance"},
        )
        self.assertTrue(receipt["reconciliation_required"])
        self.assertEqual(
            runtime.get("effect_authorizations", auth_id)["status"], "voided"
        )
        timed_out = runtime.timeout("timeout-1", worker["attempt_id"])
        self.assertEqual(timed_out["outcome"], "reconciliation_required")
        self.assertEqual(runtime.get("tasks", "work")["status"], "reconciliation_required")
        self.assertEqual(len(self.external_calls), 1)

    def test_recovery_6_old_snapshot_stays_closed_until_reconciled_with_evidence(self) -> None:
        runtime = self.load(self.runtime())
        worker = runtime.start_worker("worker-1", "work")
        snapshot_path = self.root / "snapshot.sqlite3"
        snapshot_cursor = runtime.snapshot(snapshot_path)
        self.assertEqual(len(snapshot_cursor), 2)
        # The external operation happens only after the snapshot was taken.
        effect = runtime.prepare_effect(
            "prep-1", worker["attempt_id"], "op-charge", {"amount": 50}
        )
        auth = runtime.authorize_effect(
            "auth-1",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=self.clock.value + 60,
            acceptance_deadline=self.clock.value + 50,
        )
        dispatched = runtime.dispatch_once(
            "send-1", auth["authorization_id"], self.external_sender
        )
        self.assertTrue(dispatched["dispatched"])
        self.assertEqual(len(self.external_calls), 1)
        runtime.record_effect_receipt(
            "receipt-1",
            effect["id"],
            "effective",
            worker["attempt_id"],
            evidence={"external_ref": "ext-1"},
        )
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")
        runtime.close()
        restore_path = self.root / "restored-old.sqlite3"
        shutil.copyfile(snapshot_path, restore_path)
        restored = self.runtime(db_path=restore_path, snapshot_restore=True)
        self.assertEqual(restored.items("effects"), [])
        self.assertEqual(restored.get("tasks", "work")["status"], "running")
        report = restored.recover("restore-recover-1")
        self.assertTrue(report["snapshot_restore"])
        self.assertEqual(report["pending_effects"], [])
        self.assertEqual(report["pending_exposures"], [])
        self.assertFalse(report["releasable"])
        with self.assertRaises(ValueError):
            self.release_operator(
                restored, "restore-release-too-early", "restore-recover-1"
            )
        with self.assertRaises(ValueError):
            restored.start_worker("worker-while-snapshot-held", "work")
        self.assertEqual(len(self.external_calls), 1)
        # The operator adapter catches the missing Effect up from external
        # evidence only; no worker or sender is invoked.
        caught_up = restored.prepare_effect(
            "restore-catchup-prepare",
            worker["attempt_id"],
            "op-charge",
            {"amount": 50},
        )
        receipt = restored.record_effect_receipt(
            "restore-catchup-receipt",
            caught_up["id"],
            "effective",
            worker["attempt_id"],
            evidence={
                "source": "external-ledger",
                "external_ref": "ext-1",
                "operation_key": "op-charge",
            },
        )
        self.assertEqual(receipt["outcome"], "effective")
        self.assertEqual(len(self.external_calls), 1)
        evidence = {
            "kind": "external_reconciliation",
            "adapter": "test-ledger-adapter",
            "credential": "local-test-credential",
            "cursor": [snapshot_cursor[0], snapshot_cursor[1]],
            "effects": [caught_up["id"]],
        }
        report2 = restored.recover("restore-recover-2", snapshot_evidence=evidence)
        self.assertTrue(report2["snapshot_evidence_valid"])
        self.assertTrue(report2["releasable"])
        released = restored.release_dispatch(
            "restore-release-1",
            recovery_key="restore-recover-2",
            authority="adapter",
            evidence={
                "kind": "adapter_release",
                "adapter": "test-ledger-adapter",
                "credential": "local-test-credential",
                "recovery_key": "restore-recover-2",
            },
        )
        self.assertEqual(released["status"], "open")
        candidate = restored.submit_candidate(
            "restore-candidate", worker["attempt_id"], [ARTIFACT]
        )
        self.assertEqual(candidate["task_status"], "verifying")
        verifier = restored.start_verifier("restore-verifier", "work")
        completed = restored.complete(
            "restore-complete", verifier["attempt_id"], {"verifier_ok": True}
        )
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(restored.get("tasks", "work")["completion_verification_id"], completed["verification_id"])
        self.assertEqual(len(self.external_calls), 1)


if __name__ == "__main__":
    unittest.main()
