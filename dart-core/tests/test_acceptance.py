"""P2 exit acceptance through the public ``LocalRuntime`` API.

The six recovery cases use only local fake workers/verifiers, a controllable
clock, and an independent in-memory external ledger.  The extra B10 test keeps
an exposure with an empty Effect ledger and no Hook/SDK callback, proving that
recovery still does not auto-rerun the arbitrary tool turn.
"""

from __future__ import annotations

import copy
import shutil
import tempfile
import unittest
from pathlib import Path

from dart_core.runtime import LocalRuntime


ARTIFACT = {"path": "out/recovery.txt", "sha256": "b" * 64}


def make_plan() -> dict:
    return {
        "schema_version": "1.0.0",
        "project_id": "dart-p2-acceptance",
        "plan_version": 1,
        "project": {
            "name": "DART P2 local exit acceptance",
            "goal": "Verify the six recovery cases with local fakes.",
            "constraints": ["No Codex, Temporal, network, or real side effects."],
        },
        "tasks": [
            {
                "id": "work",
                "title": "Produce a complete recoverable candidate",
                "type": "script",
                "worker": "fake-worker",
                "depends_on": [],
                "inputs": [],
                "outputs": ["out/recovery.txt"],
                "acceptance": [
                    {
                        "id": "exists",
                        "type": "file_exists",
                        "path": "out/recovery.txt",
                    }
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


class FakeExternalLedger:
    """Independent external system ledger; it never reads the runtime store."""

    def __init__(self, clock: FakeClock) -> None:
        self.clock = clock
        self.calls: list[dict] = []
        self.accept_events: list[dict] = []
        self.accepted: dict[str, dict] = {}
        self._next_reference = 1

    def _record(
        self, operation_key: str, params: dict, *, reference: str | None = None
    ) -> dict:
        record = {
            "operation_key": operation_key,
            "params": copy.deepcopy(params),
            "accepted_at": self.clock(),
            "reference": reference or f"fake-ext-{self._next_reference}",
        }
        if reference is None:
            self._next_reference += 1
        self.accepted[operation_key] = record
        self.accept_events.append(copy.deepcopy(record))
        return record

    def send(self, operation_key: str, params: dict) -> dict:
        """Invoke the fake external system; every invocation is observable."""

        self.calls.append(
            {
                "operation_key": operation_key,
                "params": copy.deepcopy(params),
                "called_at": self.clock(),
            }
        )
        record = self._record(operation_key, params)
        return {
            "reference": record["reference"],
            "accepted_at": record["accepted_at"],
            "operation_key": operation_key,
        }

    def seed(
        self,
        operation_key: str,
        params: dict,
        *,
        reference: str,
        accepted_at: float | None = None,
    ) -> dict:
        """Record an external effect found by read-only reconciliation."""

        if accepted_at is not None:
            previous = self.clock.value
            self.clock.value = float(accepted_at)
            try:
                return self._record(operation_key, params, reference=reference)
            finally:
                self.clock.value = previous
        return self._record(operation_key, params, reference=reference)

    def lookup(self, operation_key: str) -> dict | None:
        record = self.accepted.get(operation_key)
        return copy.deepcopy(record) if record is not None else None


class FakeVerifier:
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
                "candidate_id": candidate["id"],
                "candidate_generation": candidate.get("candidate_generation"),
                "origin_attempt_id": origin_attempt["id"] if origin_attempt else None,
                "origin_kind": origin_attempt.get("kind") if origin_attempt else None,
                "origin_status": origin_attempt.get("status") if origin_attempt else None,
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


class P2ExitAcceptanceTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.db_path = self.root / "runtime.sqlite3"
        self.clock = FakeClock(1000.0)
        self.ledger = FakeExternalLedger(self.clock)
        self.verifier = FakeVerifier()
        self._runtimes: list[LocalRuntime] = []

    def tearDown(self) -> None:
        for runtime in reversed(self._runtimes):
            runtime.close()

    def open_runtime(
        self, *, db_path: Path | None = None, snapshot_restore: bool = False
    ) -> LocalRuntime:
        runtime = LocalRuntime(
            db_path or self.db_path,
            self.workspace,
            clock=self.clock,
            trusted_verifier=self.verifier,
            snapshot_restore=snapshot_restore,
        )
        self._runtimes.append(runtime)
        return runtime

    def restart(self) -> LocalRuntime:
        self._runtimes[-1].close()
        return self.open_runtime()

    def load(self, runtime: LocalRuntime) -> LocalRuntime:
        loaded = runtime.load_plan("accept-load-plan", make_plan())
        self.assertIn("work", loaded["ready"])
        return runtime

    def operator_release(
        self, runtime: LocalRuntime, key: str, recovery_key: str
    ) -> dict:
        return runtime.release_dispatch(
            key,
            recovery_key=recovery_key,
            authority="operator",
            evidence={
                "kind": "operator_release",
                "operator_id": "local-acceptance-operator",
                "recovery_key": recovery_key,
            },
        )

    def finish_submitted_candidate(
        self,
        runtime: LocalRuntime,
        prefix: str,
        candidate_id: str,
        generation: int,
        origin_attempt_id: str,
    ) -> dict:
        verifier_calls_before = len(self.verifier.calls)
        verifier = runtime.start_verifier(f"{prefix}-verifier", "work")
        completed = runtime.complete(
            f"{prefix}-complete",
            verifier["attempt_id"],
            {"verifier_ok": True},
        )
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(completed["task_status"], "completed")
        self.assertEqual(completed["verdict"], "passed")
        self.assertEqual(completed["candidate_id"], candidate_id)
        self.assertEqual(completed["candidate_generation"], generation)
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "completed")
        self.assertEqual(task["completion_verification_id"], completed["verification_id"])
        verification = runtime.get("verifications", completed["verification_id"])
        candidate = runtime.get("candidates", candidate_id)
        self.assertEqual(verification["verdict"], "passed")
        self.assertEqual(verification["candidate_id"], candidate_id)
        self.assertEqual(verification["candidate_generation"], generation)
        self.assertEqual(
            verification["origin_activity_attempt_id"], origin_attempt_id
        )
        self.assertEqual(verification["artifact_refs"], candidate["artifacts"])
        self.assertTrue(candidate["artifacts"])
        self.assertEqual(candidate["artifacts"][0]["sha256"], ARTIFACT["sha256"])
        self.assertEqual(len(self.verifier.calls), verifier_calls_before + 1)
        seen = self.verifier.calls[-1]
        self.assertEqual(seen["attempt_id"], verifier["attempt_id"])
        self.assertEqual(seen["attempt_kind"], "verifier")
        self.assertEqual(seen["candidate_id"], candidate_id)
        self.assertEqual(seen["candidate_generation"], generation)
        self.assertEqual(seen["origin_attempt_id"], origin_attempt_id)
        self.assertEqual(seen["origin_kind"], "worker")
        self.assertEqual(seen["artifacts"], candidate["artifacts"])
        return completed

    # ------------------------------------------------------------------
    # Six P2 exit recovery scenarios
    # ------------------------------------------------------------------
    def test_recovery_1_authorization_committed_before_send_then_process_exit(self) -> None:
        runtime = self.load(self.open_runtime())
        worker = runtime.start_worker("r1-worker", "work")
        params = {"amount": 10}
        effect = runtime.prepare_effect(
            "r1-prepare", worker["attempt_id"], "r1-charge", params
        )
        old_auth = runtime.authorize_effect(
            "r1-authorize-old",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=1060.0,
            acceptance_deadline=1050.0,
        )
        self.assertTrue(old_auth["authorized"])
        self.assertEqual(self.ledger.calls, [])
        self.assertEqual(self.ledger.accept_events, [])

        runtime.close()  # exit after the authorization committed, before send
        runtime = self.open_runtime()
        with self.assertRaises(ValueError):
            runtime.start_worker("r1-worker-while-closed", "work")
        with self.assertRaises(ValueError):
            runtime.dispatch_once(
                "r1-send-while-closed",
                old_auth["authorization_id"],
                self.ledger.send,
                "r1-charge",
                params,
            )
        report = runtime.recover("r1-recover")
        self.assertTrue(report["dispatch_closed"])
        self.assertEqual(report["pending_effects"], [effect["id"]])
        self.assertEqual(report["pending_exposures"], [])
        self.assertFalse(report["releasable"])
        with self.assertRaises(ValueError):
            self.operator_release(runtime, "r1-release-too-early", "r1-recover")
        self.assertEqual(self.ledger.calls, [])
        self.assertIsNone(self.ledger.lookup("r1-charge"))

        receipt = runtime.record_effect_receipt(
            "r1-receipt-known-ineffective",
            effect["id"],
            "known_ineffective",
            worker["attempt_id"],
            evidence={
                "source": "fake-external-ledger",
                "lookup": "absent",
                "operation_key": "r1-charge",
                "old_cannot_apply": True,
            },
            old_cannot_apply=True,
        )
        self.assertEqual(receipt["outcome"], "known_ineffective")
        self.assertEqual(
            runtime.get("effect_authorizations", old_auth["authorization_id"])[
                "status"
            ],
            "voided",
        )
        released = self.operator_release(runtime, "r1-release", "r1-recover")
        self.assertEqual(released["status"], "open")
        with self.assertRaises(ValueError):
            runtime.dispatch_once(
                "r1-send-old-authorization",
                old_auth["authorization_id"],
                self.ledger.send,
                "r1-charge",
                params,
            )
        self.assertEqual(self.ledger.calls, [])

        new_auth = runtime.authorize_effect(
            "r1-authorize-new",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=1060.0,
            acceptance_deadline=1050.0,
        )
        self.assertTrue(new_auth["authorized"])
        self.assertNotEqual(
            new_auth["authorization_id"], old_auth["authorization_id"]
        )
        dispatched = runtime.dispatch_once(
            "r1-send-new",
            new_auth["authorization_id"],
            self.ledger.send,
            "r1-charge",
            params,
        )
        self.assertTrue(dispatched["dispatched"])
        self.assertEqual(len(self.ledger.calls), 1)
        self.assertEqual(len(self.ledger.accept_events), 1)
        effective = runtime.record_effect_receipt(
            "r1-receipt-effective",
            effect["id"],
            "effective",
            worker["attempt_id"],
            evidence={
                "source": "fake-external-ledger",
                "external_ref": dispatched["result"]["reference"],
                "operation_key": "r1-charge",
            },
        )
        self.assertEqual(effective["outcome"], "effective")
        replay = runtime.dispatch_once(
            "r1-send-new",
            new_auth["authorization_id"],
            self.ledger.send,
            "r1-charge",
            params,
        )
        self.assertFalse(replay["dispatched"])
        self.assertEqual(len(self.ledger.calls), 1)
        self.assertEqual(len(self.ledger.accept_events), 1)

        candidate = runtime.submit_candidate(
            "r1-candidate", worker["attempt_id"], [ARTIFACT]
        )
        self.assertEqual(candidate["task_status"], "verifying")
        self.assertEqual(candidate["candidate_generation"], 1)
        self.finish_submitted_candidate(
            runtime, "r1", candidate["candidate_id"], 1, worker["attempt_id"]
        )

    def test_recovery_2_external_effect_success_without_receipt_is_reconciled(self) -> None:
        runtime = self.load(self.open_runtime())
        worker = runtime.start_worker("r2-worker", "work")
        params = {"amount": 20}
        effect = runtime.prepare_effect(
            "r2-prepare", worker["attempt_id"], "r2-charge", params
        )
        auth = runtime.authorize_effect(
            "r2-authorize",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=1060.0,
            acceptance_deadline=1050.0,
        )
        dispatched = runtime.dispatch_once(
            "r2-send",
            auth["authorization_id"],
            self.ledger.send,
            "r2-charge",
            params,
        )
        self.assertTrue(dispatched["dispatched"])
        external_ref = dispatched["result"]["reference"]
        self.assertEqual(len(self.ledger.calls), 1)
        self.assertEqual(len(self.ledger.accept_events), 1)
        candidate = runtime.submit_candidate(
            "r2-candidate", worker["attempt_id"], [ARTIFACT]
        )
        self.assertEqual(candidate["task_status"], "verifying")

        runtime.close()  # external success happened, receipt was never recorded
        runtime = self.open_runtime()
        with self.assertRaises(ValueError):
            runtime.start_verifier("r2-verifier-while-closed", "work")
        report = runtime.recover("r2-recover")
        self.assertEqual(report["pending_effects"], [effect["id"]])
        self.assertEqual(report["pending_exposures"], [])
        self.assertFalse(report["releasable"])
        with self.assertRaises(ValueError):
            self.operator_release(runtime, "r2-release-too-early", "r2-recover")
        replay = runtime.dispatch_once(
            "r2-send",
            auth["authorization_id"],
            self.ledger.send,
            "r2-charge",
            params,
        )
        self.assertFalse(replay["dispatched"])
        self.assertEqual(len(self.ledger.calls), 1)
        observed = self.ledger.lookup("r2-charge")
        self.assertIsNotNone(observed)
        self.assertEqual(observed["reference"], external_ref)

        reconciled = runtime.record_effect_receipt(
            "r2-reconcile-effective",
            effect["id"],
            "effective",
            worker["attempt_id"],
            evidence={
                "source": "fake-external-ledger",
                "lookup": "effective",
                "external_ref": observed["reference"],
                "operation_key": "r2-charge",
            },
        )
        self.assertEqual(reconciled["outcome"], "effective")
        self.assertEqual(runtime.get("tasks", "work")["status"], "verifying")
        self.assertEqual(runtime.items("verifications"), [])
        released = self.operator_release(runtime, "r2-release", "r2-recover")
        self.assertEqual(released["status"], "open")
        self.finish_submitted_candidate(
            runtime, "r2", candidate["candidate_id"], 1, worker["attempt_id"]
        )
        self.assertEqual(len(self.ledger.calls), 1)
        self.assertEqual(len(self.ledger.accept_events), 1)

    def test_recovery_3_old_worker_times_out_then_reports_late_success(self) -> None:
        runtime = self.load(self.open_runtime())
        worker = runtime.start_worker("r3-worker", "work")
        params = {"amount": 30}
        effect = runtime.prepare_effect(
            "r3-prepare", worker["attempt_id"], "r3-charge", params
        )
        auth = runtime.authorize_effect(
            "r3-authorize",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=1060.0,
            acceptance_deadline=1050.0,
        )
        dispatched = runtime.dispatch_once(
            "r3-send",
            auth["authorization_id"],
            self.ledger.send,
            "r3-charge",
            params,
        )
        self.assertTrue(dispatched["dispatched"])
        original_candidate = runtime.get(
            "candidates", runtime.get("tasks", "work")["candidate_id"]
        )
        self.assertEqual(len(self.ledger.calls), 1)
        self.assertEqual(len(self.ledger.accept_events), 1)

        self.clock.advance(31.0)
        timed_out = runtime.timeout("r3-timeout", worker["attempt_id"])
        self.assertEqual(timed_out["outcome"], "reconciliation_required")
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "reconciliation_required")
        self.assertEqual(task["candidate_generation"], 1)
        self.assertEqual(task["last_candidate_attempt_id"], worker["attempt_id"])
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"],
            "timed_out",
        )
        self.assertEqual(
            runtime.get("candidates", original_candidate["id"])["status"],
            "timed_out",
        )
        with self.assertRaises(ValueError):
            runtime.submit_candidate(
                "r3-late-candidate-direct", worker["attempt_id"], [ARTIFACT]
            )
        with self.assertRaises(ValueError):
            runtime.start_verifier("r3-verifier-too-soon", "work")
        with self.assertRaises(ValueError):
            runtime.adopt_reconciled_candidate(
                "r3-adopt-without-evidence", "work", worker["attempt_id"], [ARTIFACT]
            )
        self.assertEqual(runtime.get("tasks", "work")["status"], "reconciliation_required")

        observed = self.ledger.lookup("r3-charge")
        self.assertIsNotNone(observed)
        receipt = runtime.record_effect_receipt(
            "r3-late-effective-receipt",
            effect["id"],
            "effective",
            worker["attempt_id"],
            evidence={
                "source": "fake-external-ledger",
                "external_ref": observed["reference"],
                "operation_key": "r3-charge",
                "late_worker_report": True,
            },
        )
        self.assertEqual(receipt["outcome"], "effective")
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "reconciliation_required")
        self.assertEqual(task["candidate_generation"], 1)
        self.assertEqual(self.verifier.calls, [])

        adopted = runtime.adopt_reconciled_candidate(
            "r3-adopt", "work", worker["attempt_id"], [ARTIFACT]
        )
        self.assertEqual(adopted["status"], "verifying")
        self.assertEqual(adopted["candidate_generation"], 2)
        self.assertEqual(adopted["origin_attempt_status"], "timed_out")
        self.assertNotEqual(adopted["candidate_id"], original_candidate["id"])
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"],
            "timed_out",
        )
        task = runtime.get("tasks", "work")
        self.assertEqual(task["candidate_generation"], 2)
        self.assertEqual(task["candidate_id"], adopted["candidate_id"])
        self.finish_submitted_candidate(
            runtime, "r3", adopted["candidate_id"], 2, worker["attempt_id"]
        )
        self.assertEqual(len(self.ledger.calls), 1)
        self.assertEqual(len(self.ledger.accept_events), 1)

    def test_recovery_4_timer_due_during_downtime_fires_once(self) -> None:
        runtime = self.load(self.open_runtime())
        worker = runtime.start_worker("r4-worker", "work")
        timer_id = worker["timeout_timer_id"]
        original_candidate_id = runtime.get("tasks", "work")["candidate_id"]
        self.assertEqual(runtime.get("timers", timer_id)["status"], "pending")
        self.clock.advance(31.0)
        runtime.close()
        runtime = self.open_runtime()
        report = runtime.recover("r4-recover-1")
        self.assertIn(timer_id, report["due_timers"])
        self.assertEqual(report["pending_effects"], [])
        self.assertEqual(report["pending_exposures"], [])
        self.assertTrue(report["releasable"])
        blocked = runtime.run_due_timers("r4-scan-closed")
        self.assertEqual(blocked["fired"], [])
        self.assertEqual([item["id"] for item in blocked["blocked"]], [timer_id])
        self.assertEqual(blocked["drained"], [])
        self.assertEqual(blocked["pending_deliveries"], [])
        self.assertEqual(runtime.items("outbox"), [])
        self.assertEqual(runtime.get("timers", timer_id)["status"], "pending")
        released = self.operator_release(runtime, "r4-release-1", "r4-recover-1")
        self.assertEqual(released["status"], "open")

        first = runtime.run_due_timers("r4-scan-1")
        self.assertEqual(first["due"], [timer_id])
        self.assertEqual(first["fired"], [timer_id])
        self.assertEqual(len(first["drained"]), 1)
        self.assertEqual(first["pending_deliveries"], [])
        delivery_id = first["drained"][0]
        deliveries = runtime.items("outbox")
        self.assertEqual(len(deliveries), 1)
        delivery = deliveries[0]
        self.assertEqual(delivery["id"], delivery_id)
        self.assertEqual(delivery["kind"], "attempt_timeout")
        self.assertEqual(delivery["status"], "completed")
        self.assertEqual(delivery["timer_id"], timer_id)
        self.assertEqual(delivery["attempt_id"], worker["attempt_id"])
        self.assertEqual(delivery["candidate_generation"], 1)
        self.assertEqual(delivery["command_key"], f"timer-timeout:{delivery_id}")
        self.assertEqual(delivery["outcome"], "retry_wait")
        self.assertEqual(delivery["task_status"], "retry_wait")
        self.assertEqual(delivery["attempt_status"], "timed_out")
        self.assertEqual(delivery["completed_at"], self.clock.value)
        timer = runtime.get("timers", timer_id)
        self.assertEqual(timer["status"], "fired")
        self.assertEqual(timer["fired_at"], self.clock.value)
        attempt = runtime.get("activity_attempts", worker["attempt_id"])
        self.assertEqual(attempt["status"], "timed_out")
        self.assertEqual(attempt["ended_reason"], "deadline_expired")
        self.assertEqual(
            runtime.get("candidates", original_candidate_id)["status"], "timed_out"
        )
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "retry_wait")
        self.assertEqual(task["candidate_generation"], 1)
        self.assertEqual(task["retry_at"], self.clock.value)
        retry_timer_id = delivery["result"]["retry_timer_id"]
        self.assertEqual(runtime.get("timers", retry_timer_id)["status"], "pending")
        worker_attempts = [
            row
            for row in runtime.items("activity_attempts")
            if row.get("task_id") == "work" and row.get("kind") == "worker"
        ]
        self.assertEqual(len(worker_attempts), 1)
        second = runtime.run_due_timers("r4-scan-2")
        self.assertEqual(second["fired"], [retry_timer_id])
        self.assertEqual(second["drained"], [])
        self.assertEqual(second["pending_deliveries"], [])
        self.assertEqual(runtime.get("timers", retry_timer_id)["status"], "fired")
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["ended_at"],
            attempt["ended_at"],
        )
        self.assertEqual(
            runtime.items("outbox")[0]["completed_at"], delivery["completed_at"]
        )
        self.assertEqual(runtime.get("tasks", "work")["status"], "retry_wait")
        worker_attempts = [
            row
            for row in runtime.items("activity_attempts")
            if row.get("task_id") == "work" and row.get("kind") == "worker"
        ]
        self.assertEqual(len(worker_attempts), 1)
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
        self.assertEqual(len(self.ledger.calls), 0)

        runtime.close()
        runtime = self.open_runtime()
        report2 = runtime.recover("r4-recover-2")
        self.assertEqual(report2["due_timers"], [])
        released2 = self.operator_release(runtime, "r4-release-2", "r4-recover-2")
        self.assertEqual(released2["status"], "open")
        third = runtime.run_due_timers("r4-scan-3")
        self.assertEqual(third["fired"], [])
        self.assertEqual(third["drained"], [])
        self.assertEqual(third["pending_deliveries"], [])
        self.assertEqual(runtime.get("timers", timer_id)["status"], "fired")
        self.assertEqual(runtime.get("tasks", "work")["status"], "retry_wait")
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"],
            "timed_out",
        )
        self.assertEqual(runtime.items("outbox")[0]["status"], "completed")
        self.assertEqual(
            runtime.items("outbox")[0]["completed_at"], delivery["completed_at"]
        )
        fired_events = [
            event
            for event in runtime.store.events()
            if event.get("type") == "timer.fired"
            and event.get("subject", {}).get("timer_id") == timer_id
        ]
        self.assertEqual(len(fired_events), 1)

        worker2 = runtime.start_worker("r4-worker-2", "work")
        candidate = runtime.submit_candidate(
            "r4-candidate", worker2["attempt_id"], [ARTIFACT]
        )
        self.assertEqual(candidate["candidate_generation"], 2)
        self.assertEqual(candidate["task_status"], "verifying")
        self.finish_submitted_candidate(
            runtime, "r4", candidate["candidate_id"], 2, worker2["attempt_id"]
        )
        worker_attempts = [
            row
            for row in runtime.items("activity_attempts")
            if row.get("task_id") == "work" and row.get("kind") == "worker"
        ]
        self.assertEqual(len(worker_attempts), 2)
        self.assertEqual(len(self.ledger.calls), 0)

    def test_recovery_5_queued_dedupe_window_expires_before_acceptance(self) -> None:
        runtime = self.load(self.open_runtime())
        worker = runtime.start_worker("r5-worker", "work")
        params = {"amount": 40}
        effect = runtime.prepare_effect(
            "r5-prepare", worker["attempt_id"], "r5-charge", params
        )
        first_auth = runtime.authorize_effect(
            "r5-authorize-first",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=1110.0,
            acceptance_deadline=1105.0,
        )
        self.assertTrue(first_auth["authorized"])
        unknown = runtime.record_effect_receipt(
            "r5-receipt-unknown",
            effect["id"],
            "unknown",
            worker["attempt_id"],
            evidence={
                "source": "fake-external-ledger",
                "reason": "authorized_and_queued_not_accepted",
                "operation_key": "r5-charge",
            },
            dedupe_until=1110.0,
            acceptance_deadline=1105.0,
        )
        self.assertEqual(unknown["outcome"], "unknown")
        self.assertTrue(unknown["reconciliation_required"])
        retry_auth = runtime.authorize_effect(
            "r5-authorize-dedupe-retry",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=1110.0,
            acceptance_deadline=1105.0,
        )
        self.assertTrue(retry_auth["authorized"])
        self.assertTrue(retry_auth["dedupe_required"])
        self.assertEqual(retry_auth["outcome"], "unknown")
        retry_auth_id = retry_auth["authorization_id"]
        self.assertEqual(self.ledger.calls, [])
        self.assertIsNone(self.ledger.lookup("r5-charge"))

        self.clock.value = 1106.0  # past trusted acceptance, before nominal dedupe expiry
        with self.assertRaises(ValueError):
            runtime.dispatch_once(
                "r5-send-after-acceptance-expiry",
                retry_auth_id,
                self.ledger.send,
                "r5-charge",
                params,
            )
        with self.assertRaises(ValueError):
            runtime.dispatch_once(
                "r5-send-with-extended-deadline",
                retry_auth_id,
                self.ledger.send,
                "r5-charge",
                params,
                acceptance_deadline=1110.0,
            )
        self.assertEqual(self.ledger.calls, [])
        self.assertIsNone(self.ledger.lookup("r5-charge"))
        self.assertEqual(
            runtime.get("effect_authorizations", retry_auth_id)["status"], "issued"
        )
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")

        negative_proof = runtime.record_effect_receipt(
            "r5-receipt-known-ineffective",
            effect["id"],
            "known_ineffective",
            worker["attempt_id"],
            evidence={
                "source": "fake-external-ledger",
                "lookup": "absent",
                "operation_key": "r5-charge",
                "reason": "queued_authorization_expired_before_acceptance",
                "old_cannot_apply": True,
            },
            old_cannot_apply=True,
        )
        self.assertEqual(negative_proof["outcome"], "known_ineffective")
        self.assertEqual(
            runtime.get("effect_authorizations", retry_auth_id)["status"], "voided"
        )
        fresh_auth = runtime.authorize_effect(
            "r5-authorize-fresh",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=1166.0,
            acceptance_deadline=1156.0,
        )
        self.assertTrue(fresh_auth["authorized"])
        self.assertFalse(fresh_auth["dedupe_required"])
        self.assertNotEqual(fresh_auth["authorization_id"], retry_auth_id)
        with self.assertRaises(ValueError):
            runtime.dispatch_once(
                "r5-old-auth-after-expiry",
                retry_auth_id,
                self.ledger.send,
                "r5-charge",
                params,
            )
        self.assertEqual(self.ledger.calls, [])
        dispatched = runtime.dispatch_once(
            "r5-send-fresh",
            fresh_auth["authorization_id"],
            self.ledger.send,
            "r5-charge",
            params,
        )
        self.assertTrue(dispatched["dispatched"])
        self.assertEqual(dispatched["result"]["accepted_at"], 1106.0)
        self.assertEqual(len(self.ledger.calls), 1)
        self.assertEqual(len(self.ledger.accept_events), 1)
        effective = runtime.record_effect_receipt(
            "r5-receipt-effective",
            effect["id"],
            "effective",
            worker["attempt_id"],
            evidence={
                "source": "fake-external-ledger",
                "external_ref": dispatched["result"]["reference"],
                "operation_key": "r5-charge",
            },
        )
        self.assertEqual(effective["outcome"], "effective")
        replay = runtime.dispatch_once(
            "r5-send-fresh",
            fresh_auth["authorization_id"],
            self.ledger.send,
            "r5-charge",
            params,
        )
        self.assertFalse(replay["dispatched"])
        self.assertEqual(len(self.ledger.calls), 1)
        candidate = runtime.submit_candidate(
            "r5-candidate", worker["attempt_id"], [ARTIFACT]
        )
        self.assertEqual(candidate["task_status"], "verifying")
        self.finish_submitted_candidate(
            runtime, "r5", candidate["candidate_id"], 1, worker["attempt_id"]
        )
        self.assertEqual(len(self.ledger.calls), 1)
        self.assertEqual(len(self.ledger.accept_events), 1)

    def test_recovery_6_old_snapshot_after_external_effect_stays_closed(self) -> None:
        runtime = self.load(self.open_runtime())
        worker = runtime.start_worker("r6-worker", "work")
        snapshot_path = self.root / "r6-snapshot.sqlite3"
        snapshot_cursor = runtime.snapshot(snapshot_path)

        params = {"amount": 50}
        effect = runtime.prepare_effect(
            "r6-prepare", worker["attempt_id"], "r6-charge", params
        )
        auth = runtime.authorize_effect(
            "r6-authorize",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=1060.0,
            acceptance_deadline=1050.0,
        )
        dispatched = runtime.dispatch_once(
            "r6-send",
            auth["authorization_id"],
            self.ledger.send,
            "r6-charge",
            params,
        )
        self.assertTrue(dispatched["dispatched"])
        external_ref = dispatched["result"]["reference"]
        receipt = runtime.record_effect_receipt(
            "r6-receipt",
            effect["id"],
            "effective",
            worker["attempt_id"],
            evidence={
                "source": "fake-external-ledger",
                "external_ref": external_ref,
                "operation_key": "r6-charge",
            },
        )
        self.assertEqual(receipt["outcome"], "effective")
        live_cursor = runtime.store.cursor()
        self.assertLess(snapshot_cursor[0], live_cursor[0])
        self.assertNotEqual(snapshot_cursor[1], live_cursor[1])
        self.assertEqual(len(self.ledger.calls), 1)
        self.assertEqual(len(self.ledger.accept_events), 1)
        runtime.close()

        restore_path = self.root / "r6-restored-old.sqlite3"
        shutil.copyfile(snapshot_path, restore_path)
        restored = self.open_runtime(db_path=restore_path, snapshot_restore=True)
        self.assertEqual(restored.items("effects"), [])
        self.assertEqual(restored.get("tasks", "work")["status"], "running")
        report = restored.recover("r6-recover-1")
        self.assertTrue(report["snapshot_restore"])
        self.assertEqual(report["pending_effects"], [])
        self.assertEqual(report["pending_exposures"], [])
        self.assertFalse(report["releasable"])
        with self.assertRaises(ValueError):
            self.operator_release(restored, "r6-release-too-early", "r6-recover-1")
        with self.assertRaises(ValueError):
            restored.start_worker("r6-worker-while-snapshot-held", "work")

        observed = self.ledger.lookup("r6-charge")
        self.assertIsNotNone(observed)
        self.assertEqual(observed["reference"], external_ref)
        caught_up = restored.prepare_effect(
            "r6-catchup-prepare", worker["attempt_id"], "r6-charge", params
        )
        caught_up_receipt = restored.record_effect_receipt(
            "r6-catchup-receipt",
            caught_up["id"],
            "effective",
            worker["attempt_id"],
            evidence={
                "source": "fake-external-ledger",
                "lookup": "effective",
                "external_ref": observed["reference"],
                "operation_key": "r6-charge",
            },
        )
        self.assertEqual(caught_up_receipt["outcome"], "effective")
        self.assertEqual(restored.get("effects", caught_up["id"])["outcome"], "effective")
        self.assertEqual(len(self.ledger.calls), 1)

        evidence = {
            "kind": "external_reconciliation",
            "adapter": "fake-external-ledger-adapter",
            "credential": "local-acceptance-credential",
            "cursor": [snapshot_cursor[0], snapshot_cursor[1]],
            "effects": [caught_up["id"]],
        }
        report2 = restored.recover("r6-recover-2", snapshot_evidence=evidence)
        self.assertTrue(report2["snapshot_evidence_valid"])
        self.assertTrue(report2["releasable"])
        self.assertEqual(report2["pending_effects"], [])
        released = restored.release_dispatch(
            "r6-release",
            recovery_key="r6-recover-2",
            authority="adapter",
            evidence={
                "kind": "adapter_release",
                "adapter": "fake-external-ledger-adapter",
                "credential": "local-acceptance-credential",
                "recovery_key": "r6-recover-2",
            },
        )
        self.assertEqual(released["status"], "open")
        candidate = restored.submit_candidate(
            "r6-candidate", worker["attempt_id"], [ARTIFACT]
        )
        self.assertEqual(candidate["task_status"], "verifying")
        self.assertEqual(candidate["candidate_generation"], 1)
        self.finish_submitted_candidate(
            restored, "r6", candidate["candidate_id"], 1, worker["attempt_id"]
        )
        self.assertEqual(restored.get("effects", caught_up["id"])["outcome"], "effective")
        self.assertEqual(len(self.ledger.calls), 1)
        self.assertEqual(len(self.ledger.accept_events), 1)

    # ------------------------------------------------------------------
    # B10 boundary: zero Hook/SDK callback, empty Effect ledger, exposure kept
    # ------------------------------------------------------------------
    def test_zero_hook_exposure_requires_reconciliation_and_never_reruns(self) -> None:
        runtime = self.load(self.open_runtime())
        worker = runtime.start_worker("b10-worker", "work")
        empty_gate = runtime.exposure_gate(worker["attempt_id"], "tool-turn")
        self.assertFalse(empty_gate["allowed"])
        self.assertTrue(empty_gate["isolated"])
        self.assertEqual(empty_gate["reason"], "empty_exposure_ledger")
        exposure = runtime.register_exposure(
            "b10-register",
            worker["attempt_id"],
            "tool-turn",
            tool_name="fake-tool",
            params={"turn": 1},
        )
        self.assertEqual(exposure["status"], "pre_registered")
        self.assertTrue(exposure["allowed"])
        self.assertEqual(runtime.items("effects"), [])
        self.assertEqual(self.verifier.calls, [])
        pre_registered_gate = runtime.exposure_gate(
            worker["attempt_id"], "tool-turn"
        )
        # LocalRuntime's persisted gate conservatively treats any unresolved
        # exposure as blocking; the registration view above is the pre-crash
        # permission to attempt the tool turn.  Recovery must stay fail-closed.
        self.assertFalse(pre_registered_gate["allowed"])
        self.assertTrue(pre_registered_gate["requires_reconciliation"])

        # An arbitrary tool turn may write externally without any Hook/SDK
        # callback and without creating a managed Effect row in the runtime.
        self.ledger.seed(
            "tool-turn",
            {"turn": 1},
            reference="fake-tool-effect-1",
            accepted_at=self.clock(),
        )
        runtime.close()
        runtime = self.open_runtime()
        self.assertEqual(runtime.items("effects"), [])
        self.assertEqual(
            runtime.get("side_effect_exposures", exposure["id"])["status"],
            "pre_registered",
        )
        fail_closed = runtime.exposure_gate(worker["attempt_id"], "tool-turn")
        self.assertFalse(fail_closed["allowed"])
        self.assertTrue(fail_closed["requires_reconciliation"])
        self.assertTrue(fail_closed["isolated"])

        report = runtime.recover("b10-recover")
        self.assertEqual(report["pending_effects"], [])
        self.assertEqual(report["pending_exposures"], [exposure["id"]])
        self.assertFalse(report["releasable"])
        with self.assertRaises(ValueError):
            self.operator_release(runtime, "b10-release-too-early", "b10-recover")
        with self.assertRaises(ValueError):
            runtime.start_worker("b10-worker-blocked", "work")

        self.clock.advance(31.0)
        blocked_scan = runtime.run_due_timers("b10-scan-closed")
        self.assertEqual(blocked_scan["fired"], [])
        self.assertEqual(
            [item["id"] for item in blocked_scan["blocked"]],
            [worker["timeout_timer_id"]],
        )
        self.assertEqual(
            runtime.get("timers", worker["timeout_timer_id"])["status"], "pending"
        )
        timed_out = runtime.timeout("b10-timeout", worker["attempt_id"])
        self.assertEqual(timed_out["outcome"], "reconciliation_required")
        task = runtime.get("tasks", "work")
        self.assertEqual(task["status"], "reconciliation_required")
        self.assertEqual(task["candidate_generation"], 1)
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"],
            "timed_out",
        )
        worker_attempts = [
            row
            for row in runtime.items("activity_attempts")
            if row.get("task_id") == "work" and row.get("kind") == "worker"
        ]
        self.assertEqual(len(worker_attempts), 1)
        self.assertEqual(len(self.ledger.calls), 0)
        self.assertEqual(runtime.items("effects"), [])
        with self.assertRaises(ValueError):
            runtime.start_worker("b10-worker-still-blocked", "work")
        after_timeout_gate = runtime.exposure_gate(
            worker["attempt_id"], "tool-turn"
        )
        self.assertFalse(after_timeout_gate["allowed"])
        self.assertTrue(after_timeout_gate["requires_reconciliation"])

        observed = self.ledger.lookup("tool-turn")
        self.assertIsNotNone(observed)
        self.assertEqual(observed["reference"], "fake-tool-effect-1")
        caught_up = runtime.prepare_effect(
            "b10-catchup-prepare",
            worker["attempt_id"],
            "tool-turn",
            {"turn": 1},
        )
        caught_up_receipt = runtime.record_effect_receipt(
            "b10-catchup-receipt",
            caught_up["id"],
            "effective",
            worker["attempt_id"],
            evidence={
                "source": "fake-external-ledger",
                "external_ref": observed["reference"],
                "operation_key": "tool-turn",
            },
        )
        self.assertEqual(caught_up_receipt["outcome"], "effective")
        closed = runtime.close_exposure(
            "b10-close-exposure",
            exposure["id"],
            "effective",
            attempt_id=worker["attempt_id"],
            evidence={
                "source": "fake-external-ledger",
                "external_ref": observed["reference"],
                "operation_key": "tool-turn",
            },
        )
        self.assertEqual(closed["status"], "closed")
        self.assertEqual(closed["outcome"], "effective")
        self.assertTrue(closed["closed"])
        self.assertEqual(len(self.ledger.calls), 0)

        released = self.operator_release(runtime, "b10-release", "b10-recover")
        self.assertEqual(released["status"], "open")
        adopted = runtime.adopt_reconciled_candidate(
            "b10-adopt", "work", worker["attempt_id"], [ARTIFACT]
        )
        self.assertEqual(adopted["status"], "verifying")
        self.assertEqual(adopted["candidate_generation"], 2)
        self.assertEqual(adopted["origin_attempt_status"], "timed_out")
        self.finish_submitted_candidate(
            runtime, "b10", adopted["candidate_id"], 2, worker["attempt_id"]
        )
        self.assertEqual(len(self.ledger.calls), 0)
        self.assertEqual(len(self.ledger.accept_events), 1)
        self.assertEqual(runtime.get("tasks", "work")["status"], "completed")


if __name__ == "__main__":
    unittest.main()
