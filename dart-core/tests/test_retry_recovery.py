"""Focused public-API tests for recovering a timed-out task safely.

Workers, verifiers, clocks, and external effects are local test doubles.
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from dart_core.runtime import LocalRuntime


ARTIFACT = {"path": "out/retry.txt", "sha256": "c" * 64}
PARAMS = {"amount": 7}


def make_plan(
    *,
    max_attempts: int = 3,
    retry_interval: float | None = None,
) -> dict:
    task = {
        "id": "work",
        "title": "Produce a recoverable candidate",
        "type": "script",
        "worker": "fake-worker",
        "depends_on": [],
        "inputs": [],
        "outputs": ["out/retry.txt"],
        "acceptance": [
            {"id": "exists", "type": "file_exists", "path": "out/retry.txt"}
        ],
        "timeout_seconds": 30,
        "max_attempts": max_attempts,
    }
    if retry_interval is not None:
        task["retry_policy"] = {"initial_interval_seconds": retry_interval}
    return {
        "schema_version": "1.0.0",
        "project_id": "retry-recovery",
        "plan_version": 1,
        "project": {
            "name": "Retry recovery tests",
            "goal": "Exercise safe post-timeout recovery with local fakes.",
            "constraints": ["No external services."],
        },
        "tasks": [task],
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

    def verify(self, task, candidate, evidence, attempt, origin_attempt, artifacts=None):
        return bool(
            evidence.get("verifier_ok") is True
            and artifacts
            and attempt.get("kind") == "verifier"
            and origin_attempt is not None
            and origin_attempt.get("kind") == "worker"
            and origin_attempt.get("id") != attempt.get("id")
        )


class RetryRecoveryTests(unittest.TestCase):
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

    def load(self, plan: dict | None = None) -> LocalRuntime:
        runtime = LocalRuntime(
            self.db_path,
            self.workspace,
            clock=self.clock,
            trusted_verifier=self.verifier,
        )
        self.runtimes.append(runtime)
        runtime.load_plan("plan-load", plan or make_plan())
        return runtime

    def sender(self) -> dict:
        self.external_calls.append("call")
        return {"reference": f"fake-ext-{len(self.external_calls)}"}

    def timeout_unknown_effect(
        self,
        runtime: LocalRuntime,
        prefix: str,
        *,
        dedupe_until: float = 1110.0,
        acceptance_deadline: float = 1105.0,
    ) -> tuple[dict, dict, dict]:
        worker = runtime.start_worker(f"{prefix}-worker", "work")
        effect = runtime.prepare_effect(
            f"{prefix}-prepare", worker["attempt_id"], "charge", PARAMS
        )
        auth = runtime.authorize_effect(
            f"{prefix}-authorize",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=dedupe_until,
            acceptance_deadline=acceptance_deadline,
        )
        self.clock.advance(31.0)
        timed_out = runtime.timeout(f"{prefix}-timeout", worker["attempt_id"])
        self.assertEqual(timed_out["outcome"], "reconciliation_required")
        return worker, effect, auth

    def test_confirmed_ineffective_with_proof_recovers_next_generation_and_backoff(
        self,
    ) -> None:
        runtime = self.load(make_plan(max_attempts=3, retry_interval=5.0))
        worker = runtime.start_worker("worker-1", "work")
        original_candidate = runtime.get(
            "candidates", runtime.get("tasks", "work")["candidate_id"]
        )
        effect = runtime.prepare_effect(
            "prepare-1", worker["attempt_id"], "charge", PARAMS
        )
        old_auth = runtime.authorize_effect(
            "authorize-1",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=1060.0,
            acceptance_deadline=1050.0,
        )
        self.clock.advance(31.0)
        runtime.timeout("timeout-1", worker["attempt_id"])
        self.assertEqual(
            runtime.get("tasks", "work")["status"], "reconciliation_required"
        )
        receipt = runtime.record_effect_receipt(
            "receipt-1",
            effect["id"],
            "known_ineffective",
            worker["attempt_id"],
            evidence={"source": "fake-external-ledger", "lookup": "absent"},
            old_cannot_apply=True,
        )
        self.assertEqual(receipt["outcome"], "known_ineffective")
        self.assertTrue(receipt["old_cannot_apply"])
        with self.assertRaises(ValueError):
            runtime.start_worker("worker-before-task-reconcile", "work")

        resumed = runtime.retry_reconciled_task("retry-1", "work")
        self.assertEqual(resumed["task_status"], "retry_wait")
        self.assertEqual(resumed["retry_at"], 1036.0)
        self.assertEqual(resumed["candidate_generation"], 1)
        task = runtime.get("tasks", "work")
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
        self.assertEqual(
            runtime.get("effect_authorizations", old_auth["authorization_id"])[
                "status"
            ],
            "voided",
        )
        with self.assertRaises(ValueError):
            runtime.start_worker("worker-too-early", "work")
        self.clock.advance(4.0)
        with self.assertRaises(ValueError):
            runtime.start_worker("worker-still-too-early", "work")
        self.clock.advance(1.0)

        worker2 = runtime.start_worker("worker-2", "work")
        self.assertEqual(worker2["candidate_generation"], 2)
        self.assertNotEqual(worker2["attempt_id"], worker["attempt_id"])
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"],
            "timed_out",
        )
        self.assertEqual(
            runtime.get("candidates", original_candidate["id"])["status"],
            "timed_out",
        )
        with self.assertRaises(ValueError):
            runtime.submit_candidate("old-candidate", worker["attempt_id"], [ARTIFACT])
        candidate = runtime.submit_candidate(
            "candidate-2", worker2["attempt_id"], [ARTIFACT]
        )
        self.assertEqual(candidate["candidate_generation"], 2)
        self.assertEqual(candidate["task_status"], "verifying")
        verifier = runtime.start_verifier("verifier-2", "work")
        completed = runtime.complete(
            "complete-2", verifier["attempt_id"], {"verifier_ok": True}
        )
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(completed["candidate_generation"], 2)
        self.assertEqual(self.external_calls, [])

    def test_unknown_effect_with_valid_dedupe_gets_new_attempt_and_authorization(
        self,
    ) -> None:
        runtime = self.load()
        worker, effect, old_auth = self.timeout_unknown_effect(runtime, "dedupe")
        receipt = runtime.record_effect_receipt(
            "receipt-unknown",
            effect["id"],
            "unknown",
            worker["attempt_id"],
            evidence={"source": "fake-external-ledger", "reason": "response_lost"},
            dedupe_until=1110.0,
            acceptance_deadline=1105.0,
        )
        self.assertEqual(receipt["outcome"], "unknown")
        self.assertTrue(receipt["reconciliation_required"])
        with self.assertRaises(ValueError):
            runtime.retry_reconciled_task("retry-missing-window", "work")
        with self.assertRaises(ValueError):
            runtime.retry_reconciled_task(
                "retry-past-deadline",
                "work",
                dedupe_windows={
                    effect["id"]: {
                        "acceptance_deadline": 1030.0,
                        "dedupe_until": 1110.0,
                    }
                },
            )
        with self.assertRaises(ValueError):
            runtime.retry_reconciled_task(
                "retry-expired-window",
                "work",
                dedupe_windows={
                    effect["id"]: {
                        "acceptance_deadline": 1105.0,
                        "dedupe_until": 1031.0,
                    }
                },
            )
        self.assertEqual(
            runtime.get("tasks", "work")["status"], "reconciliation_required"
        )
        self.assertEqual(len(runtime.items("activity_attempts")), 1)
        self.assertEqual(self.external_calls, [])

        resumed = runtime.retry_reconciled_task(
            "retry-dedupe",
            "work",
            dedupe_windows={
                effect["id"]: {
                    "acceptance_deadline": 1105.0,
                    "dedupe_until": 1110.0,
                }
            },
        )
        self.assertEqual(resumed["outcome"], "retry_authorized")
        self.assertEqual(resumed["task_status"], "running")
        self.assertEqual(resumed["candidate_generation"], 2)
        self.assertNotEqual(resumed["attempt_id"], worker["attempt_id"])
        self.assertEqual(len(resumed["authorizations"]), 1)
        new_auth = resumed["authorizations"][0]
        self.assertEqual(new_auth["status"], "issued")
        self.assertEqual(new_auth["gate_decision"], "allow")
        self.assertTrue(new_auth["dedupe_required"])
        self.assertEqual(new_auth["attempt_id"], resumed["attempt_id"])
        self.assertEqual(new_auth["candidate_generation"], 2)
        self.assertNotEqual(
            new_auth["authorization_id"], old_auth["authorization_id"]
        )
        stored = runtime.get("effects", effect["id"])
        self.assertEqual(stored["outcome"], "unknown")
        self.assertFalse(stored["old_cannot_apply"])
        self.assertTrue(stored["may_have_dispatched"])
        self.assertEqual(
            runtime.get("effect_authorizations", old_auth["authorization_id"])[
                "status"
            ],
            "voided",
        )
        self.assertEqual(self.external_calls, [])
        with self.assertRaises(ValueError):
            runtime.dispatch_once(
                "send-old-auth",
                old_auth["authorization_id"],
                self.sender,
            )
        self.assertEqual(self.external_calls, [])

        dispatched = runtime.dispatch_once(
            "send-new-auth", new_auth["authorization_id"], self.sender
        )
        self.assertTrue(dispatched["dispatched"])
        self.assertEqual(self.external_calls, ["call"])
        replay = runtime.dispatch_once(
            "send-new-auth", new_auth["authorization_id"], self.sender
        )
        self.assertFalse(replay["dispatched"])
        self.assertEqual(self.external_calls, ["call"])
        runtime.record_effect_receipt(
            "receipt-effective",
            effect["id"],
            "effective",
            resumed["attempt_id"],
            evidence={"external_ref": dispatched["result"]["reference"]},
        )
        candidate = runtime.submit_candidate(
            "candidate-2", resumed["attempt_id"], [ARTIFACT]
        )
        self.assertEqual(candidate["candidate_generation"], 2)
        self.assertEqual(candidate["task_status"], "verifying")
        verifier = runtime.start_verifier("verifier-2", "work")
        completed = runtime.complete(
            "complete-2", verifier["attempt_id"], {"verifier_ok": True}
        )
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(self.external_calls, ["call"])

    def test_dedupe_retry_honors_backoff_and_requires_authorization_before_send(
        self,
    ) -> None:
        runtime = self.load(make_plan(max_attempts=3, retry_interval=5.0))
        worker, effect, _old_auth = self.timeout_unknown_effect(
            runtime,
            "backoff-dedupe",
            dedupe_until=1300.0,
            acceptance_deadline=1200.0,
        )
        runtime.record_effect_receipt(
            "receipt-unknown",
            effect["id"],
            "unknown",
            worker["attempt_id"],
            evidence={"source": "fake-external-ledger", "reason": "queued"},
            dedupe_until=1300.0,
            acceptance_deadline=1200.0,
        )
        windows = {
            effect["id"]: {
                "acceptance_deadline": 1200.0,
                "dedupe_until": 1300.0,
            }
        }
        scheduled = runtime.retry_reconciled_task(
            "retry-schedule", "work", dedupe_windows=windows
        )
        self.assertEqual(scheduled["task_status"], "retry_wait")
        self.assertEqual(scheduled["retry_at"], 1036.0)
        self.assertEqual(scheduled["authorizations"], [])
        self.assertEqual(
            runtime.get("tasks", "work")["candidate_generation"], 1
        )
        self.assertEqual(len(runtime.items("activity_attempts")), 1)
        self.assertEqual(self.external_calls, [])
        self.clock.advance(5.0)
        with self.assertRaises(ValueError):
            runtime.start_worker("worker-without-retry-authorization", "work")
        self.assertEqual(len(runtime.items("activity_attempts")), 1)
        self.assertEqual(self.external_calls, [])

        started = runtime.retry_reconciled_task(
            "retry-start", "work", dedupe_windows=windows
        )
        self.assertEqual(started["task_status"], "running")
        self.assertEqual(started["candidate_generation"], 2)
        self.assertEqual(len(started["authorizations"]), 1)
        self.assertEqual(runtime.get("effects", effect["id"])["outcome"], "unknown")
        self.assertEqual(self.external_calls, [])
        dispatched = runtime.dispatch_once(
            "send-parallel",
            started["authorizations"][0]["authorization_id"],
            self.sender,
        )
        self.assertTrue(dispatched["dispatched"])
        self.assertEqual(self.external_calls, ["call"])

    def test_missing_negative_evidence_blocks_until_proof_is_recorded(self) -> None:
        runtime = self.load()
        worker = runtime.start_worker("worker-1", "work")
        effect = runtime.prepare_effect(
            "prepare-1", worker["attempt_id"], "charge", PARAMS
        )
        runtime.authorize_effect(
            "authorize-1",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=1060.0,
            acceptance_deadline=1050.0,
        )
        self.clock.advance(31.0)
        runtime.timeout("timeout-1", worker["attempt_id"])
        runtime.record_effect_receipt(
            "receipt-without-evidence",
            effect["id"],
            "known_ineffective",
            worker["attempt_id"],
            old_cannot_apply=True,
        )
        with self.assertRaises(ValueError):
            runtime.retry_reconciled_task("retry-without-evidence", "work")
        self.assertEqual(
            runtime.get("tasks", "work")["status"], "reconciliation_required"
        )
        with self.assertRaises(ValueError):
            runtime.start_worker("worker-still-blocked", "work")
        self.assertEqual(self.external_calls, [])

        runtime.record_effect_receipt(
            "receipt-with-proof",
            effect["id"],
            "known_ineffective",
            worker["attempt_id"],
            evidence={"source": "fake-external-ledger", "lookup": "absent"},
            old_cannot_apply=True,
        )
        resumed = runtime.retry_reconciled_task("retry-with-proof", "work")
        self.assertEqual(resumed["task_status"], "retry_wait")
        worker2 = runtime.start_worker("worker-2", "work")
        self.assertEqual(worker2["candidate_generation"], 2)
        self.assertEqual(self.external_calls, [])

    def test_partial_multi_effect_credentials_block_and_complete_windows_authorize_all(
        self,
    ) -> None:
        runtime = self.load()
        worker = runtime.start_worker("worker-1", "work")
        effect_a = runtime.prepare_effect(
            "prepare-a", worker["attempt_id"], "charge-a", {"amount": 1}
        )
        effect_b = runtime.prepare_effect(
            "prepare-b", worker["attempt_id"], "charge-b", {"amount": 2}
        )
        for name in ("a", "b"):
            runtime.authorize_effect(
                f"authorize-{name}",
                effect_a["id"] if name == "a" else effect_b["id"],
                worker["attempt_id"],
                dedupe_until=1300.0,
                acceptance_deadline=1200.0,
            )
        self.clock.advance(31.0)
        runtime.timeout("timeout-1", worker["attempt_id"])
        runtime.record_effect_receipt(
            "receipt-a-unknown",
            effect_a["id"],
            "unknown",
            worker["attempt_id"],
            evidence={"source": "fake-external-ledger", "reason": "ambiguous-a"},
        )
        runtime.record_effect_receipt(
            "receipt-b-unknown",
            effect_b["id"],
            "unknown",
            worker["attempt_id"],
            evidence={"source": "fake-external-ledger", "reason": "ambiguous-b"},
        )
        with self.assertRaises(ValueError):
            runtime.retry_reconciled_task(
                "retry-only-a",
                "work",
                dedupe_windows={
                    effect_a["id"]: {
                        "acceptance_deadline": 1200.0,
                        "dedupe_until": 1300.0,
                    }
                },
            )
        self.assertEqual(
            runtime.get("tasks", "work")["status"], "reconciliation_required"
        )
        self.assertEqual(len(runtime.items("activity_attempts")), 1)
        self.assertEqual(self.external_calls, [])

        resumed = runtime.retry_reconciled_task(
            "retry-both",
            "work",
            dedupe_windows={
                effect_a["id"]: {
                    "acceptance_deadline": 1200.0,
                    "dedupe_until": 1300.0,
                },
                effect_b["id"]: {
                    "acceptance_deadline": 1200.0,
                    "dedupe_until": 1300.0,
                },
            },
        )
        self.assertEqual(resumed["candidate_generation"], 2)
        self.assertEqual(len(resumed["authorizations"]), 2)
        self.assertTrue(
            all(auth["dedupe_required"] for auth in resumed["authorizations"])
        )
        self.assertTrue(
            all(auth["attempt_id"] == resumed["attempt_id"] for auth in resumed["authorizations"])
        )
        self.assertEqual(runtime.get("effects", effect_a["id"])["outcome"], "unknown")
        self.assertEqual(runtime.get("effects", effect_b["id"])["outcome"], "unknown")
        self.assertEqual(self.external_calls, [])

    def test_unmanaged_exposure_still_blocks_until_reconciled(self) -> None:
        runtime = self.load()
        worker = runtime.start_worker("worker-1", "work")
        exposure = runtime.register_exposure(
            "register-exposure",
            worker["attempt_id"],
            "tool-turn",
            tool_name="fake-tool",
            params={"turn": 1},
        )
        self.clock.advance(31.0)
        timed_out = runtime.timeout("timeout-1", worker["attempt_id"])
        self.assertEqual(timed_out["outcome"], "reconciliation_required")
        with self.assertRaises(ValueError):
            runtime.retry_reconciled_task("retry-unmanaged", "work")
        self.assertEqual(
            runtime.get("tasks", "work")["status"], "reconciliation_required"
        )
        self.assertEqual(len(runtime.items("activity_attempts")), 1)
        with self.assertRaises(ValueError):
            runtime.start_worker("worker-while-exposure-open", "work")
        self.assertEqual(self.external_calls, [])

        closed = runtime.close_exposure(
            "close-exposure",
            exposure["id"],
            "known_ineffective",
            attempt_id=worker["attempt_id"],
            evidence={"source": "fake-external-ledger", "lookup": "absent"},
            old_cannot_apply=True,
        )
        self.assertEqual(closed["status"], "closed")
        resumed = runtime.retry_reconciled_task("retry-reconciled-exposure", "work")
        self.assertEqual(resumed["task_status"], "retry_wait")
        worker2 = runtime.start_worker("worker-2", "work")
        self.assertEqual(worker2["candidate_generation"], 2)
        self.assertEqual(
            runtime.get("activity_attempts", worker["attempt_id"])["status"],
            "timed_out",
        )
        self.assertEqual(self.external_calls, [])

    def test_paused_task_and_exhausted_attempts_still_block_retry(self) -> None:
        runtime = self.load(make_plan(max_attempts=1))
        worker = runtime.start_worker("worker-1", "work")
        effect = runtime.prepare_effect(
            "prepare-1", worker["attempt_id"], "charge", PARAMS
        )
        runtime.authorize_effect(
            "authorize-1",
            effect["id"],
            worker["attempt_id"],
            dedupe_until=1060.0,
            acceptance_deadline=1050.0,
        )
        self.clock.advance(31.0)
        runtime.timeout("timeout-1", worker["attempt_id"])
        runtime.record_effect_receipt(
            "receipt-1",
            effect["id"],
            "known_ineffective",
            worker["attempt_id"],
            evidence={"source": "fake-external-ledger", "lookup": "absent"},
            old_cannot_apply=True,
        )
        runtime.pause("pause-1", "work")
        with self.assertRaises(ValueError):
            runtime.retry_reconciled_task("retry-while-paused", "work")
        runtime.resume("resume-1", "work")
        with self.assertRaises(ValueError):
            runtime.retry_reconciled_task("retry-after-max-attempts", "work")
        self.assertEqual(
            runtime.get("tasks", "work")["status"], "reconciliation_required"
        )
        self.assertEqual(len(runtime.items("activity_attempts")), 1)
        self.assertEqual(self.external_calls, [])


if __name__ == "__main__":
    unittest.main()
