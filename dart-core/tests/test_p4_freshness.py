"""Focused regressions for P4 evidence freshness across task and dispatch paths.

All workers, verifiers, clocks, and senders are local fixtures.  The tests
exercise only the public ``LocalRuntime`` API and a temporary SQLite ledger.
"""

from __future__ import annotations

import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from dart_core.dispatch import DispatchPermit, DispatchPermitUsed
from dart_core.runtime import LocalRuntime
from dart_core.verifier import DeterministicVerifier, collect_artifacts


class FakeClock:
    def __init__(self, value: float = 1000.0) -> None:
        self.value = float(value)

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


def make_task(
    task_id: str,
    acceptance: list[dict],
    *,
    depends_on: list[str] | None = None,
    outputs: list[str] | None = None,
    max_attempts: int = 2,
) -> dict:
    return {
        "id": task_id,
        "title": f"Task {task_id}",
        "type": "script",
        "worker": "local-fake-worker",
        "depends_on": list(depends_on or []),
        "inputs": [],
        "outputs": list(outputs or []),
        "acceptance": acceptance,
        "timeout_seconds": 30,
        "max_attempts": max_attempts,
    }


def make_plan(tasks: list[dict], *, project_id: str = "p4-freshness") -> dict:
    return {
        "schema_version": "1.0.0",
        "project_id": project_id,
        "plan_version": 1,
        "project": {
            "name": "DART P4 freshness regressions",
            "goal": "Exercise current-evidence checks before work and dispatch.",
            "constraints": ["Local fakes only; no external side effects."],
        },
        "tasks": tasks,
    }


class P4FreshnessTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.clock = FakeClock()
        self.runtimes: list[LocalRuntime] = []

    def tearDown(self) -> None:
        for runtime in reversed(self.runtimes):
            runtime.close()

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    def runtime(self, folder: Path) -> LocalRuntime:
        runtime = LocalRuntime(
            folder / "ledger.sqlite3",
            folder / "workspace",
            clock=self.clock,
            trusted_verifier=DeterministicVerifier(),
        )
        self.runtimes.append(runtime)
        return runtime

    def load_ab(self, name: str) -> tuple[LocalRuntime, Path, dict]:
        folder = self.root / name
        workspace = folder / "workspace"
        workspace.mkdir(parents=True)
        (workspace / "a.txt").write_text("first revision", encoding="utf-8")
        runtime = self.runtime(folder)
        runtime.load_plan(
            "load",
            make_plan(
                [
                    make_task(
                        "A",
                        [{"id": "present", "type": "file_exists", "path": "a.txt"}],
                        outputs=["a.txt"],
                    ),
                    make_task(
                        "B",
                        [{"id": "requires-A", "type": "dependency_check", "task_id": "A"}],
                        depends_on=["A"],
                    ),
                ]
            ),
        )
        worker = runtime.start_worker("start A", "A")
        runtime.submit_candidate(
            "candidate A",
            worker["attempt_id"],
            collect_artifacts(workspace, ["a.txt"]),
        )
        verifier = runtime.start_verifier("verify A", "A")
        completed = runtime.complete("complete A", verifier["attempt_id"], {})
        return runtime, workspace, completed

    def mutate_a(self, workspace: Path, text: str = "changed evidence") -> None:
        (workspace / "a.txt").write_text(text, encoding="utf-8")

    def assert_chain_invalidated(
        self,
        runtime: LocalRuntime,
        completed: dict,
        *,
        expected_b_status: str = "blocked",
        expected_b_generation: int = 1,
    ) -> None:
        task_a = runtime.get("tasks", "A")
        task_b = runtime.get("tasks", "B")
        self.assertNotEqual(task_a["status"], "completed")
        self.assertEqual(task_a["candidate_generation"], 1)
        verification = runtime.get("verifications", completed["verification_id"])
        self.assertIsNotNone(verification)
        assert verification is not None
        self.assertFalse(verification["valid"])
        self.assertFalse(verification["current"])
        self.assertEqual(verification["invalidated_reason"], "evidence_changed")
        self.assertEqual(task_b["status"], expected_b_status)
        self.assertEqual(task_b["candidate_generation"], expected_b_generation)
        self.assertIsNone(task_b["candidate_attempt_id"])
        self.assertIsNone(task_b["candidate_id"])

    # ------------------------------------------------------------------
    # Rejected command retry vs accepted replay
    # ------------------------------------------------------------------
    def test_permit_samples_trusted_clock_after_evidence_callback(self) -> None:
        for dedupe_required, expected_reason in (
            (True, "dedupe_window_expired"),
            (False, "acceptance_deadline_passed"),
        ):
            with self.subTest(dedupe_required=dedupe_required):
                now = [100.0]
                sent: list[float] = []
                expiries: list[tuple[str, float]] = []

                def slow_evidence_readback() -> None:
                    now[0] = 106.0

                permit = DispatchPermit(
                    {},
                    clock=lambda: now[0],
                    acceptance_deadline=105.0,
                    dedupe_until=110.0,
                    dedupe_required=dedupe_required,
                    on_expire=lambda reason, at: expiries.append((reason, at)),
                    before_send=slow_evidence_readback,
                )
                self.assertFalse(permit.send(lambda: sent.append(now[0])))
                self.assertEqual(sent, [])
                self.assertTrue(permit.used)
                self.assertTrue(permit.expired)
                self.assertFalse(permit.dispatched)
                self.assertEqual(expiries, [(expected_reason, 106.0)])
                with self.assertRaises(DispatchPermitUsed):
                    permit.send(lambda: sent.append(now[0]))
                self.assertEqual(sent, [])

    def test_concurrent_same_key_replay_writes_no_noop_preflight_events(self) -> None:
        folder = self.root / "concurrent-replay"
        workspace = folder / "workspace"
        workspace.mkdir(parents=True)
        (workspace / "a.txt").write_text("first revision", encoding="utf-8")
        runtime = self.runtime(folder)
        runtime.load_plan(
            "load",
            make_plan(
                [
                    make_task(
                        "A",
                        [{"id": "present", "type": "file_exists", "path": "a.txt"}],
                        outputs=["a.txt"],
                    )
                ]
            ),
        )
        current_seq = runtime.store.cursor()[0]
        original_has_receipt = runtime.store.has_receipt
        both = Barrier(2)

        def align_uncommitted_checks(key: str) -> bool:
            result = original_has_receipt(key)
            if key == "start A" and not result:
                both.wait(timeout=10)
            return result

        runtime.store.has_receipt = align_uncommitted_checks
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(
                pool.map(lambda _: runtime.start_worker("start A", "A"), range(2))
            )
        self.assertEqual(results[0], results[1])
        new_events = [
            row for row in runtime.store.events() if row["seq"] > current_seq
        ]
        self.assertEqual(
            sum(
                row["type"] == "activity_attempt.started" for row in new_events
            ),
            1,
        )
        self.assertEqual(
            [row["type"] for row in new_events], ["activity_attempt.started"]
        )

    def test_public_revalidate_noop_still_audits_and_replays_idempotently(self) -> None:
        runtime, _workspace, _completed = self.load_ab("public-revalidate-audit")
        before_seq = runtime.store.cursor()[0]
        report = runtime.revalidate_evidence("public-noop")
        self.assertEqual(report["status"], "unchanged")
        self.assertEqual(runtime.store.cursor()[0], before_seq + 1)
        event = runtime.store.events()[-1]
        self.assertEqual(event["type"], "command.accepted")
        self.assertEqual(event["command"]["key"], "public-noop")
        events_before = runtime.store.events()
        replay = runtime.revalidate_evidence("public-noop")
        self.assertEqual(replay, report)
        self.assertEqual(runtime.store.events(), events_before)

    def test_rejected_command_retry_revalidates_after_pause_and_mutation(self) -> None:
        runtime, workspace, completed = self.load_ab("rejected-retry")
        runtime.pause("pause B", "B")
        with self.assertRaises(ValueError):
            runtime.start_worker("begin B", "B")
        runtime.resume("resume B", "B")
        self.mutate_a(workspace)
        with self.assertRaises(ValueError):
            runtime.start_worker("begin B", "B")
        self.assert_chain_invalidated(
            runtime, completed, expected_b_generation=0
        )
        self.assertEqual(
            [
                row
                for row in runtime.items("activity_attempts")
                if row.get("task_id") == "B" and row.get("kind") == "worker"
            ],
            [],
        )

    def test_accepted_worker_replay_is_observationally_unchanged(self) -> None:
        runtime, workspace, completed = self.load_ab("accepted-worker-replay")
        worker = runtime.start_worker("begin B", "B")
        events_before = runtime.store.events()
        cursor_before = runtime.store.cursor()
        self.mutate_a(workspace)
        replay = runtime.start_worker("begin B", "B")
        self.assertEqual(replay, worker)
        self.assertEqual(runtime.store.events(), events_before)
        self.assertEqual(runtime.store.cursor(), cursor_before)
        self.assertEqual(runtime.get("tasks", "A")["status"], "completed")
        self.assertTrue(
            runtime.get("verifications", completed["verification_id"])["valid"]
        )
        self.assertEqual(runtime.get("tasks", "B")["status"], "running")

    # ------------------------------------------------------------------
    # Task-level reconciled retry
    # ------------------------------------------------------------------
    def test_retry_reconciled_task_blocks_stale_authorization_after_rejected_key(self) -> None:
        runtime, workspace, completed = self.load_ab("retry-reconciled")
        worker_b = runtime.start_worker("start B", "B")
        effect = runtime.prepare_effect(
            "prepare B", worker_b["attempt_id"], "fixture operation", {"value": 1}
        )
        auth = runtime.authorize_effect(
            "authorize B",
            effect["id"],
            worker_b["attempt_id"],
            dedupe_until=self.clock.value + 60,
            acceptance_deadline=self.clock.value + 50,
        )
        self.assertTrue(auth["authorized"])
        self.clock.advance(31.0)
        timed_out = runtime.timeout("timeout B", worker_b["attempt_id"])
        self.assertEqual(timed_out["outcome"], "reconciliation_required")
        # Rejected before any main receipt: this preflight must not pin an
        # unchanged result for the later retry with the same command key.
        with self.assertRaises(ValueError):
            runtime.retry_reconciled_task("retry B", "B")
        self.mutate_a(workspace)
        windows = {
            effect["id"]: {
                "acceptance_deadline": self.clock.value + 70,
                "dedupe_until": self.clock.value + 80,
            }
        }
        with self.assertRaises(ValueError):
            runtime.retry_reconciled_task(
                "retry B", "B", dedupe_windows=windows
            )
        self.assert_chain_invalidated(
            runtime, completed, expected_b_status="reconciliation_required"
        )
        authorizations = runtime.items("effect_authorizations")
        self.assertEqual([row["id"] for row in authorizations], [auth["authorization_id"]])
        self.assertEqual(runtime.get("effects", effect["id"])["outcome"], "unknown")
        worker_attempts = [
            row
            for row in runtime.items("activity_attempts")
            if row.get("task_id") == "B" and row.get("kind") == "worker"
        ]
        self.assertEqual(len(worker_attempts), 1)

    # ------------------------------------------------------------------
    # Effect authorization, claim, and send
    # ------------------------------------------------------------------
    def test_stale_evidence_blocks_authorization_without_grant(self) -> None:
        runtime, workspace, completed = self.load_ab("stale-authorize")
        worker_b = runtime.start_worker("start B", "B")
        effect = runtime.prepare_effect(
            "prepare B", worker_b["attempt_id"], "fixture operation", {"value": 1}
        )
        self.mutate_a(workspace)
        with self.assertRaises(ValueError):
            runtime.authorize_effect(
                "authorize B", effect["id"], worker_b["attempt_id"]
            )
        self.assertEqual(runtime.items("effect_authorizations"), [])
        self.assertEqual(runtime.get("effects", effect["id"])["outcome"], "prepared")
        self.assert_chain_invalidated(runtime, completed)

    def test_stale_evidence_blocks_dispatch_once_without_calling_sender(self) -> None:
        runtime, workspace, completed = self.load_ab("stale-dispatch")
        worker_b = runtime.start_worker("start B", "B")
        effect = runtime.prepare_effect(
            "prepare B", worker_b["attempt_id"], "fixture operation", {"value": 1}
        )
        auth = runtime.authorize_effect(
            "authorize B", effect["id"], worker_b["attempt_id"]
        )
        self.assertTrue(auth["authorized"])
        calls: list[str] = []
        self.mutate_a(workspace)
        with self.assertRaises(ValueError):
            runtime.dispatch_once(
                "claim B",
                auth["authorization_id"],
                lambda: calls.append("sent"),
            )
        self.assertEqual(calls, [])
        self.assert_chain_invalidated(runtime, completed)
        stored_auth = runtime.get(
            "effect_authorizations", auth["authorization_id"]
        )
        self.assertEqual(stored_auth["status"], "issued")
        self.assertFalse(stored_auth["consumed"])
        self.assertEqual(runtime.get("effects", effect["id"])["outcome"], "unknown")
        with self.assertRaises(ValueError):
            runtime.claim_dispatch("claim old again", auth["authorization_id"])
        self.assertEqual(calls, [])

    def test_stale_evidence_blocks_permit_send_after_claim(self) -> None:
        runtime, workspace, completed = self.load_ab("stale-permit")
        worker_b = runtime.start_worker("start B", "B")
        effect = runtime.prepare_effect(
            "prepare B", worker_b["attempt_id"], "fixture operation", {"value": 1}
        )
        auth = runtime.authorize_effect(
            "authorize B", effect["id"], worker_b["attempt_id"]
        )
        permit = runtime.claim_dispatch("claim B", auth["authorization_id"])
        self.assertTrue(permit["sendable"])
        calls: list[str] = []
        self.mutate_a(workspace)
        with self.assertRaises(ValueError):
            permit.send(lambda: calls.append("sent"))
        self.assertEqual(calls, [])
        self.assertFalse(permit.sendable)
        self.assertFalse(permit.dispatched)
        with self.assertRaises(DispatchPermitUsed):
            permit.send(lambda: calls.append("sent again"))
        self.assertEqual(calls, [])
        self.assert_chain_invalidated(runtime, completed)
        stored_auth = runtime.get(
            "effect_authorizations", auth["authorization_id"]
        )
        self.assertEqual(stored_auth["status"], "claimed")
        self.assertTrue(stored_auth["consumed"])
        self.assertEqual(runtime.get("effects", effect["id"])["outcome"], "unknown")

    def test_accepted_authorize_and_dispatch_replays_are_noops(self) -> None:
        runtime, workspace, completed = self.load_ab("accepted-effect-replays")
        worker_b = runtime.start_worker("start B", "B")
        effect = runtime.prepare_effect(
            "prepare B", worker_b["attempt_id"], "fixture operation", {"value": 1}
        )
        auth = runtime.authorize_effect(
            "authorize B", effect["id"], worker_b["attempt_id"]
        )
        events_before = runtime.store.events()
        cursor_before = runtime.store.cursor()
        self.mutate_a(workspace)
        auth_replay = runtime.authorize_effect(
            "authorize B", effect["id"], worker_b["attempt_id"]
        )
        self.assertEqual(auth_replay, auth)
        self.assertEqual(runtime.store.events(), events_before)
        self.assertEqual(runtime.store.cursor(), cursor_before)
        self.assertEqual(runtime.get("tasks", "A")["status"], "completed")
        self.assertTrue(
            runtime.get("verifications", completed["verification_id"])["valid"]
        )

        # Restore current evidence, accept the dispatch, then mutate again and
        # replay the accepted command key.  Only the original sender runs.
        self.mutate_a(workspace, "first revision")
        calls: list[str] = []
        dispatched = runtime.dispatch_once(
            "claim B",
            auth["authorization_id"],
            lambda: calls.append("sent") or {"ok": True},
        )
        self.assertTrue(dispatched["dispatched"])
        self.assertEqual(calls, ["sent"])
        events_before = runtime.store.events()
        cursor_before = runtime.store.cursor()
        self.mutate_a(workspace, "changed after accepted dispatch")
        replay = runtime.dispatch_once(
            "claim B",
            auth["authorization_id"],
            lambda: calls.append("sent again"),
        )
        self.assertFalse(replay["dispatched"])
        self.assertEqual(calls, ["sent"])
        self.assertEqual(runtime.store.events(), events_before)
        self.assertEqual(runtime.store.cursor(), cursor_before)
        self.assertEqual(runtime.get("tasks", "A")["status"], "completed")
        self.assertTrue(
            runtime.get("verifications", completed["verification_id"])["valid"]
        )

    # ------------------------------------------------------------------
    # Release after recovery
    # ------------------------------------------------------------------
    def test_release_after_recovery_invalidates_and_waits_for_pending_effect(self) -> None:
        runtime, workspace, completed = self.load_ab("release-freshness")
        worker_b = runtime.start_worker("start B", "B")
        effect = runtime.prepare_effect(
            "prepare B", worker_b["attempt_id"], "fixture operation", {"value": 1}
        )
        auth = runtime.authorize_effect(
            "authorize B",
            effect["id"],
            worker_b["attempt_id"],
            dedupe_until=self.clock.value + 60,
            acceptance_deadline=self.clock.value + 50,
        )
        self.assertTrue(auth["authorized"])
        runtime.close()
        self.runtimes.remove(runtime)
        reopened = LocalRuntime(
            self.root / "release-freshness" / "ledger.sqlite3",
            workspace,
            clock=self.clock,
            trusted_verifier=DeterministicVerifier(),
        )
        self.runtimes.append(reopened)
        report = reopened.recover("recover-1")
        self.assertIn(effect["id"], report["pending_effects"])
        self.assertFalse(report["releasable"])
        self.mutate_a(workspace)
        evidence = {
            "kind": "operator_release",
            "operator_id": "test-operator",
            "recovery_key": "recover-1",
        }
        calls: list[str] = []
        with self.assertRaises(ValueError):
            reopened.release_dispatch(
                "release-1",
                recovery_key="recover-1",
                authority="operator",
                evidence=evidence,
            )
        self.assert_chain_invalidated(reopened, completed)
        with self.assertRaises(ValueError):
            reopened.dispatch_once(
                "stale-old-auth",
                auth["authorization_id"],
                lambda: calls.append("sent"),
            )
        self.assertEqual(calls, [])
        self.assertEqual(
            reopened.get("effect_authorizations", auth["authorization_id"])["status"],
            "issued",
        )

        # Read-only reconciliation stays available with dispatch closed and
        # stale evidence; it supplies the explicit proof needed for release.
        receipt = reopened.record_effect_receipt(
            "reconcile-1",
            effect["id"],
            "known_ineffective",
            worker_b["attempt_id"],
            evidence={"source": "local-fixture", "lookup": "absent"},
            old_cannot_apply=True,
        )
        self.assertEqual(receipt["outcome"], "known_ineffective")
        released = reopened.release_dispatch(
            "release-1",
            recovery_key="recover-1",
            authority="operator",
            evidence=evidence,
        )
        self.assertEqual(released["status"], "open")
        events_before = reopened.store.events()
        cursor_before = reopened.store.cursor()
        replay = reopened.release_dispatch(
            "release-1",
            recovery_key="recover-1",
            authority="operator",
            evidence=evidence,
        )
        self.assertEqual(replay, released)
        self.assertEqual(reopened.store.events(), events_before)
        self.assertEqual(reopened.store.cursor(), cursor_before)


if __name__ == "__main__":
    unittest.main()
