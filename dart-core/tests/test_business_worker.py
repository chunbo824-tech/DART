"""Isolated file-producing business worker integration test.

The test uses a temporary workspace and SQLite ledger, a real local Python
subprocess and explicit simulated owner approvals.  No real account, user
configuration, network, quota or desktop window is touched.
"""

from __future__ import annotations

import copy
import hashlib
import os
import tempfile
import unittest
from pathlib import Path

from dart_core import c_control as C
from dart_core import e_review as E
from dart_core.b_pilot import register_bridge, register_instance
from dart_core.business_worker import BusinessWorker, BusinessWorkerError
from dart_core.runtime import LocalRuntime
from dart_core.verifier import DeterministicVerifier


PROJECT_ID = "business-worker-tests"
TASK_ID = "work"
RULE_ID = "owner_accepts"
OUTPUT_PATH = "out/work.txt"
EXPLICIT_APPROVAL = "test-owner-explicit-click"


class FakeClock:
    def __init__(self, value: float = 30_000.0) -> None:
        self.value = float(value)

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += float(seconds)


class FakeMonotonic:
    def __init__(self, value: float = 200.0) -> None:
        self.value = float(value)

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += float(seconds)


@unittest.skipUnless(os.name == "nt", "ControlledTree needs Windows Job Objects")
class BusinessWorkerIntegrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name).resolve()
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.clock = FakeClock()
        self.mono = FakeMonotonic()
        self._seq = 0
        self.explicit_approval_calls = 0
        self.worker: BusinessWorker | None = None
        self.runtime = self._new_runtime()
        self.addCleanup(self._close_resources)

    def _close_resources(self) -> None:
        if self.worker is not None:
            self.worker.close()
        self.runtime.close()

    def _new_runtime(self) -> LocalRuntime:
        runtime = LocalRuntime(
            self.root / "business-worker.sqlite3",
            self.workspace,
            clock=self.clock,
            trusted_verifier=DeterministicVerifier(),
        )
        E.install_e_host_verifier(
            runtime, self._e_host_verifier, controlled_pilot=True
        )
        C.install_c_monotonic(runtime, self.mono)
        C.install_c_stop_verifier(runtime, self._c_stop_verifier)
        C.install_c_in_flight_provider(runtime, self._c_in_flight_provider)
        register_instance(
            runtime,
            project_id=PROJECT_ID,
            writer_id="business-worker-writer",
            instance_id="business-worker-instance",
            environment="isolated",
        )
        register_bridge(
            runtime,
            "dart-hook",
            role="required",
            available=True,
            adapter="business-worker-isolated-test",
        )
        runtime.load_plan("bw-load-plan", self._plan())
        self._seq += 1
        E.enable_e_review(
            runtime,
            key=f"bw-enable-e-{self._seq}",
            project_id=PROJECT_ID,
            host_subject="test-owner",
            host_receipt="bw-enable-e-receipt",
        )
        self._seq += 1
        C.enable_c_policy(
            runtime,
            key=f"bw-enable-c-{self._seq}",
            task_id=TASK_ID,
            host_subject="test-owner",
            host_receipt="bw-enable-c-receipt",
        )
        return runtime

    @staticmethod
    def _plan() -> dict:
        return {
            "schema_version": "1.0.0",
            "project_id": PROJECT_ID,
            "plan_version": 1,
            "project": {
                "name": "Business worker isolated integration",
                "goal": "Write one local synthetic file through C and E gates.",
                "constraints": ["Temporary workspace and SQLite only."],
            },
            "tasks": [
                {
                    "id": TASK_ID,
                    "title": "Write the local synthetic business output",
                    "type": "script",
                    "worker": "local-business-worker",
                    "depends_on": [],
                    "inputs": [],
                    "outputs": [OUTPUT_PATH],
                    "acceptance": [
                        {
                            "id": "exists",
                            "type": "file_exists",
                            "path": OUTPUT_PATH,
                        },
                        {
                            "id": RULE_ID,
                            "type": "human_review",
                            "description": "The test owner explicitly accepts the generated file.",
                        },
                    ],
                    "timeout_seconds": 1800,
                    "max_attempts": 1,
                }
            ],
        }

    def _e_host_verifier(self, claim):
        # Only the test's explicit owner action adds this marker.  BusinessWorker
        # and C never call this verifier or any E review API.
        if claim.get("simulated_human_confirmation") != EXPLICIT_APPROVAL:
            return {"ok": False}
        result = {
            "ok": True,
            "subject": "test-owner",
            "role": "project_owner",
            "issuer": "isolated-test-host",
            "receipt_id": "explicit-owner-receipt-"
            + str(claim.get("item_id", "unknown")),
            "verified_at": self.clock.value,
            "issued_at": self.clock.value - 1,
            "not_before": self.clock.value - 1,
            "expires_at": self.clock.value + 3600,
        }
        for field in (
            "project_id",
            "ledger_id",
            "batch_id",
            "item_id",
            "decision",
            "task_id",
            "item_digest",
            "batch_freeze_digest",
            "authorization_id",
            "rule_id",
            "action",
            "reason",
            "evidence_digest",
        ):
            if field in claim:
                result[field] = claim[field]
        if isinstance(claim.get("project_id"), str):
            result["project_ids"] = [claim["project_id"]]
        return result

    def _c_stop_verifier(self, proof):
        tree = proof.get("process_tree")
        if not (
            isinstance(tree, dict)
            and tree.get("stopped") is True
            and tree.get("active_processes") == 0
            and isinstance(tree.get("receipt_id"), str)
            and tree["receipt_id"].strip()
        ):
            return {"ok": False}
        if not isinstance(proof.get("candidate_digest"), str):
            return {"ok": False}
        if not isinstance(proof.get("checkpoint_digest"), str):
            return {"ok": False}
        return {"ok": True, "proof_digest": C._digest(proof)}

    def _c_in_flight_provider(self, context):
        return {
            "verified": True,
            "in_flight_requests": [],
            "no_external_tools": True,
            "attestation_id": "bw-isolated-inflight-" + str(context.get("attempt_id")),
        }

    def _freeze(self, **kwargs) -> dict:
        self._seq += 1
        batch_id = f"bw-review-{self._seq}"
        return E.freeze_review_batch(
            self.runtime,
            key=f"bw-freeze-{self._seq}",
            project_id=PROJECT_ID,
            task_ids=[TASK_ID],
            batch_id=batch_id,
            **kwargs,
        )

    def _owner_explicitly_approves(self, batch: dict, item_ids) -> dict:
        """The only place this test simulates an owner's per-item decision."""

        selections = {str(item_id): "approve" for item_id in item_ids}
        claims = {}
        for item_id, decision in selections.items():
            claim = copy.deepcopy(
                E.make_e_batch_decision_claim(
                    self.runtime, batch["batch_id"], item_id, decision
                )
            )
            claim["simulated_human_confirmation"] = EXPLICIT_APPROVAL
            claims[item_id] = claim
        self._seq += 1
        result = E.submit_review_batch(
            self.runtime,
            key=f"bw-explicit-owner-{self._seq}",
            batch_id=batch["batch_id"],
            selections=selections,
            host_claims=claims,
        )
        self.explicit_approval_calls += 1
        return result

    @staticmethod
    def _items(batch: dict, kind: str) -> list[dict]:
        return [item for item in batch["items"] if item["kind"] == kind]

    def _start_args(self, suffix: str) -> dict:
        return {
            "task_id": TASK_ID,
            "thread_id": "bw-thread-" + suffix,
            "turn_id": "bw-turn-" + suffix,
            "target_session_id": "bw-session",
            "writer_id": "business-worker-writer",
            "source": "dsh",
            "invocation": {"kind": "isolated-business-worker-test"},
        }

    def test_real_worker_file_c_candidate_stop_and_explicit_e_review(self) -> None:
        runtime = self.runtime

        # No opening authorization: C must refuse before a worker can exist.
        with self.assertRaises(E.EReviewError) as no_opening:
            C.start_c_round(runtime, key="bw-no-opening", **self._start_args("no-opening"))
        self.assertEqual("opening_authorization_missing", no_opening.exception.reason)
        self.assertEqual([], runtime.items("activity_attempts"))

        opening_batch = self._freeze(
            include_opening=True, include_clauses=False, include_overall=False
        )
        opening_item = self._items(opening_batch, "opening")[0]
        self._owner_explicitly_approves(opening_batch, [opening_item["item_id"]])
        started = C.start_c_round(
            runtime, key="bw-start", **self._start_args("one")
        )
        self.assertEqual("started", started["status"])
        attempt_id = started["attempt_id"]

        self.worker = BusinessWorker(runtime)
        # Request validation happens before the ticket is consumed.
        for bad_path in ("../escape.txt", str(self.workspace / "absolute.txt")):
            with self.assertRaises(BusinessWorkerError) as escaped:
                self.worker.start(started, output_path=bad_path)
            self.assertEqual("output_path_escape", escaped.exception.reason)
        ticket = runtime.get("runtime_meta", started["ticket_id"])
        self.assertEqual("pending", ticket["status"])
        self.assertFalse((self.root / "escape.txt").exists())

        payload = "explicit synthetic business output\n"
        run_info = self.worker.start(
            started,
            output_path=OUTPUT_PATH,
            content=payload,
            linger_seconds=30.0,
        )
        target = self.workspace / OUTPUT_PATH
        self.assertTrue(run_info["started"])
        self.assertTrue(run_info["ticket_consumed"])
        self.assertTrue(run_info["process_alive"])
        self.assertNotEqual(os.getpid(), run_info["pid"])
        self.assertEqual(payload.encode("utf-8"), target.read_bytes())
        self.assertEqual(
            hashlib.sha256(payload.encode("utf-8")).hexdigest(),
            run_info["artifacts"][0]["sha256"],
        )
        self.assertEqual(
            "consumed", runtime.get("runtime_meta", started["ticket_id"])["status"]
        )
        exposure = runtime.get("side_effect_exposures", started["exposure_id"])
        self.assertEqual("pre_registered", exposure["status"])
        with self.assertRaises(BusinessWorkerError) as duplicate:
            self.worker.start(started, output_path="out/second.txt")
        self.assertEqual("run_already_exists", duplicate.exception.reason)

        # The child is really alive: stopping before the C candidate lock is
        # refused, and its file is locked only by the explicit C operation.
        with self.assertRaises(BusinessWorkerError) as early_stop:
            self.worker.stop(attempt_id, key="bw-stop-too-early")
        self.assertEqual("candidate_not_locked", early_stop.exception.reason)
        locked = C.record_c_candidate(
            runtime,
            key="bw-lock-candidate",
            attempt_id=attempt_id,
            artifacts=run_info["artifacts"],
        )
        self.assertTrue(locked["locked"])

        stopped = self.worker.stop(attempt_id, key="bw-stop-proof")
        self.assertTrue(stopped["accepted"])
        self.assertTrue(stopped["admitted"])
        self.assertEqual("verifying", stopped["outcome"])
        self.assertFalse(stopped["e_authority_blocked"])
        state = C.read_c_state(runtime, TASK_ID)
        self.assertEqual("verifying", state["round"]["status"])
        self.assertTrue(state["attempt"]["stop_verified"])
        self.assertGreater(state["remaining_ms"], 0)
        task = runtime.get("tasks", TASK_ID)
        self.assertEqual("verifying", task["status"])
        candidate = runtime.get("candidates", task["candidate_id"])
        self.assertEqual("submitted", candidate["status"])
        stop_row = runtime.get("runtime_meta", f"c:stop_proof:{attempt_id}")
        self.assertEqual(0, stop_row["process_tree"]["active_processes"])
        self.assertEqual([], stop_row["in_flight_requests"])
        self.assertEqual(
            stop_row["raw"]["checkpoint_digest"], stop_row["checkpoint_digest"]
        )
        self.assertTrue(stop_row["raw"]["candidate_digest"])

        # No automatic approval: after C stop the human clause is still unseen.
        review_state = E.read_e_review_state(runtime, TASK_ID)
        self.assertFalse(review_state["clauses"][0]["current"])
        self.assertIsNone(review_state["overall"])
        clause_batch = self._freeze(
            include_opening=False, include_clauses=True, include_overall=False
        )
        clause_items = self._items(clause_batch, "clause")
        self.assertEqual(1, len(clause_items))
        clause_item = clause_items[0]
        self.assertEqual(RULE_ID, clause_item["rule_id"])

        # An unmarked claim is not a human approval.
        unmarked = E.make_e_batch_decision_claim(
            runtime, clause_batch["batch_id"], clause_item["item_id"], "approve"
        )
        with self.assertRaises(E.EReviewError) as unverified:
            E.prepare_review_batch(
                runtime,
                key="bw-unmarked-prepare",
                batch_id=clause_batch["batch_id"],
                selections={str(clause_item["item_id"]): "approve"},
                host_claims={str(clause_item["item_id"]): unmarked},
            )
        self.assertEqual("authorization_not_verified", unverified.exception.reason)
        self.assertEqual(
            {}, E.get_review_batch(runtime, clause_batch["batch_id"])["pending"]
        )

        verifier = runtime.start_verifier("bw-start-verifier", TASK_ID)
        with self.assertRaises(E.EReviewError) as clause_missing:
            runtime.complete(
                "bw-complete-too-early", verifier["attempt_id"], {"simulated": True}
            )
        self.assertEqual("e_clause_not_approved", clause_missing.exception.reason)
        approved = self._owner_explicitly_approves(
            clause_batch, [clause_item["item_id"]]
        )
        self.assertEqual(
            "approved", approved["decisions"][str(clause_item["item_id"])]["status"]
        )
        self.assertTrue(E.read_e_review_state(runtime, TASK_ID)["clauses"][0]["current"])
        completed = runtime.complete(
            "bw-complete", verifier["attempt_id"], {"simulated": True}
        )
        self.assertEqual("completed", completed["status"])
        self.assertEqual("completed", runtime.get("tasks", TASK_ID)["status"])

        # Task completion is not E task-wide acceptance; that needs its own
        # explicitly authenticated overall batch item.
        after_complete = E.read_e_review_state(runtime, TASK_ID)
        self.assertIsNone(after_complete["overall"])
        self.assertFalse(after_complete["overall_effective"])
        overall_batch = self._freeze(
            include_opening=False, include_clauses=False, include_overall=True
        )
        overall_items = self._items(overall_batch, "overall")
        self.assertEqual(1, len(overall_items))
        self._owner_explicitly_approves(overall_batch, [overall_items[0]["item_id"]])
        final_review = E.read_e_review_state(runtime, TASK_ID)
        self.assertTrue(final_review["overall_effective"])
        self.assertEqual("accepted", final_review["overall"]["status"])
        self.assertEqual(3, self.explicit_approval_calls)


if __name__ == "__main__":
    unittest.main()
