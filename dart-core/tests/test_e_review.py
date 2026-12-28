"""E review domain isolated tests: M21, M22, M30 and integration guards."""

from __future__ import annotations

import copy
import contextlib
import hashlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from dart_core import c_control as C
from dart_core import e_review as E
from dart_core import e_review_terminal as UI
from dart_core.b_pilot import (
    RegistrationBlocked,
    consume_dispatch_ticket,
    register_bridge,
    register_clone,
    register_instance,
    start_controlled_worker,
)
from dart_core.runtime import LocalRuntime
from dart_core.verifier import DeterministicVerifier

PROJECT_ID = "e-review-tests"


class FakeClock:
    def __init__(self, value: float = 20_000.0) -> None:
        self.value = float(value)

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += float(seconds)


class FakeMonotonic:
    def __init__(self, value: float = 100.0) -> None:
        self.value = float(value)

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += float(seconds)


class FakeCVerifier:
    rule_set_version = "1"
    verifier_version = "1"

    def verify(self, *args, **kwargs) -> bool:
        return True


class EReviewTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name).resolve()
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.clock = FakeClock()
        self.mono = FakeMonotonic()
        self.runtimes: list[LocalRuntime] = []
        self._runtime_seq = 0
        self._batch_seq = 0
        self._key_seq = 0

    def tearDown(self) -> None:
        for runtime in reversed(self.runtimes):
            try:
                runtime.close()
            except Exception:
                pass

    # ------------------------------------------------------------------
    # Fixtures
    # ------------------------------------------------------------------
    def host_verifier(self, claim):
        if claim.get("proof") != "host-ok":
            return {"ok": False}
        result = {
            "ok": True,
            "subject": "owner-1",
            "role": "project_owner",
            "issuer": "host-fixture",
            "receipt_id": "host-receipt-" + str(claim.get("nonce", "1")),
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

    def impact_verifier(self, context):
        evidence = context.get("evidence")
        if not isinstance(evidence, dict):
            return {"ok": False}
        if context.get("evidence_digest") != E._digest(evidence):
            return {"ok": False}
        attempts = evidence.get("attempts")
        ids = context.get("attempt_ids")
        if not isinstance(attempts, list):
            return {"ok": False}
        if sorted(str(entry.get("attempt_id")) for entry in attempts) != sorted(
            str(value) for value in (ids or [])
        ):
            return {"ok": False}
        if any(
            not isinstance(entry, dict)
            or entry.get("stopped") is not True
            or entry.get("stop_verified") is not True
            or entry.get("impacts_reconciled") is not True
            for entry in attempts
        ):
            return {"ok": False}
        return {
            "ok": True,
            "evidence_digest": context.get("evidence_digest"),
            "authorization_id": context.get("authorization_id"),
            "ledger_id": context.get("ledger_id"),
            "instance_id": context.get("instance_id"),
            "attempt_ids": list(ids or []),
            "stop_verified": True,
            "impacts_reconciled": True,
            "receipt_id": "impact-receipt-" + str(context.get("authorization_id")),
        }

    def c_host_verifier(self, claim):
        if claim.get("signature") != "host-verified":
            return {"ok": False}
        return {
            "ok": True,
            "subject": claim.get("subject", "owner-1"),
            "role": claim.get("role"),
            "issuer": "c-host-fixture",
            "receipt_id": "c-host-receipt-" + str(claim.get("nonce", "1")),
            "project_id": claim.get("project_id"),
            "instance_id": claim.get("instance_id"),
            "task_id": claim.get("task_id"),
            "verified_at": self.clock.value,
        }

    def c_stop_verifier(self, proof):
        tree = proof.get("process_tree")
        if not (
            isinstance(tree, dict)
            and tree.get("stopped") is True
            and tree.get("active_processes") == 0
            and isinstance(tree.get("receipt_id"), str)
            and tree.get("receipt_id")
        ):
            return {"ok": False}
        return {"ok": True, "proof_digest": C._digest(proof)}

    def c_in_flight_provider(self, context):
        return {
            "verified": True,
            "in_flight_requests": [],
            "no_external_tools": True,
            "attestation_id": "e-test-inflight-" + str(context.get("attempt_id")),
        }

    def install_c_fixtures(self, runtime: LocalRuntime) -> None:
        C.install_c_host_verifier(runtime, self.c_host_verifier)
        C.install_c_monotonic(runtime, self.mono)
        C.install_c_stop_verifier(runtime, self.c_stop_verifier)
        C.install_c_in_flight_provider(runtime, self.c_in_flight_provider)

    def signed(self, claim):
        value = copy.deepcopy(dict(claim))
        value.setdefault("nonce", str(len(json.dumps(value, sort_keys=True))))
        value["proof"] = "host-ok"
        return value

    def new_runtime(self, *, verifier=None, install_host: bool = True) -> LocalRuntime:
        self._runtime_seq += 1
        db_path = self.root / f"e-{self._runtime_seq}.sqlite3"
        runtime = LocalRuntime(
            db_path,
            self.workspace,
            clock=self.clock,
            trusted_verifier=verifier if verifier is not None else DeterministicVerifier(),
        )
        if install_host:
            E.install_e_host_verifier(
                runtime, self.host_verifier, controlled_pilot=True
            )
            E.install_e_impact_verifier(
                runtime, self.impact_verifier, controlled_pilot=True
            )
        self.install_c_fixtures(runtime)
        self.runtimes.append(runtime)
        runtime._e_test_db_path = db_path
        return runtime

    def reopen(self, runtime: LocalRuntime, *, verifier=None) -> LocalRuntime:
        db_path = runtime._e_test_db_path
        try:
            runtime.close()
        except Exception:
            pass
        reopened = LocalRuntime(
            db_path,
            self.workspace,
            clock=self.clock,
            trusted_verifier=verifier if verifier is not None else DeterministicVerifier(),
        )
        E.install_e_host_verifier(
            reopened, self.host_verifier, controlled_pilot=True
        )
        E.install_e_impact_verifier(
            reopened, self.impact_verifier, controlled_pilot=True
        )
        self.install_c_fixtures(reopened)
        self.runtimes.append(reopened)
        reopened._e_test_db_path = db_path
        return reopened

    def make_plan(
        self,
        task_defs: list[dict],
        *,
        version: int = 1,
        project_id: str = PROJECT_ID,
        clause_text_suffix: str = "",
        clause_text_suffixes: dict | None = None,
    ) -> dict:
        tasks = []
        for definition in task_defs:
            task_id = definition["id"]
            output = f"out/{task_id}.txt"
            amount = definition.get("humans", 1)
            human_rules = []
            suffix = (
                clause_text_suffixes.get(task_id, "")
                if isinstance(clause_text_suffixes, dict)
                else clause_text_suffix
            )
            for index in range(amount):
                human_rules.append(
                    {
                        "id": f"term-{index + 1}",
                        "type": "human_review",
                        "description": f"Owner accepts term {index + 1} for {task_id}{suffix}",
                    }
                )
            tasks.append(
                {
                    "id": task_id,
                    "title": f"Task {task_id}",
                    "type": "script",
                    "worker": "fake-worker",
                    "depends_on": list(definition.get("depends_on", [])),
                    "inputs": [],
                    "outputs": [output],
                    "acceptance": [
                        {"id": "exists", "type": "file_exists", "path": output},
                        *human_rules,
                    ],
                    "timeout_seconds": definition.get("timeout_seconds", 1800),
                    "max_attempts": definition.get("max_attempts", 3),
                }
            )
        return {
            "schema_version": "1.0.0",
            "project_id": project_id,
            "plan_version": version,
            "project": {
                "name": "E review isolated tests",
                "goal": "Exercise per-item review on temporary SQLite ledgers only.",
                "constraints": ["No real account, user configuration, network or external effect."],
            },
            "tasks": tasks,
        }

    def load(self, runtime: LocalRuntime, task_defs: list[dict], *, version: int = 1, **kwargs) -> dict:
        self._key_seq += 1
        return runtime.load_plan(
            f"load-{self._key_seq}", self.make_plan(task_defs, version=version, **kwargs)
        )

    def enable(self, runtime: LocalRuntime, project_id: str = PROJECT_ID) -> dict:
        self._key_seq += 1
        return E.enable_e_review(
            runtime,
            key=f"enable-{self._key_seq}",
            project_id=project_id,
            host_subject="owner-1",
            host_receipt=f"enable-receipt-{self._key_seq}",
        )

    def artifact(self, task_id: str) -> list[dict]:
        relative = f"out/{task_id}.txt"
        path = self.workspace / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        data = f"artifact for {task_id} at {self.clock.value}".encode("utf-8")
        path.write_bytes(data)
        return [
            {
                "path": relative,
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        ]

    def freeze(self, runtime: LocalRuntime, task_ids, **kwargs) -> dict:
        self._batch_seq += 1
        self._key_seq += 1
        batch_id = f"batch-{self._batch_seq}"
        kwargs.setdefault("project_id", PROJECT_ID)
        E.freeze_review_batch(
            runtime,
            key=f"freeze-{self._key_seq}",
            task_ids=list(task_ids),
            batch_id=batch_id,
            **kwargs,
        )
        return E.get_review_batch(runtime, batch_id)

    def claims(self, runtime: LocalRuntime, batch_id: str, selections: dict[str, str]) -> dict:
        result = {}
        for item_id, decision in selections.items():
            result[item_id] = self.signed(
                E.make_e_batch_decision_claim(runtime, batch_id, item_id, decision)
            )
        return result

    def submit(self, runtime: LocalRuntime, batch_id: str, selections: dict[str, str], *, key=None) -> dict:
        self._key_seq += 1
        return E.submit_review_batch(
            runtime,
            key=key or f"submit-{self._key_seq}",
            batch_id=batch_id,
            selections=selections,
            host_claims=self.claims(runtime, batch_id, selections),
        )

    def approve_items(self, runtime: LocalRuntime, batch_id: str, item_ids=None) -> dict:
        batch = E.get_review_batch(runtime, batch_id)
        chosen = list(item_ids) if item_ids is not None else [
            str(item["item_id"]) for item in batch["items_view"] if not item["decision"]
        ]
        return self.submit(runtime, batch_id, {item_id: "approve" for item_id in chosen})

    def approve_opening(self, runtime: LocalRuntime, task_id: str, **terms):
        batch = self.freeze(
            runtime,
            [task_id],
            include_opening=True,
            include_clauses=False,
            include_overall=False,
            opening_terms={task_id: terms} if terms else None,
        )
        return self.approve_items(runtime, batch["batch_id"])

    def item_for(self, batch: dict, *, kind: str, task_id: str, rule_id: str | None = None) -> dict:
        matches = [
            item
            for item in batch["items"]
            if item["kind"] == kind
            and item["task_id"] == task_id
            and (rule_id is None or item.get("rule_id") == rule_id)
        ]
        self.assertEqual(len(matches), 1, matches)
        return matches[0]

    def approve_clauses(self, runtime: LocalRuntime, task_id: str) -> dict:
        batch = self.freeze(
            runtime,
            [task_id],
            include_opening=False,
            include_clauses=True,
            include_overall=False,
        )
        if not batch["items"]:
            return batch
        return self.approve_items(runtime, batch["batch_id"])

    def approve_overall(self, runtime: LocalRuntime, task_id: str) -> dict:
        batch = self.freeze(
            runtime,
            [task_id],
            include_opening=False,
            include_clauses=False,
            include_overall=True,
        )
        self.assertEqual(1, len(batch["items"]))
        return self.approve_items(runtime, batch["batch_id"])

    def finish_verification(
        self, runtime: LocalRuntime, task_id: str, *, approve_open: bool = True, approve_clause: bool = True
    ) -> dict:
        if approve_open:
            self.approve_opening(runtime, task_id)
        self._key_seq += 1
        started = runtime.start_worker(f"start-{self._key_seq}", task_id)
        artifacts = self.artifact(task_id)
        self._key_seq += 1
        runtime.submit_candidate(f"candidate-{self._key_seq}", started["attempt_id"], artifacts)
        self._key_seq += 1
        verifier = runtime.start_verifier(f"verify-{self._key_seq}", task_id)
        if approve_clause:
            self.approve_clauses(runtime, task_id)
        self._key_seq += 1
        runtime.complete(
            f"complete-{self._key_seq}",
            verifier["attempt_id"],
            {"simulated": True},
        )
        return started

    def finish_task(self, runtime: LocalRuntime, task_id: str) -> dict:
        started = self.finish_verification(runtime, task_id)
        self.approve_overall(runtime, task_id)
        return started

    def only_authorization(self, runtime: LocalRuntime, task_id: str) -> dict:
        rows = [
            row
            for row in runtime.items("runtime_meta")
            if row.get("kind") == E.E_OPENING_KIND and row.get("task_id") == task_id
        ]
        self.assertEqual(1, len(rows), rows)
        return rows[0]

    def revoke_authorization(self, runtime: LocalRuntime, task_id: str, authorization_id: str, *, key: str) -> dict:
        claim = E.make_e_action_claim(
            runtime,
            "revoke_opening",
            task_id=task_id,
            authorization_id=authorization_id,
            reason="owner revoked",
        )
        claim = self.signed(claim)
        return E.revoke_opening_authorization(
            runtime,
            key=key,
            authorization_id=authorization_id,
            host_claim=claim,
            reason="owner revoked",
        )

    def impact_evidence(self, runtime: LocalRuntime, task_id: str, auth: dict) -> dict:
        ledger_id = E._ledger_identity(runtime, runtime.store)
        instance = runtime.get("runtime_meta", "ledger_instance")
        instance_id = (
            instance.get("instance_id") if isinstance(instance, dict) else None
        )
        attempts = []
        for attempt_id in auth.get("consumed_attempt_ids") or []:
            c_attempt = runtime.get("runtime_meta", f"c:attempt:{attempt_id}")
            proof_id = "e-stop-" + str(attempt_id)
            receipt = "e-exec-" + str(attempt_id)
            tree = {
                "stopped": True,
                "active_processes": 0,
                "receipt_id": "e-tree-" + str(attempt_id),
            }
            checkpoint = "e-checkpoint-" + str(attempt_id)
            in_flight: list = []
            if isinstance(c_attempt, dict):
                proof_id = str(c_attempt.get("stop_proof_id") or proof_id)
                c_stop = runtime.get("runtime_meta", f"c:stop_proof:{attempt_id}")
                if isinstance(c_stop, dict):
                    receipt = str(c_stop.get("executor_receipt_id") or receipt)
                    tree = copy.deepcopy(c_stop.get("process_tree") or tree)
                    checkpoint = str(c_stop.get("checkpoint_digest") or checkpoint)
                    in_flight = copy.deepcopy(c_stop.get("in_flight_requests") or [])
            attempts.append(
                {
                    "attempt_id": str(attempt_id),
                    "ledger_id": ledger_id,
                    "instance_id": instance_id,
                    "stopped": True,
                    "stop_verified": True,
                    "stop_proof_id": proof_id,
                    "executor_receipt_id": receipt,
                    "checkpoint_valid": True,
                    "checkpoint_digest": checkpoint,
                    "observed_at": float(self.clock.value),
                    "process_tree": tree,
                    "in_flight_requests": in_flight,
                    "pending_impacts": [],
                    "impacts_reconciled": True,
                }
            )
        return {
            "kind": E.E_IMPACT_EVIDENCE_KIND,
            "ledger_id": ledger_id,
            "instance_id": instance_id,
            "project_id": auth.get("project_id"),
            "task_id": task_id,
            "authorization_id": auth.get("authorization_id"),
            "attempts": attempts,
        }

    def reclaim_impacts(self, runtime: LocalRuntime, task_id: str, key_prefix: str) -> None:
        state = E.read_e_review_state(runtime, task_id)
        for index, auth in enumerate(state["pending_revocation_impacts"]):
            evidence = self.impact_evidence(runtime, task_id, auth)
            digest = E._digest(evidence)
            claim = E.make_e_action_claim(
                runtime,
                "reconcile_revocation_impact",
                task_id=task_id,
                authorization_id=auth["authorization_id"],
                evidence_digest=digest,
            )
            E.reconcile_e_revocation_impact(
                runtime,
                key=f"{key_prefix}-{index}",
                authorization_id=auth["authorization_id"],
                host_claim=self.signed(claim),
                evidence=evidence,
            )

    def c_claim(
        self, runtime: LocalRuntime, *, role: str = "project_owner", nonce: str = "e-c"
    ) -> dict:
        instance = runtime.get("runtime_meta", "ledger_instance") or {}
        return {
            "signature": "host-verified",
            "role": role,
            "subject": "owner-1",
            "nonce": nonce,
            "project_id": PROJECT_ID,
            "instance_id": instance.get("instance_id"),
            "task_id": "U2",
        }

    def start_c_round(self, runtime: LocalRuntime, writer_id: str, *, key: str) -> dict:
        return C.start_c_round(
            runtime,
            key=key,
            task_id="U2",
            thread_id="e-c-thread",
            turn_id="e-c-turn-" + key,
            target_session_id="e-c-session",
            writer_id=writer_id,
            source="dsh",
            invocation={},
        )

    def c_stop_proof(self, runtime: LocalRuntime, attempt_id: str) -> dict:
        attempt = C.read_c_attempt(runtime, attempt_id)
        self.assertIsInstance(attempt, dict)
        instance = runtime.get("runtime_meta", "ledger_instance") or {}
        revocation = attempt.get("revocation") or {}
        proof = {
            "instance_id": instance.get("instance_id"),
            "task_id": "U2",
            "attempt_id": attempt_id,
            "authority_version": attempt.get("authority_version"),
            "revoked_at": revocation.get("revoked_at"),
            "process_tree": {
                "stopped": True,
                "active_processes": 0,
                "receipt_id": "e-c-tree-" + attempt_id,
            },
            "in_flight_requests": [],
            "executor_receipt_id": "e-c-executor-" + attempt_id,
            "checkpoint_valid": True,
            "checkpoint_digest": "e-c-checkpoint-" + attempt_id,
            "observed_at": float(self.clock.value),
        }
        if isinstance(attempt.get("locked_candidate"), dict):
            proof["candidate_digest"] = attempt["locked_candidate"].get(
                "artifacts_digest"
            )
        return proof

    # ------------------------------------------------------------------
    # M21: per-item opening approvals, partial/full, replay, unconsumed revoke
    # ------------------------------------------------------------------
    def test_m21_partial_full_idempotent_and_unconsumed_revocation(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2"}, {"id": "S1"}])
        self.enable(runtime)
        batch = self.freeze(runtime, ["U2", "S1"])
        self.assertEqual(2, len(batch["items"]))
        u2_item = self.item_for(batch, kind="opening", task_id="U2")
        s1_item = self.item_for(batch, kind="opening", task_id="S1")

        # Partial approval: only U2 is independently registered.
        partial = self.submit(
            runtime, batch["batch_id"], {u2_item["item_id"]: "approve"}, key="m21-u2-key"
        )
        self.assertEqual("approved", partial["decisions"][u2_item["item_id"]]["status"])
        self.assertNotIn(s1_item["item_id"], partial["decisions"])
        self.assertEqual(1, len(E.read_e_review_state(runtime, "U2")["authorizations"]))
        self.assertEqual(0, len(E.read_e_review_state(runtime, "S1")["authorizations"]))

        # Repeating the exact request must not issue a second authorization.
        replay = self.submit(
            runtime,
            batch["batch_id"],
            {u2_item["item_id"]: "approve"},
            key="m21-u2-key",
        )
        self.assertEqual(partial["decisions"], replay["decisions"])
        self.assertEqual(1, len(E.read_e_review_state(runtime, "U2")["authorizations"]))
        self.assertEqual(
            "item_already_decided",
            _review_exception_reason(
                lambda: self.submit(
                    runtime,
                    batch["batch_id"],
                    {u2_item["item_id"]: "approve"},
                    key="m21-u2-key-fresh",
                )
            ),
        )

        # Remaining selection completes the batch.  Its original command key
        # replays without creating another authorization.
        original = E.submit_review_batch(
            runtime,
            key="m21-s1-key",
            batch_id=batch["batch_id"],
            selections={s1_item["item_id"]: "approve"},
            host_claims=self.claims(runtime, batch["batch_id"], {s1_item["item_id"]: "approve"}),
        )
        repeated = E.submit_review_batch(
            runtime,
            key="m21-s1-key",
            batch_id=batch["batch_id"],
            selections={s1_item["item_id"]: "approve"},
            host_claims=self.claims(runtime, batch["batch_id"], {s1_item["item_id"]: "approve"}),
        )
        self.assertEqual(sorted(original["decisions"]), sorted(repeated["decisions"]))
        self.assertEqual(2, len(E.read_e_review_state(runtime, "U2")["authorizations"] + E.read_e_review_state(runtime, "S1")["authorizations"]))
        self.assertEqual("approved", repeated["decisions"][s1_item["item_id"]]["status"])

        # Revoke S1's unconsumed permission: it cannot dispatch, U2 is untouched.
        s1_auth = E.read_e_review_state(runtime, "S1")["authorizations"][0]
        revoked = self.revoke_authorization(runtime, "S1", s1_auth["authorization_id"], key="m21-revoke-s1")
        self.assertTrue(revoked["revoked"])
        self.assertFalse(revoked["consumed_before_revocation"])
        self.assertFalse(revoked["requires_impact_reconciliation"])
        with self.assertRaises(E.EReviewError) as blocked:
            runtime.start_worker("m21-start-s1", "S1")
        self.assertEqual("e_authority_revoked", blocked.exception.reason)
        self.assertEqual([], [a for a in runtime.items("activity_attempts") if a.get("task_id") == "S1"])
        started = runtime.start_worker("m21-start-u2", "U2")
        self.assertEqual("started", started["status"])
        self.assertEqual(1, len([a for a in runtime.items("activity_attempts") if a.get("task_id") == "U2"]))

    def test_m21_batch_authentication_and_tamper_fail_closed(self) -> None:
        runtime = self.new_runtime(install_host=False)
        self.load(runtime, [{"id": "U2"}, {"id": "S1"}])
        self.enable(runtime)
        batch = self.freeze(runtime, ["U2", "S1"])
        items = batch["items"]
        selections = {item["item_id"]: "approve" for item in items}
        claims = self.claims(runtime, batch["batch_id"], selections)
        with self.assertRaises(E.EReviewError) as no_verifier:
            E.prepare_review_batch(
                runtime, key="no-verifier", batch_id=batch["batch_id"], selections=selections, host_claims=claims
            )
        self.assertEqual("host_verifier_unavailable", no_verifier.exception.reason)

        E.install_e_host_verifier(
            runtime, self.host_verifier, controlled_pilot=True
        )
        bad = copy.deepcopy(claims)
        bad[items[0]["item_id"]] = self.signed(
            E.make_e_batch_decision_claim(runtime, batch["batch_id"], items[0]["item_id"], "approve")
        )
        bad[items[0]["item_id"]]["item_digest"] = "0" * 64
        with self.assertRaises(E.EReviewError) as tampered:
            E.prepare_review_batch(
                runtime, key="tampered", batch_id=batch["batch_id"], selections=selections, host_claims=bad
            )
        self.assertEqual("authorization_claim_mismatch", tampered.exception.reason)
        self.assertEqual({}, E.get_review_batch(runtime, batch["batch_id"])["pending"])

        # A host-verified non-owner role is still rejected.
        def reviewer_only(claim):
            result = self.host_verifier(claim)
            if result.get("ok"):
                result["role"] = "reviewer"
            return result

        E.install_e_host_verifier(
            runtime, reviewer_only, controlled_pilot=True
        )
        with self.assertRaises(E.EReviewError) as role:
            E.prepare_review_batch(
                runtime, key="wrong-role", batch_id=batch["batch_id"], selections=selections, host_claims=claims
            )
        self.assertEqual("role_not_allowed", role.exception.reason)
        self.assertEqual({}, E.get_review_batch(runtime, batch["batch_id"])["pending"])
        self.assertEqual([], [r for r in runtime.items("runtime_meta") if r.get("kind") == E.E_OPENING_KIND])

    def test_batch_reject_is_audited_and_does_not_grant(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2"}, {"id": "S1"}])
        self.enable(runtime)
        batch = self.freeze(runtime, ["U2", "S1"])
        u2_item = self.item_for(batch, kind="opening", task_id="U2")
        s1_item = self.item_for(batch, kind="opening", task_id="S1")
        rejected = self.submit(runtime, batch["batch_id"], {u2_item["item_id"]: "reject"})
        self.assertEqual("rejected", rejected["decisions"][u2_item["item_id"]]["status"])
        self.assertEqual([], E.read_e_review_state(runtime, "U2")["authorizations"])
        still_frozen = E.get_review_batch(runtime, batch["batch_id"])
        self.assertNotIn(s1_item["item_id"], still_frozen["decisions"])
        approved = self.submit(runtime, batch["batch_id"], {s1_item["item_id"]: "approve"})
        self.assertEqual("approved", approved["decisions"][s1_item["item_id"]]["status"])
        self.assertEqual(1, len(E.read_e_review_state(runtime, "S1")["authorizations"]))

    def test_non_start_or_cross_task_scope_is_rejected(self):
        runtime = self.new_runtime()
        self.load(runtime, [{"id":"U2"}, {"id":"S1"}])
        self.enable(runtime)
        for scope in ({"operation":"read", "task_id":"U2"},
                      {"operation":"task_worker_start", "task_id":"S1"},
                      {"operation":"task_worker_start", "task_id":"U2", "limit":"unknown"}):
            with self.assertRaises(E.EReviewError) as err:
                self.approve_opening(runtime, "U2", scope=scope)
            self.assertEqual(err.exception.reason, "opening_scope_invalid")
        self.assertFalse(runtime.items("activity_attempts"))

    def test_copied_ledger_cannot_resume_or_consume_openings(self):
        runtime = self.new_runtime()
        self.load(runtime, [{"id":"U2"}, {"id":"S1"}])
        self.enable(runtime)
        self.approve_opening(runtime, "U2")
        batch = self.freeze(runtime, ["S1"], include_clauses=False, include_overall=False)
        bid = batch["batch_id"]
        choices = {item["item_id"]:"approve" for item in batch["items"]}
        E.prepare_review_batch(runtime, key="prepare-before-copy", batch_id=bid,
                               selections=choices, host_claims=self.claims(runtime, bid, choices))
        path = self.root/"copy.sqlite"
        runtime.store.backup(path)
        with LocalRuntime(path,self.workspace,clock=self.clock,trusted_verifier=DeterministicVerifier()) as clone:
            with self.assertRaises(E.EReviewError) as error:
                E.resume_review_batch(clone,bid)
            self.assertEqual(error.exception.reason, "ledger_identity_changed")
            task = clone.get("tasks","U2")
            auth, _ = E._select_start_authorization(clone.store, task, self.clock(), E._ledger_identity(clone,clone.store))
            self.assertIsNone(auth)
            self.assertFalse(clone.items("activity_attempts"))

    def test_opening_authorization_count_is_enforced_across_attempts(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2", "max_attempts": 4}])
        self.enable(runtime)
        self.approve_opening(runtime, "U2", max_starts=2)
        auth = self.only_authorization(runtime, "U2")
        self.assertEqual(2, auth["max_starts"])
        first = runtime.start_worker("count-start-1", "U2")
        after_first = self.only_authorization(runtime, "U2")
        self.assertEqual(1, after_first["used_starts"])
        self.assertEqual("partially_consumed", after_first["status"])
        runtime.timeout("count-timeout-1", first["attempt_id"])
        second = runtime.start_worker("count-start-2", "U2")
        after_second = self.only_authorization(runtime, "U2")
        self.assertEqual(2, after_second["used_starts"])
        self.assertEqual("consumed", after_second["status"])
        self.assertEqual(
            [first["attempt_id"], second["attempt_id"]],
            after_second["consumed_attempt_ids"],
        )
        runtime.timeout("count-timeout-2", second["attempt_id"])
        with self.assertRaises(E.EReviewError) as exhausted:
            runtime.start_worker("count-start-3", "U2")
        self.assertEqual("opening_authorization_exhausted", exhausted.exception.reason)
        workers = [
            row
            for row in runtime.items("activity_attempts")
            if row.get("task_id") == "U2" and row.get("kind") == "worker"
        ]
        self.assertEqual(2, len(workers))

    # ------------------------------------------------------------------
    # M22: clause-only approval is not task acceptance; report change; resume
    # ------------------------------------------------------------------
    def test_m22_clause_approval_does_not_upgrade_to_overall_acceptance(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2", "humans": 2}, {"id": "S1"}])
        self.enable(runtime)
        self.approve_opening(runtime, "U2")
        started = runtime.start_worker("u2-start", "U2")
        runtime.submit_candidate("u2-candidate", started["attempt_id"], self.artifact("U2"))
        runtime.start_verifier("u2-verify", "U2")
        batch = self.freeze(
            runtime, ["U2"], include_opening=False, include_clauses=True, include_overall=False
        )
        self.assertEqual(2, len(batch["items"]))
        self.submit(
            runtime,
            batch["batch_id"],
            {str(batch["items"][0]["item_id"]): "approve"},
        )
        state = E.read_e_review_state(runtime, "U2")
        self.assertEqual(1, sum(1 for row in state["clauses"] if row["current"]))
        self.assertIsNone(state["overall"])
        self.assertEqual("verifying", runtime.get("tasks", "U2")["status"])
        # Completing before the second clause is approved is refused, and no
        # verifier completion receipt is created by this rejected attempt.
        with self.assertRaises(E.EReviewError) as missing:
            runtime.complete("u2-complete-too-early", runtime.get("tasks", "U2")["verifier_attempt_id"], {})
        self.assertEqual("e_clause_not_approved", missing.exception.reason)
        self.assertEqual("verifying", runtime.get("tasks", "U2")["status"])
        self.assertEqual([], runtime.items("verifications"))

    def test_m22_batch_crash_resume_uses_item_receipts_after_reopen(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2"}, {"id": "S1"}])
        self.enable(runtime)
        for task_id in ("U2", "S1"):
            self.approve_opening(runtime, task_id)
            started = runtime.start_worker(f"{task_id}-start", task_id)
            runtime.submit_candidate(f"{task_id}-candidate", started["attempt_id"], self.artifact(task_id))
            runtime.start_verifier(f"{task_id}-verify", task_id)
        batch = self.freeze(
            runtime,
            ["U2", "S1"],
            include_opening=False,
            include_clauses=True,
            include_overall=False,
        )
        selections = {item["item_id"]: "approve" for item in batch["items"]}
        claims = self.claims(runtime, batch["batch_id"], selections)
        prepared = E.prepare_review_batch(
            runtime, key="m22-prepare", batch_id=batch["batch_id"], selections=selections, host_claims=claims
        )
        self.assertEqual(2, len(prepared["pending"]))
        # Crash the orchestrator after the first item commits, before the
        # second item transaction is attempted.
        pending_ids = E._pending_processing_order(runtime.store, prepared, list(prepared["pending"]))
        first_id = pending_ids[0]
        first_token = prepared["pending"][first_id]["round_token"]
        first_result = E._apply_pending_batch_item(runtime, batch["batch_id"], first_id, first_token)
        self.assertEqual("approved", first_result["outcome"]["status"])
        runtime = self.reopen(runtime)
        mid = E.get_review_batch(runtime, batch["batch_id"])
        self.assertEqual(1, mid["pending_count"])
        self.assertIn(first_id, mid["decisions"])
        self.assertEqual(first_token, mid["pending"][pending_ids[1]]["round_token"])
        # Replaying an already committed item key is a no-op (not a duplicate).
        cursor_before = runtime.store.cursor()
        replay = E._apply_pending_batch_item(runtime, batch["batch_id"], first_id, first_token)
        self.assertEqual("approved", replay["outcome"]["status"])
        self.assertEqual(cursor_before, runtime.store.cursor())
        resumed = E.resume_review_batch(runtime, batch["batch_id"])
        self.assertEqual(0, resumed["pending_count"])
        self.assertEqual(2, resumed["decision_count"])
        self.assertEqual("approved", resumed["decisions"][pending_ids[1]]["status"])
        cursor_after = runtime.store.cursor()
        self.assertEqual(0, E.resume_review_batch(runtime, batch["batch_id"])["pending_count"])
        self.assertEqual(cursor_after, runtime.store.cursor())
        # Reopen once more: the decisions and per-item receipts are durable.
        runtime = self.reopen(runtime)
        durable = E.get_review_batch(runtime, batch["batch_id"])
        self.assertEqual(2, durable["decision_count"])
        self.assertEqual(0, durable["pending_count"])
        keys = [event["command"]["key"] for event in runtime.store.events()]
        for item_id in pending_ids:
            command_key = f"e-batch-item:{batch['batch_id']}:{item_id}:{first_token}"
            self.assertEqual(1, keys.count(command_key) // 2)
            matching = [
                event
                for event in runtime.store.events()
                if event["command"]["key"] == command_key
            ]
            self.assertEqual(
                1, sum(event["type"] == "e.batch.decision_recorded" for event in matching)
            )
            self.assertEqual(1, sum(event["type"] == "e.clause.approved" for event in matching))

    def test_m22_report_change_requires_new_freeze_and_keeps_history(self) -> None:
        runtime = self.new_runtime()
        defs = [{"id": "U2"}, {"id": "S1"}]
        self.load(runtime, defs)
        self.enable(runtime)
        self.finish_verification(runtime, "U2")
        self.finish_verification(runtime, "S1")
        # Freeze an overall batch before S1's acceptance report changes.
        frozen = self.freeze(
            runtime,
            ["U2", "S1"],
            include_opening=False,
            include_clauses=False,
            include_overall=True,
        )
        s1_overall = self.item_for(frozen, kind="overall", task_id="S1")
        u2_overall = self.item_for(frozen, kind="overall", task_id="U2")
        self.load(
            runtime,
            defs,
            version=2,
            clause_text_suffixes={"S1": " (changed report clause)"},
        )
        s1_task_after = runtime.get("tasks", "S1")
        self.assertNotEqual(s1_overall["binding"]["spec_digest"], s1_task_after["spec_digest"])
        self.assertEqual("ready", s1_task_after["status"])
        self.assertEqual("completed", runtime.get("tasks", "U2")["status"])
        stale_batch = self.submit(
            runtime, frozen["batch_id"], {s1_overall["item_id"]: "approve"}
        )
        self.assertEqual("stale", stale_batch["decisions"][s1_overall["item_id"]]["status"])
        # The independent U2 item in the same frozen batch is still usable.
        still_valid = self.submit(
            runtime, frozen["batch_id"], {u2_overall["item_id"]: "approve"}
        )
        self.assertEqual("approved", still_valid["decisions"][u2_overall["item_id"]]["status"])
        self.assertTrue(E.read_e_review_state(runtime, "U2")["overall_effective"])
        # S1's old opening was revoked with a pending impact; reconcile that
        # evidence and review S1 anew under the changed clause.
        self.reclaim_impacts(runtime, "S1", "m22-s1-impact")
        self.finish_task(runtime, "S1")
        s1_state = E.read_e_review_state(runtime, "S1")
        self.assertTrue(s1_state["overall_effective"])
        s1_clause_approvals = [
            event
            for event in runtime.store.events()
            if event["type"] == "e.clause.approved"
            and event["subject"].get("task_id") == "S1"
        ]
        self.assertGreaterEqual(len(s1_clause_approvals), 2)
        # Withdrawal appends history and propagates; old approved events stay.
        claim = self.signed(
            E.make_e_action_claim(
                runtime,
                "withdraw_clause",
                task_id="S1",
                rule_id="term-1",
                reason="upstream evidence withdrawn",
            )
        )
        E.withdraw_clause_approval(
            runtime,
            key="m22-withdraw-s1-clause",
            task_id="S1",
            rule_id="term-1",
            host_claim=claim,
            reason="upstream evidence withdrawn",
        )
        state = E.read_e_review_state(runtime, "S1")
        self.assertEqual("invalidated", state["overall"]["status"])
        event_types = [event["type"] for event in runtime.store.events()]
        self.assertIn("e.overall.accepted", event_types)
        self.assertIn("e.clause.approved", event_types)
        self.assertIn("e.clause.withdrawn", event_types)

    # ------------------------------------------------------------------
    # M30: dependency order, same-batch downstream, same-tx propagation
    # ------------------------------------------------------------------
    def test_m30_unmet_dependency_cannot_pass(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2", "max_attempts": 10}, {"id": "S1", "depends_on": ["U2"]}])
        self.enable(runtime)
        # Complete U2's verifier report but withhold task-wide acceptance.
        started_u2 = self.finish_verification(runtime, "U2")
        self.assertEqual("completed", runtime.get("tasks", "U2")["status"])
        self.assertTrue(E.read_e_review_state(runtime, "U2")["overall"] is None)
        self.assertEqual("ready", runtime.get("tasks", "S1")["status"])
        batch = self.freeze(
            runtime,
            ["U2", "S1"],
            include_opening=True,
            include_clauses=False,
            include_overall=True,
        )
        s1_open = self.item_for(batch, kind="opening", task_id="S1")
        blocked = self.submit(runtime, batch["batch_id"], {s1_open["item_id"]: "approve"})
        self.assertEqual("blocked", blocked["decisions"][s1_open["item_id"]]["status"])
        self.assertEqual(
            "dependency_not_accepted", blocked["decisions"][s1_open["item_id"]]["reason"]
        )
        self.assertEqual([], E.read_e_review_state(runtime, "S1")["authorizations"])

    def test_m30_ten_stage_retries_need_new_authority(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2", "max_attempts": 10}])
        self.enable(runtime)
        self.approve_opening(runtime, "U2")
        started_u2 = runtime.start_worker("m30-start-u2", "U2")
        runtime.timeout("m30-timeout-u2", started_u2["attempt_id"])
        self.assertEqual("retry_wait", runtime.get("tasks", "U2")["status"])
        for index in range(10):
            with self.assertRaises(E.EReviewError) as denied:
                runtime.start_worker(f"m30-stage-{index}", "U2")
            self.assertEqual("opening_authorization_exhausted", denied.exception.reason)
        workers = [a for a in runtime.items("activity_attempts") if a.get("task_id") == "U2" and a.get("kind") == "worker"]
        self.assertEqual(1, len(workers))

    def test_m30_same_batch_processes_upstream_first_and_withdrawal_propagates(self) -> None:
        runtime = self.new_runtime()
        self.load(
            runtime,
            [
                {"id": "U2"},
                {"id": "S1", "depends_on": ["U2"]},
                {"id": "Z1"},
            ],
        )
        self.enable(runtime)
        self.finish_verification(runtime, "U2")
        self.finish_task(runtime, "Z1")
        # S1 is ready, U2 has verification but no E overall acceptance yet.
        batch = self.freeze(
            runtime,
            ["U2", "S1"],
            include_opening=True,
            include_clauses=False,
            include_overall=True,
        )
        u2_overall = self.item_for(batch, kind="overall", task_id="U2")
        s1_open = self.item_for(batch, kind="opening", task_id="S1")
        # Select the downstream item first in the request mapping.  Processing
        # follows task DAG order, so U2 overall is applied first.
        selections = {s1_open["item_id"]: "approve", u2_overall["item_id"]: "approve"}
        decided = self.submit(runtime, batch["batch_id"], selections)
        self.assertEqual("approved", decided["decisions"][u2_overall["item_id"]]["status"])
        self.assertEqual("approved", decided["decisions"][s1_open["item_id"]]["status"])
        self.assertTrue(E.read_e_review_state(runtime, "U2")["overall_effective"])
        self.assertEqual(1, len(E.read_e_review_state(runtime, "S1")["authorizations"]))
        # Overall acceptance is not an opening authority.
        self.assertEqual(1, len(E.read_e_review_state(runtime, "U2")["authorizations"]))

        # Finish S1 and accept it, then withdraw U2's overall acceptance.
        self.finish_task(runtime, "S1")
        self.assertTrue(E.read_e_review_state(runtime, "S1")["overall_effective"])
        claim = self.signed(
            E.make_e_action_claim(
                runtime,
                "withdraw_overall",
                task_id="U2",
                reason="upstream report withdrawn",
            )
        )
        before = runtime.store.cursor()
        withdrawal = E.withdraw_overall_acceptance(
            runtime,
            key="m30-withdraw-u2",
            task_id="U2",
            host_claim=claim,
            reason="upstream report withdrawn",
        )
        self.assertEqual(["S1", "U2"], withdrawal["affected_task_ids"])
        self.assertNotIn("Z1", withdrawal["affected_task_ids"])
        self.assertEqual("pending", runtime.get("tasks", "U2")["status"])
        self.assertEqual("blocked", runtime.get("tasks", "S1")["status"])
        self.assertEqual("completed", runtime.get("tasks", "Z1")["status"])
        self.assertEqual("invalidated", E.read_e_review_state(runtime, "S1")["overall"]["status"])
        self.assertTrue(E.read_e_review_state(runtime, "Z1")["overall_effective"])
        self.assertTrue(all(a["status"] == "revoked" for a in E.read_e_review_state(runtime, "S1")["authorizations"]))
        # The withdrawal and downstream invalidation share one command key and
        # therefore one SQLite transaction/cursor step.
        after_events = runtime.store.events()[before[0]:]
        self.assertTrue(after_events)
        self.assertEqual({"m30-withdraw-u2"}, {event["command"]["key"] for event in after_events})
        changed_tables = {
            change.get("table")
            for event in after_events
            for change in event["changes"]
        }
        self.assertIn("tasks", changed_tables)
        self.assertIn("verifications", changed_tables)
        self.assertIn("runtime_meta", changed_tables)

    # ------------------------------------------------------------------
    # Consumed revocation, report revalidation, reopen, B/C and UI guards
    # ------------------------------------------------------------------
    def test_consumed_revocation_closes_gates_and_requires_impact_reconciliation(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2"}])
        self.enable(runtime)
        self.approve_opening(runtime, "U2")
        started = runtime.start_worker("consumed-start", "U2")
        auth = self.only_authorization(runtime, "U2")
        self.assertEqual("consumed", auth["status"])
        self.assertEqual([started["attempt_id"]], auth["consumed_attempt_ids"])
        revoked = self.revoke_authorization(
            runtime, "U2", auth["authorization_id"], key="consumed-revoke"
        )
        self.assertTrue(revoked["consumed_before_revocation"])
        self.assertTrue(revoked["requires_impact_reconciliation"])
        self.assertEqual("pending", revoked["impact_status"])
        # Submission is a DART-controlled progress entry point and closes at
        # once; the host still has to stop any live OS process and reconcile.
        with self.assertRaises(E.EReviewError) as submit_denied:
            runtime.submit_candidate(
                "after-consumed-revoke", started["attempt_id"], self.artifact("U2")
            )
        self.assertEqual("e_authority_revoked_or_missing", submit_denied.exception.reason)
        runtime.timeout("after-consumed-revoke-timeout", started["attempt_id"])
        self.assertEqual("retry_wait", runtime.get("tasks", "U2")["status"])
        with self.assertRaises(E.EReviewError) as retry_denied:
            runtime.start_worker("after-consumed-revoke-start", "U2")
        self.assertEqual("revocation_impact_pending", retry_denied.exception.reason)
        # Even after reconciliation the old authorization is not reactivated;
        # a fresh, separately reviewed opening is required.
        self.reclaim_impacts(runtime, "U2", "consumed-impact")
        with self.assertRaises(E.EReviewError) as old_still_dead:
            runtime.start_worker("after-reconcile-no-new-open", "U2")
        self.assertEqual("e_authority_revoked", old_still_dead.exception.reason)
        fresh = self.approve_opening(runtime, "U2")
        self.assertEqual("approved", fresh["decisions"][fresh["items"][0]["item_id"]]["status"])
        restarted = runtime.start_worker("after-reconcile-fresh-open", "U2")
        self.assertEqual("started", restarted["status"])
        self.assertEqual(2, len(E.read_e_review_state(runtime, "U2")["authorizations"]))

    def test_consumed_revocation_blocks_old_effect_claim_and_sender(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2"}])
        self.enable(runtime)
        self.approve_opening(runtime, "U2")
        started = runtime.start_worker("old-effect-start", "U2")
        auth = self.only_authorization(runtime, "U2")
        effect = runtime.prepare_effect(
            "old-effect-prepare",
            started["attempt_id"],
            "e-simulated-old-effect",
            {"amount": 1},
        )
        effect_auth = runtime.authorize_effect(
            "old-effect-authorize",
            effect["id"],
            started["attempt_id"],
            dedupe_until=self.clock.value + 60,
            acceptance_deadline=self.clock.value + 50,
        )
        self.revoke_authorization(runtime, "U2", auth["authorization_id"], key="old-effect-revoke")
        sent: list[object] = []
        with self.assertRaises(E.EReviewError) as denied:
            runtime.dispatch_once(
                "old-effect-send",
                effect_auth["authorization_id"],
                lambda *_args, **_kwargs: sent.append("called"),
            )
        self.assertEqual("e_authority_revoked_or_missing", denied.exception.reason)
        self.assertEqual([], sent)

    def test_consumed_revocation_blocks_verifier_and_completion(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2"}])
        self.enable(runtime)
        self.approve_opening(runtime, "U2")
        started = runtime.start_worker("revoke-verify-start", "U2")
        runtime.submit_candidate(
            "revoke-verify-candidate", started["attempt_id"], self.artifact("U2")
        )
        verifier = runtime.start_verifier("revoke-verify-open", "U2")
        auth = self.only_authorization(runtime, "U2")
        self.revoke_authorization(
            runtime, "U2", auth["authorization_id"], key="revoke-before-completion"
        )
        with self.assertRaises(E.EReviewError) as denied:
            runtime.complete(
                "revoke-verify-complete",
                verifier["attempt_id"],
                {"simulated": True},
            )
        self.assertEqual("e_authority_revoked_or_missing", denied.exception.reason)
        self.assertEqual("verifying", runtime.get("tasks", "U2")["status"])
        self.assertEqual([], runtime.items("verifications"))

    def test_changed_artifact_report_revalidation_invalidates_e_atomically(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2"}])
        self.enable(runtime)
        self.finish_task(runtime, "U2")
        self.assertTrue(E.read_e_review_state(runtime, "U2")["overall_effective"])
        artifact_path = self.workspace / "out/U2.txt"
        original = artifact_path.read_bytes()
        artifact_path.write_bytes(b"changed report artifact")
        report = runtime.revalidate_evidence("e-report-change", task_id="U2")
        self.assertIn("U2", report["invalidated"])
        state = E.read_e_review_state(runtime, "U2")
        self.assertEqual("invalidated", state["overall"]["status"])
        self.assertTrue(any(not row["current"] for row in state["clauses"]))
        self.assertTrue(all(row["status"] == "revoked" for row in state["authorizations"]))
        command_events = [
            event for event in runtime.store.events() if event["command"]["key"] == "e-report-change"
        ]
        self.assertTrue(any(event["type"] == "acceptance.invalidated" for event in command_events))
        self.assertTrue(any(event["type"] == "e.review.invalidated" for event in command_events))
        # A fresh review is required under the changed report; the old
        # consumed authorization stays revoked after impact reconciliation.
        artifact_path.write_bytes(original)
        self.reclaim_impacts(runtime, "U2", "report-change-impact")
        self.finish_task(runtime, "U2")
        self.assertTrue(E.read_e_review_state(runtime, "U2")["overall_effective"])
        overall_events = [
            event for event in runtime.store.events() if event["type"] == "e.overall.accepted"
        ]
        self.assertGreaterEqual(len(overall_events), 2)

    def test_revalidate_e_review_detects_changed_report_binding(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2"}])
        self.enable(runtime)
        self.finish_task(runtime, "U2")
        task = runtime.get("tasks", "U2")
        verification = runtime.get("verifications", task["completion_verification_id"])

        def tamper_report(tx):
            changed = copy.deepcopy(verification)
            changed["issued_at"] = float(changed.get("issued_at", 0)) + 1
            return [
                {
                    "type": "test.report_tamper",
                    "subject": {"task_id": "U2"},
                    "data": {"changed": "report digest"},
                    "changes": [
                        {
                            "table": "verifications",
                            "id": changed["id"],
                            "value": changed,
                        }
                    ],
                }
            ], {"tampered": True}

        runtime.store.transact("e-report-tamper", {"op": "test_report_tamper"}, tamper_report)
        self.assertTrue(E.read_e_review_state(runtime, "U2")["overall_effective"] is False)
        result = E.revalidate_e_review(runtime, key="e-revalidate-stale-report", task_id="U2")
        self.assertEqual("revalidated", result["status"])
        self.assertIn("U2", result["invalidated"])
        state = E.read_e_review_state(runtime, "U2")
        self.assertEqual("invalidated", state["overall"]["status"])
        self.assertFalse(state["overall_effective"])
        self.assertEqual("pending", runtime.get("tasks", "U2")["status"])

    def test_e_provider_reattaches_after_reopen_but_only_for_enabled_ledger(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2"}])
        self.enable(runtime)
        self.approve_opening(runtime, "U2")
        started = runtime.start_worker("reopen-start", "U2")
        runtime.submit_candidate("reopen-candidate", started["attempt_id"], self.artifact("U2"))
        verifier = runtime.start_verifier("reopen-verify", "U2")
        self.approve_clauses(runtime, "U2")
        reopened = self.reopen(runtime)
        policy = reopened._get_trusted_policy()
        self.assertIsInstance(getattr(policy, "human_review_provider", None), E.EHumanReviewProvider)
        # Reopening closes the existing DART dispatch gate; release it through
        # the normal recorded recovery path before completing.
        recovery = reopened.recover("reopen-e-recovery")
        self.assertTrue(recovery["releasable"], recovery)
        reopened.release_dispatch(
            "reopen-e-release",
            recovery_key="reopen-e-recovery",
            authority="operator",
            evidence={
                "kind": "operator_release",
                "operator_id": "e-test-operator",
                "recovery_key": "reopen-e-recovery",
            },
        )
        completed = reopened.complete(
            "reopen-e-complete",
            verifier["attempt_id"],
            {"simulated": True},
        )
        self.assertEqual("completed", completed["status"])

        # A ledger with no E policy never gets E's review provider attached.
        legacy = self.new_runtime()
        self.load(legacy, [{"id": "LEGACY"}])
        legacy_policy = legacy._get_trusted_policy()
        self.assertIsNone(getattr(legacy_policy, "human_review_provider", None))

    def _bc_runtime(
        self, *, enable_c: bool = False, task_defs=None
    ) -> tuple[LocalRuntime, str]:
        runtime = self.new_runtime()
        writer_id = f"e-writer-{self._runtime_seq}"
        instance_id = f"e-ledger-{self._runtime_seq}"
        register_instance(
            runtime,
            project_id=PROJECT_ID,
            writer_id=writer_id,
            instance_id=instance_id,
            environment="isolated",
        )
        register_bridge(
            runtime,
            "dart-hook",
            role="required",
            available=True,
            adapter="e-review-test-fixture",
        )
        self.load(runtime, task_defs or [{"id": "U2", "max_attempts": 4}])
        self.enable(runtime)
        if enable_c:
            self._key_seq += 1
            C.enable_c_policy(
                runtime,
                key=f"e-c-enable-{self._key_seq}",
                task_id="U2",
                host_subject="owner-1",
                host_receipt=f"e-c-enable-receipt-{self._key_seq}",
            )
        return runtime, writer_id

    def test_b_start_and_ticket_consume_require_live_e_authority(self) -> None:
        runtime, writer_id = self._bc_runtime()
        kwargs = dict(
            key="e-b-missing-opening",
            task_id="U2",
            thread_id="e-thread-1",
            turn_id="e-turn-1",
            target_session_id="e-session-1",
            writer_id=writer_id,
            source="dsh",
            invocation={},
        )
        with self.assertRaises(E.EReviewError) as missing:
            start_controlled_worker(runtime, **kwargs)
        self.assertEqual("opening_authorization_missing", missing.exception.reason)
        self.assertEqual([], runtime.items("activity_attempts"))
        self._key_seq += 1
        self.approve_opening(runtime, "U2")
        started = start_controlled_worker(
            runtime,
            **{**kwargs, "key": "e-b-with-opening"},
        )
        self.assertEqual("started", started["status"])
        auth = self.only_authorization(runtime, "U2")
        self.assertEqual("consumed", auth["status"])
        self.revoke_authorization(runtime, "U2", auth["authorization_id"], key="e-b-revoke")
        with self.assertRaises(RegistrationBlocked) as blocked_ticket:
            consume_dispatch_ticket(
                runtime,
                started["ticket_id"],
                task_id="U2",
                attempt_id=started["attempt_id"],
                candidate_generation=started["candidate_generation"],
                binding_id=started["binding_id"],
                run_id=started["run_id"],
                writer_id=writer_id,
            )
        self.assertEqual("e_authority_blocked", blocked_ticket.exception.reason)
        self.assertEqual(
            "pending", runtime.get("runtime_meta", started["ticket_id"])["status"]
        )

    def test_c_start_consumes_e_opening_and_tool_gate_closes_on_revoke(self) -> None:
        runtime, writer_id = self._bc_runtime(enable_c=True)
        start_args = dict(
            task_id="U2",
            thread_id="e-c-thread",
            turn_id="e-c-turn",
            target_session_id="e-c-session",
            writer_id=writer_id,
            source="dsh",
            invocation={},
        )
        with self.assertRaises(E.EReviewError) as missing:
            C.start_c_round(runtime, key="e-c-missing-opening", **start_args)
        self.assertEqual("opening_authorization_missing", missing.exception.reason)
        c_task_after_refusal = runtime.get("runtime_meta", "c:task:U2")
        self.assertEqual(0, c_task_after_refusal["total_dispatches"])
        self.assertIsNone(c_task_after_refusal["current_round_id"])
        self._key_seq += 1
        self.approve_opening(runtime, "U2")
        started = C.start_c_round(runtime, key="e-c-with-opening", **start_args)
        self.assertEqual("started", started["status"])
        auth = self.only_authorization(runtime, "U2")
        self.assertEqual("consumed", auth["status"])
        gate = C.c_tool_gate(runtime, started["attempt_id"])
        self.assertTrue(gate["allowed"], gate)
        self.revoke_authorization(runtime, "U2", auth["authorization_id"], key="e-c-revoke")
        closed = C.c_tool_gate(runtime, started["attempt_id"])
        self.assertFalse(closed["allowed"])
        self.assertEqual("e_authority_revoked_or_missing", closed["reason"])

    def test_consumed_revocation_requires_trusted_evidence_for_all_attempts(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2", "max_attempts": 4}])
        self.enable(runtime)
        self.approve_opening(runtime, "U2", max_starts=2)
        first = runtime.start_worker("e-impact-start-1", "U2")
        runtime.timeout("e-impact-timeout-1", first["attempt_id"])
        second = runtime.start_worker("e-impact-start-2", "U2")
        auth = self.only_authorization(runtime, "U2")
        self.assertEqual(
            sorted([first["attempt_id"], second["attempt_id"]]),
            sorted(auth["consumed_attempt_ids"]),
        )
        self.revoke_authorization(
            runtime, "U2", auth["authorization_id"], key="e-impact-revoke"
        )
        runtime.timeout("e-impact-timeout-2", second["attempt_id"])
        auth = self.only_authorization(runtime, "U2")
        self.assertEqual("pending", auth["impact_status"])

        def attempt_reconcile(evidence, key):
            digest = E._digest(evidence)
            claim = self.signed(
                E.make_e_action_claim(
                    runtime,
                    "reconcile_revocation_impact",
                    task_id="U2",
                    authorization_id=auth["authorization_id"],
                    evidence_digest=digest,
                )
            )
            return E.reconcile_e_revocation_impact(
                runtime,
                key=key,
                authorization_id=auth["authorization_id"],
                host_claim=claim,
                evidence=evidence,
            )

        arbitrary = {
            "kind": "host_impact",
            "task_id": "U2",
            "authorization_id": auth["authorization_id"],
        }
        with self.assertRaises(E.EReviewError) as invalid:
            attempt_reconcile(arbitrary, "e-impact-arbitrary")
        self.assertEqual("impact_evidence_invalid", invalid.exception.reason)
        self.assertEqual(
            "pending", self.only_authorization(runtime, "U2")["impact_status"]
        )

        valid = self.impact_evidence(runtime, "U2", auth)
        self.assertEqual(2, len(valid["attempts"]))
        incomplete = copy.deepcopy(valid)
        incomplete["attempts"].pop()
        with self.assertRaises(E.EReviewError) as missing:
            attempt_reconcile(incomplete, "e-impact-incomplete")
        self.assertEqual("impact_attempts_incomplete", missing.exception.reason)
        wrong_ledger = copy.deepcopy(valid)
        wrong_ledger["ledger_id"] = "another-ledger"
        with self.assertRaises(E.EReviewError) as ledger:
            attempt_reconcile(wrong_ledger, "e-impact-wrong-ledger")
        self.assertEqual("impact_evidence_ledger_mismatch", ledger.exception.reason)
        unverified = copy.deepcopy(valid)
        unverified["attempts"][0]["stop_verified"] = False
        with self.assertRaises(E.EReviewError) as stop:
            attempt_reconcile(unverified, "e-impact-unverified-stop")
        self.assertEqual("impact_stop_not_verified", stop.exception.reason)
        self.assertEqual(
            "pending", self.only_authorization(runtime, "U2")["impact_status"]
        )

        E.install_e_impact_verifier(runtime, None)
        with self.assertRaises(E.EReviewError) as no_verifier:
            attempt_reconcile(valid, "e-impact-no-verifier")
        self.assertEqual("impact_verifier_unavailable", no_verifier.exception.reason)
        self.assertEqual(
            "pending", self.only_authorization(runtime, "U2")["impact_status"]
        )
        E.install_e_impact_verifier(
            runtime, self.impact_verifier, controlled_pilot=True
        )

        reconciled = attempt_reconcile(valid, "e-impact-valid")
        self.assertTrue(reconciled["reconciled"])
        self.assertEqual(
            sorted([first["attempt_id"], second["attempt_id"]]),
            reconciled["attempt_ids"],
        )
        final = self.only_authorization(runtime, "U2")
        self.assertEqual("reconciled", final["impact_status"])
        self.assertEqual(
            sorted([first["attempt_id"], second["attempt_id"]]),
            final["impact_stop_attempt_ids"],
        )
        self.assertEqual("revoked", final["status"])
        self.assertFalse(
            E.e_authority_gate(
                runtime, "U2", attempt_id=first["attempt_id"]
            )["allowed"]
        )

    def test_e_gates_reject_b_copy_and_reregistered_clone(self) -> None:
        runtime, writer_id = self._bc_runtime(
            task_defs=[{"id": "U2", "max_attempts": 4}, {"id": "S1"}]
        )
        self.approve_opening(runtime, "U2")
        started = start_controlled_worker(
            runtime,
            key="e-copy-start",
            task_id="U2",
            thread_id="e-copy-thread",
            turn_id="e-copy-turn",
            target_session_id="e-copy-session",
            writer_id=writer_id,
            source="dsh",
            invocation={},
        )
        self.assertEqual("started", started["status"])
        self.assertTrue(
            E.e_authority_gate(
                runtime, "U2", attempt_id=started["attempt_id"]
            )["allowed"]
        )
        batch = self.freeze(
            runtime,
            ["S1"],
            include_opening=True,
            include_clauses=False,
            include_overall=False,
        )
        batch_id = batch["batch_id"]
        selections = {item["item_id"]: "approve" for item in batch["items"]}
        E.prepare_review_batch(
            runtime,
            key="e-copy-prepare",
            batch_id=batch_id,
            selections=selections,
            host_claims=self.claims(runtime, batch_id, selections),
        )

        copy_path = self.root / "e-b-copy.sqlite3"
        runtime.store.backup(copy_path)
        copied = LocalRuntime(
            copy_path,
            self.workspace,
            clock=self.clock,
            trusted_verifier=DeterministicVerifier(),
        )
        self.runtimes.append(copied)
        copy_gate = E.e_authority_gate(
            copied, "U2", attempt_id=started["attempt_id"]
        )
        self.assertFalse(copy_gate["allowed"])
        self.assertEqual("e_ledger_identity_changed", copy_gate["reason"])
        copy_view = E.get_review_batch(copied, batch_id)
        self.assertFalse(copy_view["ledger_current"])
        self.assertTrue(
            all(
                "ledger_identity_changed" in item["stale_reasons"]
                for item in copy_view["items_view"]
            )
        )
        with self.assertRaises(E.EReviewError) as resume:
            E.resume_review_batch(copied, batch_id)
        self.assertEqual("ledger_identity_changed", resume.exception.reason)
        with self.assertRaises(E.EReviewError) as prepare:
            E.prepare_review_batch(
                copied,
                key="e-copy-prepare-clone",
                batch_id=batch_id,
                selections=selections,
                host_claims=self.claims(copied, batch_id, selections),
            )
        self.assertEqual("ledger_identity_changed", prepare.exception.reason)

        clone_path = self.root / "e-b-clone.sqlite3"
        runtime.store.backup(clone_path)
        clone = LocalRuntime(
            clone_path,
            self.workspace,
            clock=self.clock,
            trusted_verifier=DeterministicVerifier(),
            snapshot_restore=True,
        )
        self.runtimes.append(clone)
        clone_report = register_clone(
            clone,
            writer_id="e-clone-writer",
            project_id=PROJECT_ID,
            instance_id="e-clone-instance",
            environment="isolated-clone",
        )
        self.assertTrue(clone_report["created"])
        clone_gate = E.e_authority_gate(
            clone, "U2", attempt_id=started["attempt_id"]
        )
        self.assertFalse(clone_gate["allowed"])
        self.assertEqual("e_ledger_identity_changed", clone_gate["reason"])
        with self.assertRaises(E.EReviewError) as clone_resume:
            E.resume_review_batch(clone, batch_id)
        self.assertEqual("ledger_identity_changed", clone_resume.exception.reason)
        with self.assertRaises(E.EReviewError) as clone_enable:
            E.enable_e_review(
                clone, key="e-clone-enable", project_id=PROJECT_ID
            )
        self.assertEqual("already_enabled", clone_enable.exception.reason)

    def test_c_candidate_lock_is_denied_after_e_revocation(self) -> None:
        runtime, writer_id = self._bc_runtime(enable_c=True)
        self.approve_opening(runtime, "U2")
        started = self.start_c_round(runtime, writer_id, key="e-c-lock")
        attempt_id = started["attempt_id"]
        auth = self.only_authorization(runtime, "U2")
        self.revoke_authorization(
            runtime, "U2", auth["authorization_id"], key="e-c-lock-revoke"
        )
        with self.assertRaises(E.EReviewError) as denied:
            C.record_c_candidate(
                runtime,
                key="e-c-lock-after-revoke",
                attempt_id=attempt_id,
                artifacts=self.artifact("U2"),
            )
        self.assertEqual("e_authority_revoked_or_missing", denied.exception.reason)
        attempt = C.read_c_attempt(runtime, attempt_id)
        self.assertIsNone(attempt.get("locked_candidate"))
        self.assertFalse(attempt.get("tools_locked"))

    def test_c_stop_proof_records_stop_but_does_not_admit_after_e_revocation(self) -> None:
        runtime, writer_id = self._bc_runtime(enable_c=True)
        self.approve_opening(runtime, "U2")
        started = self.start_c_round(runtime, writer_id, key="e-c-stop")
        attempt_id = started["attempt_id"]
        locked = C.record_c_candidate(
            runtime,
            key="e-c-stop-candidate",
            attempt_id=attempt_id,
            artifacts=self.artifact("U2"),
        )
        self.assertTrue(locked["locked"])
        auth = self.only_authorization(runtime, "U2")
        self.revoke_authorization(
            runtime, "U2", auth["authorization_id"], key="e-c-stop-revoke"
        )
        stopped = C.record_c_stop_proof(
            runtime,
            key="e-c-stop-proof",
            attempt_id=attempt_id,
            proof=self.c_stop_proof(runtime, attempt_id),
        )
        self.assertTrue(stopped["accepted"])
        self.assertFalse(stopped["admitted"])
        self.assertEqual("waiting", stopped["outcome"])
        self.assertTrue(stopped["e_authority_blocked"])
        task = runtime.get("tasks", "U2")
        self.assertEqual("blocked", task["status"])
        self.assertEqual("e_authority_closed", task["blocked_reason"])
        state = C.read_c_state(runtime, "U2")
        self.assertEqual("waiting", state["round"]["status"])
        self.assertTrue(state["attempt"]["stop_verified"])
        candidate_id = state["round"]["last_candidate"]["candidate_id"]
        self.assertEqual(
            "locked", runtime.get("candidates", candidate_id)["status"]
        )
        self.assertEqual([], runtime.items("verifications"))
        self.assertFalse(
            E.e_authority_gate(runtime, "U2", attempt_id=attempt_id)["allowed"]
        )
        self.reclaim_impacts(runtime, "U2", "e-c-stop-impact")
        auth_after = self.only_authorization(runtime, "U2")
        self.assertEqual("reconciled", auth_after["impact_status"])
        self.assertEqual([attempt_id], auth_after["impact_stop_attempt_ids"])
        self.assertEqual("revoked", auth_after["status"])
        fresh = self.approve_opening(runtime, "U2")
        self.assertEqual(
            "approved", fresh["decisions"][fresh["items"][0]["item_id"]]["status"]
        )
        self.assertEqual(
            2, len(E.read_e_review_state(runtime, "U2")["authorizations"])
        )

    def test_c_expired_adoption_is_denied_after_e_revocation(self) -> None:
        runtime, writer_id = self._bc_runtime(enable_c=True)
        self.approve_opening(runtime, "U2")
        started = self.start_c_round(runtime, writer_id, key="e-c-adopt")
        attempt_id = started["attempt_id"]
        self.assertTrue(
            C.record_c_candidate(
                runtime,
                key="e-c-adopt-candidate",
                attempt_id=attempt_id,
                artifacts=self.artifact("U2"),
            )["locked"]
        )
        self.clock.advance(7200)
        self.mono.advance(7200)
        settled = C.settle_c_task(
            runtime, key="e-c-adopt-settle", task_id="U2"
        )
        self.assertEqual("expired", settled["outcome"])
        late = C.record_c_stop_proof(
            runtime,
            key="e-c-adopt-stop",
            attempt_id=attempt_id,
            proof=self.c_stop_proof(runtime, attempt_id),
        )
        self.assertTrue(late["accepted"])
        self.assertFalse(late["admitted"])
        C.choose_c_expiry_path(
            runtime,
            key="e-c-adopt-review",
            task_id="U2",
            path="review_existing",
        )
        grant = C.issue_c_owner_grant(
            runtime,
            key="e-c-adopt-grant",
            task_id="U2",
            action="adopt_evidence",
            host_claim=self.c_claim(runtime, nonce="e-c-adopt"),
            valid_until=self.clock.value + 600,
        )
        auth = self.only_authorization(runtime, "U2")
        self.revoke_authorization(
            runtime, "U2", auth["authorization_id"], key="e-c-adopt-revoke"
        )
        candidates_before = len(runtime.items("candidates"))
        attempts_before = len(runtime.items("activity_attempts"))
        with self.assertRaises(E.EReviewError) as denied:
            C.adopt_c_expired_evidence(
                runtime,
                key="e-c-adopt-after-revoke",
                task_id="U2",
                grant_id=grant["grant_id"],
            )
        self.assertEqual("e_authority_revoked_or_missing", denied.exception.reason)
        self.assertEqual(
            "issued", runtime.get("runtime_meta", grant["id"])["status"]
        )
        self.assertEqual(candidates_before, len(runtime.items("candidates")))
        self.assertEqual(attempts_before, len(runtime.items("activity_attempts")))
        self.assertEqual(
            "pending_review",
            C.read_c_state(runtime, "U2")["round"]["review_status"],
        )

    def test_e_host_injection_pilot_identity_validity_and_project_authorization(self) -> None:
        runtime = self.new_runtime(install_host=False)
        with self.assertRaises(E.EReviewError) as verifier_pilot:
            E.install_e_host_verifier(runtime, self.host_verifier)
        self.assertEqual(
            "host_injection_pilot_required", verifier_pilot.exception.reason
        )
        with self.assertRaises(E.EReviewError):
            E.install_e_host_signer(runtime, self.signed)
        with self.assertRaises(E.EReviewError):
            E.install_e_impact_verifier(runtime, self.impact_verifier)
        self.load(runtime, [{"id": "U2"}])
        self.enable(runtime)
        batch = self.freeze(runtime, ["U2"])
        item_id = str(batch["items"][0]["item_id"])
        selections = {item_id: "approve"}
        claims = self.claims(runtime, batch["batch_id"], selections)

        def prepare_reason(verifier, key):
            E.install_e_host_verifier(
                runtime, verifier, controlled_pilot=True
            )
            reason = _review_exception_reason(
                lambda: E.prepare_review_batch(
                    runtime,
                    key=key,
                    batch_id=batch["batch_id"],
                    selections=selections,
                    host_claims=claims,
                )
            )
            self.assertEqual(
                {}, E.get_review_batch(runtime, batch["batch_id"])["pending"]
            )
            return reason

        def no_expiry(claim):
            result = self.host_verifier(claim)
            if result.get("ok"):
                result.pop("expires_at", None)
                result.pop("valid_until", None)
            return result

        self.assertEqual(
            "identity_validity_missing",
            prepare_reason(no_expiry, "e-id-no-expiry"),
        )

        def expired(claim):
            result = self.host_verifier(claim)
            if result.get("ok"):
                result["expires_at"] = self.clock.value - 1
            return result

        self.assertEqual(
            "identity_expired", prepare_reason(expired, "e-id-expired")
        )

        def not_yet_valid(claim):
            result = self.host_verifier(claim)
            if result.get("ok"):
                result["not_before"] = self.clock.value + 100
            return result

        self.assertEqual(
            "identity_not_yet_valid",
            prepare_reason(not_yet_valid, "e-id-future"),
        )

        def wrong_project(claim):
            result = self.host_verifier(claim)
            if result.get("ok"):
                result.pop("project_id", None)
                result.pop("project_ids", None)
                result["authorized_projects"] = ["another-project"]
            return result

        self.assertEqual(
            "project_not_authorized",
            prepare_reason(wrong_project, "e-id-wrong-project"),
        )

        E.install_e_host_verifier(
            runtime, self.host_verifier, controlled_pilot=True
        )
        valid = E.submit_review_batch(
            runtime,
            key="e-id-valid",
            batch_id=batch["batch_id"],
            selections=selections,
            host_claims=claims,
        )
        self.assertEqual("approved", valid["decisions"][item_id]["status"])

        with self.assertRaises(SystemExit):
            UI._load_callable("os:system")
        db_path = runtime._e_test_db_path
        error_output = io.StringIO()
        with contextlib.redirect_stderr(error_output):
            code = UI._cli(
                [
                    "run",
                    "--db",
                    str(db_path),
                    "--batch-id",
                    batch["batch_id"],
                ]
            )
        self.assertEqual(2, code)
        self.assertIn("CLI imports are disabled", error_output.getvalue())
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                UI._cli(
                    [
                        "run",
                        "--db",
                        str(db_path),
                        "--batch-id",
                        batch["batch_id"],
                        "--host-verifier",
                        "os:system",
                        "--host-signer",
                        "os:system",
                    ]
                )

    def test_m30_c_deadline_same_attempt_ten_stage_tools_need_new_authority(self) -> None:
        runtime, writer_id = self._bc_runtime(enable_c=True)
        self.approve_opening(runtime, "U2")
        started = self.start_c_round(runtime, writer_id, key="m30-c")
        attempt_id = started["attempt_id"]
        before_attempts = len(runtime.items("activity_attempts"))
        before_auths = copy.deepcopy(
            E.read_e_review_state(runtime, "U2")["authorizations"]
        )
        before_state = C.read_c_state(runtime, "U2")
        self.assertEqual(1, before_state["task_state"]["total_dispatches"])
        self.clock.advance(7200)
        self.mono.advance(7200)
        for index in range(10):
            gate = C.c_tool_gate(runtime, attempt_id)
            self.assertFalse(gate["allowed"], (index, gate))
            self.assertEqual("deadline", gate["reason"])
            with self.assertRaises(C.CPolicyError) as denied:
                C.assert_c_tool_allowed(runtime, attempt_id)
            self.assertEqual("c_tool_denied", denied.exception.reason)
        self.assertEqual(before_attempts, len(runtime.items("activity_attempts")))
        self.assertEqual(
            before_auths,
            E.read_e_review_state(runtime, "U2")["authorizations"],
        )

        settled = C.settle_c_task(
            runtime, key="m30-c-settle", task_id="U2"
        )
        self.assertEqual("expired", settled["outcome"])
        after_state = C.read_c_state(runtime, "U2")
        self.assertEqual("expired", after_state["round"]["status"])
        self.assertEqual(0, after_state["remaining_ms"])
        self.assertEqual(
            before_state["task_state"]["total_dispatches"],
            after_state["task_state"]["total_dispatches"],
        )
        auth = self.only_authorization(runtime, "U2")
        self.assertEqual(1, auth["used_starts"])
        self.assertEqual([attempt_id], auth["consumed_attempt_ids"])
        self.assertEqual(1, len(E.read_e_review_state(runtime, "U2")["authorizations"]))
        self.assertEqual(before_attempts, len(runtime.items("activity_attempts")))
        late_gate = C.c_tool_gate(runtime, attempt_id)
        self.assertFalse(late_gate["allowed"])
        self.assertEqual("round_expired", late_gate["reason"])

    def test_terminal_ui_numbered_multiselect_and_pending_resume(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2"}, {"id": "S1"}])
        self.enable(runtime)
        batch = self.freeze(runtime, ["U2", "S1"])
        self.assertEqual(
            {"1": "approve", "2": "approve"},
            UI.parse_review_selection("1,2=approve"),
        )
        # A later number overrides the group interpretation only by duplicate
        # rejection, not by silently changing a previous item decision.
        with self.assertRaises(E.EReviewError):
            UI.parse_review_selection("1=approve 1=reject")
        answers = iter(["1=approve", "q"])
        output: list[str] = []
        final = UI.run_e_review_terminal(
            runtime,
            batch["batch_id"],
            host_authorize=self.signed,
            input_fn=lambda _prompt: next(answers),
            output_fn=output.append,
        )
        self.assertEqual("approved", final["decisions"]["1"]["status"])
        self.assertNotIn("2", final["decisions"])
        self.assertTrue(any("[ 1] opening" in line and "U2" in line for line in output))
        self.assertTrue(any("[ 2] opening" in line and "S1" in line for line in output))

        # Prepare item 2 and leave it pending to simulate a crash between
        # prepare and resume; opening the UI resumes it without a new decision.
        pending_selection = {"2": "approve"}
        E.prepare_review_batch(
            runtime,
            key="ui-pending-prepare",
            batch_id=batch["batch_id"],
            selections=pending_selection,
            host_claims=self.claims(runtime, batch["batch_id"], pending_selection),
        )
        resumed_final = UI.run_e_review_terminal(
            runtime,
            batch["batch_id"],
            host_authorize=self.signed,
            input_fn=lambda _prompt: "q",
            output_fn=lambda _line: None,
        )
        self.assertEqual("approved", resumed_final["decisions"]["2"]["status"])
        self.assertEqual(0, resumed_final["pending_count"])

    def test_terminal_cli_freezes_and_shows_without_opening_local_runtime(self) -> None:
        runtime = self.new_runtime()
        self.load(runtime, [{"id": "U2"}])
        self.enable(runtime)
        db_path = runtime._e_test_db_path
        runtime.close()
        freeze_out = io.StringIO()
        with contextlib.redirect_stdout(freeze_out):
            code = UI._cli(
                [
                    "freeze",
                    "--db",
                    str(db_path),
                    "--project-id",
                    PROJECT_ID,
                    "--batch-id",
                    "cli-batch-1",
                ]
            )
        self.assertEqual(0, code)
        self.assertIn("BATCH_ID=cli-batch-1", freeze_out.getvalue())
        show_out = io.StringIO()
        with contextlib.redirect_stdout(show_out):
            code = UI._cli(["show", "--db", str(db_path), "--batch-id", "cli-batch-1"])
        self.assertEqual(0, code)
        self.assertIn("[ 1] opening", show_out.getvalue())
        self.assertIn("U2", show_out.getvalue())


def _review_exception_reason(action) -> str | None:
    try:
        action()
    except E.EReviewError as exc:
        return exc.reason
    return None


if __name__ == "__main__":
    unittest.main()
