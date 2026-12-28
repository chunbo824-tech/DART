"""Isolated tests for the explicit E forward migration API.

Every ledger in this module is a temporary synthetic SQLite database under a
TemporaryDirectory.  The tests never open a real/user ledger, a configuration
file, a network socket, a quota endpoint or a child process.
"""

from __future__ import annotations

import copy
import hashlib
import tempfile
import unittest
from pathlib import Path

from dart_core import b_pilot as B
from dart_core import e_migration as M
from dart_core import e_review as E
from dart_core.runtime import LocalRuntime
from dart_core.store import ALLOWED_TABLES
from dart_core.verifier import DeterministicVerifier

PROJECT_ID = "e-migration-tests"
OLD_APPROVAL = {
    "term-1": {
        "approved": True,
        "approver": "old-owner",
        "evidence_id": "old-approval-1",
    }
}


class FakeClock:
    def __init__(self, value: float = 20_000.0) -> None:
        self.value = float(value)

    def __call__(self) -> float:
        return self.value


class FakeVerifier:
    """Process-local verifier used for the post-migration new work only."""

    rule_set_version = "1"
    verifier_version = "1"

    def verify(self, task, candidate, evidence, attempt, origin_attempt, artifacts=None):
        return bool(
            evidence.get("verifier_ok") is True
            and artifacts
            and attempt.get("kind") == "verifier"
            and origin_attempt is not None
            and origin_attempt.get("kind") == "worker"
        )


class EMigrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name).resolve()
        self.clock = FakeClock()
        self.runtimes: list[LocalRuntime] = []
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
    def _next_key(self, label: str) -> str:
        self._key_seq += 1
        return f"{label}-{self._key_seq}"

    def _plan(self, version: int = 1) -> dict:
        defs = [("done", []), ("next", ["done"]), ("paused", [])]
        tasks = []
        for task_id, deps in defs:
            tasks.append(
                {
                    "id": task_id,
                    "title": f"Task {task_id}",
                    "type": "script",
                    "worker": "fake-worker",
                    "depends_on": list(deps),
                    "inputs": [],
                    "outputs": [f"out/{task_id}.txt"],
                    "acceptance": [
                        {
                            "id": "term-1",
                            "type": "human_review",
                            "description": f"Owner accepts term 1 for {task_id}",
                        }
                    ],
                    "timeout_seconds": 1800,
                    "max_attempts": 3,
                }
            )
        return {
            "schema_version": "1.0.0",
            "project_id": PROJECT_ID,
            "plan_version": version,
            "project": {
                "name": "E forward migration isolated tests",
                "goal": "Exercise the history-preserving cutover on a temporary SQLite copy only.",
                "constraints": ["Synthetic data only; no real ledger, network or host access."],
            },
            "tasks": tasks,
        }

    def host_verifier(self, claim):
        if claim.get("proof") != "host-ok":
            return {"ok": False}
        now = self.clock.value
        result = {
            "ok": True,
            "subject": "owner-1",
            "role": "project_owner",
            "issuer": "migration-test-host",
            "receipt_id": "host-receipt-" + str(claim.get("nonce", "1")),
            "verified_at": now,
            "issued_at": now - 1,
            "not_before": now - 1,
            "expires_at": now + 3600,
        }
        for field in (
            "kind",
            "action",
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
            "reason",
            "evidence_digest",
        ):
            if field in claim:
                result[field] = claim[field]
        if isinstance(claim.get("project_id"), str):
            result["project_ids"] = [claim["project_id"]]
        return result

    def _install_host(self, runtime: LocalRuntime) -> None:
        E.install_e_host_verifier(runtime, self.host_verifier, controlled_pilot=True)

    def _sign(self, claim: dict) -> dict:
        signed = copy.deepcopy(dict(claim))
        signed["nonce"] = str(len(signed.get("item_id", "x")))
        signed["proof"] = "host-ok"
        return signed

    def _approve(self, runtime: LocalRuntime, batch: dict, decisions=None) -> dict:
        selections = (
            dict(decisions)
            if decisions is not None
            else {str(item["item_id"]): "approve" for item in batch["items"]}
        )
        claims = {
            item_id: self._sign(
                E.make_e_batch_decision_claim(runtime, batch["batch_id"], item_id, decision)
            )
            for item_id, decision in selections.items()
        }
        return E.submit_review_batch(
            runtime,
            key=self._next_key("submit"),
            batch_id=batch["batch_id"],
            selections=selections,
            host_claims=claims,
        )

    def _artifact(self, workspace: Path, task_id: str) -> list[dict]:
        relative = f"out/{task_id}.txt"
        path = workspace / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        data = f"synthetic artifact for {task_id}".encode("utf-8")
        path.write_bytes(data)
        return [{"path": relative, "sha256": hashlib.sha256(data).hexdigest()}]

    def _freeze(self, runtime: LocalRuntime, task_id: str, **kwargs) -> dict:
        kwargs.setdefault("include_clauses", False)
        kwargs.setdefault("include_overall", False)
        return E.freeze_review_batch(
            runtime,
            key=self._next_key("freeze"),
            project_id=PROJECT_ID,
            task_ids=[task_id],
            **kwargs,
        )

    def _prepare_clone(self) -> dict:
        """Seed a synthetic history, copy it with b_pilot and stop the copy."""

        source_db = self.root / "source.sqlite3"
        source_ws = self.root / "source-workspace"
        source_ws.mkdir()
        source = LocalRuntime(
            source_db,
            source_ws,
            clock=self.clock,
            trusted_verifier=DeterministicVerifier(approvals=copy.deepcopy(OLD_APPROVAL)),
        )
        self.runtimes.append(source)
        B.register_instance(
            source,
            project_id=PROJECT_ID,
            writer_id="source-writer",
            instance_id="source-instance",
            environment="isolated",
        )
        source.load_plan("load-v1", self._plan())
        started = source.start_worker("old-start", "done")
        old_attempt_id = started["attempt_id"]
        source.submit_candidate(
            "old-submit",
            old_attempt_id,
            self._artifact(source_ws, "done"),
        )
        verifier = source.start_verifier("old-verify", "done")
        completed = source.complete(
            "old-complete", verifier["attempt_id"], {"old": True}
        )
        self.assertEqual("completed", completed["task_status"])
        source.pause("pause-paused", "paused", source="operator")
        source.recover("stop-source")
        B.release_writer(source, "source-writer")
        source_cursor = source.store.cursor()

        clone_db = self.root / "clone.sqlite3"
        clone_ws = self.root / "clone-workspace"
        clone, copy_report = B.migrate_ledger_copy(
            source,
            clone_db,
            clone_ws,
            recovery_key="copy-for-e",
            operator_id="operator-1",
            writer_id="clone-writer",
            instance_id="clone-instance",
            environment="isolated-clone",
            snapshot_credential="migration-test-copy",
        )
        clone.close()
        source.close()
        source_hash = hashlib.sha256(source_db.read_bytes()).hexdigest()

        clone = LocalRuntime(
            clone_db,
            clone_ws,
            clock=self.clock,
            trusted_verifier=FakeVerifier(),
        )
        self.runtimes.append(clone)
        self._install_host(clone)
        evidence = {
            "kind": "external_reconciliation",
            "adapter": "b.migration.copy",
            "credential": "migration-test-copy",
            "cursor": list(copy_report["snapshot_cursor"]),
        }
        recovered = clone.recover(
            "stop-before-e-migration", snapshot_evidence=evidence
        )
        self.assertTrue(recovered["releasable"], recovered)
        B.release_writer(clone, "clone-writer")
        cursor = clone.store.cursor()
        return {
            "clone": clone,
            "clone_db": clone_db,
            "clone_workspace": clone_ws,
            "source_db": source_db,
            "source_cursor": source_cursor,
            "source_hash": source_hash,
            "evidence": evidence,
            "copy_report": copy_report,
            "cursor": cursor,
            "confirmation": M.migration_confirmation(
                "clone-instance", PROJECT_ID, cursor
            ),
            "old_attempt_id": old_attempt_id,
            "pre_tables": {
                table: clone.items(table)
                for table in ALLOWED_TABLES
                if table != "runtime_meta"
            },
            "pre_meta": {
                row["id"]: row for row in clone.items("runtime_meta")
            },
            "pre_history_digest": M.e_migration_history_digest(clone),
        }

    def _migrate(self, fx: dict, *, key: str = "migrate-1", **overrides) -> dict:
        args = {
            "key": key,
            "project_id": PROJECT_ID,
            "instance_id": "clone-instance",
            "expected_cursor": fx["cursor"],
            "operator_id": "operator-1",
            "confirmation": fx["confirmation"],
        }
        args.update(overrides)
        return M.migrate_enable_e_review(fx["clone"], **args)

    def _open_gate(self, runtime: LocalRuntime, *, key: str) -> None:
        recovered = runtime.recover(key, snapshot_evidence=copy.deepcopy(self._evidence))
        self.assertTrue(recovered["releasable"], recovered)
        released = runtime.release_dispatch(
            key,
            recovery_key=key,
            authority="operator",
            evidence={
                "kind": "operator_release",
                "operator_id": "operator-1",
                "recovery_key": key,
            },
        )
        self.assertEqual("open", released["status"])

    def _inject_unresolved_effect(self, runtime: LocalRuntime) -> None:
        def decide(tx):
            row = {
                "id": "eff_pending_test",
                "task_id": "paused",
                "status": "authorized",
                "outcome": None,
            }
            return (
                [
                    {
                        "type": "test.pending_effect",
                        "subject": {"effect_id": "eff_pending_test"},
                        "data": {},
                        "changes": [
                            {"table": "effects", "id": "eff_pending_test", "value": row}
                        ],
                    }
                ],
                {"injected": True},
            )

        runtime.store.transact("test-inject-pending-effect", {"op": "test"}, decide)

    # ------------------------------------------------------------------
    # Success, replay, history preservation
    # ------------------------------------------------------------------
    def test_success_replay_and_history_preserved(self) -> None:
        fx = self._prepare_clone()
        clone = fx["clone"]
        cursor = fx["cursor"]
        before_enable = clone.store.cursor()

        # The ordinary API is not relaxed: real worker history still refuses it
        # and the failed attempt leaves no row, event or receipt.
        with self.assertRaises(E.EReviewError) as denied:
            E.enable_e_review(
                clone, key="ordinary-enable", project_id=PROJECT_ID
            )
        self.assertEqual("task_has_history", denied.exception.reason)
        self.assertEqual(before_enable, clone.store.cursor())
        self.assertIsNone(
            clone.get("runtime_meta", "e:policy:" + PROJECT_ID)
        )
        self.assertFalse(E.e_review_enabled(clone, PROJECT_ID))

        preflight = M.inspect_e_migration(
            clone,
            project_id=PROJECT_ID,
            instance_id="clone-instance",
            expected_cursor=cursor,
        )
        self.assertTrue(preflight["eligible"], preflight["blockers"])
        self.assertFalse(preflight["already_migrated"])
        self.assertEqual(fx["confirmation"], preflight["confirmation"])

        result = self._migrate(fx)
        self.assertTrue(result["migrated"])
        self.assertEqual(list(cursor), result["cutover_cursor"])
        self.assertEqual(list(cursor), result["expected_cursor"])
        self.assertFalse(result["old_authorizations_inherited"])
        self.assertTrue(result["new_work_only"])

        boundary = M.read_e_migration(clone, PROJECT_ID)
        self.assertIsNotNone(boundary)
        self.assertEqual(M.E_MIGRATION_KIND, boundary["kind"])
        self.assertEqual("cutover_completed", boundary["status"])
        self.assertEqual(list(cursor), boundary["cutover_cursor"])
        self.assertEqual(cursor[0], boundary["cutover_seq"])
        self.assertEqual(cursor[1], boundary["cutover_digest"])
        self.assertEqual("operator-1", boundary["operator_id"])
        self.assertEqual(fx["confirmation"], boundary["confirmation"])
        self.assertEqual("clone-instance", boundary["instance_id"])
        self.assertEqual("source-instance", boundary["source_instance_id"])
        self.assertEqual(fx["pre_history_digest"], boundary["history_digest"])
        self.assertFalse(boundary["old_authorizations_inherited"])
        self.assertTrue(boundary["new_authorizations_require_e_review"])
        self.assertEqual(
            fx["pre_tables"]["tasks"], clone.items("tasks"), "task history changed"
        )

        policy = clone.get("runtime_meta", boundary["policy_id"])
        self.assertEqual(E.E_POLICY_KIND, policy["kind"])
        self.assertEqual("enabled", policy["status"])
        self.assertEqual("migrate-1", policy["enabled_by_key"])
        self.assertEqual(boundary["migration_id"], policy["migration_id"])
        self.assertEqual(list(cursor), policy["cutover_cursor"])
        self.assertEqual(
            E._ledger_identity(clone, clone.store), policy["ledger_id"]
        )
        self.assertTrue(E.e_review_enabled(clone, PROJECT_ID))

        events = clone.store.events()
        after_migration_cursor = clone.store.cursor()
        cutover_events = [
            event for event in events if event["seq"] > cursor[0]
        ]
        self.assertEqual(
            ["e.migration.cutover_recorded", "e.policy.enabled"],
            [event["type"] for event in cutover_events],
        )
        self.assertEqual(
            [cursor[0] + 1, cursor[0] + 2],
            [event["seq"] for event in cutover_events],
        )
        self.assertTrue(
            all(event["idempotency_key"] == "migrate-1" for event in cutover_events)
        )
        self.assertTrue(
            all(event["source"] == "e-review" for event in cutover_events)
        )

        # Historical projections (including the old passed verification and
        # the operator pause) are byte-for-byte equal; existing runtime_meta
        # rows are untouched and only the boundary and policy rows were added.
        self.assertEqual(fx["pre_history_digest"], M.e_migration_history_digest(clone))
        for table, rows in fx["pre_tables"].items():
            self.assertEqual(rows, clone.items(table), f"{table} was rewritten")
        after_meta = {row["id"]: row for row in clone.items("runtime_meta")}
        for row_id, row in fx["pre_meta"].items():
            self.assertEqual(row, after_meta[row_id], f"runtime_meta {row_id} changed")
        self.assertEqual(
            set(after_meta) - set(fx["pre_meta"]),
            {boundary["id"], boundary["policy_id"]},
        )
        paused = clone.get("tasks", "paused")
        self.assertTrue(paused["pause_requested"])
        self.assertEqual("operator", paused["pause_source"])
        done = clone.get("tasks", "done")
        self.assertEqual("completed", done["status"])
        old_verification = clone.get("verifications", done["completion_verification_id"])
        self.assertEqual("passed", old_verification["verdict"])
        self.assertTrue(old_verification["current"])

        # No E authorization is inherited from the pre-cutover era.
        state = E.read_e_review_state(clone, "done")
        self.assertEqual([], state["authorizations"])
        self.assertIsNone(state["overall"])
        self.assertEqual("unseen", state["clauses"][0]["status"])
        self.assertFalse(state["clauses"][0]["current"])
        old_gate = E.e_authority_gate(
            clone, "done", attempt_id=fx["old_attempt_id"]
        )
        self.assertFalse(old_gate["allowed"])
        self.assertEqual("e_authority_revoked_or_missing", old_gate["reason"])

        # Same-key replay returns the identical receipt and writes nothing.
        replay = self._migrate(fx)
        self.assertEqual(result, replay)
        self.assertEqual(events, clone.store.events())
        self.assertEqual(after_migration_cursor, clone.store.cursor())

        # A new key cannot repeat the cutover.
        with self.assertRaises(M.EMigrationError) as again:
            self._migrate(fx, key="migrate-2")
        self.assertEqual("already_migrated", again.exception.reason)
        self.assertEqual(events, clone.store.events())

        # Nor can the ordinary enable API be used after the migration.
        with self.assertRaises(E.EReviewError) as enabled:
            E.enable_e_review(clone, key="ordinary-enable-2", project_id=PROJECT_ID)
        self.assertEqual("already_enabled", enabled.exception.reason)

        after_preflight = M.inspect_e_migration(
            clone,
            project_id=PROJECT_ID,
            instance_id="clone-instance",
            expected_cursor=cursor,
        )
        self.assertFalse(after_preflight["eligible"])
        self.assertEqual("already_migrated", after_preflight["blockers"][0]["reason"])

        # The source copy was never modified by the clone-side migration.
        self.assertEqual(fx["source_hash"], hashlib.sha256(fx["source_db"].read_bytes()).hexdigest())

    # ------------------------------------------------------------------
    # Refusals
    # ------------------------------------------------------------------
    def test_refuses_unbound_wrong_cursor_and_bad_confirmation(self) -> None:
        fx = self._prepare_clone()
        clone = fx["clone"]

        with self.assertRaises(M.EMigrationError) as denied:
            self._migrate(
                fx,
                instance_id="another-instance",
                confirmation=M.migration_confirmation(
                    "another-instance", PROJECT_ID, fx["cursor"]
                ),
            )
        self.assertEqual("instance_mismatch", denied.exception.reason)

        with self.assertRaises(M.EMigrationError) as denied:
            self._migrate(
                fx,
                project_id="another-project",
                confirmation=M.migration_confirmation(
                    "clone-instance", "another-project", fx["cursor"]
                ),
            )
        self.assertEqual("project_mismatch", denied.exception.reason)

        wrong_cursor = [fx["cursor"][0], "0" * 64]
        with self.assertRaises(M.EMigrationError) as denied:
            self._migrate(
                fx,
                expected_cursor=wrong_cursor,
                confirmation=M.migration_confirmation(
                    "clone-instance", PROJECT_ID, wrong_cursor
                ),
            )
        self.assertEqual("cursor_mismatch", denied.exception.reason)

        with self.assertRaises(M.EMigrationError) as denied:
            self._migrate(fx, confirmation="yes")
        self.assertEqual("confirmation_mismatch", denied.exception.reason)

        with self.assertRaises(M.EMigrationError) as denied:
            self._migrate(fx, operator_id="   ")
        self.assertEqual("operator_id_missing", denied.exception.reason)

        with self.assertRaises(M.EMigrationError) as denied:
            self._migrate(fx, expected_cursor=[fx["cursor"][0], "not-a-digest"])
        self.assertEqual("expected_cursor_invalid", denied.exception.reason)

        # Every refusal above rolled back: still stopped and not migrated.
        self.assertIsNone(M.read_e_migration(clone, PROJECT_ID))
        self.assertIsNone(clone.get("runtime_meta", "e:policy:" + PROJECT_ID))
        self.assertEqual(fx["cursor"], clone.store.cursor())

    def test_refuses_open_gate_active_writer_and_recovery_gap(self) -> None:
        # A freshly reopened copy has a closed gate but no completed recovery.
        fx = self._prepare_clone()
        clone = fx["clone"]
        # Force the pre-recovery state through a new open: reopening closes the
        # gate and clears recovery_complete.
        clone.close()
        clone2 = LocalRuntime(
            clone.db_path,
            clone.workspace,
            clock=self.clock,
            trusted_verifier=FakeVerifier(),
        )
        self.runtimes.append(clone2)
        self._install_host(clone2)
        cursor = clone2.store.cursor()
        with self.assertRaises(M.EMigrationError) as denied:
            M.migrate_enable_e_review(
                clone2,
                key="migrate-recovery-gap",
                project_id=PROJECT_ID,
                instance_id="clone-instance",
                expected_cursor=cursor,
                operator_id="operator-1",
                confirmation=M.migration_confirmation(
                    "clone-instance", PROJECT_ID, cursor
                ),
            )
        self.assertEqual("recovery_required", denied.exception.reason)

        # After recovery the active writer (released by the fixture) still
        # blocks if it is re-claimed.
        recovered = clone2.recover(
            "recover-after-reopen", snapshot_evidence=copy.deepcopy(fx["evidence"])
        )
        self.assertTrue(recovered["releasable"])
        B.claim_writer(clone2, "clone-writer")
        cursor = clone2.store.cursor()
        with self.assertRaises(M.EMigrationError) as denied:
            M.migrate_enable_e_review(
                clone2,
                key="migrate-active-writer",
                project_id=PROJECT_ID,
                instance_id="clone-instance",
                expected_cursor=cursor,
                operator_id="operator-1",
                confirmation=M.migration_confirmation(
                    "clone-instance", PROJECT_ID, cursor
                ),
            )
        self.assertEqual("active_writer", denied.exception.reason)
        self.assertIsNone(M.read_e_migration(clone2, PROJECT_ID))

        # Releasing the writer and opening dispatch yields dispatch_gate_open.
        B.release_writer(clone2, "clone-writer")
        self._evidence = fx["evidence"]
        self._open_gate(clone2, key="open-before-migrate")
        cursor = clone2.store.cursor()
        with self.assertRaises(M.EMigrationError) as denied:
            M.migrate_enable_e_review(
                clone2,
                key="migrate-open-gate",
                project_id=PROJECT_ID,
                instance_id="clone-instance",
                expected_cursor=cursor,
                operator_id="operator-1",
                confirmation=M.migration_confirmation(
                    "clone-instance", PROJECT_ID, cursor
                ),
            )
        self.assertEqual("dispatch_gate_open", denied.exception.reason)
        self.assertIsNone(M.read_e_migration(clone2, PROJECT_ID))

    def test_refuses_unknown_impacts(self) -> None:
        fx = self._prepare_clone()
        clone = fx["clone"]
        self._inject_unresolved_effect(clone)
        cursor = clone.store.cursor()
        with self.assertRaises(M.EMigrationError) as denied:
            M.migrate_enable_e_review(
                clone,
                key="migrate-unknown-impact",
                project_id=PROJECT_ID,
                instance_id="clone-instance",
                expected_cursor=cursor,
                operator_id="operator-1",
                confirmation=M.migration_confirmation(
                    "clone-instance", PROJECT_ID, cursor
                ),
            )
        self.assertEqual("unknown_impacts", denied.exception.reason)
        blockers = denied.exception.details["blockers"]
        self.assertIn("eff_pending_test", blockers[0]["details"]["pending"]["pending_effects"])
        self.assertIsNone(M.read_e_migration(clone, PROJECT_ID))
        self.assertIsNone(clone.get("runtime_meta", "e:policy:" + PROJECT_ID))

    def test_refuses_non_clone_original_ledger(self) -> None:
        fx = self._prepare_clone()
        # Reopen the original (not a clone) ledger and stop it for the attempt.
        original = LocalRuntime(
            fx["source_db"],
            self.root / "source-workspace",
            clock=self.clock,
            trusted_verifier=FakeVerifier(),
        )
        self.runtimes.append(original)
        self._install_host(original)
        recovered = original.recover("stop-original-for-attempt")
        self.assertTrue(recovered["releasable"], recovered)
        try:
            B.release_writer(original, "source-writer")
        except B.WriterConflictError:
            pass
        cursor = original.store.cursor()
        with self.assertRaises(M.EMigrationError) as denied:
            M.migrate_enable_e_review(
                original,
                key="migrate-original",
                project_id=PROJECT_ID,
                instance_id="source-instance",
                expected_cursor=cursor,
                operator_id="operator-1",
                confirmation=M.migration_confirmation(
                    "source-instance", PROJECT_ID, cursor
                ),
            )
        self.assertEqual("isolated_copy_required", denied.exception.reason)
        self.assertIsNone(M.read_e_migration(original, PROJECT_ID))
        self.assertFalse(E.e_review_enabled(original, PROJECT_ID))

    # ------------------------------------------------------------------
    # New work only after fresh E review
    # ------------------------------------------------------------------
    def test_new_work_requires_fresh_e_reviews_and_can_complete(self) -> None:
        fx = self._prepare_clone()
        clone = fx["clone"]
        migration = self._migrate(fx)
        self.assertTrue(migration["migrated"])

        self._evidence = fx["evidence"]
        self._open_gate(clone, key="open-after-migration")
        B.claim_writer(clone, "clone-writer")

        # Old completed work has no E overall acceptance, so a dependent
        # opening is recorded as blocked (never silently inherited).
        opening = self._freeze(clone, "next", include_opening=True)
        self.assertEqual(1, len(opening["items"]))
        self.assertEqual("opening", opening["items"][0]["kind"])
        denied_opening = self._approve(clone, opening)
        outcome = denied_opening["decisions"]["1"]
        self.assertEqual("blocked", outcome["status"])
        self.assertEqual("dependency_not_accepted", outcome["reason"])
        self.assertEqual([], E.read_e_review_state(clone, "next")["authorizations"])

        # A fresh E clause approval and overall acceptance for the old task
        # are required; the old verification row never becomes an E approval.
        clause_batch = self._freeze(clone, "done", include_clauses=True)
        self.assertEqual(1, len(clause_batch["items"]))
        self.assertEqual("clause", clause_batch["items"][0]["kind"])
        clause_view = self._approve(clone, clause_batch)
        self.assertEqual("approved", clause_view["decisions"]["1"]["status"])

        overall_batch = self._freeze(clone, "done", include_overall=True)
        self.assertEqual(1, len(overall_batch["items"]))
        self.assertEqual("overall", overall_batch["items"][0]["kind"])
        overall_view = self._approve(clone, overall_batch)
        self.assertEqual("approved", overall_view["decisions"]["1"]["status"])
        self.assertTrue(E.read_e_review_state(clone, "done")["overall_effective"])

        # Without a fresh opening authorization the E gate refuses a start.
        with self.assertRaises(E.EReviewError) as unopened:
            clone.start_worker("start-without-opening", "next")
        self.assertEqual("opening_authorization_missing", unopened.exception.reason)
        self.assertEqual("ready", clone.get("tasks", "next")["status"])

        opening2 = self._freeze(clone, "next", include_opening=True)
        opened = self._approve(clone, opening2)
        self.assertEqual("approved", opened["decisions"]["1"]["status"])
        self.assertEqual(
            "opening_authorization_issued", opened["decisions"]["1"]["reason"]
        )
        next_state = E.read_e_review_state(clone, "next")
        self.assertEqual(1, len(next_state["authorizations"]))
        self.assertEqual("issued", next_state["authorizations"][0]["status"])

        new_start = clone.start_worker("new-start", "next")
        self.assertEqual(
            next_state["authorizations"][0]["authorization_id"],
            new_start.get("e_opening_authorization_id"),
        )
        clone.submit_candidate(
            "new-submit",
            new_start["attempt_id"],
            [{"path": "out/next.txt", "sha256": "b" * 64}],
        )
        verifier = clone.start_verifier("new-verify", "next")

        # Completion without a fresh E clause approval fails closed.
        with self.assertRaises(E.EReviewError) as blocked_complete:
            clone.complete("complete-without-clause", verifier["attempt_id"], {"verifier_ok": True})
        self.assertEqual("e_clause_not_approved", blocked_complete.exception.reason)

        new_clause = self._freeze(clone, "next", include_clauses=True)
        new_clause_view = self._approve(clone, new_clause)
        self.assertEqual("approved", new_clause_view["decisions"]["1"]["status"])
        done = clone.complete(
            "new-complete", verifier["attempt_id"], {"verifier_ok": True}
        )
        self.assertEqual("completed", done["task_status"])
        self.assertEqual("passed", done["verdict"])

        new_overall = self._freeze(clone, "next", include_overall=True)
        new_overall_view = self._approve(clone, new_overall)
        self.assertEqual("approved", new_overall_view["decisions"]["1"]["status"])
        self.assertTrue(E.read_e_review_state(clone, "next")["overall_effective"])

        # The old paused task is still paused, and old completed work has the
        # original (pre-E) verification only; E approvals exist only for new
        # work and for the explicitly re-reviewed old completion.
        self.assertTrue(clone.get("tasks", "paused")["pause_requested"])
        old_done = clone.get("tasks", "done")
        self.assertEqual("completed", old_done["status"])
        self.assertEqual("passed", clone.get("verifications", old_done["completion_verification_id"])["verdict"])


if __name__ == "__main__":
    unittest.main()
