"""C phase isolated control tests (M06-M13, M26-M28).

Every database is a temporary SQLite file.  The tests use a fake clock, a
host-verifier fixture and a fake ControlledTree; no real account, network,
user configuration or production ledger is touched.  The real Windows Job
Object review is intentionally left to the separate c_tree handoff.
"""

from __future__ import annotations

import copy
import hashlib
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from dart_core import c_control as C
from dart_core.b_pilot import (
    assert_dispatch_authority,
    read_instance,
    register_bridge,
    register_instance,
    start_controlled_worker,
)
from dart_core.codex_worker import CodexWorker
from dart_core.runtime import LocalRuntime


PROJECT_ID = "c-control-tests"


def make_plan(
    task_ids: tuple[str, ...] = ("work",),
    *,
    max_attempts: int = 1,
    timeout_seconds: int = 1800,
) -> dict:
    tasks = []
    for task_id in task_ids:
        output = f"out/{task_id}.txt"
        tasks.append(
            {
                "id": task_id,
                "title": f"Produce {output}",
                "type": "script",
                "worker": "fake-worker",
                "depends_on": [],
                "inputs": [],
                "outputs": [output],
                "acceptance": [
                    {"id": "exists", "type": "file_exists", "path": output}
                ],
                "timeout_seconds": timeout_seconds,
                "max_attempts": max_attempts,
            }
        )
    return {
        "schema_version": "1.0.0",
        "project_id": PROJECT_ID,
        "plan_version": 1,
        "project": {
            "name": "C phase isolated control tests",
            "goal": "Exercise explicit C policies with temporary SQLite only.",
            "constraints": ["No model, network, real account or desktop tool."],
        },
        "tasks": tasks,
    }


class FakeClock:
    def __init__(self, value: float = 10_000.0) -> None:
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


class FakeVerifier:
    rule_set_version = "1"
    verifier_version = "1"

    def verify(self, *args, **kwargs) -> bool:
        return False


class ScriptTree:
    """A deterministic test double with the exact ControlledTree surface."""

    def __init__(self, script: str) -> None:
        self.script = script
        self.proc = None
        self.stop_calls = 0
        self.closed = False
        self.receipt = None
        self.launched = threading.Event()

    def launch(self, argv, **kwargs):
        self.proc = subprocess.Popen(
            [sys.executable, "-I", "-B", "-c", self.script],
            stdin=kwargs["stdin"],
            stdout=kwargs["stdout"],
            stderr=kwargs["stderr"],
            cwd=kwargs["cwd"],
            shell=False,
        )
        self.launched.set()
        return self.proc

    def stop(self):
        self.stop_calls += 1
        if self.proc is not None and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=5)
        self.receipt = {
            "stopped": True,
            "active_processes": 0,
            "receipt_id": "fake-tree-receipt",
        }
        return dict(self.receipt)

    def close(self) -> None:
        self.closed = True


class ExplodingTree:
    def launch(self, argv, **kwargs):
        raise OSError("simulated tree launch failure")

    def stop(self):
        return {"stopped": True, "active_processes": 0, "receipt_id": "never-launched"}

    def close(self) -> None:
        return None


class CControlTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name).resolve()
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.binary = self.root / "codex.exe"
        self.binary.write_bytes(b"fake-codex-for-c-tests")
        self.clock = FakeClock()
        self.mono = FakeMonotonic()
        self.runtimes: list[LocalRuntime] = []
        self._case = 0
        self._artifact_seq = 0

    def tearDown(self) -> None:
        for runtime in reversed(self.runtimes):
            try:
                runtime.close()
            except Exception:
                pass

    # ------------------------------------------------------------------
    # Fixtures and common actions
    # ------------------------------------------------------------------
    def _host_verifier(self, claim):
        if claim.get("signature") != "host-verified":
            return {"ok": False}
        return {
            "ok": True,
            "subject": claim.get("subject", "person-1"),
            "role": claim.get("role"),
            "issuer": "host-fixture",
            "receipt_id": "auth-receipt-" + str(claim.get("nonce", "1")),
            "project_id": claim.get("project_id"),
            "instance_id": claim.get("instance_id"),
            "task_id": claim.get("task_id"),
            "verified_at": self.clock.value,
        }

    def _progress_verifier(self, claim):
        if claim.get("signature") != "host-progress":
            return {"ok": False}
        return {
            "ok": True,
            "task_id": claim.get("task_id"),
            "kind": claim.get("kind"),
            "digest": claim.get("digest"),
            "receipt_id": "progress-receipt-" + str(claim.get("nonce", "1")),
        }

    def _quota_verifier(self, claim):
        if claim.get("signature") != "host-quota":
            return {"ok": False}
        return {
            "ok": True,
            "task_id": claim.get("task_id"),
            "observation_key": claim.get("observation_key"),
            "allowed": claim.get("allowed"),
            "resets_at": claim.get("resets_at"),
            "used_percent": claim.get("used_percent"),
            "receipt_id": "quota-receipt-" + str(claim.get("nonce", "1")),
        }

    def _stop_verifier(self, proof):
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

    def _in_flight_provider(self, context):
        return {
            "verified": True,
            "in_flight_requests": [],
            "no_external_tools": True,
            "attestation_id": "default-isolated-probe-" + str(context.get("attempt_id")),
        }

    def open_runtime(self, path: Path) -> LocalRuntime:
        runtime = LocalRuntime(
            path,
            self.workspace,
            clock=self.clock,
            trusted_verifier=FakeVerifier(),
        )
        C.install_c_host_verifier(runtime, self._host_verifier)
        C.install_c_monotonic(runtime, self.mono)
        C.install_c_progress_verifier(runtime, self._progress_verifier)
        C.install_c_quota_verifier(runtime, self._quota_verifier)
        C.install_c_stop_verifier(runtime, self._stop_verifier)
        C.install_c_in_flight_provider(runtime, self._in_flight_provider)
        self.runtimes.append(runtime)
        return runtime

    def artifact(self, tag: str, data: bytes | None = None) -> dict:
        self._artifact_seq += 1
        relative = Path("out") / f"artifact-{self._artifact_seq}-{tag}.txt"
        path = self.workspace / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = tag.encode("utf-8") if data is None else data
        path.write_bytes(payload)
        return {
            "path": relative.as_posix(),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }

    def progress_claim(self, kind: str, digest: str, *, signature: str = "host-progress") -> dict:
        return {
            "signature": signature,
            "task_id": "work",
            "kind": kind,
            "digest": digest,
            "nonce": digest,
        }

    def quota_claim(
        self,
        observation_key: str,
        *,
        allowed: bool = False,
        resets_at: float | None = None,
        used_percent: list[float] | None = None,
        signature: str = "host-quota",
    ) -> dict:
        return {
            "signature": signature,
            "task_id": "work",
            "observation_key": observation_key,
            "allowed": allowed,
            "resets_at": resets_at,
            "used_percent": used_percent,
            "nonce": observation_key,
        }

    def make_case(
        self,
        *,
        max_attempts: int = 1,
        timeout_seconds: int = 1800,
        enable: bool = True,
        task_ids: tuple[str, ...] = ("work",),
    ) -> dict:
        self._case += 1
        n = self._case
        db_path = self.root / f"c-case-{n}.sqlite3"
        runtime = self.open_runtime(db_path)
        writer_id = f"c-writer-{n}"
        instance_id = f"c-ledger-{n}"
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
            adapter="c-test-fixture",
        )
        runtime.load_plan(
            f"c-load-{n}",
            make_plan(
                task_ids,
                max_attempts=max_attempts,
                timeout_seconds=timeout_seconds,
            ),
        )
        case = {
            "runtime": runtime,
            "db_path": db_path,
            "writer_id": writer_id,
            "instance_id": instance_id,
            "runtime_number": n,
        }
        if enable:
            for task_id in task_ids:
                C.enable_c_policy(
                    runtime,
                    key=f"c-enable-{n}-{task_id}",
                    task_id=task_id,
                    host_subject="host-test",
                    host_receipt=f"explicit-{n}-{task_id}",
                )
        return case

    def reopen(self, case: dict) -> LocalRuntime:
        old = case["runtime"]
        try:
            old.close()
        except Exception:
            pass
        runtime = self.open_runtime(case["db_path"])
        case["runtime"] = runtime
        return runtime

    def reopen_and_open_gate(self, case: dict, suffix: str) -> LocalRuntime:
        runtime = self.reopen(case)
        self.open_gate(runtime, suffix)
        return runtime

    def open_gate(self, runtime: LocalRuntime, suffix: str) -> None:
        for exposure in runtime.items("side_effect_exposures"):
            if exposure.get("task_id") != "work":
                continue
            if exposure.get("closed") is True or exposure.get("status") == "closed":
                continue
            runtime.close_exposure(
                f"c-close-exposure-{suffix}-{exposure['id']}",
                exposure["id"],
                outcome="known_ineffective",
                old_cannot_apply=True,
                evidence={"simulation": "C stop proof plus no external requests"},
            )
        recovery_key = f"c-recover-{suffix}"
        report = runtime.recover(recovery_key)
        self.assertTrue(report["releasable"], report)
        runtime.release_dispatch(
            f"c-release-{suffix}",
            recovery_key=recovery_key,
            authority="operator",
            evidence={
                "kind": "operator_release",
                "operator_id": "c-test-operator",
                "recovery_key": recovery_key,
            },
        )

    def clear_blockers(self, case: dict, prefix: str) -> None:
        runtime = case["runtime"]
        for blocker in list(C.read_c_state(runtime, "work")["active_blockers"]):
            C.resolve_c_pause(
                runtime,
                key=f"c-clear-{prefix}-{blocker['blocker_id']}",
                task_id="work",
                blocker_id=blocker["blocker_id"],
                source=blocker["source"],
            )

    def tamper(self, runtime: LocalRuntime, key: str, changes: list[dict]) -> None:
        """Failure-injection helper: overwrite a projection row in one event."""

        def decide(tx):
            return (
                [
                    {
                        "type": "test.tamper",
                        "subject": {"task_id": "work"},
                        "data": {"injected": key},
                        "changes": copy.deepcopy(changes),
                    }
                ],
                {"tampered": True},
            )

        runtime.store.transact(key, {"op": "c_test_tamper", "key": key}, decide)

    def advance(self, seconds: float) -> None:
        self.clock.advance(seconds)
        self.mono.advance(seconds)

    def claim(self, case: dict, *, role: str, nonce: str, signature: str = "host-verified") -> dict:
        return {
            "signature": signature,
            "role": role,
            "subject": "person-1",
            "nonce": nonce,
            "project_id": PROJECT_ID,
            "instance_id": case["instance_id"],
            "task_id": "work",
        }

    def start(
        self,
        case: dict,
        *,
        key: str = "c-start",
        turn: str = "turn-1",
        thread: str = "thread-1",
        session: str = "session-1",
    ) -> dict:
        return C.start_c_round(
            case["runtime"],
            key=key,
            task_id="work",
            thread_id=thread,
            turn_id=turn,
            target_session_id=session,
            writer_id=case["writer_id"],
            source="dsh",
            invocation={},
        )

    def operator_pause(self, case: dict, attempt_id: str, tag: str) -> dict:
        runtime = case["runtime"]
        auth = C.authorize_c_pause(
            runtime,
            key=f"c-auth-pause-{tag}",
            task_id="work",
            attempt_id=attempt_id,
            reason=f"operator pause {tag}",
            host_claim=self.claim(case, role="operator", nonce=tag),
            valid_until=self.clock.value + 3600,
        )
        return C.request_c_pause(
            runtime,
            key=f"c-pause-op-{tag}",
            task_id="work",
            source="operator",
            reason=f"operator pause {tag}",
            source_event_id=auth["auth_id"],
        )

    def quota_pause(self, case: dict, tag: str) -> dict:
        runtime = case["runtime"]
        resets_at = self.clock.value + 3600
        C.record_c_quota_observation(
            runtime,
            key=f"c-quota-obs-{tag}",
            task_id="work",
            observation_key=tag,
            allowed=False,
            resets_at=resets_at,
            used_percent=[100],
            claim=self.quota_claim(
                tag, allowed=False, resets_at=resets_at, used_percent=[100]
            ),
        )
        return C.request_c_pause(
            runtime,
            key=f"c-pause-quota-{tag}",
            task_id="work",
            source="quota",
            reason="structured quota denial",
            source_event_id=tag,
        )

    def proof(self, case: dict, attempt_id: str, **overrides) -> dict:
        runtime = case["runtime"]
        attempt = C.read_c_attempt(runtime, attempt_id)
        self.assertIsInstance(attempt, dict)
        revocation = attempt["revocation"]
        proof = {
            "instance_id": case["instance_id"],
            "task_id": "work",
            "attempt_id": attempt_id,
            "authority_version": attempt["authority_version"],
            "revoked_at": revocation["revoked_at"],
            "process_tree": {
                "stopped": True,
                "active_processes": 0,
                "receipt_id": "tree-receipt-" + attempt_id,
            },
            "in_flight_requests": [],
            "executor_receipt_id": "executor-receipt-" + attempt_id,
            "checkpoint_valid": True,
            "checkpoint_digest": "checkpoint-" + attempt_id,
            "observed_at": self.clock.value,
        }
        if isinstance(attempt.get("locked_candidate"), dict):
            proof["candidate_digest"] = attempt["locked_candidate"]["artifacts_digest"]
        proof.update(overrides)
        return proof

    def stop_proof(self, case: dict, attempt_id: str, *, key: str | None = None, **overrides) -> dict:
        return C.record_c_stop_proof(
            case["runtime"],
            key=key or f"c-stop-proof-{attempt_id}",
            attempt_id=attempt_id,
            proof=self.proof(case, attempt_id, **overrides),
        )

    def expire_with_late_stop(self, case: dict) -> tuple[str, dict]:
        """Advance to the cutoff, settle once and record a late stop proof."""

        runtime = case["runtime"]
        self.advance(7200)
        settled = C.settle_c_task(runtime, key="c-settle-expire", task_id="work")
        self.assertEqual(settled["outcome"], "expired")
        attempt_id = C.read_c_state(runtime, "work")["attempt"]["attempt_id"]
        late = self.stop_proof(case, attempt_id)
        self.assertTrue(late["accepted"])
        self.assertFalse(late["admitted"])
        return attempt_id, late

    # ------------------------------------------------------------------
    # M06 - fixed budget boundaries and no default 60-second worker cap
    # ------------------------------------------------------------------
    def test_m06_budget_boundaries_and_no_60_second_cap(self) -> None:
        case = self.make_case()
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id = started["attempt_id"]
        attempt = runtime.get("activity_attempts", attempt_id)
        self.assertAlmostEqual(attempt["deadline"] - self.clock.value, 7200.0)
        self.assertAlmostEqual(C.c_worker_budget(runtime, attempt_id), 7200.0, places=3)
        self.assertTrue(started["c_round_id"].startswith("cround_"))

        self.advance(36 * 60)
        settled = C.settle_c_task(runtime, key="c-m06-36m", task_id="work")
        self.assertEqual(settled["outcome"], "settled")
        self.assertEqual(C.read_c_state(runtime, "work")["remaining_ms"], 5_040_000)
        candidate = C.record_c_candidate(
            runtime,
            key="c-m06-36m-candidate",
            attempt_id=attempt_id,
            artifacts=[self.artifact("m06-36m")],
        )
        self.assertTrue(candidate["locked"])
        admitted = self.stop_proof(case, attempt_id)
        self.assertTrue(admitted["admitted"])
        self.assertEqual(runtime.get("tasks", "work")["status"], "verifying")

        case_1ms = self.make_case()
        runtime_1ms = case_1ms["runtime"]
        start_1ms = self.start(case_1ms, key="c-start-1ms", turn="turn-1ms")
        self.advance(7200 - 0.001)
        C.settle_c_task(runtime_1ms, key="c-m06-1ms", task_id="work")
        state_1ms = C.read_c_state(runtime_1ms, "work")
        self.assertEqual(state_1ms["remaining_ms"], 1)
        locked = C.record_c_candidate(
            runtime_1ms,
            key="c-m06-1ms-candidate",
            attempt_id=start_1ms["attempt_id"],
            artifacts=[self.artifact("m06-1ms")],
        )
        self.assertTrue(locked["locked"])
        admitted_1ms = self.stop_proof(case_1ms, start_1ms["attempt_id"])
        self.assertTrue(admitted_1ms["admitted"])

        for delta, key in ((7200, "zero"), (7200.001, "overdue")):
            case_edge = self.make_case()
            runtime_edge = case_edge["runtime"]
            start_edge = self.start(case_edge, key=f"c-start-{key}", turn=f"turn-{key}")
            self.advance(delta)
            if key == "zero":
                cursor_before = runtime_edge.store.cursor()
                due_view = C.read_c_state(runtime_edge, "work")
                self.assertEqual(due_view["projected_status"], "expired_pending_settlement")
                self.assertEqual(due_view["round"]["status"], "active")
                self.assertEqual(runtime_edge.store.cursor(), cursor_before)
            result = C.settle_c_task(runtime_edge, key=f"c-settle-{key}", task_id="work")
            self.assertEqual(result["outcome"], "expired")
            self.assertEqual(C.read_c_state(runtime_edge, "work")["remaining_ms"], 0)
            gate = C.c_tool_gate(runtime_edge, start_edge["attempt_id"])
            self.assertFalse(gate["allowed"])
            rejected = C.record_c_candidate(
                runtime_edge,
                key=f"c-late-candidate-{key}",
                attempt_id=start_edge["attempt_id"],
                artifacts=[self.artifact("m06-" + key)],
            )
            self.assertFalse(rejected["locked"])
            self.assertEqual(rejected["outcome"], "expired")
            self.assertEqual(
                len(
                    [
                        row
                        for row in runtime_edge.items("activity_attempts")
                        if row.get("kind") == "worker"
                    ]
                ),
                1,
            )

    # ------------------------------------------------------------------
    # M07 - 1,800-second old deadline, single settlement, late evidence
    # ------------------------------------------------------------------
    def test_m07_legacy_1800_settles_once_and_keeps_late_evidence(self) -> None:
        case = self.make_case(enable=False, max_attempts=1, timeout_seconds=1800)
        runtime = case["runtime"]
        started = runtime.start_worker("c-m07-legacy-start", "work")
        attempt_id = started["attempt_id"]
        attempt = runtime.get("activity_attempts", attempt_id)
        self.assertAlmostEqual(attempt["deadline"] - self.clock.value, 1800.0)
        candidate_id = started["candidate_id"]
        self.advance(1800)
        report = runtime.run_due_timers("c-m07-scan")
        self.assertIn(attempt_id, [row["attempt_id"] for row in runtime.items("activity_attempts")])
        self.assertEqual(runtime.get("activity_attempts", attempt_id)["status"], "timed_out")
        self.assertEqual(runtime.get("candidates", candidate_id)["status"], "timed_out")
        runtime.timeout("c-m07-timeout-replay", attempt_id)
        expired_events = [
            event
            for event in runtime.store.events()
            if event["type"] == "candidate_attempt.timed_out"
            and event.get("subject", {}).get("activity_attempt_id") == attempt_id
        ]
        self.assertEqual(len(expired_events), 1)
        self.assertEqual(runtime.items("verifications"), [])
        late = C.record_late_evidence(
            runtime,
            key="c-m07-late",
            task_id="work",
            attempt_id=attempt_id,
            obtained_at=self.clock.value,
            source_version="source-v1",
            environment="isolated",
            digest="late-artifact-digest",
            test_scope="nine legacy checks",
        )
        decision = C.classify_late_evidence(
            runtime,
            late["evidence_id"],
            current_source_version="source-v1",
            current_environment="isolated",
        )
        self.assertEqual(decision["decision"], "review")
        self.assertFalse(decision["auto_accepted"])
        self.assertFalse(
            any(row.get("verdict") == "passed" for row in runtime.items("verifications"))
        )

    # ------------------------------------------------------------------
    # M08 - one shared 85-minute balance, wait, restart and duplicate continue
    # ------------------------------------------------------------------
    def test_m08_budget_restart_and_single_continuation(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id = started["attempt_id"]
        round_id = started["c_round_id"]
        self.advance(35 * 60)
        paused = self.operator_pause(case, attempt_id, "m08")
        raw_before_stop = C.read_c_state(runtime, "work")["remaining_ms"]
        self.assertEqual(raw_before_stop, 5_100_000)
        stopped = self.stop_proof(case, attempt_id)
        self.assertEqual(stopped["outcome"], "waiting")
        self.clear_blockers(case, "m08")
        state = C.read_c_state(runtime, "work")
        self.assertEqual(state["round"]["status"], "waiting")
        self.assertEqual(state["remaining_ms"], 5_100_000)

        self.advance(5 * 3600 + 60)
        self.reopen_and_open_gate(case, "m08")
        runtime = case["runtime"]
        self.assertEqual(C.read_c_state(runtime, "work")["remaining_ms"], 5_100_000)
        continued = C.continue_c_round(
            runtime,
            key="c-m08-continue",
            task_id="work",
            thread_id="thread-1",
            turn_id="turn-2",
            target_session_id="session-1",
            writer_id=case["writer_id"],
            mode="auto",
        )
        self.assertEqual(continued["c_round_id"], round_id)
        self.assertEqual(continued["c_remaining_ms"], 5_100_000)
        state = C.read_c_state(runtime, "work")
        self.assertEqual(state["round"]["attempt_count"], 2)
        self.assertEqual(state["task_state"]["regular_rounds_started"], 1)
        self.assertEqual(state["round"]["auto_continuations_used"], 1)
        old_gate = C.c_tool_gate(runtime, attempt_id)
        self.assertFalse(old_gate["allowed"])
        duplicate = C.continue_c_round(
            runtime,
            key="c-m08-continue",
            task_id="work",
            thread_id="thread-1",
            turn_id="turn-2",
            target_session_id="session-1",
            writer_id=case["writer_id"],
            mode="auto",
        )
        self.assertEqual(duplicate["attempt_id"], continued["attempt_id"])
        self.assertEqual(C.read_c_state(runtime, "work")["round"]["attempt_count"], 2)

    # ------------------------------------------------------------------
    # M09 - pause set order, stale release, timing continues until stop proof
    # ------------------------------------------------------------------
    def test_m09_pause_set_orders_and_stale_releases(self) -> None:
        for add_order in (("quota", "operator"), ("operator", "quota")):
            for resolve_order in (("quota", "operator"), ("operator", "quota")):
                with self.subTest(add_order=add_order, resolve_order=resolve_order):
                    case = self.make_case(max_attempts=1)
                    runtime = case["runtime"]
                    started = self.start(
                        case,
                        key=f"start-{add_order}-{resolve_order}",
                        turn="turn-1",
                    )
                    attempt_id = started["attempt_id"]
                    blockers: dict[str, str] = {}
                    for source in add_order:
                        if source == "quota":
                            result = self.quota_pause(case, "q-" + "".join(add_order))
                        else:
                            result = self.operator_pause(case, attempt_id, "op-" + "".join(add_order))
                        blockers[source] = result["blocker_id"]
                    self.assertEqual(len(C.read_c_state(runtime, "work")["active_blockers"]), 2)
                    self.assertEqual(
                        C.read_c_state(runtime, "work")["attempt"]["authority_status"],
                        "revoked",
                    )
                    self.advance(10)
                    self.assertEqual(C.read_c_state(runtime, "work")["remaining_ms"], 7_190_000)
                    stopped = self.stop_proof(case, attempt_id)
                    self.assertFalse(stopped["admitted"])
                    frozen = C.read_c_state(runtime, "work")["remaining_ms"]
                    self.assertEqual(frozen, 7_190_000)
                    first_resolve = resolve_order[0]
                    C.resolve_c_pause(
                        runtime,
                        key=f"resolve-{first_resolve}-{resolve_order}",
                        task_id="work",
                        blocker_id=blockers[first_resolve],
                        source=first_resolve,
                    )
                    self.assertEqual(len(C.read_c_state(runtime, "work")["active_blockers"]), 1)
                    with self.assertRaises(C.CPolicyError):
                        C.continue_c_round(
                            runtime,
                            key=f"blocked-continue-{resolve_order}",
                            task_id="work",
                            thread_id="thread-1",
                            turn_id="turn-blocked",
                            target_session_id="session-1",
                            writer_id=case["writer_id"],
                            mode="auto",
                        )
                    last = resolve_order[1]
                    last_key = f"resolve-{last}-{resolve_order}"
                    C.resolve_c_pause(
                        runtime,
                        key=last_key,
                        task_id="work",
                        blocker_id=blockers[last],
                        source=last,
                    )
                    self.assertEqual(len(C.read_c_state(runtime, "work")["active_blockers"]), 0)
                    # A new blocker with the same source cannot be cleared by
                    # the old receipt or by the old blocker id.
                    new_quota = self.quota_pause(case, "new-" + "".join(add_order))
                    C.resolve_c_pause(
                        runtime,
                        key=last_key,
                        task_id="work",
                        blocker_id=blockers[last],
                        source=last,
                    )
                    self.assertEqual(len(C.read_c_state(runtime, "work")["active_blockers"]), 1)
                    with self.assertRaises(C.CPolicyError) as stale:
                        C.resolve_c_pause(
                            runtime,
                            key="stale-blocker-id-" + "".join(add_order),
                            task_id="work",
                            blocker_id=blockers.get("quota", blockers["operator"]),
                            source="quota",
                        )
                    self.assertIn(
                        stale.exception.reason,
                        {"blocker_not_current", "blocker_source_mismatch"},
                    )
                    C.resolve_c_pause(
                        runtime,
                        key="resolve-new-quota-" + "".join(add_order),
                        task_id="work",
                        blocker_id=new_quota["blocker_id"],
                        source="quota",
                    )
                    self.assertEqual(C.read_c_state(runtime, "work")["remaining_ms"], frozen)
                    resumed = C.continue_c_round(
                        runtime,
                        key="continue-after-clear-" + "".join(add_order) + "".join(resolve_order),
                        task_id="work",
                        thread_id="thread-1",
                        turn_id="turn-after-" + "".join(add_order) + "".join(resolve_order),
                        target_session_id="session-1",
                        writer_id=case["writer_id"],
                        mode="auto",
                    )
                    self.assertEqual(resumed["c_remaining_ms"], frozen)

    # ------------------------------------------------------------------
    # M10 - duplicate timers, candidate lock while alive, replay and expiry
    # ------------------------------------------------------------------
    def test_m10_duplicate_timers_candidate_without_proof_and_replay(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id = started["attempt_id"]
        old_version = C.read_c_attempt(runtime, attempt_id)["authority_version"]
        self.advance(100)
        artifact = self.artifact("m10-d")
        locked = C.record_c_candidate(
            runtime,
            key="c-m10-candidate",
            attempt_id=attempt_id,
            artifacts=[artifact],
        )
        self.assertTrue(locked["locked"])
        self.assertFalse(C.c_tool_gate(runtime, attempt_id)["allowed"])
        self.assertFalse(
            C.c_tool_gate(runtime, attempt_id, authority_version=old_version)["allowed"]
        )
        replay = C.record_c_candidate(
            runtime,
            key="c-m10-candidate",
            attempt_id=attempt_id,
            artifacts=[artifact],
        )
        self.assertEqual(replay["artifacts_digest"], locked["artifacts_digest"])
        self.assertEqual(
            len([row for row in runtime.items("candidates") if row.get("task_id") == "work"]),
            1,
        )
        state = C.read_c_state(runtime, "work")
        self.assertEqual(state["round"]["status"], "active")
        candidate_id = state["round"]["last_candidate"]["candidate_id"]
        self.assertEqual(runtime.get("candidates", candidate_id)["status"], "locked")
        self.assertEqual(runtime.get("tasks", "work")["status"], "running")

    def test_m10_duplicate_timer_replay_and_partial_proof_rejected(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id = started["attempt_id"]
        C.record_c_candidate(
            runtime,
            key="c-m10b-candidate",
            attempt_id=attempt_id,
            artifacts=[self.artifact("m10b-e")],
        )
        with self.assertRaises(C.CPolicyError) as caught:
            self.stop_proof(
                case,
                attempt_id,
                process_tree={
                    "stopped": False,
                    "active_processes": 1,
                    "receipt_id": "partial",
                },
            )
        self.assertEqual(caught.exception.reason, "process_tree_not_stopped")
        state = C.read_c_state(runtime, "work")
        self.assertEqual(state["round"]["status"], "active")
        candidate_id = state["round"]["last_candidate"]["candidate_id"]
        self.assertEqual(runtime.get("candidates", candidate_id)["status"], "locked")
        timer_generation = state["round"]["timer_generation"]
        self.advance(7200)
        first = C.fire_c_deadline_timer(
            runtime,
            key="c-m10b-expire",
            task_id="work",
            timer_generation=timer_generation,
        )
        self.assertEqual(first["outcome"], "expired")
        events_after_first = [
            event for event in runtime.store.events() if event["type"] == "c.round.expired"
        ]
        self.assertEqual(len(events_after_first), 1)
        second = C.settle_c_task(runtime, key="c-m10b-expire-again", task_id="work")
        self.assertEqual(second["outcome"], "already_expired")
        self.assertEqual(
            len([e for e in runtime.store.events() if e["type"] == "c.round.expired"]),
            1,
        )
        self.assertEqual(
            runtime.get("candidates", candidate_id)["status"], "timed_out"
        )
        self.advance(100)
        early = self.stop_proof(case, attempt_id)
        self.assertFalse(early["admitted"])
        self.assertEqual(runtime.get("tasks", "work")["status"], "failed")

    def test_m10_submit_and_revocation_race_has_one_result(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id = started["attempt_id"]
        self.advance(10)
        self.operator_pause(case, attempt_id, "m10-revoke-first")
        with self.assertRaises(C.CPolicyError) as revoked_first:
            C.record_c_candidate(
                runtime,
                key="c-m10-revoked-first-candidate",
                attempt_id=attempt_id,
                artifacts=[self.artifact("m10-race-1")],
            )
        self.assertEqual(revoked_first.exception.reason, "authority_revoked")
        state = C.read_c_state(runtime, "work")
        candidate_id = state["round"]["last_candidate"]["candidate_id"]
        self.assertEqual(runtime.get("candidates", candidate_id)["status"], "started")
        self.stop_proof(case, attempt_id)
        self.assertEqual(C.read_c_state(runtime, "work")["round"]["status"], "waiting")
        self.clear_blockers(case, "m10-revoke-first")

        case2 = self.make_case(max_attempts=1)
        runtime2 = case2["runtime"]
        started2 = self.start(case2)
        attempt2 = started2["attempt_id"]
        self.advance(10)
        locked = C.record_c_candidate(
            runtime2,
            key="c-m10-candidate-first-candidate",
            attempt_id=attempt2,
            artifacts=[self.artifact("m10-race-2")],
        )
        self.assertTrue(locked["locked"])
        self.operator_pause(case2, attempt2, "m10-candidate-first")
        stopped = self.stop_proof(case2, attempt2)
        self.assertTrue(stopped["admitted"])
        self.assertEqual(runtime2.get("tasks", "work")["status"], "verifying")

    # ------------------------------------------------------------------
    # M11 - restart, sleep, rollback, stale timer and old authority
    # ------------------------------------------------------------------
    def test_m11_restart_sleep_rollback_and_stale_timer(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id = started["attempt_id"]
        self.advance(100)
        old_generation = C.read_c_state(runtime, "work")["round"]["timer_generation"]
        runtime.close()
        runtime = self.reopen(case)
        self.advance(500)
        # Reopened runtime has a closed gate; C settlement is still read-only
        # accounting and must deduct unconfirmed downtime.
        settled = C.settle_c_task(runtime, key="c-m11-restart-settle", task_id="work")
        self.assertEqual(settled["remaining_ms"], 7_200_000 - 600_000)
        stale = C.fire_c_deadline_timer(
            runtime,
            key="c-m11-stale",
            task_id="work",
            timer_generation=old_generation - 1,
        )
        self.assertEqual(stale["outcome"], "stale_timer")
        self.assertEqual(C.read_c_state(runtime, "work")["remaining_ms"], 6_600_000)

        # Sleeps may move the UTC and monotonic clocks differently; the larger
        # elapsed value wins, and the balance remains monotonic.
        self.clock.advance(600)
        self.mono.advance(700)
        sleep_settled = C.settle_c_task(runtime, key="c-m11-sleep", task_id="work")
        self.assertEqual(sleep_settled["remaining_ms"], 7_200_000 - 1_300_000)
        before_rollback = C.read_c_state(runtime, "work")
        self.clock.value -= 5
        rollback = C.settle_c_task(runtime, key="c-m11-rollback", task_id="work")
        self.assertEqual(rollback["outcome"], "clock_unknown")
        after_rollback = C.read_c_state(runtime, "work")
        self.assertEqual(after_rollback["round"]["clock_status"], "unverified")
        self.assertFalse(C.c_tool_gate(runtime, attempt_id)["allowed"])
        self.assertEqual(after_rollback["remaining_ms"], before_rollback["remaining_ms"])
        still_unknown = C.settle_c_task(
            runtime, key="c-m11-rollback-again", task_id="work"
        )
        self.assertEqual(still_unknown["outcome"], "clock_unknown")

        last_trusted = after_rollback["round"]["last_observed_at"]
        self.clock.value = last_trusted + 10
        self.mono.advance(10)
        evidence = C.record_c_clock_evidence(
            runtime,
            key="c-m11-clock-evidence",
            task_id="work",
            trusted_at=last_trusted + 10,
            source="host-clock",
            receipt_id="clock-receipt-1",
        )
        self.assertEqual(evidence["remaining_ms"], before_rollback["remaining_ms"] - 10_000)
        self.assertTrue(C.read_c_state(runtime, "work")["round"]["clock_status"] == "trusted")
        self.assertFalse(C.c_tool_gate(runtime, attempt_id)["allowed"])
        new_generation = C.read_c_state(runtime, "work")["round"]["timer_generation"]
        stale_after_evidence = C.fire_c_deadline_timer(
            runtime,
            key="c-m11-stale-after-evidence",
            task_id="work",
            timer_generation=new_generation - 1,
        )
        self.assertEqual(stale_after_evidence["outcome"], "stale_timer")
        current_state = C.read_c_state(runtime, "work")
        for blocker in list(current_state["active_blockers"]):
            C.resolve_c_pause(
                runtime,
                key="c-m11-resolve-" + blocker["blocker_id"],
                task_id="work",
                blocker_id=blocker["blocker_id"],
                source=blocker["source"],
            )
        self.advance(1)
        final_settle = C.settle_c_task(runtime, key="c-m11-after-settle", task_id="work")
        self.assertEqual(final_settle["remaining_ms"], evidence["remaining_ms"] - 1000)
        # Revoked clock authority cannot be used by the old tool request.
        with self.assertRaises(C.CPolicyError):
            C.assert_c_tool_allowed(runtime, attempt_id)

        # A clock-blocked attempt cannot issue an automatic continuation.
        self.stop_proof(case, attempt_id)
        self.open_gate(runtime, "m11")
        self.assertEqual(C.read_c_state(runtime, "work")["round"]["status"], "waiting")
        with self.assertRaises(C.CPolicyError) as no_auto:
            C.continue_c_round(
                runtime,
                key="c-m11-continue-denied",
                task_id="work",
                thread_id="thread-1",
                turn_id="turn-2",
                target_session_id="session-1",
                writer_id=case["writer_id"],
                mode="auto",
            )
        self.assertEqual(no_auto.exception.reason, "continuation_trigger_not_allowed")

    # ------------------------------------------------------------------
    # M12 - single owner exception, atomic consume, failures and revocation
    # ------------------------------------------------------------------
    def test_m12_owner_exception_atomic_consume_and_race(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id, _ = self.expire_with_late_stop(case)
        with self.assertRaises(C.CPolicyError) as exhausted:
            C.choose_c_expiry_path(
                runtime,
                key="c-m12-choose-no-grant",
                task_id="work",
                path="continue_remaining",
            )
        self.assertEqual(exhausted.exception.reason, "counts_exhausted")
        grant = C.issue_c_owner_grant(
            runtime,
            key="c-m12-grant",
            task_id="work",
            action="new_round",
            host_claim=self.claim(case, role="project_owner", nonce="m12"),
            valid_until=self.clock.value + 600,
            count_exception=True,
        )
        chosen = C.choose_c_expiry_path(
            runtime,
            key="c-m12-choose",
            task_id="work",
            path="continue_remaining",
            owner_grant_id=grant["grant_id"],
        )
        self.assertEqual(chosen["expiry_choice"], "continue_remaining")
        # A wrong writer fails before commit and must not consume the grant.
        with self.assertRaises(Exception):
            C.start_c_round(
                runtime,
                key="c-m12-new-round",
                task_id="work",
                thread_id="thread-1",
                turn_id="turn-new-default",
                target_session_id="session-1",
                writer_id="wrong-writer",
                owner_grant_id=grant["grant_id"],
                prior_round_id=started["c_round_id"],
            )
        still = runtime.get("runtime_meta", f"c:owner_grant:{grant['grant_id']}")
        self.assertEqual(still["status"], "issued")
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime.items("runtime_meta")
                    if row.get("kind") == "dart.c.round.v1"
                ]
            ),
            1,
        )
        # Concurrent replay: both callers receive the same committed receipt,
        # with one new round and one consumed grant.
        def do_start(value):
            return C.start_c_round(
                runtime,
                key="c-m12-new-round",
                task_id="work",
                thread_id="thread-1",
                turn_id="turn-new-default",
                target_session_id="session-1",
                writer_id=case["writer_id"],
                owner_grant_id=grant["grant_id"],
                prior_round_id=started["c_round_id"],
            )

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(do_start, [1, 2]))
        self.assertEqual(results[0]["attempt_id"], results[1]["attempt_id"])
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime.items("activity_attempts")
                    if row.get("kind") == "worker"
                ]
            ),
            2,
        )
        consumed = runtime.get("runtime_meta", f"c:owner_grant:{grant['grant_id']}")
        self.assertEqual(consumed["status"], "consumed")
        self.assertEqual(consumed["consumed_attempt_id"], results[0]["attempt_id"])
        self.assertEqual(consumed["pending_dispatch_id"], results[0]["ticket_id"])
        self.assertEqual(consumed["consumed_round_id"], results[0]["c_round_id"])
        state = C.read_c_state(runtime, "work")
        self.assertEqual(state["task_state"]["extra_rounds"], 1)
        self.assertEqual(state["task_state"]["count_exceptions_used"], 1)
        self.assertEqual(state["task_state"]["regular_rounds_started"], 1)
        new_attempt = results[0]["attempt_id"]
        self.assertTrue(C.read_c_attempt(runtime, new_attempt)["authority_status"] == "active")
        # If consumption commits first, a later revocation stops that Attempt.
        revoked = C.revoke_c_owner_grant(
            runtime,
            key="c-m12-revoke-after-consume",
            grant_id=grant["grant_id"],
            reason="owner revoked",
        )
        self.assertEqual(revoked["revoked_attempt_id"], new_attempt)
        self.assertFalse(C.c_tool_gate(runtime, new_attempt)["allowed"])
        # A second consumption attempt with a fresh key sees an active round.
        with self.assertRaises(C.CPolicyError):
            C.start_c_round(
                runtime,
                key="c-m12-second-round",
                task_id="work",
                thread_id="thread-1",
                turn_id="turn-second",
                target_session_id="session-1",
                writer_id=case["writer_id"],
                owner_grant_id=grant["grant_id"],
            )
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime.items("activity_attempts")
                    if row.get("kind") == "worker"
                ]
            ),
            2,
        )

    def test_m12_revoke_before_consume_and_post_commit_launch_failure(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        self.start(case)
        self.expire_with_late_stop(case)
        grant = C.issue_c_owner_grant(
            runtime,
            key="c-m12b-grant",
            task_id="work",
            action="new_round",
            host_claim=self.claim(case, role="project_owner", nonce="m12b"),
            valid_until=self.clock.value + 600,
            count_exception=True,
        )
        C.choose_c_expiry_path(
            runtime,
            key="c-m12b-choose",
            task_id="work",
            path="continue_remaining",
            owner_grant_id=grant["grant_id"],
        )
        C.revoke_c_owner_grant(
            runtime,
            key="c-m12b-revoke-first",
            grant_id=grant["grant_id"],
            reason="revoked before consume",
        )
        with self.assertRaises(C.CPolicyError) as revoked:
            C.start_c_round(
                runtime,
                key="c-m12b-new-round",
                task_id="work",
                thread_id="thread-1",
                turn_id="turn-new",
                target_session_id="session-1",
                writer_id=case["writer_id"],
                owner_grant_id=grant["grant_id"],
            )
        self.assertEqual(revoked.exception.reason, "owner_grant_not_current")
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime.items("activity_attempts")
                    if row.get("kind") == "worker"
                ]
            ),
            1,
        )
        # Clean a second case for a committed launch failure: consumption stays.
        case2 = self.make_case(max_attempts=1)
        runtime2 = case2["runtime"]
        self.start(case2, key="c-m12c-start")
        self.expire_with_late_stop(case2)
        grant2 = C.issue_c_owner_grant(
            runtime2,
            key="c-m12c-grant",
            task_id="work",
            action="new_round",
            host_claim=self.claim(case2, role="project_owner", nonce="m12c"),
            valid_until=self.clock.value + 600,
            count_exception=True,
        )
        C.choose_c_expiry_path(
            runtime2,
            key="c-m12c-choose",
            task_id="work",
            path="continue_remaining",
            owner_grant_id=grant2["grant_id"],
        )
        committed = C.start_c_round(
            runtime2,
            key="c-m12c-new-round",
            task_id="work",
            thread_id="thread-1",
            turn_id="turn-new-c",
            target_session_id="session-1",
            writer_id=case2["writer_id"],
            owner_grant_id=grant2["grant_id"],
        )
        worker = CodexWorker(
            runtime2,
            binary=self.binary,
            cwd=self.workspace,
            c_controlled=True,
            c_tree_factory=ExplodingTree,
            version_probe=lambda _binary: "codex-cli 0.179.0",
            binding_id=committed["binding_id"],
            writer_id=case2["writer_id"],
            recovery_db=case2["db_path"],
            ticket_id=committed["ticket_id"],
        )
        failed = worker.run(
            task_id="work",
            attempt_id=committed["attempt_id"],
            prompt="c launch failure",
        )
        self.assertEqual(failed["status"], "launch_failed", failed)
        consumed2 = runtime2.get("runtime_meta", f"c:owner_grant:{grant2['grant_id']}")
        self.assertEqual(consumed2["status"], "consumed")
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime2.items("activity_attempts")
                    if row.get("kind") == "worker"
                ]
            ),
            2,
        )

    # ------------------------------------------------------------------
    # M13 - late evidence classification and no old approval reuse
    # ------------------------------------------------------------------
    def test_m13_late_evidence_review_retest_reconcile_and_old_grants(self) -> None:
        case = self.make_case(max_attempts=2)
        runtime = case["runtime"]
        started = self.start(case)
        self.assertTrue(
            C.record_c_candidate(
                runtime,
                key="c-m13-candidate",
                attempt_id=started["attempt_id"],
                artifacts=[self.artifact("m13-adopt")],
            )["locked"]
        )
        attempt_id, _ = self.expire_with_late_stop(case)
        evidence = C.record_late_evidence(
            runtime,
            key="c-m13-late",
            task_id="work",
            attempt_id=attempt_id,
            obtained_at=self.clock.value,
            source_version="v1",
            environment="isolated",
            digest="digest-v1",
            test_scope="scope-a",
            dependencies_digest="deps-1",
        )
        same = C.classify_late_evidence(
            runtime,
            evidence["evidence_id"],
            current_source_version="v1",
            current_environment="isolated",
            current_dependencies_digest="deps-1",
            current_digest="digest-v1",
        )
        self.assertEqual(same["decision"], "review")
        self.assertFalse(same["auto_accepted"])
        retest = C.classify_late_evidence(
            runtime,
            evidence["evidence_id"],
            current_source_version="v2",
            current_environment="isolated",
        )
        self.assertEqual(retest["decision"], "retest")
        impact = C.record_c_impact(
            runtime,
            key="c-m13-impact",
            attempt_id=attempt_id,
            impact_id="external-request-1",
            summary="external result lost",
            digest="impact-digest",
        )
        reconcile = C.classify_late_evidence(runtime, evidence["evidence_id"])
        self.assertEqual(reconcile["decision"], "reconcile")
        C.resolve_c_impact(
            runtime,
            key="c-m13-resolve",
            impact_id=impact["impact_id"],
            outcome="ineffective",
            evidence_digest="reconcile-proof",
        )
        after = C.classify_late_evidence(runtime, evidence["evidence_id"])
        self.assertEqual(after["decision"], "review")
        self.assertEqual(runtime.get("tasks", "work")["status"], "failed")
        self.assertEqual(runtime.items("verifications"), [])
        adopt_grant = C.issue_c_owner_grant(
            runtime,
            key="c-m13-adopt-grant",
            task_id="work",
            action="adopt_evidence",
            host_claim=self.claim(case, role="project_owner", nonce="m13-adopt"),
            valid_until=self.clock.value + 600,
        )
        with self.assertRaises(C.CPolicyError) as wrong_action:
            C.choose_c_expiry_path(
                runtime,
                key="c-m13-reopen-with-adopt",
                task_id="work",
                path="continue_remaining",
                owner_grant_id=adopt_grant["grant_id"],
            )
        self.assertEqual(wrong_action.exception.reason, "owner_grant_action_mismatch")
        C.choose_c_expiry_path(
            runtime,
            key="c-m13-review-choice",
            task_id="work",
            path="review_existing",
        )
        adopted = C.adopt_c_expired_evidence(
            runtime,
            key="c-m13-adopt-evidence",
            task_id="work",
            grant_id=adopt_grant["grant_id"],
            evidence_id=evidence["evidence_id"],
        )
        self.assertEqual(adopted["status"], "verifying")
        self.assertTrue(adopted["requires_verification"])
        self.assertFalse(adopted["tool_authority"])
        self.assertEqual(adopted["candidate_generation"], 2)
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime.items("activity_attempts")
                    if row.get("kind") == "worker"
                ]
            ),
            1,
        )
        verifier = runtime.start_verifier("c-m13-start-verifier", "work")
        self.assertEqual(verifier["status"], "started")

    def test_m13_expired_round_three_channels(self) -> None:
        def expired_case():
            case = self.make_case(max_attempts=2)
            runtime = case["runtime"]
            self.start(case)
            self.advance(7200)
            C.settle_c_task(runtime, key="c-m13-channel-settle-" + str(self._case), task_id="work")
            return case

        case = expired_case()
        runtime = case["runtime"]
        options = C.expired_c_options(runtime, "work")
        self.assertTrue(options["channels"]["review_existing"]["available"])
        self.assertTrue(options["channels"]["end_or_hold"]["available"])
        self.assertFalse(options["channels"]["continue_remaining"]["available"])
        attempt_id = options["candidate"]["attempt_id"]
        self.stop_proof(case, attempt_id)
        after_stop = C.expired_c_options(runtime, "work")
        self.assertTrue(after_stop["channels"]["continue_remaining"]["available"])
        C.choose_c_expiry_path(
            runtime,
            key="c-m13-channel-review",
            task_id="work",
            path="review_existing",
        )
        state = C.read_c_state(runtime, "work")
        self.assertEqual(state["round"]["expiry_choice"], "review_existing")
        self.assertEqual(state["round"]["review_status"], "pending_review")
        self.assertEqual(runtime.get("tasks", "work")["status"], "failed")

        hold_case = expired_case()
        C.choose_c_expiry_path(
            hold_case["runtime"],
            key="c-m13-channel-hold",
            task_id="work",
            path="end_or_hold",
            final="hold",
        )
        self.assertEqual(
            C.read_c_state(hold_case["runtime"], "work")["round"]["status"],
            "held",
        )
        self.assertEqual(
            len(
                [
                    row
                    for row in hold_case["runtime"].items("activity_attempts")
                    if row.get("kind") == "worker"
                ]
            ),
            1,
        )

        end_case = expired_case()
        C.choose_c_expiry_path(
            end_case["runtime"],
            key="c-m13-channel-end",
            task_id="work",
            path="end_or_hold",
            final="end",
        )
        self.assertEqual(end_case["runtime"].get("tasks", "work")["status"], "cancelled")
        self.assertEqual(
            C.read_c_state(end_case["runtime"], "work")["round"]["status"],
            "ended",
        )

    # ------------------------------------------------------------------
    # M26 - 7,199 seconds candidate, alive child, late tool and unknown impact
    # ------------------------------------------------------------------
    def test_m26_candidate_at_7199_and_unconfirmed_stop_expires(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id = started["attempt_id"]
        old_version = C.read_c_attempt(runtime, attempt_id)["authority_version"]
        self.advance(7199)
        locked = C.record_c_candidate(
            runtime,
            key="c-m26-candidate",
            attempt_id=attempt_id,
            artifacts=[self.artifact("m26-f")],
        )
        self.assertTrue(locked["locked"])
        state = C.read_c_state(runtime, "work")
        self.assertEqual(state["remaining_ms"], 1000)
        self.assertEqual(state["round"]["status"], "active")
        self.assertFalse(C.c_tool_gate(runtime, attempt_id)["allowed"])
        with self.assertRaises(C.CPolicyError) as late_tool:
            C.assert_c_tool_allowed(
                runtime, attempt_id, authority_version=old_version
            )
        self.assertEqual(late_tool.exception.reason, "c_tool_denied")
        self.advance(1)
        expired = C.settle_c_task(runtime, key="c-m26-expire", task_id="work")
        self.assertEqual(expired["outcome"], "expired")
        candidate_id = state["round"]["last_candidate"]["candidate_id"]
        self.assertEqual(runtime.get("candidates", candidate_id)["status"], "timed_out")
        self.assertEqual(runtime.get("tasks", "work")["status"], "failed")
        self.assertEqual(runtime.items("verifications"), [])
        late_stop = self.stop_proof(case, attempt_id)
        self.assertTrue(late_stop["accepted"])
        self.assertFalse(late_stop["admitted"])
        self.assertEqual(runtime.get("tasks", "work")["status"], "failed")
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime.items("activity_attempts")
                    if row.get("kind") == "worker"
                ]
            ),
            1,
        )

    def test_m26_unknown_impact_blocks_dispatch_until_reconciled(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id = started["attempt_id"]
        self.advance(50)
        self.quota_pause(case, "m26-impact-quota")
        impact = C.record_c_impact(
            runtime,
            key="c-m26-impact",
            attempt_id=attempt_id,
            impact_id="lost-external-receipt",
            summary="external side effect result missing",
        )
        self.stop_proof(case, attempt_id)
        self.clear_blockers(case, "m26-impact")
        with self.assertRaises(C.CPolicyError) as blocked:
            C.continue_c_round(
                runtime,
                key="c-m26-continue-blocked",
                task_id="work",
                thread_id="thread-1",
                turn_id="turn-2",
                target_session_id="session-1",
                writer_id=case["writer_id"],
                mode="auto",
            )
        self.assertEqual(blocked.exception.reason, "unknown_impacts")
        C.resolve_c_impact(
            runtime,
            key="c-m26-impact-resolve",
            impact_id=impact["impact_id"],
            outcome="ineffective",
            evidence_digest="reconciled-digest",
        )
        continued = C.continue_c_round(
            runtime,
            key="c-m26-continue",
            task_id="work",
            thread_id="thread-1",
            turn_id="turn-2",
            target_session_id="session-1",
            writer_id=case["writer_id"],
            mode="auto",
        )
        self.assertTrue(continued["c_attempt_id"])

    # ------------------------------------------------------------------
    # M27 - scope-bound owner grant authentication and single action
    # ------------------------------------------------------------------
    def test_m27_owner_grant_authentication_scope_and_action(self) -> None:
        case = self.make_case(max_attempts=2)
        runtime = case["runtime"]
        self.start(case)
        attempt_id, _ = self.expire_with_late_stop(case)

        C.install_c_host_verifier(runtime, None)
        with self.assertRaises(C.CPolicyError) as no_verifier:
            C.issue_c_owner_grant(
                runtime,
                key="c-m27-no-verifier",
                task_id="work",
                action="new_round",
                host_claim=self.claim(case, role="project_owner", nonce="m27"),
                valid_until=self.clock.value + 600,
            )
        self.assertEqual(no_verifier.exception.reason, "host_verifier_unavailable")
        C.install_c_host_verifier(runtime, self._host_verifier)
        with self.assertRaises(C.CPolicyError) as self_signed:
            C.issue_c_owner_grant(
                runtime,
                key="c-m27-self-signed",
                task_id="work",
                action="new_round",
                host_claim=self.claim(
                    case,
                    role="project_owner",
                    nonce="m27-self",
                    signature="model-self-signed",
                ),
                valid_until=self.clock.value + 600,
            )
        self.assertEqual(self_signed.exception.reason, "authorization_not_verified")
        with self.assertRaises(C.CPolicyError) as wrong_role:
            C.issue_c_owner_grant(
                runtime,
                key="c-m27-wrong-role",
                task_id="work",
                action="new_round",
                host_claim=self.claim(case, role="reviewer", nonce="m27-role"),
                valid_until=self.clock.value + 600,
            )
        self.assertEqual(wrong_role.exception.reason, "role_not_allowed")

        valid_grant = C.issue_c_owner_grant(
            runtime,
            key="c-m27-valid",
            task_id="work",
            action="new_round",
            host_claim=self.claim(case, role="project_owner", nonce="m27-valid"),
            valid_until=self.clock.value + 600,
        )
        self.assertTrue(C.validate_c_owner_grant(runtime, valid_grant["grant_id"])["ok"])
        adopt = C.issue_c_owner_grant(
            runtime,
            key="c-m27-adopt",
            task_id="work",
            action="adopt_evidence",
            host_claim=self.claim(case, role="project_owner", nonce="m27-adopt"),
            valid_until=self.clock.value + 600,
        )
        C.choose_c_expiry_path(
            runtime,
            key="c-m27-choose",
            task_id="work",
            path="continue_remaining",
            owner_grant_id=valid_grant["grant_id"],
        )
        with self.assertRaises(C.CPolicyError) as adopt_for_round:
            C.start_c_round(
                runtime,
                key="c-m27-adopt-start",
                task_id="work",
                thread_id="thread-1",
                turn_id="turn-m27-a",
                target_session_id="session-1",
                writer_id=case["writer_id"],
                owner_grant_id=adopt["grant_id"],
            )
        self.assertEqual(adopt_for_round.exception.reason, "owner_grant_action_mismatch")
        correct = C.start_c_round(
            runtime,
            key="c-m27-correct-action",
            task_id="work",
            thread_id="thread-1",
            turn_id="turn-m27-correct",
            target_session_id="session-1",
            writer_id=case["writer_id"],
            owner_grant_id=valid_grant["grant_id"],
        )
        self.assertTrue(correct["attempt_id"])
        self.assertEqual(correct["c_round_status"], "active")

        # Expired grants and changed plan/spec/candidate bindings are rejected.
        case2 = self.make_case(max_attempts=2)
        runtime2 = case2["runtime"]
        self.start(case2, key="c-m27b-start")
        self.expire_with_late_stop(case2)
        expired_grant = C.issue_c_owner_grant(
            runtime2,
            key="c-m27b-grant",
            task_id="work",
            action="new_round",
            host_claim=self.claim(case2, role="project_owner", nonce="m27b"),
            valid_until=self.clock.value + 5,
        )
        self.advance(6)
        self.assertFalse(
            C.validate_c_owner_grant(runtime2, expired_grant["grant_id"])["ok"]
        )
        grant = C.issue_c_owner_grant(
            runtime2,
            key="c-m27b-grant2",
            task_id="work",
            action="new_round",
            host_claim=self.claim(case2, role="project_owner", nonce="m27b2"),
            valid_until=self.clock.value + 600,
        )
        task = copy.deepcopy(runtime2.get("tasks", "work"))
        task["spec_digest"] = "changed-spec-digest"
        runtime2.store.transact(
            "c-m27-tamper-spec",
            {"op": "test_tamper"},
            lambda tx: (
                [
                    {
                        "type": "test.tamper",
                        "subject": {"task_id": "work"},
                        "data": {},
                        "changes": [{"table": "tasks", "id": "work", "value": task}],
                    }
                ],
                {"tampered": True},
            ),
        )
        broken = C.validate_c_owner_grant(runtime2, grant["grant_id"])
        self.assertFalse(broken["ok"])
        self.assertEqual(broken["reason"], "owner_grant_binding_changed")

    def test_m27_scope_mismatches_and_task_binding(self) -> None:
        def fresh():
            case = self.make_case(max_attempts=2)
            runtime = case["runtime"]
            self.start(case)
            self.expire_with_late_stop(case)
            grant = C.issue_c_owner_grant(
                runtime,
                key=f"c-m27-scope-{self._case}",
                task_id="work",
                action="new_round",
                host_claim=self.claim(case, role="project_owner", nonce=f"m27-scope-{self._case}"),
                valid_until=self.clock.value + 600,
            )
            return case, runtime, grant

        for name in (
            "instance_id",
            "original_attempt_id",
            "candidate_digest",
            "dependencies_digest",
            "acceptance_digest",
            "rule_set_version",
            "spec_digest",
        ):
            with self.subTest(field=name):
                case, runtime, grant = fresh()
                state = C.read_c_state(runtime, "work")
                changes = []
                if name == "instance_id":
                    instance = copy.deepcopy(runtime.get("runtime_meta", "ledger_instance"))
                    instance["instance_id"] = "other-instance"
                    changes = [{"table": "runtime_meta", "id": "ledger_instance", "value": instance}]
                elif name == "original_attempt_id":
                    round_row = copy.deepcopy(state["round"])
                    round_row["current_attempt_id"] = "att_wrong"
                    changes = [{"table": "runtime_meta", "id": round_row["id"], "value": round_row}]
                elif name == "candidate_digest":
                    candidate_id = state["round"]["last_candidate"]["candidate_id"]
                    candidate = copy.deepcopy(runtime.get("candidates", candidate_id))
                    candidate["artifacts_digest"] = "tampered-digest"
                    changes = [{"table": "candidates", "id": candidate_id, "value": candidate}]
                else:
                    task = copy.deepcopy(runtime.get("tasks", "work"))
                    if name == "dependencies_digest":
                        task["spec"]["depends_on"] = ["other"]
                    elif name == "acceptance_digest":
                        task["spec"]["acceptance"].append(
                            {"id": "extra", "type": "file_exists", "path": "out/extra.txt"}
                        )
                    elif name == "rule_set_version":
                        task["rule_set_version"] = "2"
                    else:
                        task["spec_digest"] = "tampered-spec-digest"
                    changes = [{"table": "tasks", "id": "work", "value": task}]
                self.tamper(runtime, "c-m27-scope-tamper-" + name, changes)
                result = C.validate_c_owner_grant(runtime, grant["grant_id"])
                self.assertFalse(result["ok"], result)
                self.assertEqual(result["reason"], "owner_grant_binding_changed")
                self.assertEqual(result["details"].get("field"), name)

        # Wrong task: a grant for work cannot open a round for the other task.
        task_case = self.make_case(task_ids=("work", "other"), max_attempts=2)
        runtime = task_case["runtime"]
        self.start(task_case)
        self.expire_with_late_stop(task_case)
        grant = C.issue_c_owner_grant(
            runtime,
            key="c-m27-task-grant",
            task_id="work",
            action="new_round",
            host_claim=self.claim(task_case, role="project_owner", nonce="m27-task"),
            valid_until=self.clock.value + 600,
        )
        with self.assertRaises(C.CPolicyError) as wrong_task:
            C.start_c_round(
                runtime,
                key="c-m27-task-mismatch",
                task_id="other",
                thread_id="thread-other",
                turn_id="turn-other",
                target_session_id="session-other",
                writer_id=task_case["writer_id"],
                owner_grant_id=grant["grant_id"],
            )
        self.assertEqual(wrong_task.exception.reason, "owner_grant_task_mismatch")
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime.items("activity_attempts")
                    if row.get("task_id") == "other" and row.get("kind") == "worker"
                ]
            ),
            0,
        )

    # ------------------------------------------------------------------
    # M28 - auto continuation progress gate, three-continuation ceiling
    # ------------------------------------------------------------------
    def test_m28_auto_continuation_progress_and_limit(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id = started["attempt_id"]
        self.advance(10)
        self.quota_pause(case, "m28-q1")
        self.stop_proof(case, attempt_id)
        self.clear_blockers(case, "m28-1")
        first = C.continue_c_round(
            runtime,
            key="c-m28-cont-1",
            task_id="work",
            thread_id="thread-1",
            turn_id="turn-2",
            target_session_id="session-1",
            writer_id=case["writer_id"],
            mode="auto",
        )
        self.assertEqual(first["c_auto_continuations_used"], 1)

        self.advance(10)
        self.quota_pause(case, "m28-q2")
        self.stop_proof(case, C.read_c_state(runtime, "work")["attempt"]["attempt_id"])
        self.clear_blockers(case, "m28-2")
        with self.assertRaises(C.CPolicyError) as no_progress:
            C.continue_c_round(
                runtime,
                key="c-m28-cont-no-progress",
                task_id="work",
                thread_id="thread-1",
                turn_id="turn-no-progress",
                target_session_id="session-1",
                writer_id=case["writer_id"],
                mode="auto",
            )
        self.assertEqual(no_progress.exception.reason, "no_progress_since_last_auto")
        for invalid_kind in ("heartbeat", "cursor", "checkpoint_refresh"):
            with self.assertRaises(C.CPolicyError):
                C.record_c_progress(
                    runtime,
                    key=f"c-m28-invalid-{invalid_kind}",
                    task_id="work",
                    kind=invalid_kind,
                    digest="no-progress-" + invalid_kind,
                )
        C.record_c_progress(
            runtime,
            key="c-m28-progress-1",
            task_id="work",
            kind="controlled_step_receipt",
            digest="verified-step-1",
            claim=self.progress_claim("controlled_step_receipt", "verified-step-1"),
        )
        second = C.continue_c_round(
            runtime,
            key="c-m28-cont-2",
            task_id="work",
            thread_id="thread-1",
            turn_id="turn-3",
            target_session_id="session-1",
            writer_id=case["writer_id"],
            mode="auto",
        )
        self.assertEqual(second["c_auto_continuations_used"], 2)
        self.advance(10)
        self.quota_pause(case, "m28-q3")
        self.stop_proof(case, C.read_c_state(runtime, "work")["attempt"]["attempt_id"])
        self.clear_blockers(case, "m28-3")
        C.record_c_progress(
            runtime,
            key="c-m28-progress-2",
            task_id="work",
            kind="artifact_digest",
            digest="verified-artifact-2",
            claim=self.progress_claim("artifact_digest", "verified-artifact-2"),
        )
        third = C.continue_c_round(
            runtime,
            key="c-m28-cont-3",
            task_id="work",
            thread_id="thread-1",
            turn_id="turn-4",
            target_session_id="session-1",
            writer_id=case["writer_id"],
            mode="auto",
        )
        self.assertEqual(third["c_auto_continuations_used"], 3)
        self.advance(10)
        self.quota_pause(case, "m28-q4")
        self.stop_proof(case, C.read_c_state(runtime, "work")["attempt"]["attempt_id"])
        self.clear_blockers(case, "m28-4")
        C.record_c_progress(
            runtime,
            key="c-m28-progress-3",
            task_id="work",
            kind="verification_rule",
            digest="verified-rule-3",
            claim=self.progress_claim("verification_rule", "verified-rule-3"),
        )
        with self.assertRaises(C.CPolicyError) as limit:
            C.continue_c_round(
                runtime,
                key="c-m28-cont-4",
                task_id="work",
                thread_id="thread-1",
                turn_id="turn-5",
                target_session_id="session-1",
                writer_id=case["writer_id"],
                mode="auto",
            )
        self.assertEqual(limit.exception.reason, "auto_continuation_limit")
        manual_grant = C.issue_c_owner_grant(
            runtime,
            key="c-m28-manual-grant",
            task_id="work",
            action="manual_continuation",
            host_claim=self.claim(case, role="project_owner", nonce="m28-manual"),
            valid_until=self.clock.value + 600,
        )
        manual = C.continue_c_round(
            runtime,
            key="c-m28-cont-manual",
            task_id="work",
            thread_id="thread-1",
            turn_id="turn-manual",
            target_session_id="session-1",
            writer_id=case["writer_id"],
            mode="manual",
            owner_grant_id=manual_grant["grant_id"],
        )
        self.assertEqual(manual["c_auto_continuations_used"], 3)
        self.assertEqual(manual["c_manual_continuations_used"], 1)
        with self.assertRaises(C.CPolicyError):
            C.request_c_pause(
                runtime,
                key="c-m28-forged-network",
                task_id="work",
                source="network_error",
                reason="forged",
                source_event_id="fake",
            )
        with self.assertRaises(C.CPolicyError) as fake_quota:
            C.request_c_pause(
                runtime,
                key="c-m28-forged-quota",
                task_id="work",
                source="quota",
                reason="forged",
                source_event_id="no-observation",
            )
        self.assertEqual(fake_quota.exception.reason, "quota_observation_mismatch")

    def test_m28_ordinary_failure_retry_consumes_a_new_regular_round(self) -> None:
        case = self.make_case(max_attempts=2)
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id = started["attempt_id"]
        self.advance(10)
        C.revoke_c_attempt(
            runtime,
            key="c-m28-failure",
            attempt_id=attempt_id,
            reason="ordinary_worker_failure",
        )
        self.stop_proof(case, attempt_id)
        self.assertEqual(C.read_c_state(runtime, "work")["round"]["status"], "waiting")
        retried = C.retry_c_round_after_failure(
            runtime,
            key="c-m28-retry-ordinary",
            task_id="work",
            thread_id="thread-1",
            turn_id="turn-retry-1",
            target_session_id="session-1",
            writer_id=case["writer_id"],
        )
        self.assertNotEqual(retried["c_round_id"], started["c_round_id"])
        self.assertEqual(retried["c_remaining_ms"], 7_200_000)
        self.assertEqual(
            C.read_c_round(runtime, started["c_round_id"])["status"], "retired"
        )
        state = C.read_c_state(runtime, "work")
        self.assertEqual(state["task_state"]["regular_rounds_started"], 2)
        self.assertEqual(state["round"]["attempt_count"], 1)
        self.advance(10)
        C.revoke_c_attempt(
            runtime,
            key="c-m28-failure-2",
            attempt_id=retried["attempt_id"],
            reason="ordinary_worker_failure_2",
        )
        self.stop_proof(case, retried["attempt_id"])
        with self.assertRaises(C.CPolicyError) as exhausted:
            C.retry_c_round_after_failure(
                runtime,
                key="c-m28-retry-exhausted",
                task_id="work",
                thread_id="thread-1",
                turn_id="turn-retry-2",
                target_session_id="session-1",
                writer_id=case["writer_id"],
            )
        self.assertEqual(exhausted.exception.reason, "counts_exhausted")

        paused_case = self.make_case(max_attempts=2)
        paused_runtime = paused_case["runtime"]
        paused_started = self.start(
            paused_case, key="c-m28-paused-start", turn="turn-paused"
        )
        self.advance(10)
        self.quota_pause(paused_case, "m28-paused")
        self.stop_proof(paused_case, paused_started["attempt_id"])
        self.clear_blockers(paused_case, "m28-paused")
        with self.assertRaises(C.CPolicyError) as must_share:
            C.retry_c_round_after_failure(
                paused_runtime,
                key="c-m28-paused-retry",
                task_id="work",
                thread_id="thread-1",
                turn_id="turn-paused-retry",
                target_session_id="session-1",
                writer_id=paused_case["writer_id"],
            )
        self.assertEqual(must_share.exception.reason, "continuation_required")

    # ------------------------------------------------------------------
    # Additional safety: old APIs and old Worker cannot bypass C
    # ------------------------------------------------------------------
    def test_legacy_apis_and_old_worker_cannot_bypass_c_policy(self) -> None:
        case = self.make_case(max_attempts=3)
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id = started["attempt_id"]
        with self.assertRaises(C.CPolicyError) as old_start:
            runtime.start_worker("c-legacy-start", "work")
        self.assertEqual(old_start.exception.reason, "c_policy_managed")
        with self.assertRaises(C.CPolicyError) as old_pause:
            runtime.pause("c-legacy-pause", "work")
        self.assertEqual(old_pause.exception.reason, "c_policy_managed")
        with self.assertRaises(C.CPolicyError) as old_submit:
            runtime.submit_candidate("c-legacy-submit", attempt_id, [])
        self.assertEqual(old_submit.exception.reason, "c_policy_managed")
        with self.assertRaises(C.CPolicyError) as old_timeout:
            runtime.timeout("c-legacy-timeout", attempt_id)
        self.assertEqual(old_timeout.exception.reason, "c_deadline_not_reached")
        with self.assertRaises(C.CPolicyError) as old_b:
            start_controlled_worker(
                runtime,
                key="c-legacy-b-start",
                task_id="work",
                thread_id="thread-1",
                turn_id="turn-old-b",
                target_session_id="session-1",
                writer_id=case["writer_id"],
            )
        self.assertEqual(old_b.exception.reason, "c_policy_managed")
        legacy_worker = CodexWorker(
            runtime,
            binary=self.binary,
            cwd=self.workspace,
            version_probe=lambda _binary: "codex-cli 0.179.0",
            binding_id=started["binding_id"],
            writer_id=case["writer_id"],
            recovery_db=case["db_path"],
            ticket_id=started["ticket_id"],
            c_controlled=False,
        )
        with self.assertRaises(ValueError):
            legacy_worker.run(
                task_id="work",
                attempt_id=attempt_id,
                prompt="old worker must not run",
            )
        self.assertEqual(
            len(
                [
                    row
                    for row in runtime.items("activity_attempts")
                    if row.get("kind") == "worker"
                ]
            ),
            1,
        )

    # ------------------------------------------------------------------
    # Worker integration: ControlledTree launch and full stop proof
    # ------------------------------------------------------------------
    def test_worker_uses_controlled_tree_and_stop_proof(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        started = self.start(case)
        script = "\n".join(
            [
                "import sys, time",
                "sys.stdin.buffer.read()",
                "time.sleep(0.15)",
            ]
        )
        tree = ScriptTree(script)
        candidate_artifact = self.artifact("worker-candidate")
        worker = CodexWorker(
            runtime,
            binary=self.binary,
            cwd=self.workspace,
            c_controlled=True,
            c_tree_factory=lambda: tree,
            version_probe=lambda _binary: "codex-cli 0.179.0",
            poll_interval_seconds=0.005,
            hook_drain_seconds=0.0,
            run_timeout_seconds=0.01,  # must not cap a C worker
            binding_id=started["binding_id"],
            writer_id=case["writer_id"],
            recovery_db=case["db_path"],
            ticket_id=started["ticket_id"],
        )
        result = worker.run(
            task_id="work",
            attempt_id=started["attempt_id"],
            prompt="c tree integration",
            candidate_key="c-worker-candidate",
            candidate_artifacts=[candidate_artifact],
        )
        self.assertEqual(result["status"], "observed", result)
        self.assertTrue(result["candidate_submission"]["submitted"], result)
        self.assertTrue(result["c_tree_stop"]["stopped"])
        self.assertEqual(result["c_tree_stop"]["active_processes"], 0)
        self.assertGreaterEqual(tree.stop_calls, 1)
        self.assertTrue(tree.closed)
        self.assertEqual(runtime.get("tasks", "work")["status"], "verifying")
        self.assertTrue(C.read_c_attempt(runtime, started["attempt_id"])["stop_verified"])

    def test_worker_revocation_and_deadline_stop_whole_tree(self) -> None:
        for mode in ("revocation", "deadline"):
            with self.subTest(mode=mode):
                case = self.make_case(max_attempts=1)
                runtime = case["runtime"]
                started = self.start(
                    case, key=f"c-worker-{mode}-start", turn=f"turn-{mode}"
                )
                attempt_id = started["attempt_id"]
                auth = None
                if mode == "revocation":
                    auth = C.authorize_c_pause(
                        runtime,
                        key="c-worker-revocation-auth",
                        task_id="work",
                        attempt_id=attempt_id,
                        reason="live worker revocation",
                        host_claim=self.claim(case, role="operator", nonce="worker-revoke"),
                        valid_until=self.clock.value + 3600,
                    )
                script = "\n".join(
                    [
                        "import sys, time",
                        "sys.stdin.buffer.read()",
                        "time.sleep(10)",
                    ]
                )
                tree = ScriptTree(script)
                worker = CodexWorker(
                    runtime,
                    binary=self.binary,
                    cwd=self.workspace,
                    c_controlled=True,
                    c_tree_factory=lambda: tree,
                    version_probe=lambda _binary: "codex-cli 0.179.0",
                    poll_interval_seconds=0.005,
                    hook_drain_seconds=0.0,
                    run_timeout_seconds=0.01,
                    binding_id=started["binding_id"],
                    writer_id=case["writer_id"],
                    recovery_db=case["db_path"],
                    ticket_id=started["ticket_id"],
                )
                outcome: list[dict] = []

                def run_worker():
                    outcome.append(
                        worker.run(
                            task_id="work",
                            attempt_id=attempt_id,
                            prompt="c tree must be stopped",
                        )
                    )

                thread = threading.Thread(target=run_worker, daemon=True)
                thread.start()
                self.assertTrue(tree.launched.wait(5), "tree did not launch")
                if mode == "revocation":
                    C.request_c_pause(
                        runtime,
                        key="c-worker-live-revocation",
                        task_id="work",
                        source="operator",
                        reason="live worker revocation",
                        source_event_id=auth["auth_id"],
                    )
                else:
                    self.advance(7200.001)
                thread.join(5)
                self.assertFalse(thread.is_alive(), "worker did not stop after " + mode)
                result = outcome[0]
                self.assertEqual(result["status"], "observed", result)
                self.assertGreaterEqual(tree.stop_calls, 1)
                self.assertTrue(tree.closed)
                self.assertTrue(result["c_tree_stop"]["stopped"])
                self.assertEqual(result["c_tree_stop"]["active_processes"], 0)
                self.assertEqual(
                    result["c_control"]["block_reason"],
                    "authority_revoked" if mode == "revocation" else "deadline",
                )
                if mode == "revocation":
                    self.assertEqual(
                        C.read_c_state(runtime, "work")["round"]["status"],
                        "waiting",
                    )
                    self.assertTrue(
                        C.read_c_attempt(runtime, attempt_id)["stop_verified"]
                    )
                else:
                    self.assertEqual(
                        C.read_c_state(runtime, "work")["round"]["status"],
                        "expired",
                    )

    def test_candidate_files_are_read_verified_and_rechecked(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id = started["attempt_id"]

        good = self.artifact("file-good")
        wrong = copy.deepcopy(good)
        wrong["sha256"] = "0" * 64
        with self.assertRaises(C.CPolicyError) as mismatch:
            C.record_c_candidate(
                runtime,
                key="c-file-wrong-digest",
                attempt_id=attempt_id,
                artifacts=[wrong],
            )
        self.assertEqual(mismatch.exception.reason, "artifact_digest_mismatch")

        with self.assertRaises(C.CPolicyError) as missing:
            C.record_c_candidate(
                runtime,
                key="c-file-missing",
                attempt_id=attempt_id,
                artifacts=[{"path": "out/missing-file.txt", "sha256": "0" * 64}],
            )
        self.assertEqual(missing.exception.reason, "artifact_missing")

        outside = self.root / "outside-secret.txt"
        outside.write_bytes(b"outside-bytes")
        outside_digest = hashlib.sha256(b"outside-bytes").hexdigest()
        with self.assertRaises(C.CPolicyError) as escaped:
            C.record_c_candidate(
                runtime,
                key="c-file-escape",
                attempt_id=attempt_id,
                artifacts=[{"path": "../outside-secret.txt", "sha256": outside_digest}],
            )
        self.assertEqual(escaped.exception.reason, "artifact_path_escape")

        with self.assertRaises(C.CPolicyError) as absolute:
            C.record_c_candidate(
                runtime,
                key="c-file-absolute",
                attempt_id=attempt_id,
                artifacts=[{"path": str(outside.resolve()), "sha256": outside_digest}],
            )
        self.assertEqual(absolute.exception.reason, "artifact_path_escape")

        target_dir = self.root / "outside-linked-dir"
        target_dir.mkdir()
        secret = target_dir / "secret.txt"
        secret.write_bytes(b"linked-secret")
        link_dir = self.workspace / "out" / "linked-dir"
        link_dir.parent.mkdir(parents=True, exist_ok=True)
        created = False
        try:
            if os.name == "nt":
                completed = subprocess.run(
                    ["cmd", "/c", "mklink", "/J", str(link_dir), str(target_dir)],
                    capture_output=True,
                    text=True,
                )
                created = completed.returncode == 0
            else:
                os.symlink(target_dir, link_dir, target_is_directory=True)
                created = True
            if created:
                linked = {
                    "path": "out/linked-dir/secret.txt",
                    "sha256": hashlib.sha256(b"linked-secret").hexdigest(),
                }
                with self.assertRaises(C.CPolicyError) as linked_error:
                    C.record_c_candidate(
                        runtime,
                        key="c-file-link",
                        attempt_id=attempt_id,
                        artifacts=[linked],
                    )
                self.assertEqual(linked_error.exception.reason, "artifact_path_link")
        finally:
            if created:
                try:
                    os.rmdir(link_dir)
                except OSError:
                    pass
        self.assertTrue(created, "temporary directory link creation unavailable")

        locked = C.record_c_candidate(
            runtime,
            key="c-file-good-lock",
            attempt_id=attempt_id,
            artifacts=[good],
        )
        self.assertTrue(locked["locked"])
        good_path = self.workspace / good["path"]
        original_bytes = good_path.read_bytes()
        good_path.write_bytes(original_bytes + b"-mutated")
        with self.assertRaises(C.CPolicyError) as changed:
            self.stop_proof(case, attempt_id)
        self.assertEqual(changed.exception.reason, "candidate_file_changed")
        state = C.read_c_state(runtime, "work")
        self.assertEqual(state["round"]["status"], "active")
        self.assertFalse(state["attempt"]["stop_verified"])
        self.assertEqual(runtime.get("candidates", locked["candidate_id"])["status"], "locked")
        good_path.write_bytes(original_bytes)
        admitted = self.stop_proof(case, attempt_id)
        self.assertTrue(admitted["admitted"])
        self.assertEqual(runtime.get("tasks", "work")["status"], "verifying")

    def test_untrusted_progress_quota_and_stop_claims_are_rejected(self) -> None:
        case = self.make_case(max_attempts=2)
        runtime = case["runtime"]
        started = self.start(case)
        attempt_id = started["attempt_id"]

        with self.assertRaises(C.CPolicyError) as forged_progress:
            C.record_c_progress(
                runtime,
                key="c-trust-forged-progress",
                task_id="work",
                kind="controlled_step_receipt",
                digest="forged-digest",
                claim=self.progress_claim(
                    "controlled_step_receipt",
                    "forged-digest",
                    signature="model-self-signed",
                ),
            )
        self.assertEqual(forged_progress.exception.reason, "progress_not_verified")
        with self.assertRaises(C.CPolicyError) as no_claim:
            C.record_c_progress(
                runtime,
                key="c-trust-missing-progress-claim",
                task_id="work",
                kind="controlled_step_receipt",
                digest="forged-digest",
            )
        self.assertEqual(no_claim.exception.reason, "progress_claim_missing")
        C.install_c_progress_verifier(runtime, None)
        try:
            with self.assertRaises(C.CPolicyError) as no_progress_verifier:
                C.record_c_progress(
                    runtime,
                    key="c-trust-progress-verifier-missing",
                    task_id="work",
                    kind="controlled_step_receipt",
                    digest="verified-step",
                    claim=self.progress_claim(
                        "controlled_step_receipt", "verified-step"
                    ),
                )
            self.assertEqual(
                no_progress_verifier.exception.reason,
                "progress_verifier_unavailable",
            )
        finally:
            C.install_c_progress_verifier(runtime, self._progress_verifier)
        C.install_c_progress_verifier(
            runtime,
            lambda _claim: {
                "ok": True,
                "task_id": "work",
                "kind": "controlled_step_receipt",
                "digest": "different-digest",
            },
        )
        try:
            with self.assertRaises(C.CPolicyError) as mismatched_progress:
                C.record_c_progress(
                    runtime,
                    key="c-trust-mismatched-progress",
                    task_id="work",
                    kind="controlled_step_receipt",
                    digest="verified-step",
                    claim=self.progress_claim(
                        "controlled_step_receipt", "verified-step"
                    ),
                )
            self.assertEqual(
                mismatched_progress.exception.reason,
                "progress_verification_mismatch",
            )
        finally:
            C.install_c_progress_verifier(runtime, self._progress_verifier)
        self.assertEqual(C.read_c_state(runtime, "work")["round"]["progress_serial"], 0)

        resets_at = self.clock.value + 3600
        with self.assertRaises(C.CPolicyError) as forged_quota:
            C.record_c_quota_observation(
                runtime,
                key="c-trust-forged-quota",
                task_id="work",
                observation_key="forged-quota",
                allowed=False,
                resets_at=resets_at,
                used_percent=[100],
                claim=self.quota_claim(
                    "forged-quota",
                    resets_at=resets_at,
                    used_percent=[100],
                    signature="model-self-signed",
                ),
            )
        self.assertEqual(forged_quota.exception.reason, "quota_not_verified")
        C.install_c_quota_verifier(runtime, None)
        try:
            with self.assertRaises(C.CPolicyError) as no_quota_verifier:
                C.record_c_quota_observation(
                    runtime,
                    key="c-trust-quota-verifier-missing",
                    task_id="work",
                    observation_key="verified-quota",
                    allowed=False,
                    resets_at=resets_at,
                    used_percent=[100],
                    claim=self.quota_claim(
                        "verified-quota",
                        resets_at=resets_at,
                        used_percent=[100],
                    ),
                )
            self.assertEqual(
                no_quota_verifier.exception.reason, "quota_verifier_unavailable"
            )
        finally:
            C.install_c_quota_verifier(runtime, self._quota_verifier)
        self.assertIsNone(runtime.get("runtime_meta", "quota:work"))
        raw_quota = {
            "id": "quota:work",
            "task_id": "work",
            "observation_key": "raw-quota",
            "allowed": False,
            "resets_at": resets_at,
            "used_percent": [100],
            "observed_at": self.clock.value,
        }
        self.tamper(
            runtime,
            "c-trust-raw-quota-row",
            [{"table": "runtime_meta", "id": "quota:work", "value": raw_quota}],
        )
        with self.assertRaises(C.CPolicyError) as raw_quota_error:
            C.request_c_pause(
                runtime,
                key="c-trust-raw-quota-pause",
                task_id="work",
                source="quota",
                reason="self-reported quota",
                source_event_id="raw-quota",
            )
        self.assertEqual(
            raw_quota_error.exception.reason, "quota_observation_mismatch"
        )

        C.revoke_c_attempt(
            runtime,
            key="c-trust-revoke",
            attempt_id=attempt_id,
            reason="for stop attestation checks",
        )
        proof = self.proof(case, attempt_id)
        C.install_c_stop_verifier(runtime, None)
        try:
            with self.assertRaises(C.CPolicyError) as no_stop_verifier:
                C.record_c_stop_proof(
                    runtime,
                    key="c-trust-stop-no-verifier",
                    attempt_id=attempt_id,
                    proof=proof,
                )
            self.assertEqual(
                no_stop_verifier.exception.reason, "stop_verifier_unavailable"
            )
        finally:
            C.install_c_stop_verifier(runtime, self._stop_verifier)
        C.install_c_stop_verifier(runtime, lambda _proof: {"ok": False})
        try:
            with self.assertRaises(C.CPolicyError) as forged_stop:
                C.record_c_stop_proof(
                    runtime,
                    key="c-trust-stop-forged-verifier",
                    attempt_id=attempt_id,
                    proof=proof,
                )
            self.assertEqual(forged_stop.exception.reason, "stop_proof_not_verified")
        finally:
            C.install_c_stop_verifier(runtime, self._stop_verifier)
        C.install_c_stop_verifier(
            runtime,
            lambda _proof: {"ok": True, "proof_digest": "not-the-proof-digest"},
        )
        try:
            with self.assertRaises(C.CPolicyError) as mismatched_stop:
                C.record_c_stop_proof(
                    runtime,
                    key="c-trust-stop-mismatched-verifier",
                    attempt_id=attempt_id,
                    proof=proof,
                )
            self.assertEqual(
                mismatched_stop.exception.reason,
                "stop_proof_verification_mismatch",
            )
        finally:
            C.install_c_stop_verifier(runtime, self._stop_verifier)
        C.install_c_in_flight_provider(runtime, None)
        try:
            with self.assertRaises(C.CPolicyError) as no_in_flight:
                C.record_c_stop_proof(
                    runtime,
                    key="c-trust-stop-no-inflight",
                    attempt_id=attempt_id,
                    proof=proof,
                )
            self.assertEqual(
                no_in_flight.exception.reason, "in_flight_attestation_unavailable"
            )
        finally:
            C.install_c_in_flight_provider(runtime, self._in_flight_provider)
        C.install_c_in_flight_provider(
            runtime,
            lambda _context: {
                "verified": True,
                "in_flight_requests": [],
                "no_external_tools": False,
                "attestation_id": "unlabelled-empty",
            },
        )
        try:
            with self.assertRaises(C.CPolicyError) as empty_unverified:
                C.record_c_stop_proof(
                    runtime,
                    key="c-trust-stop-empty-inflight",
                    attempt_id=attempt_id,
                    proof=proof,
                )
            self.assertEqual(
                empty_unverified.exception.reason, "in_flight_empty_unverified"
            )
        finally:
            C.install_c_in_flight_provider(runtime, self._in_flight_provider)
        accepted = self.stop_proof(case, attempt_id)
        self.assertTrue(accepted["accepted"])
        self.assertFalse(accepted["admitted"])

    def test_worker_requires_trusted_in_flight_inventory(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        started = self.start(case)
        C.install_c_in_flight_provider(runtime, None)
        tree = ScriptTree(
            "\n".join(
                [
                    "import sys",
                    "sys.stdin.buffer.read()",
                ]
            )
        )
        worker = CodexWorker(
            runtime,
            binary=self.binary,
            cwd=self.workspace,
            c_controlled=True,
            c_tree_factory=lambda: tree,
            version_probe=lambda _binary: "codex-cli 0.179.0",
            poll_interval_seconds=0.005,
            hook_drain_seconds=0.0,
            binding_id=started["binding_id"],
            writer_id=case["writer_id"],
            recovery_db=case["db_path"],
            ticket_id=started["ticket_id"],
        )
        result = worker.run(
            task_id="work",
            attempt_id=started["attempt_id"],
            prompt="no trusted in-flight inventory",
            candidate_key="c-worker-no-inflight-candidate",
            candidate_artifacts=[self.artifact("worker-no-inflight")],
        )
        self.assertEqual(result["status"], "observed", result)
        self.assertIsNone(result["c_stop_proof"])
        self.assertFalse(result["candidate_submission"]["submitted"])
        self.assertEqual(
            result["c_control"]["proof_error"]["reason"],
            "in_flight_attestation_unavailable",
        )
        state = C.read_c_state(runtime, "work")
        self.assertEqual(state["round"]["status"], "active")
        self.assertFalse(state["attempt"]["stop_verified"])
        self.assertTrue(tree.closed)
        self.assertGreaterEqual(tree.stop_calls, 1)

    def test_worker_gate_exception_still_stops_and_closes_tree(self) -> None:
        case = self.make_case(max_attempts=1)
        runtime = case["runtime"]
        started = self.start(case)
        tree = ScriptTree(
            "\n".join(
                [
                    "import sys, time",
                    "sys.stdin.buffer.read()",
                    "time.sleep(10)",
                ]
            )
        )
        worker = CodexWorker(
            runtime,
            binary=self.binary,
            cwd=self.workspace,
            c_controlled=True,
            c_tree_factory=lambda: tree,
            version_probe=lambda _binary: "codex-cli 0.179.0",
            poll_interval_seconds=0.005,
            hook_drain_seconds=0.0,
            binding_id=started["binding_id"],
            writer_id=case["writer_id"],
            recovery_db=case["db_path"],
            ticket_id=started["ticket_id"],
        )
        errors: list[BaseException] = []

        def run_worker():
            try:
                worker.run(
                    task_id="work",
                    attempt_id=started["attempt_id"],
                    prompt="gate exception must stop the tree",
                )
            except BaseException as exc:
                errors.append(exc)

        thread = threading.Thread(target=run_worker, daemon=True)
        thread.start()
        self.assertTrue(tree.launched.wait(5), "tree did not launch")
        original_gate = C.c_worker_gate

        def exploding_gate(_runtime, _attempt_id):
            raise RuntimeError("injected gate error")

        C.c_worker_gate = exploding_gate
        try:
            thread.join(5)
            self.assertFalse(thread.is_alive(), "worker did not stop after gate error")
        finally:
            C.c_worker_gate = original_gate
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], RuntimeError)
        self.assertGreaterEqual(tree.stop_calls, 1)
        self.assertTrue(tree.closed)
        self.assertIsNotNone(tree.proc.poll())


if __name__ == "__main__":
    unittest.main()
