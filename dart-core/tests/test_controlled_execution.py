"""Local and real loopback-Temporal tests for the C/D/E controlled scheduler.

Every case is synthetic: temporary SQLite, controlled host responses, fake
clock and in-process DSH host.  Product code does not import this module.
"""

from __future__ import annotations

import asyncio
import ipaddress
import os
import threading
import time
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

from dart_core import c_control as C
from dart_core import d_handoff as D
from dart_core import e_review as E
from dart_core.controlled_execution import ControlledExecution
from dart_core.execution import LostActivityResult, TaskExecution, TaskHandlers
import test_d_handoff as d
import test_e_review as e


_ADDRESS = (os.environ.get("DART_TEMPORAL_ADDRESS") or "").strip()
_CLI = (os.environ.get("DART_TEMPORAL_CLI") or "").strip()


def _is_loopback_address(address):
    target = address if "://" in address else "tcp://" + address
    try:
        host = urlsplit(target).hostname
    except ValueError:
        return False
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _wait_until(predicate, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError("condition was not reached within %.1fs" % timeout)


def _make_fixture(case, *, opening_terms=None):
    """Create the same synthetic D+E case as test_f_joint without a scheduler."""

    t = d.DHandoffTests()
    t.setUp()
    case.addCleanup(t.doCleanups)
    case.addCleanup(t.tearDown)
    u = e.EReviewTests()
    u.setUp()
    case.addCleanup(u.doCleanups)
    case.addCleanup(u.tearDown)
    fixture = t.make_case(max_attempts=1)
    db = fixture["runtime"]
    u.clock = t.clock
    E.install_e_host_verifier(db, u.host_verifier, controlled_pilot=True)
    u.enable(db, d.PROJECT_ID)
    if opening_terms is not None:
        batch = u.freeze(
            db,
            ["work"],
            project_id=d.PROJECT_ID,
            include_clauses=False,
            include_overall=False,
            opening_terms={"work": opening_terms},
        )
        u.approve_items(db, batch["batch_id"])
    return t, u, fixture


def _handlers(produced):
    def produce(ctx):
        produced.append(ctx.attempt_id)
        raise AssertionError("legacy worker producer ran for a C-managed task")

    return {
        "fake-worker": TaskHandlers(
            produce=produce,
            verification_evidence=lambda _: {"verifier_ok": True},
        )
    }


class _TrustedAdapter:
    """Test-only implementation of the documented trusted local adapter."""

    def __init__(self, runtime, *, fixture, case, host):
        self.runtime = runtime
        self.fixture = fixture
        self.case = case
        self.host = host
        self.dispatches = []
        self.stop_requests = []
        self.probes = 0

    def first_dispatch(self, *, execution_id, task_id, task):
        self.dispatches.append((execution_id, task_id))
        return {
            "thread_id": "thread-1",
            "turn_id": "turn-1",
            "target_session_id": "session-1",
            "writer_id": self.case["writer_id"],
            "source": "dsh",
            "invocation": {},
        }

    def stop_proof(self, *, task_id, attempt_id):
        self.stop_requests.append(attempt_id)
        return self.fixture.proof(self.case, attempt_id)

    def quota_probe(self, handoff, now):
        self.probes += 1
        return self.fixture.allowed_probe_snapshot(now)

    def handoff_host(self):
        return self.host


def _capture_post_model(fixture, case, tag):
    """Same trusted quota denial capture as DHandoffTests.prepare_quota_handoff."""

    runtime = case["runtime"]
    if D.read_auto_mode(runtime, "work") is None:
        fixture.enable_auto(case)
    state = C.read_c_state(runtime, "work")
    attempt_id = state["attempt"]["attempt_id"]
    failed_at = float(fixture.clock.value)
    snapshot = fixture.quota_snapshot(
        failed_at + 1.0,
        allowed=False,
        five_hour_reset=failed_at + 1000.0,
        weekly_reset=failed_at + 5000.0,
        denial_id="deny-" + tag,
    )
    capture = D.capture_post_model_request(
        runtime,
        key="controlled-capture-" + tag,
        task_id="work",
        source_request_id="req-" + tag,
        thread_id="thread-1",
        turn_id="turn-1",
        attempt_id=attempt_id,
        failed_at=failed_at,
        server_time=failed_at - 2.0,
        snapshot=snapshot,
        account_id=d.ACCOUNT_ID,
        environment=d.ENVIRONMENT,
        bucket=d.BUCKET,
        denial_id="deny-" + tag,
    )
    assert capture.get("created"), capture
    handoff_id = capture["handoff_id"]
    return handoff_id, D.read_handoff(runtime, handoff_id)


def _run_in_thread(execution, job, sleep=None):
    box = {}
    if sleep is None:
        # Tests advance the fake clock from this thread.  Re-check the ledger
        # at a bounded real cadence instead of relying on the fake due time
        # having elapsed in real time.
        sleep = lambda seconds: time.sleep(min(seconds, 0.02))

    def target():
        try:
            box["result"] = execution.run_local(job, sleep=sleep)
        except BaseException as exc:  # surfaced by the asserting test thread
            box["error"] = exc

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    return thread, box


class _Stopped(Exception):
    pass


class ControlledBoundaryTests(unittest.TestCase):
    def test_trusted_adapter_is_checked_before_wiring(self):
        runtime = object()

        class Good:
            def __init__(self):
                self.runtime = runtime

            def first_dispatch(self, **kwargs):
                return {}

            def stop_proof(self, **kwargs):
                return None

            def quota_probe(self, handoff, now):
                return None

            def handoff_host(self):
                return None

        ControlledExecution(runtime, Good(), owner="boundary")
        with self.assertRaises(ValueError):
            ControlledExecution(object(), Good(), owner="boundary")
        bad = Good()
        bad.stop_proof = None
        with self.assertRaises(TypeError):
            ControlledExecution(runtime, bad, owner="boundary")
        with self.assertRaises(ValueError):
            ControlledExecution(runtime, Good(), owner="  ")

    def test_policy_binder_rejects_a_hidden_policy_swap(self):
        from types import SimpleNamespace

        runtime = object()

        class Good:
            def __init__(self):
                self.runtime = runtime

            def enabled(self, task_id):
                return False

            def next_step(self, *args, **kwargs):
                return None

            def run_stage(self, *args, **kwargs):
                return {}

            def first_dispatch(self, **kwargs):
                return {}

            def stop_proof(self, **kwargs):
                return None

            def quota_probe(self, handoff, now):
                return None

            def handoff_host(self):
                return None

        from dart_core.execution import TaskExecution

        # bind_controlled's validation does not need a live ledger.
        execution = SimpleNamespace(controlled=None, runtime=runtime)
        TaskExecution.bind_controlled(execution, Good())
        with self.assertRaises(ValueError):
            TaskExecution.bind_controlled(execution, Good())
        bad = Good()
        bad.runtime = object()
        with self.assertRaises(ValueError):
            TaskExecution.bind_controlled(SimpleNamespace(controlled=None, runtime=runtime), bad)


class ControlledExecutionLocalTests(unittest.TestCase):
    def _stack(self, opening_terms, *, owner="controlled-local"):
        t, u, case = _make_fixture(self, opening_terms=opening_terms)
        runtime = case["runtime"]
        host = d.FakeDSHHost(t.clock, workspace=str(t.workspace))
        adapter = _TrustedAdapter(runtime, fixture=t, case=case, host=host)
        control = ControlledExecution(runtime, adapter, owner=owner)
        produced = []
        execution = TaskExecution(
            runtime, _handlers(produced), poll_seconds=0.02, controlled=control
        )
        return t, u, case, host, adapter, control, produced, execution

    def test_local_controlled_round_trip_uses_durable_state_and_e_authorization(self):
        t, u, case, host, adapter, control, produced, execution = self._stack(
            {"allow_quota_resume": True}
        )
        runtime = case["runtime"]
        job = execution.enqueue("one", "work", backend="local")
        thread, box = _run_in_thread(execution, job)
        _wait_until(lambda: C.read_c_state(runtime, "work").get("round") is not None)
        first = C.read_c_state(runtime, "work")
        first_attempt = first["attempt"]["attempt_id"]
        self.assertEqual(first["round"]["status"], "active")
        self.assertEqual(first["remaining_ms"], 7_200_000)
        self.assertEqual(len(adapter.dispatches), 1)

        t.advance(10)
        t.quota_pause(case, "local")
        _wait_until(
            lambda: (C.read_c_state(runtime, "work")["round"] or {}).get("status")
            == "waiting"
        )
        paused = C.read_c_state(runtime, "work")
        self.assertEqual(paused["remaining_ms"], 7_190_000)
        self.assertFalse(paused["round"]["timing"]["running"])
        self.assertEqual(len(adapter.stop_requests), 1)

        handoff_id, handoff = _capture_post_model(t, case, "local")
        self.assertEqual(handoff["status"], "pending_recheck")
        due_at = handoff["due_at"]
        t.set_time(due_at - 0.05)
        time.sleep(0.05)
        t.set_time(due_at)
        _wait_until(lambda: D.read_handoff(runtime, handoff_id)["status"] == "continued")

        resumed = C.read_c_state(runtime, "work")
        second_attempt = resumed["attempt"]["attempt_id"]
        self.assertNotEqual(first_attempt, second_attempt)
        self.assertEqual(resumed["round"]["status"], "active")
        self.assertEqual(resumed["remaining_ms"], 7_190_000)
        self.assertFalse(C.c_tool_gate(runtime, first_attempt)["allowed"])
        self.assertTrue(C.c_tool_gate(runtime, second_attempt)["allowed"])
        self.assertGreaterEqual(adapter.probes, 1)
        self.assertEqual(host.counts, {"enqueue": 1, "create": 1, "notify": 1})

        C.record_c_progress(
            runtime,
            key="controlled-local-progress-1",
            task_id="work",
            kind="controlled_step_receipt",
            digest="local-step-1",
            claim=t.progress_claim("controlled_step_receipt", "local-step-1"),
        )
        _wait_until(lambda: D.read_handoff(runtime, handoff_id)["status"] == "started")
        self.assertEqual(resumed["round"]["auto_continuations_used"], 1)
        auth = u.only_authorization(runtime, "work")
        self.assertEqual(auth["used_starts"], 1)
        self.assertEqual(len(auth["quota_resumes"]), 1)
        self.assertEqual(produced, [])
        self.assertTrue(runtime.store.read_consistent_state()["cache_matches_ledger"])

        # Let the 7,190-second remaining budget expire: the scheduler must
        # settle once, observe task failure and finish the execution.
        t.advance(7200)
        thread.join(15)
        self.assertFalse(thread.is_alive())
        self.assertIsNone(box.get("error"), box.get("error"))
        result = box["result"]
        self.assertEqual(result["task_status"], "failed")
        self.assertEqual(result["outcome"], "failed")
        self.assertEqual(C.read_c_state(runtime, "work")["round"]["status"], "expired")

    def _rejection(self, opening_terms, *, revoke=False):
        t, u, case, host, adapter, control, produced, execution = self._stack(
            opening_terms
        )
        runtime = case["runtime"]
        job = execution.enqueue("one", "work", backend="local")
        thread, box = _run_in_thread(execution, job)
        _wait_until(lambda: C.read_c_state(runtime, "work").get("round") is not None)
        t.advance(10)
        t.quota_pause(case, "reject")
        _wait_until(
            lambda: (C.read_c_state(runtime, "work")["round"] or {}).get("status")
            == "waiting"
        )
        handoff_id, handoff = _capture_post_model(t, case, "reject")
        if revoke:
            auth = u.only_authorization(runtime, "work")
            u.revoke_authorization(
                runtime, "work", auth["authorization_id"], key="controlled-revoke"
            )
        t.set_time(handoff["due_at"])
        thread.join(15)
        self.assertFalse(thread.is_alive())
        self.assertIsNone(box.get("error"), box.get("error"))
        result = box["result"]
        self.assertEqual(result["outcome"], "manual_review")
        self.assertEqual(result["task_status"], "blocked")
        self.assertEqual(host.counts, {"enqueue": 0, "create": 0, "notify": 0})
        self.assertEqual(D.read_handoff(runtime, handoff_id)["status"], "manual_review")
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
        self.assertEqual(u.only_authorization(runtime, "work")["used_starts"], 1)
        self.assertEqual(produced, [])

    def test_local_implicit_quota_resume_is_rejected_at_the_due_recheck(self):
        self._rejection({})

    def test_local_revoked_e_authorization_is_rejected_before_host_delivery(self):
        self._rejection({"allow_quota_resume": True}, revoke=True)

    def test_local_revocation_after_receipt_stops_before_continuation(self):
        t, u, case, host, adapter, control, produced, execution = self._stack(
            {"allow_quota_resume": True}
        )
        runtime = case["runtime"]
        original_notify = host.new_thread_received
        revoked = []

        def notify(*args, **kwargs):
            receipt = original_notify(*args, **kwargs)
            if not revoked:
                auth = u.only_authorization(runtime, "work")
                u.revoke_authorization(
                    runtime, "work", auth["authorization_id"], key="controlled-late"
                )
                revoked.append(True)
            return receipt

        host.new_thread_received = notify
        job = execution.enqueue("one", "work", backend="local")
        thread, box = _run_in_thread(execution, job)
        _wait_until(lambda: C.read_c_state(runtime, "work").get("round") is not None)
        t.advance(10)
        t.quota_pause(case, "late")
        _wait_until(
            lambda: (C.read_c_state(runtime, "work")["round"] or {}).get("status")
            == "waiting"
        )
        handoff_id, handoff = _capture_post_model(t, case, "late")
        t.set_time(handoff["due_at"])
        thread.join(15)
        self.assertFalse(thread.is_alive())
        self.assertIsNone(box.get("error"), box.get("error"))
        result = box["result"]
        self.assertEqual(result["outcome"], "manual_review")
        self.assertEqual(host.counts, {"enqueue": 1, "create": 1, "notify": 1})
        row = D.read_handoff(runtime, handoff_id)
        self.assertEqual(row["status"], "manual_review")
        self.assertEqual(len(row["progress_digests_at_capture"] or []), 0)
        state = C.read_c_state(runtime, "work")
        self.assertEqual(len(state["round"]["attempt_ids"]), 1)
        self.assertEqual(state["remaining_ms"], 7_190_000)
        self.assertEqual(revoked, [True])
        self.assertEqual(produced, [])

    def test_local_c_managed_task_without_policy_adapter_never_falls_back(self):
        t, u, case = _make_fixture(self, opening_terms={"allow_quota_resume": True})
        runtime = case["runtime"]
        produced = []
        execution = TaskExecution(runtime, _handlers(produced), poll_seconds=0.01)
        job = execution.enqueue("one", "work", backend="local")
        result = execution.run_local(job)
        self.assertEqual(result["outcome"], "controlled_adapter_required")
        self.assertEqual(produced, [])
        self.assertEqual(
            [
                row
                for row in runtime.items("activity_attempts")
                if row.get("kind") == "worker"
            ],
            [],
        )
        self.assertIsNone(C.read_c_state(runtime, "work").get("round"))

    def test_local_lost_controlled_activity_result_replays_without_a_second_dispatch(self):
        t, u, case, host, adapter, control, produced, execution = self._stack(
            {"allow_quota_resume": True}
        )
        runtime = case["runtime"]
        job = execution.enqueue("one", "work", backend="local")
        step = execution.next_step(job["id"], job["id"])
        self.assertEqual(step["stage"], "controlled")
        self.assertEqual(step["action"], "first_dispatch")
        self.assertGreaterEqual(step["attempts"], 2)
        call = dict(step, execution_id=job["id"], task_id="work", batch=1)
        execution.run_stage(call, 1)
        self.assertEqual(len(adapter.dispatches), 1)
        with self.assertRaises(LostActivityResult):
            execution.run_stage(call, 1)
        execution.run_stage(call, 2)
        self.assertEqual(len(adapter.dispatches), 1)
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

    def test_local_first_dispatch_rejected_without_an_e_opening_authorization(self):
        t, u, case, host, adapter, control, produced, execution = self._stack(None)
        runtime = case["runtime"]
        job = execution.enqueue("one", "work", backend="local")
        thread, box = _run_in_thread(execution, job)
        thread.join(15)
        self.assertFalse(thread.is_alive())
        self.assertIsNone(box.get("error"), box.get("error"))
        result = box["result"]
        self.assertEqual(result["outcome"], "rejected:opening_authorization_missing")
        self.assertIsNone(C.read_c_state(runtime, "work").get("round"))
        self.assertEqual(produced, [])
        self.assertEqual(
            [
                row
                for row in runtime.items("activity_attempts")
                if row.get("kind") == "worker"
            ],
            [],
        )
        self.assertEqual(host.counts, {"enqueue": 0, "create": 0, "notify": 0})

    def test_local_restart_after_capture_resumes_without_a_second_first_dispatch(self):
        t, u, case, host, adapter, control, produced, execution = self._stack(
            {"allow_quota_resume": True}
        )
        runtime = case["runtime"]
        job = execution.enqueue("one", "work", backend="local")
        stop = threading.Event()

        def sleep(seconds):
            if stop.is_set():
                raise _Stopped()
            time.sleep(min(seconds, 0.02))

        thread, box = _run_in_thread(execution, job, sleep=sleep)
        _wait_until(lambda: C.read_c_state(runtime, "work").get("round") is not None)
        t.advance(10)
        t.quota_pause(case, "restart")
        _wait_until(
            lambda: (C.read_c_state(runtime, "work")["round"] or {}).get("status")
            == "waiting"
        )
        handoff_id, handoff = _capture_post_model(t, case, "restart")
        stop.set()
        thread.join(15)
        self.assertFalse(thread.is_alive())
        self.assertIsInstance(box.get("error"), _Stopped)

        reopened = t.reopen(case)
        E.install_e_host_verifier(reopened, u.host_verifier, controlled_pilot=True)
        t.open_gate(reopened, "controlled-restart")
        host2 = d.FakeDSHHost(t.clock, workspace=str(t.workspace))
        adapter2 = _TrustedAdapter(reopened, fixture=t, case=case, host=host2)
        control2 = ControlledExecution(reopened, adapter2, owner="controlled-local-restart")
        produced2 = []
        execution2 = TaskExecution(
            reopened, _handlers(produced2), poll_seconds=0.02, controlled=control2
        )
        t.set_time(handoff["due_at"])
        thread2, box2 = _run_in_thread(execution2, job)
        _wait_until(lambda: D.read_handoff(reopened, handoff_id)["status"] == "continued")
        self.assertEqual(adapter2.dispatches, [])
        self.assertGreaterEqual(adapter2.probes, 1)
        self.assertEqual(host2.counts, {"enqueue": 1, "create": 1, "notify": 1})
        state = C.read_c_state(reopened, "work")
        C.record_c_progress(
            reopened,
            key="controlled-local-restart-progress",
            task_id="work",
            kind="controlled_step_receipt",
            digest="restart-step-1",
            claim=t.progress_claim("controlled_step_receipt", "restart-step-1"),
        )
        _wait_until(lambda: D.read_handoff(reopened, handoff_id)["status"] == "started")
        self.assertEqual(state["round"]["auto_continuations_used"], 1)
        self.assertEqual(state["remaining_ms"], 7_190_000)
        self.assertEqual(produced2, [])
        self.assertTrue(reopened.store.read_consistent_state()["cache_matches_ledger"])

        t.advance(7200)
        thread2.join(15)
        self.assertFalse(thread2.is_alive())
        self.assertIsNone(box2.get("error"), box2.get("error"))
        self.assertEqual(box2["result"]["outcome"], "failed")


@unittest.skipUnless(
    _ADDRESS or _CLI,
    "set DART_TEMPORAL_ADDRESS or DART_TEMPORAL_CLI for the real loopback service",
)
class ControlledExecutionTemporalTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        if _ADDRESS and not _is_loopback_address(_ADDRESS):
            self.fail("DART_TEMPORAL_ADDRESS must be a loopback host:port")
        from temporalio.client import Client
        from temporalio.testing import WorkflowEnvironment

        if _ADDRESS:
            self.client = await Client.connect(_ADDRESS)
        else:
            environment = await self.enterAsyncContext(
                await WorkflowEnvironment.start_local(dev_server_existing_path=_CLI)
            )
            self.client = environment.client
        self.queue = "dart-controlled-" + uuid.uuid4().hex
        self.executor = self.enterContext(ThreadPoolExecutor(max_workers=8))

    async def _wait(self, predicate, timeout=25):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.02)
        self.fail("condition was not reached within %.1fs" % timeout)

    def _stack(self, opening_terms):
        from dart_core.temporal_backend import TemporalBackend

        t, u, case = _make_fixture(self, opening_terms=opening_terms)
        runtime = case["runtime"]
        host = d.FakeDSHHost(t.clock, workspace=str(t.workspace))
        adapter = _TrustedAdapter(runtime, fixture=t, case=case, host=host)
        control = ControlledExecution(
            runtime, adapter, owner="controlled-temporal-" + uuid.uuid4().hex
        )
        produced = []
        execution = TaskExecution(
            runtime, _handlers(produced), poll_seconds=0.2, controlled=control
        )
        backend = TemporalBackend(self.client, execution, self.queue, controlled=control)
        return t, u, case, host, adapter, control, produced, execution, backend

    async def test_temporal_round_trip_uses_durable_timers_and_replays(self):
        from temporalio.api.enums.v1 import EventType
        from temporalio.worker import Replayer

        from dart_core.temporal_backend import TaskWorkflow

        t, u, case, host, adapter, control, produced, execution, backend = self._stack(
            {"allow_quota_resume": True}
        )
        runtime = case["runtime"]
        async with backend.worker(self.executor):
            handle = await backend.submit("one", "work")
            await self._wait(
                lambda: C.read_c_state(runtime, "work").get("round") is not None
            )
            first = C.read_c_state(runtime, "work")
            first_attempt = first["attempt"]["attempt_id"]
            self.assertEqual(first["round"]["status"], "active")
            self.assertEqual(first["remaining_ms"], 7_200_000)

            t.advance(10)
            t.quota_pause(case, "temporal")
            await self._wait(
                lambda: (C.read_c_state(runtime, "work")["round"] or {}).get("status")
                == "waiting"
            )
            self.assertEqual(C.read_c_state(runtime, "work")["remaining_ms"], 7_190_000)
            handoff_id, handoff = _capture_post_model(t, case, "temporal")
            history = await handle.fetch_history()
            baseline_timers = sum(
                1
                for event in history.events
                if event.event_type == EventType.EVENT_TYPE_TIMER_STARTED
            )
            t.set_time(handoff["due_at"] - 0.6)
            timer_deadline = time.monotonic() + 10
            while True:
                history = await handle.fetch_history()
                if (
                    sum(
                        1
                        for event in history.events
                        if event.event_type == EventType.EVENT_TYPE_TIMER_STARTED
                    )
                    > baseline_timers
                ):
                    break
                if time.monotonic() > timer_deadline:
                    self.fail("the workflow did not arm a durable wait timer")
                await asyncio.sleep(0.02)
            t.set_time(handoff["due_at"])
            await self._wait(
                lambda: D.read_handoff(runtime, handoff_id)["status"] == "continued"
            )
            resumed = C.read_c_state(runtime, "work")
            self.assertNotEqual(resumed["attempt"]["attempt_id"], first_attempt)
            self.assertEqual(resumed["remaining_ms"], 7_190_000)
            self.assertFalse(C.c_tool_gate(runtime, first_attempt)["allowed"])
            self.assertTrue(
                C.c_tool_gate(runtime, resumed["attempt"]["attempt_id"])["allowed"]
            )
            self.assertEqual(host.counts, {"enqueue": 1, "create": 1, "notify": 1})
            self.assertGreaterEqual(adapter.probes, 1)

            C.record_c_progress(
                runtime,
                key="controlled-temporal-progress-1",
                task_id="work",
                kind="controlled_step_receipt",
                digest="temporal-step-1",
                claim=t.progress_claim("controlled_step_receipt", "temporal-step-1"),
            )
            await self._wait(
                lambda: D.read_handoff(runtime, handoff_id)["status"] == "started"
            )
            auth = u.only_authorization(runtime, "work")
            self.assertEqual(auth["used_starts"], 1)
            self.assertEqual(len(auth["quota_resumes"]), 1)
            self.assertEqual(produced, [])

            t.advance(7200)
            result = await asyncio.wait_for(handle.result(), 30)
            self.assertEqual(result["task_status"], "failed", result)
            self.assertEqual(result["outcome"], "failed", result)
            history = await handle.fetch_history()
            types = [event.event_type for event in history.events]
            self.assertGreater(
                types.count(EventType.EVENT_TYPE_TIMER_STARTED), 0, result
            )
            self.assertGreater(
                types.count(EventType.EVENT_TYPE_TIMER_FIRED), 0, result
            )
            self.assertEqual(
                types.count(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED), 1
            )
            await Replayer(workflows=[TaskWorkflow]).replay_workflow(history)

            worker_attempts = [
                row
                for row in runtime.items("activity_attempts")
                if row.get("kind") == "worker"
            ]
            duplicate = await backend.submit("one", "work")
            self.assertEqual(await duplicate.result(), result)
            self.assertEqual(
                len(
                    [
                        row
                        for row in runtime.items("activity_attempts")
                        if row.get("kind") == "worker"
                    ]
                ),
                len(worker_attempts),
            )

    async def test_temporal_without_explicit_quota_resume_ends_in_manual_review(self):
        t, u, case, host, adapter, control, produced, execution, backend = self._stack({})
        runtime = case["runtime"]
        async with backend.worker(self.executor):
            handle = await backend.submit("one", "work")
            await self._wait(
                lambda: C.read_c_state(runtime, "work").get("round") is not None
            )
            t.advance(10)
            t.quota_pause(case, "temporal-reject")
            await self._wait(
                lambda: (C.read_c_state(runtime, "work")["round"] or {}).get("status")
                == "waiting"
            )
            handoff_id, handoff = _capture_post_model(t, case, "temporal-reject")
            t.set_time(handoff["due_at"])
            result = await asyncio.wait_for(handle.result(), 30)
            self.assertEqual(result["outcome"], "manual_review", result)
            self.assertEqual(result["task_status"], "blocked", result)
            self.assertEqual(host.counts, {"enqueue": 0, "create": 0, "notify": 0})
            self.assertEqual(
                D.read_handoff(runtime, handoff_id)["status"], "manual_review"
            )
            self.assertEqual(u.only_authorization(runtime, "work")["used_starts"], 1)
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
            self.assertEqual(produced, [])
