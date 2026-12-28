"""The same domain cases against the local scheduler and a real Temporal service."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest
import uuid

from dart_core.execution import ActivityFailure, LostActivityResult, TaskExecution, TaskHandlers
from dart_core.quota import QuotaSnapshot, SessionTarget, apply_observation, session_action
from dart_core.runtime import LocalRuntime
from test_runtime import ARTIFACT, FakeVerifier, make_plan


class Cases:
    async def prepare(self, produce, *, verify=None, windows=None, quota=None, change_spec=None):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.db = Path(root) / "dart.sqlite"
        self.runtime = self.enterContext(LocalRuntime(self.db, root, trusted_verifier=FakeVerifier()))
        plan = make_plan()
        spec = plan["tasks"][0]
        spec["max_attempts"] = 3
        spec["retry_policy"] = {"initial_interval_seconds": 0.0}
        if change_spec:
            change_spec(spec)
        self.runtime.load_plan("plan", plan)
        self.handler = TaskHandlers(produce)
        if verify:
            self.handler.verification_evidence = verify
        else:
            self.handler.verification_evidence = lambda _: {"verifier_ok": True}
        if windows:
            self.handler.dedupe_windows = windows
        self.handler.quota = quota
        self.execution = TaskExecution(self.runtime, {"fake-worker": self.handler}, poll_seconds=0.15)

    async def test_retry_preserves_candidate_during_verifier_retry(self):
        verifies = []
        work = []

        def produce(ctx):
            work.append(ctx.attempt_id)
            if len(work) == 1:
                raise ActivityFailure("temporary")
            return [ARTIFACT]

        def verify(ctx):
            verifies.append(ctx.attempt_id)
            if len(verifies) == 1:
                raise ActivityFailure("temporary")
            return {"verifier_ok": True}

        await self.prepare(produce, verify=verify)
        result = await self.run_scheduled()
        self.assertEqual(result["task_status"], "completed")
        self.assertEqual(len(set(work + verifies)), 4)
        self.assertEqual(self.runtime.get("tasks", "work")["candidate_generation"], 2)
        self.assertEqual({self.runtime.get("activity_attempts", a)["candidate_generation"]
                          for a in verifies}, {2})

    async def test_permanent_failure_respects_dart_policy(self):
        calls = []

        def produce(ctx):
            calls.append(ctx.attempt_id)
            raise ActivityFailure("permanent")

        await self.prepare(produce, change_spec=lambda spec:
                           spec["retry_policy"].update(non_retryable_error_codes=["permanent"]))
        self.assertEqual((await self.run_scheduled())["task_status"], "failed")
        self.assertEqual(len(calls), 1)

    async def b08(self, mode):
        calls = []
        applications = set()
        effect_id = None
        deadline = None

        def windows(_):
            if mode == "blocked":
                return {}
            return {effect_id: {"dedupe_until": deadline + 20, "acceptance_deadline": deadline}}

        def sender():
            calls.append("external-op")
            applications.add("external-op")

        def produce(ctx):
            nonlocal effect_id, deadline
            effect = ctx.runtime.prepare_effect(ctx.command + ":prepare", ctx.attempt_id,
                                                "external-op", {"number": 1})
            effect_id = effect["effect_id"]
            if deadline is None:
                deadline = ctx.runtime.clock() + (30 if mode != "expired" else -1)
            if len(calls):
                self.assertEqual(ctx.runtime.get("effects", effect_id)["outcome"], "unknown")
            result = ctx.send(effect_id, sender)
            self.assertTrue(result["dispatched"])
            if len(calls) == 1:
                raise LostActivityResult()
            ctx.runtime.record_effect_receipt(ctx.command + ":receipt", effect_id, "effective",
                                              ctx.attempt_id, evidence={"external": "receipt"})
            return [ARTIFACT]

        await self.prepare(produce, windows=windows)
        result = await self.run_scheduled()
        self.assertEqual(result["task_status"], "completed" if mode == "allowed" else "reconciliation_required")
        self.assertEqual(len(calls), 2 if mode == "allowed" else 1)
        self.assertEqual(len(applications), 1)
        self.assertEqual(len(self.runtime.rows("effect_authorizations")), len(calls))
        entries = [row for row in self.runtime.rows("activities") if row.get("stage") == "work"]
        self.assertEqual(sorted(row["native_attempt_hint"] for row in entries), [1, 2])

    async def test_b08_unknown_blocks(self):
        await self.b08("blocked")

    async def test_b08_dedupe_grants_one_new_send(self):
        await self.b08("allowed")

    async def test_b08_expired_window_blocks(self):
        await self.b08("expired")

    async def test_quota_pause_and_durable_resume(self):
        observed = threading.Event()
        allowed = threading.Event()
        calls = []

        def quota():
            observed.set()
            return QuotaSnapshot(allowed.is_set(), None, (5 if allowed.is_set() else 100,))

        def produce(ctx):
            calls.append(ctx.attempt_id)
            return [ARTIFACT]

        await self.prepare(produce, quota=quota)
        running = asyncio.create_task(self.run_scheduled())
        await self.wait_for(lambda: self.runtime.get("tasks", "work").get("pause_requested"))
        checkpoint = self.runtime.checkpoint_status()
        self.assertFalse(calls)
        self.assertEqual(checkpoint["status"], "valid")
        allowed.set()
        result = await asyncio.wait_for(running, 25)
        self.assertEqual(result["task_status"], "completed")
        self.assertEqual(len(calls), 1)
        self.assertTrue(observed.is_set())

    async def test_cancel_before_acceptance(self):
        started = threading.Event()
        release = threading.Event()

        def verify(ctx):
            started.set()
            if not release.wait(15):
                raise AssertionError("cancellation command was not delivered")
            return {"verifier_ok": True}

        await self.prepare(lambda _: [ARTIFACT], verify=verify)
        running = asyncio.create_task(self.run_scheduled())
        try:
            await self.wait_for(started.is_set)
            await self.cancel()
        finally:
            release.set()
        self.assertEqual((await asyncio.wait_for(running, 25))["task_status"], "cancelled")
        self.assertFalse(self.runtime.rows("verifications"))

    async def test_acceptance_before_cancel_is_preserved(self):
        await self.prepare(lambda _: [ARTIFACT])
        self.assertEqual((await self.run_scheduled())["task_status"], "completed")
        self.assertEqual((await self.cancel())["outcome"], "too_late")

    async def test_timeout_closes_old_attempt_and_retries(self):
        calls = []
        release = threading.Event()

        def produce(ctx):
            calls.append(ctx.attempt_id)
            if len(calls) == 1:
                release.wait(10)
            else:
                release.set()
            return [ARTIFACT]

        await self.prepare(produce, change_spec=lambda spec: spec.update(timeout_seconds=1))
        try:
            result = await self.run_scheduled()
        finally:
            release.set()
        self.assertEqual(result["task_status"], "completed")
        self.assertEqual(len(calls), 2)
        self.assertEqual(self.runtime.get("activity_attempts", calls[0])["status"], "timed_out")
        self.assertEqual(self.runtime.get("tasks", "work")["candidate_generation"], 2)

    async def wait_for(self, predicate, timeout=15):
        async with asyncio.timeout(timeout):
            while not predicate():
                await asyncio.sleep(0.025)


class LocalCases(Cases, unittest.IsolatedAsyncioTestCase):
    async def run_scheduled(self):
        self.job = self.execution.enqueue("one", "work", backend="local")
        return await asyncio.to_thread(self.execution.run_local, self.job)

    async def cancel(self):
        return self.execution.request_cancel(self.job["id"], "test")

    async def test_operator_pause_survives_fresh_quota(self):
        await self.prepare(lambda _: [ARTIFACT])
        apply_observation(self.runtime, "work", QuotaSnapshot(False, None, (100,)))
        self.runtime.pause("operator-pause", "work")
        apply_observation(self.runtime, "work", QuotaSnapshot(True, None, (5,)))
        task = self.runtime.get("tasks", "work")
        self.assertTrue(task["pause_requested"])
        self.assertEqual(task["pause_source"], "operator")

    async def test_resume_requires_dart_thread_binding_and_current_checkpoint(self):
        from dart_core.codex_events import ingest_observation

        await self.prepare(lambda _: [ARTIFACT])
        attempt = self.runtime.start_worker("first", "work")
        ingest_observation(
            self.runtime, task_id="work", attempt_id=attempt["attempt_id"],
            candidate_generation=attempt["candidate_generation"], run_id="codex-run",
            source="codex-exec", observation_id="1",
            event={"kind": "thread.started", "thread_id": "thread-a"},
        )
        self.runtime.timeout("interrupted", attempt["attempt_id"])
        checkpoint = self.runtime.checkpoint_status()["checkpoint_id"]

        def choose(thread_id, status, checkpoint_id):
            target = SessionTarget.from_codex(
                {"thread": {"id": thread_id, "status": {"type": status}}}, checkpoint_id,
            )
            return session_action(
                self.runtime, "work", thread_id=target.thread_id,
                thread_status=target.status, checkpoint_id=target.checkpoint_id,
            )

        self.assertEqual(choose("thread-a", "notLoaded", checkpoint), "resume")
        self.assertEqual(choose("thread-a", "active", checkpoint), "wait")
        self.assertEqual(choose("thread-b", "idle", checkpoint), "new")
        self.assertEqual(choose("thread-a", "idle", "old-checkpoint"), "new")


@unittest.skipUnless(os.environ.get("DART_TEMPORAL_CLI") or os.environ.get("DART_TEMPORAL_ADDRESS"),
                     "set DART_TEMPORAL_CLI or DART_TEMPORAL_ADDRESS for live service")
class TemporalCases(Cases, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from temporalio.client import Client
        from temporalio.testing import WorkflowEnvironment

        address = os.environ.get("DART_TEMPORAL_ADDRESS")
        if address:
            self.client = await Client.connect(address)
        else:
            env = await self.enterAsyncContext(await WorkflowEnvironment.start_local(
                dev_server_existing_path=os.environ["DART_TEMPORAL_CLI"],
            ))
            self.client = env.client
        self.queue = "dart-p5-" + uuid.uuid4().hex
        self.executor = self.enterContext(ThreadPoolExecutor(max_workers=8))

    def backend(self):
        from dart_core.temporal_backend import TemporalBackend
        return TemporalBackend(self.client, self.execution, self.queue)

    async def run_scheduled(self):
        self.scheduler = self.backend()
        async with self.scheduler.worker(self.executor):
            self.handle = await self.scheduler.submit("one", "work")
            result = await asyncio.wait_for(self.handle.result(), 30)
            duplicate = await self.scheduler.submit("one", "work")
            self.assertEqual((await duplicate.result()), result)
            return result

    async def cancel(self):
        return await self.scheduler.cancel(self.handle.id, "test")

    async def test_redrive_committed_outbox_before_first_delivery(self):
        await self.prepare(lambda _: [ARTIFACT])
        job = self.execution.enqueue("outbox-only", "work", backend="temporal", queue=self.queue)
        self.assertEqual(job["status"], "pending")
        backend = self.backend()
        async with backend.worker(self.executor):
            handles = await backend.redrive()
            self.assertEqual([handle.id for handle in handles], [job["id"]])
            self.assertEqual((await asyncio.wait_for(handles[0].result(), 20))["task_status"], "completed")
            self.assertEqual(await backend.redrive(), [])

    async def test_timer_replay_and_sqlite_reopen(self):
        from temporalio.api.enums.v1 import EventType
        from temporalio.worker import Replayer
        from dart_core.temporal_backend import TaskWorkflow

        allowed = threading.Event()
        deadline = time.time() + 2.0
        def quota():
            return QuotaSnapshot(allowed.is_set(), deadline, (100,))

        await self.prepare(lambda _: self.fail("dispatch while quota is exhausted"), quota=quota)
        scheduler = self.backend()
        async with scheduler.worker(self.executor):
            handle = await scheduler.submit("one", "work")

            async def wait_timer():
                async with asyncio.timeout(10):
                    while True:
                        history = await handle.fetch_history()
                        if any(e.event_type == EventType.EVENT_TYPE_TIMER_STARTED for e in history.events):
                            return
                        await asyncio.sleep(0.025)

            await wait_timer()
        before = self.runtime.checkpoint_status()
        self.runtime.close()
        await asyncio.sleep(max(0.05, deadline - time.time() + 0.1))
        self.assertEqual(before["status"], "valid")
        env = os.environ.copy()
        env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(Path.cwd()), env.get("PYTHONPATH")]))
        child = await asyncio.create_subprocess_exec(
            sys.executable, "-B", __file__, "--restart-worker", str(self.db),
            self.client.service_client.config.target_host, self.queue, handle.id,
            self.client.namespace, env=env,
        )
        try:
            self.assertEqual((await asyncio.wait_for(handle.result(), 20))["task_status"], "completed")
            self.assertEqual(await asyncio.wait_for(child.wait(), 20), 0)
        finally:
            if child.returncode is None:
                child.terminate()
                await child.wait()
        history = await handle.fetch_history()
        self.assertTrue(any(e.event_type == EventType.EVENT_TYPE_TIMER_FIRED for e in history.events))
        await Replayer(workflows=[TaskWorkflow]).replay_workflow(history)
        from dart_core.store import Store
        with Store(self.db) as store:
            self.assertEqual(len([a for a in store.items("activity_attempts") if a["kind"] == "worker"]), 1)


async def restart_worker(path, address, queue, workflow_id, namespace):
    from temporalio.client import Client
    from dart_core.temporal_backend import TemporalBackend

    client = await Client.connect(address, namespace=namespace)
    with LocalRuntime(path, Path(path).parent, trusted_verifier=FakeVerifier()) as runtime:
        assert runtime.get("tasks", "work")["pause_requested"]
        report = runtime.recover("restart")
        assert report["releasable"] and not report["pending_effects"]
        runtime.release_dispatch(
            "release", recovery_key="restart", authority="operator",
            evidence={"kind": "operator_release", "operator_id": "p5-test", "recovery_key": "restart"},
        )
        handler = TaskHandlers(lambda _: [ARTIFACT], lambda _: {"verifier_ok": True},
                               quota=lambda: QuotaSnapshot(True, None, (5,)))
        backend = TemporalBackend(client, TaskExecution(runtime, {"fake-worker": handler}), queue)
        with ThreadPoolExecutor(max_workers=4) as executor:
            async with backend.worker(executor):
                await asyncio.wait_for(client.get_workflow_handle(workflow_id).result(), 20)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--restart-worker"]:
        asyncio.run(restart_worker(*sys.argv[2:]))
    else:
        unittest.main()
