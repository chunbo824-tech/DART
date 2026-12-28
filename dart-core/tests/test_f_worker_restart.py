"""Run the real Temporal task workflow across worker replacement."""
import asyncio
import tempfile
import unittest

import test_controlled_execution as f
from dart_core import b_pilot as B, c_control as C, d_handoff as D
from dart_core.controlled_tool import run_controlled_tool
from dart_core.isolated_host import IsolatedDSHHost


@unittest.skipUnless(f._ADDRESS, "loopback Temporal required")
class ReplacementTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = f.ControlledExecutionTemporalTests.asyncSetUp
    _stack = f.ControlledExecutionTemporalTests._stack
    _wait = f.ControlledExecutionTemporalTests._wait

    async def test_worker_replaced_while_waiting(self):
        from dart_core.temporal_backend import TemporalBackend
        from dart_core.controlled_execution import ControlledExecution
        from dart_core.execution import TaskExecution
        t, u, case, _, adapter, _, produced, _, backend = self._stack({"allow_quota_resume":True})
        db = case["runtime"]
        state = lambda: C.read_c_state(db,"work")
        async with backend.worker(self.executor):
            handle = await backend.submit("first","work")
            await self._wait(lambda: state()["round"] is not None)
            old = state()["attempt"]["attempt_id"]
            t.advance(10)
            t.quota_pause(case,"replace")
            await self._wait(lambda: state()["round"]["status"]=="waiting")
            hid, row = f._capture_post_model(t,case,"replace")
        if hasattr(self, "restart_service"):
            run_id = (await handle.describe()).run_id
            self.client = await self.restart_service()
            handle = self.client.get_workflow_handle(handle.id)
            self.assertEqual((await handle.describe()).run_id, run_id)
        t.set_time(row["due_at"])
        from dart_core.d_wake import scan, on_wake
        self.assertEqual(row["scheduler_execution"], handle.id)
        self.assertEqual(scan(db, external_only=True), [])
        hint, = scan(db)
        result = on_wake(db, hint.key, lambda *_: self.fail("double scheduler"), clock=t.clock)
        self.assertEqual(result["status"], "stale_or_revoked")
        host = IsolatedDSHHost(t.root/"inbox.sqlite",t.clock,workspace=str(t.workspace),
                               target_session_id="session-1",project_id=f.d.PROJECT_ID,armed=True)
        from dart_core.gateway_host import GatewayHost
        host.fail_create_after_commit = True
        gateway = GatewayHost(host, t.root/"windows.sqlite", target_session_id="session-1",
                              project_id=f.d.PROJECT_ID, workspace=str(t.workspace), clock=t.clock)
        adapter2 = f._TrustedAdapter(db,fixture=t,case=case,host=gateway)
        resumed = TemporalBackend(self.client,TaskExecution(db,{},poll_seconds=.2),self.queue,
                                  controlled=ControlledExecution(db,adapter2,owner="replacement"))
        async with resumed.worker(self.executor):
            await self._wait(lambda: D.read_handoff(db,hid)["status"]=="continued")
            current = state()["attempt"]
            self.assertNotEqual(old,current["attempt_id"])
            self.assertFalse(C.c_tool_gate(db,old)["allowed"])
            self.assertEqual(adapter2.dispatches,[])
            self.assertEqual(len(host.list_inbox()),1)
            self.assertFalse(host.fail_create_after_commit)
            self.assertEqual(host.counts, {"enqueue": 1, "create": 1, "notify": 1})
            self.assertEqual(host.read_inbox(hid)["package_text"],D.read_handoff(db,hid)["package"]["text"])
            reg = B.registration_for_ticket(db,current["ticket_id"])
            fields = {k:reg[k] for k in ("task_id","attempt_id","candidate_generation","binding_id","run_id","writer_id")}
            self.assertTrue(B.consume_dispatch_ticket(db,current["ticket_id"],**fields)["fresh"])
            with tempfile.TemporaryDirectory() as tmp:
                result = run_controlled_tool(db,reg,isolated_dir=tmp)
                self.assertTrue(result["success"],result)
                import sys
                from dart_core.tool_broker import ToolBroker
                broker = ToolBroker(db, reg, tmp, {"check": (sys.executable, "-I", "-B", "-c",
                                    "from pathlib import Path; assert len(list(Path().glob('*.json'))) == 1")})
                self.assertEqual(broker.run("check"), 0)
            self.assertFalse(B.consume_dispatch_ticket(db,current["ticket_id"],**fields)["fresh"])
            t.record_progress(case,"replacement-step",key="progress")
            await self._wait(lambda:D.read_handoff(db,hid)["status"]=="started")
            self.assertEqual(state()["remaining_ms"],7190000)
            self.assertEqual(u.only_authorization(db,"work")["used_starts"],1)
            t.advance(7200)
            self.assertEqual((await asyncio.wait_for(handle.result(),30))["outcome"],"failed")
            self.assertFalse(produced)
