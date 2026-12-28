import asyncio
import unittest
import test_controlled_execution as f
from dart_core import c_control as C, d_handoff as D


@unittest.skipUnless(f._ADDRESS, "local Temporal required")
class CancelTemporal(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = f.ControlledExecutionTemporalTests.asyncSetUp
    _stack = f.ControlledExecutionTemporalTests._stack
    _wait = f.ControlledExecutionTemporalTests._wait

    async def cancel(self, interrupted):
        t,u,case,host,adapter,control,produced,execution,backend = self._stack({"allow_quota_resume":True})
        db = case["runtime"]
        state = lambda: C.read_c_state(db, "work")
        async with backend.worker(self.executor):
            handle = await backend.submit("cancel", "work")
            await self._wait(lambda: state()["round"] is not None)
            if interrupted:
                t.advance(10)
                t.quota_pause(case,"cancel")
                await self._wait(lambda: state()["round"]["status"]=="waiting")
                hid, row = f._capture_post_model(t,case,"cancel")
            await backend.cancel(handle.id, "operator")
            result = await asyncio.wait_for(handle.result(),12)
            self.assertEqual(result["outcome"],"cancelled")
            self.assertEqual(state()["task"]["status"],"cancelled")
            self.assertTrue(state()["attempt"]["stop_verified"])
            self.assertEqual(len(adapter.stop_requests),1)
            self.assertFalse(produced)
            if interrupted:
                self.assertEqual(D.pending_wakes(db),[])
                self.assertEqual(D.read_handoff(db,hid)["status"], "cancelled")
                self.assertEqual(host.counts["create"],0)

    async def test_active(self):
        await self.cancel(False)

    async def test_waiting(self):
        await self.cancel(True)
