import asyncio
import os
import unittest
import test_business_worker as b
import test_controlled_execution as f
from dart_core.business_execution import BusinessExecution
from dart_core.execution import TaskHandlers, TaskExecution


@unittest.skipUnless(os.name=="nt", "Windows worker")
class BusinessRecovery(unittest.TestCase):
    def test_consumed_ticket_cannot_repeat_file_creation(self):
        t = b.BusinessWorkerIntegrationTests()
        t.setUp()
        self.addCleanup(t.doCleanups)
        db = t.runtime
        class Adapter:
            runtime=db
            def first_dispatch(self, **kw): return t._start_args("recovery")
            def stop_proof(self, **kw): return None
            def quota_probe(self,*args): raise AssertionError()
            def handoff_host(self): raise AssertionError()
        batch=t._freeze(include_opening=True, include_clauses=False, include_overall=False)
        t._owner_explicitly_approves(batch,[t._items(batch,"opening")[0]["item_id"]])
        wrong=dict(owner="recovery", task_id=b.TASK_ID, output_path="other.txt", content="x")
        with self.assertRaises(ValueError):
            BusinessExecution(db, Adapter(), **wrong)
        policy=BusinessExecution(db, Adapter(), **dict(wrong, output_path=b.OUTPUT_PATH))
        started=b.C.start_c_round(db,key="lost",**t._start_args("lost"))
        with b.BusinessWorker(db) as worker:
            worker.start(started, output_path=b.OUTPUT_PATH, content="first", linger_seconds=10)
        result=policy.run_stage(dict(task_id=b.TASK_ID, action="produce_file",
                                     business_attempt=started["attempt_id"]))
        self.assertEqual(result["done"], "business_reconciliation_required")
        self.assertEqual((t.workspace/b.OUTPUT_PATH).read_text(),"first")
        self.assertEqual(len(db.items("side_effect_exposures")),1)


@unittest.skipUnless(os.name=="nt" and f._ADDRESS, "Windows loopback Temporal")
class BusinessTemporal(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = f.ControlledExecutionTemporalTests.asyncSetUp
    _wait = f.ControlledExecutionTemporalTests._wait

    async def test_end_to_end(self):
        from dart_core.temporal_backend import TemporalBackend
        t = b.BusinessWorkerIntegrationTests()
        t.setUp()
        self.addCleanup(t.doCleanups)
        db = t.runtime
        def approve(kind):
            batch=t._freeze(include_opening=kind=="opening", include_clauses=kind=="clause",
                            include_overall=kind=="overall")
            item, = t._items(batch,kind)
            t._owner_explicitly_approves(batch,[item["item_id"]])
        class Adapter:
            runtime=db
            def first_dispatch(self, **kw): return t._start_args("automatic")
            def stop_proof(self, **kw): return None
            def quota_probe(self,*args): raise AssertionError()
            def handoff_host(self): raise AssertionError()
        approve("opening")
        policy=BusinessExecution(db, Adapter(), owner="business",task_id=b.TASK_ID,
                                 output_path=b.OUTPUT_PATH,content="DART output")
        handlers={"local-business-worker": TaskHandlers(lambda _: self.fail("legacy start"),
                   verification_evidence=lambda _: {"simulated":True})}
        execution=TaskExecution(db, handlers, poll_seconds=.2, controlled=policy)
        backend=TemporalBackend(self.client,execution,self.queue)
        task=lambda:db.get("tasks",b.TASK_ID)
        async with backend.worker(self.executor):
            h=await backend.submit("business",b.TASK_ID)
            await self._wait(lambda:task()["status"]=="verifying" or
                             db.get("outbox",h.id)["status"]=="finished",timeout=12)
            self.assertEqual(task()["status"],"verifying",db.get("outbox",h.id))
            await asyncio.sleep(.5)
            self.assertEqual((t.workspace/b.OUTPUT_PATH).read_text(),"DART output")
            self.assertEqual(len(db.items("activity_attempts")),1)
            self.assertTrue(b.C.read_c_state(db,b.TASK_ID)["attempt"]["stop_verified"])
            approve("clause")
            await backend.wake(h.id)
            self.assertEqual((await asyncio.wait_for(h.result(),12))["outcome"],"completed")
            self.assertFalse(b.E.read_e_review_state(db,b.TASK_ID)["overall_effective"])
            approve("overall")
            self.assertTrue(b.E.read_e_review_state(db,b.TASK_ID)["overall_effective"])
            self.assertEqual(t.explicit_approval_calls,3)
            self.assertEqual((await backend.submit("business",b.TASK_ID)).id,h.id)
            self.assertEqual(len(db.items("side_effect_exposures")),1)
