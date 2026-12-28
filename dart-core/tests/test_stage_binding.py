import unittest
from unittest.mock import patch
import test_controlled_execution as f


class StageBinding(unittest.TestCase):
    _stack = f.ControlledExecutionLocalTests._stack

    def test_refuse_stale_or_wrong_stage_before_start(self):
        t,u,case,host,adapter,control,produced,execution = self._stack({"allow_quota_resume": True})
        job=execution.enqueue("one","work",backend="local")
        step=execution.next_step(job["id"],job["id"])
        call=dict(step, execution_id=job["id"],task_id="work",batch=1)
        for mismatch in [dict(task_id="other"),dict(execution_id="missing")]:
            with self.subTest(mismatch=mismatch):
                result=execution.run_stage({**call,**mismatch},1)
                self.assertEqual(result.get("done"),"controlled_binding_mismatch")
        runtime = case["runtime"]
        read = runtime.get
        for field in ("plan_version", "spec_digest"):
            def stale(table, key):
                row = read(table, key)
                return {**row, field: None} if table == "outbox" else row
            with self.subTest(field=field), patch.object(runtime, "get", stale):
                self.assertEqual(execution.run_stage(call, 1).get("done"), "controlled_binding_mismatch")
        with patch.object(runtime, "_dispatch_gate_is_open", return_value=False):
            self.assertEqual(execution.run_stage(call, 1).get("done"), "controlled_binding_mismatch")
        execution.finish(job["id"],"closed")
        self.assertEqual(execution.run_stage(call,1).get("done"),"controlled_binding_mismatch")
        self.assertEqual(adapter.dispatches,[])
        self.assertEqual(produced,[])
        self.assertEqual(case["runtime"].items("activity_attempts"),[])
