"""Synthetic local tests for the C task cancellation closure.

No real ledger, account, host window or quota call is used.
"""

from __future__ import annotations

import time
import unittest

from dart_core import c_cancel as CC
from dart_core import c_control as C
from dart_core.controlled_execution import ControlledExecution
from dart_core.execution import TaskExecution
import test_d_handoff as d
from test_controlled_execution import (
    _TrustedAdapter,
    _handlers,
    _make_fixture,
    _run_in_thread,
    _wait_until,
)


class CCancelTests(unittest.TestCase):
    def _stack(self):
        t, u, case = _make_fixture(self, opening_terms={"allow_quota_resume": True})
        runtime = case["runtime"]
        host = d.FakeDSHHost(t.clock, workspace=str(t.workspace))
        adapter = _TrustedAdapter(runtime, fixture=t, case=case, host=host)
        control = ControlledExecution(runtime, adapter, owner="c-cancel-test")
        produced = []
        execution = TaskExecution(
            runtime, _handlers(produced), poll_seconds=0.02, controlled=control
        )
        return t, u, case, host, adapter, control, produced, execution

    def _active_round(self, runtime, execution):
        job = execution.enqueue("cancel", "work", backend="local")
        thread, box = _run_in_thread(execution, job)
        _wait_until(lambda: C.read_c_state(runtime, "work").get("round") is not None)
        return job, thread, box

    def _finish(self, thread, box):
        thread.join(15)
        self.assertFalse(thread.is_alive())
        self.assertIsNone(box.get("error"), box.get("error"))
        return box["result"]

    def test_cancel_success_revokes_proves_stops_and_settles(self):
        t, u, case, host, adapter, control, produced, execution = self._stack()
        runtime = case["runtime"]
        job, thread, box = self._active_round(runtime, execution)
        state = C.read_c_state(runtime, "work")
        attempt_id = state["attempt"]["attempt_id"]
        self.assertEqual(state["attempt"]["authority_status"], "active")

        first = execution.request_cancel(job["id"], "first")
        self.assertEqual(first["outcome"], "cancel_requested")
        duplicate = execution.request_cancel(job["id"], "second")
        self.assertEqual(duplicate["outcome"], "already_requested")

        result = self._finish(thread, box)
        self.assertEqual(result["outcome"], "cancelled")
        self.assertEqual(result["task_status"], "cancelled")

        final = C.read_c_state(runtime, "work")
        self.assertEqual(final["task"]["status"], "cancelled")
        self.assertIsNotNone(final["task"]["cancel_confirmed_at"])
        self.assertEqual(final["round"]["status"], "ended")
        self.assertEqual(final["round"]["ended_reason"], "cancelled")
        self.assertTrue(final["attempt"]["stop_verified"])
        self.assertEqual(final["attempt"]["authority_status"], "stopped")
        self.assertEqual(final["attempt"]["authority_version"], 2)
        self.assertFalse(C.c_tool_gate(runtime, attempt_id)["allowed"])
        self.assertEqual(adapter.stop_requests, [attempt_id])
        self.assertEqual(produced, [])
        pending = [
            row
            for row in runtime.rows("timers")
            if row.get("task_id") == "work" and row.get("status") == "pending"
        ]
        self.assertEqual(pending, [])
        settled = runtime.get("tasks", "work")
        again = CC.complete_c_cancel(runtime, key="cancel-duplicate", task_id="work")
        self.assertEqual(again["outcome"], "already_cancelled")
        self.assertEqual(runtime.get("tasks", "work"), settled)
        self.assertEqual(adapter.stop_requests, [attempt_id])

    def test_cancel_without_stop_proof_stays_pending_and_cannot_settle(self):
        t, u, case, host, adapter, control, produced, execution = self._stack()
        runtime = case["runtime"]
        job, thread, box = self._active_round(runtime, execution)
        attempt_id = C.read_c_state(runtime, "work")["attempt"]["attempt_id"]
        original = adapter.stop_proof

        def no_proof(*, task_id, attempt_id):
            adapter.stop_requests.append(attempt_id)
            if len(adapter.stop_requests) == 1:
                return {"invalid": True}
            return None

        adapter.stop_proof = no_proof
        self.assertEqual(
            execution.request_cancel(job["id"], "missing")["outcome"], "cancel_requested"
        )
        _wait_until(
            lambda: C.read_c_state(runtime, "work")["attempt"]["authority_status"] == "revoked"
        )
        _wait_until(lambda: len(adapter.stop_requests) > 1)
        time.sleep(0.1)

        pending = C.read_c_state(runtime, "work")
        self.assertEqual(pending["attempt"]["authority_status"], "revoked")
        self.assertFalse(pending["attempt"]["stop_verified"])
        self.assertIsNone(pending["attempt"].get("stop_proof_id"))
        self.assertEqual(pending["round"]["status"], "active")
        self.assertNotEqual(pending["task"]["status"], "cancelled")
        self.assertIsNone(pending["task"].get("cancel_confirmed_at"))
        self.assertTrue(thread.is_alive())
        with self.assertRaises(C.CPolicyError) as guard:
            CC.complete_c_cancel(runtime, key="cancel-without-proof", task_id="work")
        self.assertEqual(guard.exception.reason, "c_cancel_stop_proof_missing")

        adapter.stop_proof = original
        result = self._finish(thread, box)
        self.assertEqual(result["outcome"], "cancelled")
        final = C.read_c_state(runtime, "work")
        self.assertTrue(final["attempt"]["stop_verified"])
        self.assertEqual(final["round"]["status"], "ended")

    def test_duplicate_cancel_before_first_round_settles_once(self):
        t, u, case, host, adapter, control, produced, execution = self._stack()
        runtime = case["runtime"]
        job = execution.enqueue("cancel-before-first-round", "work", backend="local")
        first = execution.request_cancel(job["id"], "one")
        second = execution.request_cancel(job["id"], "two")
        self.assertEqual(first["outcome"], "cancel_requested")
        self.assertEqual(second["outcome"], "already_requested")

        result = execution.run_local(job)
        self.assertEqual(result["outcome"], "cancelled")
        self.assertIsNone(C.read_c_state(runtime, "work").get("round"))
        settled = runtime.get("tasks", "work")
        self.assertEqual(settled["status"], "cancelled")
        again = CC.complete_c_cancel(runtime, key="cancel-before-first-round-again", task_id="work")
        self.assertEqual(again["outcome"], "already_cancelled")
        self.assertEqual(runtime.get("tasks", "work"), settled)
        self.assertEqual(adapter.stop_requests, [])
        self.assertEqual(produced, [])


if __name__ == "__main__":
    unittest.main()
