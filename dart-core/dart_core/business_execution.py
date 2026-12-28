"""Opt-in host binding for one fixed local file producer. No approval authority."""
from .controlled_execution import ControlledExecution
from .business_worker import BusinessWorker
from .b_pilot import registration_for_ticket
from .c_control import read_c_state, record_c_candidate
from .e_review import read_e_review_state


class BusinessExecution(ControlledExecution):
    def __init__(self, runtime, adapter, *, owner, task_id, output_path, content):
        super().__init__(runtime, adapter, owner=owner)
        task = runtime.get("tasks", task_id)
        if (not task or not self.enabled(task_id)
                or task["spec"].get("worker") != "local-business-worker"
                or task["spec"].get("outputs") != [output_path]):
            raise ValueError("unbound business task")
        self.binding = (task_id, task["plan_version"], task["spec_digest"])
        self.output_path, self.content = output_path, content

    def _matches(self, task):
        return (task["id"], task["plan_version"], task["spec_digest"]) == self.binding

    def _next_step(self, execution_id, job, task, poll_seconds):
        if not self._matches(task):
            return {"done": "business_binding_mismatch"}
        decision = super()._next_step(execution_id, job, task, poll_seconds)
        if task.get("cancel_requested"):
            return decision
        review = read_e_review_state(self.runtime, task["id"])
        if not review["enabled"] or not review["ledger_matches"]:
            return {"done": "business_review_required"}
        if decision is None:
            if not all(c["current"] for c in review["clauses"]):
                return {"wait": poll_seconds}
            return None
        if "wait" in decision:
            state = read_c_state(self.runtime, task["id"])
            attempt = state.get("attempt") or {}
            if ((state.get("round") or {}).get("status") == "active"
                    and attempt.get("authority_status") == "active"):
                action = self._action("produce_file", task)
                action["business_attempt"] = attempt["attempt_id"]
                return action
        return decision

    def run_stage(self, call, hint=1, heartbeat=lambda: None):
        task = self.runtime.get("tasks", call["task_id"])
        if not self._matches(task):
            return {"done": "business_binding_mismatch"}
        if call.get("action") != "produce_file":
            return super().run_stage(call, hint, heartbeat)
        heartbeat()
        if task.get("cancel_requested") or not self.runtime._dispatch_gate_is_open():
            return {}
        state = read_c_state(self.runtime, task["id"])
        a = state.get("attempt") or {}
        if (not a or a["attempt_id"] != call.get("business_attempt")
                or a.get("authority_status") != "active"):
            return {}
        ticket = self.runtime.get("runtime_meta", a["ticket_id"])
        if not ticket or ticket["status"] != "pending":
            return {"done": "business_reconciliation_required"}
        registration = registration_for_ticket(self.runtime, a["ticket_id"])
        key = call["execution_id"] + ":" + a["attempt_id"]
        with BusinessWorker(self.runtime) as worker:
            run = worker.start(registration, output_path=self.output_path,
                               content=self.content, linger_seconds=30)
            heartbeat()
            record_c_candidate(self.runtime, key=key+":candidate",
                               attempt_id=a["attempt_id"], artifacts=run["artifacts"])
            stopped = worker.stop(a["attempt_id"], key=key+":stop")
            if not stopped["admitted"]:
                return {"done": "business_reconciliation_required"}
        return {}
