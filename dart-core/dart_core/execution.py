"""Shared DART commands for a local scheduler and a Temporal Worker."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable

from .tasks import VerificationFailed, _change, _event, _make_id
from .quota import QuotaExhausted, QuotaSnapshot, SessionTarget, apply_observation, session_action


class ActivityFailure(Exception):
    """A trusted worker's stable error code, used by DART's retry policy."""

    def __init__(self, code: str):
        if not code or not code.isascii() or not code.replace("_", "").isalnum():
            raise ValueError("activity error code must be an ASCII identifier")
        self.code = code
        super().__init__(code)


class LostActivityResult(Exception):
    """The executor cannot establish the previous operation's outcome."""


class RetryActivity(Exception):
    def __init__(self, delay: float):
        self.delay = delay


class StopActivity(Exception):
    pass


class ActivityStopped(Exception):
    """The handler acknowledged cancellation before committing a result."""


@dataclass
class ActivityContext:
    runtime: Any
    task_id: str
    attempt_id: str
    command: str
    authorizations: dict[str, str]
    native_heartbeat: Callable[[], None]
    session: tuple[str, str | None] | None = None

    def heartbeat(self, progress: dict | None = None) -> None:
        self.native_heartbeat()
        if progress is not None:
            self.runtime.heartbeat(
                _make_id("heartbeat", self.command, progress),
                self.attempt_id, progress=progress,
            )

    def send(self, effect_id: str, sender: Callable, *args, **kwargs):
        """Consume exactly one authorization through the common Effect dispatcher."""
        self.native_heartbeat()
        authorization = self.authorizations.get(effect_id)
        deadline = None
        if authorization is not None:
            grant = self.runtime.get("effect_authorizations", authorization)
            deadline = grant.get("acceptance_deadline")
        if authorization is None:
            grant = self.runtime.authorize_effect(
                self.command + ":authorize:" + effect_id, effect_id, self.attempt_id,
            )
            authorization = grant.get("authorization_id")
        if authorization is None:
            raise ActivityFailure("effect_authorization_denied")
        return self.runtime.dispatch_once(
            self.command + ":dispatch:" + effect_id, authorization, sender, *args,
            acceptance_deadline=deadline, **kwargs,
        )


@dataclass
class TaskHandlers:
    """Operator-installed handlers. Managed effects must use ActivityContext.send."""

    produce: Callable[[ActivityContext], list[dict]]
    verification_evidence: Callable[[ActivityContext], dict] = field(default=lambda _: {})
    dedupe_windows: Callable[[str], dict] = field(default=lambda _: {})
    quota: Callable[[], QuotaSnapshot] | None = None
    session_target: Callable[[str], SessionTarget] | None = None


class TaskExecution:
    """One scheduled execution of a version-bound task on the shared SQLite ledger."""

    def __init__(
        self,
        runtime,
        handlers: dict[str, TaskHandlers],
        *,
        poll_seconds=15.0,
        controlled=None,
    ):
        self.runtime = runtime
        self.handlers = handlers
        self.poll_seconds = poll_seconds
        self.controlled = None
        if controlled is not None:
            self.bind_controlled(controlled)

    def bind_controlled(self, controlled):
        """Attach the trusted local C/D/E policy to this product entry."""

        if self.controlled is not None and self.controlled is not controlled:
            raise ValueError("a different controlled policy is already attached")
        if getattr(controlled, "runtime", None) is not self.runtime:
            raise ValueError("the controlled policy must use the same runtime")
        for name in ("enabled", "next_step", "run_stage"):
            if not callable(getattr(controlled, name, None)):
                raise TypeError("controlled policy is missing " + name)
        self.controlled = controlled
        return controlled

    def enqueue(self, key: str, task_id: str, *, backend: str, queue: str = "") -> dict:
        if backend not in {"local", "temporal"}:
            raise ValueError("invalid backend")
        request = {"op": "schedule_task", "task_id": task_id, "backend": backend, "queue": queue}

        def decide(tx):
            task = tx.get("tasks", task_id)
            if task is None:
                raise ValueError("unknown task")
            execution_id = _make_id("dart", task["project_id"], backend, queue, key)
            for row in tx.items("outbox"):
                if (row.get("kind") == "task_execution" and row.get("task_id") == task_id
                        and row.get("status") in {"pending", "running"}):
                    raise ValueError("task already has a scheduled execution")
            job = {
                "id": execution_id, "kind": "task_execution", "status": "pending",
                "task_id": task_id, "backend": backend, "queue": queue,
                "spec_digest": task["spec_digest"], "plan_version": task["plan_version"],
            }
            return [_event("execution.enqueued", {"workflow_id": execution_id}, {},
                           [_change("outbox", job)])], job

        return self.runtime.store.transact("execution:" + key, request, decide)

    def bind_run(self, execution_id: str, run_id: str) -> dict:
        def decide(tx):
            job = tx.get("outbox", execution_id)
            if job is None or job.get("kind") != "task_execution":
                raise ValueError("unknown scheduled execution")
            existing = tx.get("workflow_executions", execution_id)
            if existing:
                if existing["run_refs"][0]["run_id"] != run_id:
                    raise ValueError("scheduled execution already has a different RunRef")
                return [], job
            job.update(status="running")
            row = {
                "id": execution_id, "workflow_id": execution_id, "task_id": job["task_id"],
                "workflow_type": job["backend"], "status": "running",
                "run_refs": [{"workflow_id": execution_id, "run_id": run_id, "status": "running"}],
            }
            return [_event("workflow.started", {"workflow_id": execution_id}, {},
                           [_change("workflow_executions", row), _change("outbox", job)])], job

        self.runtime.store.transact(
            execution_id + ":bind", {"run_id": run_id}, decide,
        )
        return self.runtime.get("outbox", execution_id)

    def finish(self, execution_id: str, status: str) -> dict:
        def decide(tx):
            job = tx.get("outbox", execution_id)
            row = tx.get("workflow_executions", execution_id)
            task = tx.get("tasks", job["task_id"])
            observed = task["status"] if task else "removed"
            result = {"task_id": job["task_id"], "task_status": observed, "outcome": status}
            job.update(status="finished", result=result)
            row.update(status="finished", result=result)
            row["run_refs"][-1]["status"] = "finished"
            return [_event("workflow.finished", {"workflow_id": execution_id}, result,
                           [_change("workflow_executions", row), _change("outbox", job)])], result

        return self.runtime.store.transact(
            execution_id + ":finish", {"outcome": status}, decide,
        )

    def next_step(self, execution_id: str, run_id: str) -> dict:
        job = self.bind_run(execution_id, run_id)
        if job["status"] == "finished":
            return {"finished": job["result"]}
        task = self.runtime.get("tasks", job["task_id"])
        if not task or any(task[name] != job[name] for name in ("plan_version", "spec_digest")):
            return {"done": "plan_changed"}
        if task["status"] in {"completed", "failed", "cancelled", "removed"}:
            return {"done": task["status"]}
        if self.controlled is not None and self.controlled.enabled(task["id"]):
            # A C-managed task never reaches the legacy start_worker stage.
            # The controlled policy decides from the C/D/E ledger only.
            if task.get("cancel_requested"):
                # C policy owns the cancel closure: ledger authority revocation,
                # recorded stop proof, then final settlement.  Legacy
                # confirm_cancel is deliberately blocked for these tasks.
                decision = self.controlled.next_step(
                    execution_id, job, task, poll_seconds=self.poll_seconds
                )
                if decision is not None:
                    return decision
                return {"wait": self.poll_seconds}
            if not self.runtime._dispatch_gate_is_open():
                return {"wait": self.poll_seconds}
            decision = self.controlled.next_step(
                execution_id, job, task, poll_seconds=self.poll_seconds
            )
            if decision is not None:
                return decision
            # ``None`` means only the C round is verifying.  The common
            # verifier path below is safe; no worker dispatch is involved.
        elif self.controlled is None:
            from .c_control import c_policy_enabled

            if c_policy_enabled(self.runtime.store, task["id"]):
                return {"done": "controlled_adapter_required"}
        if task.get("cancel_requested"):
            return {"cancel": True}
        if not self.runtime._dispatch_gate_is_open():
            return {"wait": self.poll_seconds}
        handler = self.handlers.get(task["spec"].get("worker"))
        if handler and handler.quota and task["status"] in {"ready", "retry_wait", "running"}:
            snapshot = handler.quota()
            task = apply_observation(self.runtime, task["id"], snapshot)
            if snapshot.allowed is not True:
                now = self.runtime.clock()
                wait = snapshot.resets_at - now if snapshot.resets_at is not None else 0
                return {"wait": max(0.001, wait) if wait > 0 else self.poll_seconds}
        if task.get("pause_requested"):
            return {"wait": self.poll_seconds}
        if task["status"] in {"pending", "blocked"}:
            return {"wait": self.poll_seconds}
        if task["status"] == "reconciliation_required":
            return {"done": "reconciliation_required"}
        stage = "verify" if task["status"] == "verifying" else "work"
        retry_at = task.get("verifier_retry_at" if stage == "verify" else "retry_at")
        if retry_at is not None and retry_at > self.runtime.clock():
            return {"wait": retry_at - self.runtime.clock()}
        spec = task["spec"]
        policy = spec.get("retry_policy", {})
        timeout = spec["timeout_seconds"]
        if stage == "verify":
            timeout = self.runtime._cfg("verifier_timeout_seconds", default=timeout)
        return {
            "stage": stage, "timeout": timeout, "attempts": spec.get("max_attempts", 1),
            "delay": self.runtime._retry_delay(spec),
            "backoff": policy.get("backoff_coefficient", 2.0),
            "max_delay": policy.get("maximum_interval_seconds", 600.0),
        }

    def _enter(self, call: dict, stage: str, hint: int) -> tuple[str, bool]:
        # This is the idempotent delivery audit. A candidate/verifier Attempt
        # is allocated only by the guarded domain start command below.
        command = f"{call['execution_id']}:{call['batch']}:{stage}:{hint}"
        entered = False
        row = {
            "id": command, "kind": "execution_delivery", "stage": stage,
            "workflow_execution_id": call["execution_id"], "task_id": call["task_id"],
            "activity_id": f"{stage}-{call['batch']}",
            "native_attempt_hint": hint, "status": "entered",
        }

        def decide(_):
            nonlocal entered
            entered = True
            return [_event("activity.delivery_entered", {"activity_id": command}, row,
                           [_change("activities", row)])], row

        row = self.runtime.store.transact(command + ":entry", row, decide)
        return command, entered

    def _attempts(self, call: dict, stage: str) -> list[dict]:
        prefix = f"{call['execution_id']}:{call['batch']}:{stage}:"
        return [row for row in self.runtime.rows("activity_attempts")
                if str(row.get("key", "")).startswith(prefix)]

    def _close_interrupted(self, call: dict, stage: str, *, exhausted: bool) -> None:
        for row in self._attempts(call, stage):
            if row["status"] == "started":
                self.runtime.timeout(
                    row["id"] + ":scheduler_timeout", row["id"], retry_exhausted=exhausted,
                )

    def run_stage(self, call: dict, hint: int, heartbeat=lambda: None) -> dict:
        if call.get("stage") == "controlled":
            return self._run_controlled_stage(call, hint, heartbeat)
        stage = call["stage"]
        command, entered = self._enter(call, stage, hint)
        task_id = call["task_id"]
        if not entered:
            raise LostActivityResult()
        if hint > 1:
            self._close_interrupted(call, stage, exhausted=False)
        task = self.runtime.get("tasks", task_id)
        job = self.runtime.get("outbox", call["execution_id"])
        if not task or job["task_id"] != task_id or any(
            task[name] != job[name] for name in ("plan_version", "spec_digest")
        ):
            return {"done": "plan_changed"}
        if task["status"] in {"completed", "failed", "cancelled", "removed"}:
            return {"done": task["status"]}
        if task.get("cancel_requested") or task.get("pause_requested"):
            return {}
        if not self.runtime._dispatch_gate_is_open():
            return {}
        if stage == "work" and task["status"] == "verifying":
            return {}
        retry_at = task.get("verifier_retry_at" if stage == "verify" else "retry_at")
        now = self.runtime.clock()
        if retry_at is not None and retry_at > now:
            return {"wait": retry_at - now}
        handler = self.handlers.get(task["spec"].get("worker"))
        if handler is None:
            raise StopActivity("worker_unregistered")
        if stage == "work" and hint > 1 and handler.quota:
            snapshot = handler.quota()
            task = apply_observation(self.runtime, task_id, snapshot)
            if snapshot.allowed is not True or task.get("pause_requested"):
                return {}
        session = None
        if stage == "work" and handler.session_target and task["status"] != "reconciliation_required":
            target = handler.session_target(task_id)
            action = session_action(
                self.runtime, task_id, thread_id=target.thread_id, thread_status=target.status,
                checkpoint_id=target.checkpoint_id, force_new=target.force_new,
            )
            if action == "wait":
                return {"wait": self.poll_seconds}
            session = (action, target.thread_id if action == "resume" else None)
        try:
            if stage == "verify":
                started = self.runtime.start_verifier(command, task_id)
            elif task["status"] == "reconciliation_required" or (
                task["status"] == "retry_wait" and any(
                    timer.get("status") == "pending"
                    and timer.get("task_id") == task_id
                    and timer.get("metadata", {}).get("requires_dedupe_authorization")
                    for timer in self.runtime.rows("timers")
                )
            ):
                started = self.runtime.retry_reconciled_task(
                    command, task_id, dedupe_windows=handler.dedupe_windows(task_id),
                    scheduler_waited=hint > 1,
                )
                if not started.get("attempt_id"):
                    return {"wait": max(0.001, started["retry_at"] - self.runtime.clock())}
            else:
                started = self.runtime.start_worker(command, task_id)
        except ValueError as exc:
            latest = self.runtime.get("tasks", task_id)
            if latest.get("cancel_requested") or latest.get("pause_requested"):
                return {}
            if not self.runtime._dispatch_gate_is_open():
                return {}
            if latest["status"] == "reconciliation_required" or task["status"] == "reconciliation_required":
                raise StopActivity("reconciliation_required") from exc
            raise StopActivity("dispatch_rejected") from exc
        attempt_id = started["attempt_id"]
        context = ActivityContext(
            self.runtime, task_id, attempt_id, command,
            {row["effect_id"]: row["id"] for row in started.get("authorizations", [])},
            heartbeat, session,
        )
        try:
            heartbeat()
            if stage == "work":
                artifacts = handler.produce(context)
                heartbeat()
                self.runtime.submit_candidate(command + ":candidate", attempt_id, artifacts)
            else:
                evidence = handler.verification_evidence(context)
                heartbeat()
                self.runtime.complete(command + ":complete", attempt_id, evidence)
        except VerificationFailed:
            return {"done": "verification_failed"}
        except QuotaExhausted:
            apply_observation(self.runtime, task_id, QuotaSnapshot(False, None, ()))
            self.runtime.timeout(command + ":quota", attempt_id)
            return {}
        except ValueError:
            latest = self.runtime.get("tasks", task_id)
            if latest.get("cancel_requested") or latest.get("pause_requested"):
                if latest.get("pause_requested") and stage == "verify":
                    self.runtime.timeout(command + ":paused", attempt_id)
                return {}
            if self.runtime.get("activity_attempts", attempt_id)["status"] != "started":
                return {}
            self.runtime.timeout(command + ":rejected", attempt_id, error_code="invalid_result",
                                 retry_exhausted=True)
            raise StopActivity("invalid_result") from None
        except ActivityStopped:
            raise
        except ActivityFailure as exc:
            result = self.runtime.timeout(
                command + ":failure", attempt_id, error_code=exc.code,
                retry_exhausted=hint >= call["attempts"],
            )
            if result["outcome"] in {"retry_wait", "retry_verifier"}:
                raise RetryActivity(max(
                    0.001, result.get("retry_at", now) - self.runtime.clock(),
                    self.retry_delay(call, hint),
                ))
            raise StopActivity(result["task_status"]) from exc
        except LostActivityResult:
            raise
        except Exception as exc:
            self.runtime.timeout(command + ":handler", attempt_id, error_code="handler_error",
                                 retry_exhausted=True)
            raise StopActivity("handler_error") from exc
        return {}

    def _run_controlled_stage(self, call: dict, hint: int, heartbeat) -> dict:
        """One idempotent C/D/E step; never the legacy worker handler."""

        if self.controlled is None:
            raise StopActivity("controlled_adapter_required")
        if not self._controlled_call_is_bound(call):
            return {"done": "controlled_binding_mismatch"}
        task = self.runtime.get("tasks", call["task_id"])
        if task.get("cancel_requested") and call.get("action") != "stop_proof":
            # A pre-cancel Activity must yield to next_step's cancellation path.
            return {}
        _, entered = self._enter(call, "controlled", hint)
        if not entered:
            raise LostActivityResult()
        return self.controlled.run_stage(call, hint, heartbeat)

    def _controlled_call_is_bound(self, call: dict) -> bool:
        """Refuse a stale/mis-bound step before it can touch C/D/E."""

        execution_id = call.get("execution_id")
        task_id = call.get("task_id")
        if not isinstance(execution_id, str) or not isinstance(task_id, str):
            return False
        job = self.runtime.get("outbox", execution_id)
        if (
            not isinstance(job, dict)
            or job.get("kind") != "task_execution"
            or job.get("task_id") != task_id
            or job.get("status") != "running"
        ):
            return False
        task = self.runtime.get("tasks", task_id)
        if not task or any(
            task[key] != job.get(key) for key in ("plan_version", "spec_digest")
        ) or not self.controlled.enabled(task_id):
            return False
        if call.get("action") == "first_dispatch" and not task.get("cancel_requested") and (
            task.get("pause_requested")
            or not self.runtime._dispatch_gate_is_open()
        ):
            return False
        workflow = self.runtime.get("workflow_executions", execution_id)
        if (
            not isinstance(workflow, dict)
            or workflow.get("workflow_id") != execution_id
            or workflow.get("task_id") != task_id
            or workflow.get("status") != "running"
        ):
            return False
        run_refs = workflow.get("run_refs") or []
        if not isinstance(run_refs, list) or not run_refs:
            return False
        last = run_refs[-1]
        return isinstance(last, dict) and last.get("status") in {None, "running"}

    def settle(self, call: dict, outcome: str) -> dict:
        self._close_interrupted(call, call["stage"], exhausted=True)
        task = self.runtime.get("tasks", call["task_id"])
        if task.get("cancel_requested"):
            return {}
        if task["status"] in {"verifying", "completed"} and call["stage"] == "work":
            return {}
        if task["status"] == "completed":
            return {}
        return {"done": task["status"] if task["status"] in {
            "failed", "reconciliation_required", "cancelled",
        } else outcome}

    def request_cancel(self, execution_id: str, key: str) -> dict:
        job = self.runtime.get("outbox", execution_id)
        return self.runtime.request_cancel(execution_id + ":cancel:" + key, job["task_id"])

    def confirm_cancel(self, execution_id: str) -> None:
        job = self.runtime.get("outbox", execution_id)
        self.runtime.confirm_cancel(execution_id + ":confirm_cancel", job["task_id"])

    @staticmethod
    def retry_delay(call: dict, hint: int) -> float:
        try:
            delay = call["delay"] * call["backoff"] ** (hint - 1)
        except OverflowError:
            delay = call["max_delay"]
        return max(call["delay"], min(call["max_delay"], delay))

    def run_local(self, job: dict, *, sleep=time.sleep) -> dict:
        pool = ThreadPoolExecutor(max_workers=4)
        try:
            return self._run_local(job, sleep, pool)
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

    def _run_local(self, job, sleep, pool):
        execution_id = job["id"]
        previous = [row for row in self.runtime.rows("activities")
                    if row.get("workflow_execution_id") == execution_id]
        batch = max((int(row["id"].split(":")[1]) for row in previous), default=0)
        recover_batch = batch
        while True:
            if recover_batch and self.runtime._dispatch_gate_is_open():
                for stage in ("work", "verify"):
                    self._close_interrupted(
                        {"execution_id": execution_id, "batch": recover_batch}, stage,
                        exhausted=False,
                    )
                recover_batch = 0
            step = self.next_step(execution_id, execution_id)
            if "finished" in step:
                return step["finished"]
            if "cancel" in step:
                self.confirm_cancel(execution_id)
                return self.finish(execution_id, "cancelled")
            if "done" in step:
                return self.finish(execution_id, step["done"])
            if "wait" in step:
                batch += 1
                sleep(step["wait"])
                continue
            batch += 1
            call = dict(step, execution_id=execution_id, batch=batch, task_id=job["task_id"])

            def heartbeat():
                if (
                    not call.get("cancel_action")
                    and self.runtime.get("tasks", job["task_id"]).get("cancel_requested")
                ):
                    raise ActivityStopped()

            for hint in range(1, step["attempts"] + 1):
                future = pool.submit(self.run_stage, call, hint, heartbeat)
                try:
                    result = future.result(timeout=step["timeout"])
                    break
                except TimeoutError:
                    future.cancel()
                    exhausted = hint == step["attempts"]
                    self._close_interrupted(call, step["stage"], exhausted=exhausted)
                    if exhausted:
                        result = self.settle(call, "activity_timed_out")
                        break
                    sleep(self.retry_delay(call, hint))
                except ActivityStopped:
                    result = {}
                    break
                except (RetryActivity, LostActivityResult) as exc:
                    if hint == step["attempts"]:
                        result = self.settle(call, "attempts_exhausted")
                        break
                    sleep(exc.delay if isinstance(exc, RetryActivity) else self.retry_delay(call, hint))
                except StopActivity as exc:
                    result = self.settle(call, str(exc))
                    break
            if "done" in result:
                return self.finish(execution_id, result["done"])
            if "wait" in result:
                sleep(result["wait"])
