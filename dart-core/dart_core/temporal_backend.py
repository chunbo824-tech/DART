"""Temporal scheduler for DART. Install the optional `temporal` dependency."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.common import RetryPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import (
    ActivityError, ApplicationError, CancelledError, WorkflowAlreadyStartedError,
)
from temporalio.worker import Worker

with workflow.unsafe.imports_passed_through():
    from .execution import ActivityStopped, LostActivityResult, RetryActivity, StopActivity


@workflow.defn(name="dart.task.v1")
class TaskWorkflow:
    def __init__(self):
        self._revision = 0
        self._stage = None

    @workflow.signal
    def wake(self, cancel: bool = False) -> None:
        self._revision += 1
        if cancel and self._stage is not None:
            self._stage.cancel()

    async def _ledger(self, method: str, *args):
        return await workflow.execute_activity(
            "dart.ledger.v1", args=[method, list(args)],
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(maximum_interval=timedelta(seconds=30)),
        )

    async def _wait(self, seconds: float, revision: int):
        # A wait_condition timeout is a durable workflow timer, not a worker
        # sleep.  Controlled waits (C remaining budget, D due_at) therefore
        # survive worker replacement and replay from workflow history.
        try:
            await workflow.wait_condition(lambda: self._revision != revision,
                                          timeout=timedelta(seconds=max(0.001, seconds)))
        except asyncio.TimeoutError:
            pass

    @workflow.run
    async def run(self, job: dict) -> dict:
        execution_id = job["id"]
        batch = 0
        run_id = workflow.info().run_id
        while True:
            revision = self._revision
            step = await self._ledger("next_step", execution_id, run_id)
            if "finished" in step:
                return step["finished"]
            if "cancel" in step:
                await self._ledger("confirm_cancel", execution_id)
                return await self._ledger("finish", execution_id, "cancelled")
            if "done" in step:
                return await self._ledger("finish", execution_id, step["done"])
            if "wait" in step:
                await self._wait(step["wait"], revision)
                continue
            batch += 1
            call = dict(step, execution_id=execution_id, task_id=job["task_id"], batch=batch)
            self._stage = workflow.start_activity(
                "dart.stage.v1", call,
                activity_id=f"{step['stage']}-{batch}",
                start_to_close_timeout=timedelta(seconds=step["timeout"]),
                heartbeat_timeout=timedelta(seconds=min(30, step["timeout"])),
                schedule_to_start_timeout=timedelta(minutes=5),
                cancellation_type=workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=max(0.001, step["delay"])),
                    backoff_coefficient=step["backoff"],
                    maximum_interval=timedelta(seconds=max(0.001, step["delay"], step["max_delay"])),
                    maximum_attempts=step["attempts"],
                ),
            )
            try:
                outcome = await self._stage
            except (ActivityError, asyncio.CancelledError) as exc:
                cause = exc.cause if isinstance(exc, ActivityError) else exc
                if isinstance(cause, (CancelledError, asyncio.CancelledError)):
                    # The DART inbox precedes the normal cancel signal. Also
                    # support an engine-originated cancellation.
                    await self._ledger("request_cancel", execution_id, "engine")
                    outcome = {}
                else:
                    reason = cause.type if isinstance(cause, ApplicationError) else "activity_timed_out"
                    outcome = await self._ledger("settle", call, reason)
            finally:
                self._stage = None
            if "done" in outcome:
                return await self._ledger("finish", execution_id, outcome["done"])
            if "wait" in outcome:
                await self._wait(outcome["wait"], revision)


class _Activities:
    def __init__(self, execution):
        self.execution = execution

    @activity.defn(name="dart.ledger.v1")
    def ledger(self, method: str, args: list):
        commands = {
            "next_step": self.execution.next_step,
            "settle": self.execution.settle,
            "finish": self.execution.finish,
            "request_cancel": self.execution.request_cancel,
            "confirm_cancel": self.execution.confirm_cancel,
        }
        try:
            return commands[method](*args)
        except (KeyError, ValueError) as exc:
            raise ApplicationError("DART rejected ledger command", non_retryable=True) from exc

    @activity.defn(name="dart.stage.v1", no_thread_cancel_exception=True)
    def stage(self, call: dict):
        def heartbeat():
            activity.heartbeat()
            if activity.is_cancelled():
                raise ActivityStopped()

        try:
            return self.execution.run_stage(call, activity.info().attempt, heartbeat)
        except ActivityStopped as exc:
            raise CancelledError("DART handler stopped") from exc
        except StopActivity as exc:
            raise ApplicationError("DART stopped dispatch", type=str(exc), non_retryable=True) from exc
        except RetryActivity as exc:
            raise ApplicationError("DART allowed retry", type="retry_allowed",
                                   next_retry_delay=timedelta(seconds=exc.delay)) from exc
        except LostActivityResult as exc:
            raise ApplicationError("Activity outcome missing", type="missing_result") from exc
        except Exception as exc:
            raise ApplicationError("Unclassified handler failure", type="handler_error",
                                   non_retryable=True) from exc


class TemporalBackend:
    """Submit idempotent outbox rows and run a Worker against an explicit task queue."""

    def __init__(self, client: Client, execution, task_queue: str, *, controlled=None):
        # The product entry accepts the same trusted C/D/E policy as the local
        # scheduler.  It is deliberately an explicit constructor argument (or
        # already attached to TaskExecution); it is never inferred from a job
        # payload or an event.
        if controlled is not None:
            bind = getattr(execution, "bind_controlled", None)
            if not callable(bind):
                raise TypeError("execution must expose bind_controlled for controlled policy")
            bind(controlled)
        self.client = client
        self.execution = execution
        self.task_queue = task_queue
        self.controlled = getattr(execution, "controlled", None)

    async def submit(self, key: str, task_id: str):
        job = await asyncio.to_thread(
            self.execution.enqueue, key, task_id, backend="temporal", queue=self.task_queue,
        )
        return await self.deliver(job)

    async def deliver(self, job: dict):
        job = await asyncio.to_thread(self.execution.runtime.get, "outbox", job["id"])
        if job is None:
            raise ValueError("no durable DART outbox row")
        if job["queue"] != self.task_queue or job["backend"] != "temporal":
            raise ValueError("outbox row belongs to a different scheduler")
        if getattr(self.execution, "controlled", None) is None:
            # A C-managed task must not enter a Temporal worker that would
            # reach the legacy start_worker fallback.  Refuse delivery instead
            # of starting a workflow that cannot execute the explicit policy.
            from .c_control import c_policy_enabled

            if c_policy_enabled(self.execution.runtime.store, job.get("task_id")):
                raise ValueError(
                    "C-managed task requires an explicit controlled execution policy"
                )
        if job["status"] == "finished":
            return self.client.get_workflow_handle(job["id"])
        try:
            return await self.client.start_workflow(
                TaskWorkflow.run, job, id=job["id"], task_queue=self.task_queue,
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            )
        except WorkflowAlreadyStartedError as exc:
            return self.client.get_workflow_handle(job["id"], run_id=exc.run_id)

    async def redrive(self):
        rows = await asyncio.to_thread(self.execution.runtime.rows, "outbox")
        handles = []
        for row in rows:
            if row.get("kind") != "task_execution" or row.get("queue") != self.task_queue:
                continue
            if row["status"] == "pending":
                handles.append(await self.deliver(row))
            elif row["status"] == "running":
                task = await asyncio.to_thread(self.execution.runtime.get, "tasks", row["task_id"])
                if task and task.get("cancel_requested") and not task.get("cancel_confirmed_at"):
                    await self.client.get_workflow_handle(row["id"]).signal(TaskWorkflow.wake, True)
        return handles

    async def cancel(self, execution_id: str, key: str):
        result = await asyncio.to_thread(self.execution.request_cancel, execution_id, key)
        if result["outcome"] != "too_late":
            await self.client.get_workflow_handle(execution_id).signal(TaskWorkflow.wake, True)
        return result

    async def wake(self, execution_id: str):
        await self.client.get_workflow_handle(execution_id).signal(TaskWorkflow.wake, False)

    def worker(self, executor: ThreadPoolExecutor, **options) -> Worker:
        activities = _Activities(self.execution)
        return Worker(
            self.client, task_queue=self.task_queue, workflows=[TaskWorkflow],
            activities=[activities.ledger, activities.stage],
            activity_executor=executor, **options,
        )
