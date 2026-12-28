"""Controlled C/D/E execution policy for the durable task scheduler.

Tasks that explicitly opted into the C policy must not use the legacy
``start_worker`` path.  This module turns the C/D/E ledger commands into a
small, step-wise state machine that :mod:`dart_core.execution` can drive from
both its local loop and its Temporal activities.

The *trusted local adapter* is supplied by the host in code (never by a task
spec, event, or model).  It supplies only the host-specific facts/side
effects; every authorization decision remains in the C/D/E ledger:

``first_dispatch(*, execution_id, task_id, task) -> mapping``
    Returns the immutable identity of the first C round: ``thread_id``,
    ``turn_id``, ``target_session_id``, ``writer_id`` and optionally
    ``source``/``invocation``.  The scheduler calls ``C.start_c_round`` with
    these values, so the normal E opening authorization is consumed in the
    same B transaction.
``stop_proof(*, task_id, attempt_id) -> mapping | None``
    Returns the trusted executor's stop evidence after a pause/candidate lock
    revoked the C attempt.  ``None`` means "not stopped yet" and the
    scheduler waits.  The scheduler records it with
    ``C.record_c_stop_proof``, which freezes the C clock.
``quota_probe(handoff, now) -> mapping | None``
    Fresh host quota snapshot used only by the D due-time recheck.
``handoff_host() -> host``
    Returns the controlled DSH host protocol object described by
    :mod:`dart_core.d_dsh`.  The scheduler wraps it in the normal
    ``DSHHandoffAdapter`` (bounded lease, authoritative readback, one step at
    a time).  E quota-resume authorization is checked inside
    ``D.continue_handoff`` exactly as before.

The optional ``first_action_receipt(*, handoff_id, attempt_id, digest)``
callback may return the trusted receipt for the first C-verified progress.
Without it the normal C progress record is still required before D marks the
handoff started.

Usage::

    control = ControlledExecution(runtime, adapter, owner="host-owner")
    execution = TaskExecution(runtime, handlers, controlled=control)
    backend = TemporalBackend(client, execution, queue, controlled=control)

Only tasks that explicitly enabled the C policy use this path; tasks without
that ledger row keep the existing TaskExecution behaviour.  A C-managed task
without an attached policy fails closed (``controlled_adapter_required``), it
never falls back to ``start_worker``.  The adapter and the DSH host protocol
are still controlled/local boundaries: this module does not claim H1-H4 or a
real desktop integration.  A committed ``cancel_requested`` closes through
:mod:`dart_core.c_cancel`: the C ledger revokes authority, requires the
trusted adapter's stop proof, and only then ends the round and confirms the
task.  The legacy ``confirm_cancel`` path is not used.

An expected policy refusal (missing/revoked E authorization, malformed
adapter fact, or a D terminal review) finishes that scheduled execution with
``rejected:<reason>`` or the D terminal status; it does not silently dispatch
again.  A new explicit schedule is required after the operator resolves it.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any, Protocol, runtime_checkable

from .c_control import c_policy_enabled, read_c_state
from .d_dsh import DSHHandoffAdapter, DSHProtocolError
from .d_handoff import DHandoffError, list_handoffs


__all__ = [
    "ControlledExecution",
    "ControlledExecutionError",
    "ControlledLocalAdapter",
]


class ControlledExecutionError(ValueError):
    """A trusted-adapter answer was missing, malformed, or unsafe."""

    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


@runtime_checkable
class ControlledLocalAdapter(Protocol):
    """Structural contract for the host-owned C/D/E local boundary."""

    runtime: Any

    def first_dispatch(
        self, *, execution_id: str, task_id: str, task: Mapping[str, Any]
    ) -> Mapping[str, Any]: ...

    def stop_proof(
        self, *, task_id: str, attempt_id: str
    ) -> Mapping[str, Any] | None: ...

    def quota_probe(
        self, handoff: Mapping[str, Any], now: float
    ) -> Mapping[str, Any] | None: ...

    def handoff_host(self) -> Any: ...


_DISPATCH_FIELDS = ("thread_id", "turn_id", "target_session_id", "writer_id")
# Activity delivery retries are independent from the task's C round count.
# Every action is idempotent from the ledger, so allow a small retry budget
# for a lost worker/result before surfacing a handler failure.
_STEP_ATTEMPTS = 3


def _reason(exc: BaseException) -> str:
    value = getattr(exc, "reason", None)
    if isinstance(value, str) and value:
        return value
    return type(exc).__name__


def _rejected(exc: BaseException) -> dict[str, Any]:
    return {"done": "rejected:" + _reason(exc)}


def _positive_seconds(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(name + " must be a number")
    number = float(value)
    if not number > 0 or number == float("inf"):
        raise ValueError(name + " must be positive and finite")
    return number


def _serial(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        return 0
    return value


class ControlledExecution:
    """Step-wise C/D/E policy shared by the local and Temporal task schedulers."""

    def __init__(
        self,
        runtime: Any,
        adapter: ControlledLocalAdapter,
        *,
        owner: str,
        lease_seconds: float = 60.0,
    ) -> None:
        if not isinstance(owner, str) or not owner.strip():
            raise ValueError("controlled owner must be a non-empty string")
        if getattr(adapter, "runtime", None) is not runtime:
            raise ValueError("the trusted local adapter must use the same runtime")
        for name in ("first_dispatch", "stop_proof", "quota_probe", "handoff_host"):
            if not callable(getattr(adapter, name, None)):
                raise TypeError("trusted local adapter is missing " + name)
        receipt = getattr(adapter, "first_action_receipt", None)
        if receipt is not None and not callable(receipt):
            raise TypeError("first_action_receipt must be callable or absent")
        self.runtime = runtime
        self.adapter = adapter
        self.owner = owner
        self.lease_seconds = _positive_seconds(lease_seconds, "lease_seconds")
        self._poll_seconds = 15.0
        self._host_adapter: DSHHandoffAdapter | None = None
        self._receipt_callback = receipt

    # ------------------------------------------------------------------
    # Wiring and read helpers
    # ------------------------------------------------------------------
    def enabled(self, task_id: str) -> bool:
        """Whether this task explicitly enabled the C policy in the ledger."""

        return c_policy_enabled(self.runtime.store, task_id)

    def _host(self) -> DSHHandoffAdapter:
        if self._host_adapter is None:
            host = self.adapter.handoff_host()
            if host is None:
                raise ControlledExecutionError("handoff_host_missing")
            self._host_adapter = DSHHandoffAdapter(
                self.runtime,
                host,
                owner=self.owner,
                lease_seconds=self.lease_seconds,
            )
        return self._host_adapter

    def _action(
        self, action: str, task: Mapping[str, Any]
    ) -> dict[str, Any]:
        spec = task.get("spec") or {}
        policy = spec.get("retry_policy") or {}
        return {
            "stage": "controlled",
            "action": action,
            "timeout": float(spec.get("timeout_seconds", 30)),
            "attempts": max(_STEP_ATTEMPTS, int(spec.get("max_attempts", 1))),
            "delay": float(self.runtime._retry_delay(spec)),
            "backoff": float(policy.get("backoff_coefficient", 2.0)),
            "max_delay": float(policy.get("maximum_interval_seconds", 600.0)),
        }

    def _continued_handoff(
        self, task_id: str, attempt_id: str | None = None
    ) -> dict[str, Any] | None:
        rows = [
            row
            for row in list_handoffs(self.runtime, task_id=task_id)
            if row.get("status") == "continued"
        ]
        if attempt_id is not None:
            matching = [
                row
                for row in rows
                if (row.get("continuation") or {}).get("attempt_id") == attempt_id
            ]
            if matching:
                rows = matching
        if not rows:
            return None
        return copy.deepcopy(
            max(
                rows,
                key=lambda row: (
                    float(row.get("updated_at") or 0),
                    str(row.get("handoff_id")),
                ),
            )
        )

    def _first_action_ready(
        self, handoff: Mapping[str, Any], state: Mapping[str, Any]
    ) -> bool:
        round_row = state.get("round") or {}
        attempt = state.get("attempt") or {}
        continuation = handoff.get("continuation") or {}
        if attempt.get("attempt_id") != continuation.get("attempt_id"):
            return False
        if attempt.get("authority_status") != "active":
            return False
        last = round_row.get("last_progress") or {}
        digest = last.get("digest")
        if not isinstance(digest, str) or not digest:
            return False
        if _serial(round_row.get("progress_serial")) <= _serial(
            continuation.get("progress_serial_at_continue")
        ):
            return False
        if digest not in (round_row.get("progress_digests") or []):
            return False
        if digest in (handoff.get("progress_digests_at_capture") or []):
            return False
        return True

    def _terminal_handoff(
        self, task_id: str, round_id: str | None
    ) -> str | None:
        for row in list_handoffs(self.runtime, task_id=task_id):
            if round_id is not None and row.get("round_id") != round_id:
                continue
            status = row.get("status")
            if status in {"manual_review", "obsolete", "cancelled", "closed"}:
                return str(status)
            if row.get("auto_revoked_at") is not None and status != "started":
                return "manual_review"
        return None

    # ------------------------------------------------------------------
    # TaskExecution decision point
    # ------------------------------------------------------------------
    def next_step(
        self,
        execution_id: str,
        job: Mapping[str, Any],
        task: Mapping[str, Any],
        *,
        poll_seconds: float = 15.0,
    ) -> dict[str, Any] | None:
        """Return a wait/done/controlled step, or ``None`` for legacy verify.

        ``None`` is only returned once the C round is already in its
        ``verifying`` phase.  The caller then uses the common verifier path;
        it never decides to call the legacy worker start.
        """

        self._poll_seconds = _positive_seconds(poll_seconds, "poll_seconds")
        try:
            return self._next_step(execution_id, job, task, self._poll_seconds)
        except ValueError as exc:
            return _rejected(exc)

    def _next_step(
        self,
        execution_id: str,
        job: Mapping[str, Any],
        task: Mapping[str, Any],
        poll_seconds: float,
    ) -> dict[str, Any] | None:
        from .d_handoff import pending_wakes, read_handoff

        task_id = str(task["id"])
        if task.get("cancel_requested"):
            return self._cancel_step(execution_id, task, poll_seconds)
        state = read_c_state(self.runtime, task_id)
        round_row = state.get("round")
        if not isinstance(round_row, Mapping):
            if task.get("status") == "ready":
                return self._action("first_dispatch", task)
            return {"wait": poll_seconds}

        status = round_row.get("status")
        if status == "verifying":
            return None
        if status == "active":
            handoff = self._continued_handoff(
                task_id, (state.get("attempt") or {}).get("attempt_id")
            )
            if handoff is not None and self._first_action_ready(handoff, state):
                return self._action("first_action", task)
            if (
                state.get("projected_status") == "expired_pending_settlement"
                or int(state.get("remaining_ms") or 0) <= 0
            ):
                return self._action("settle", task)
            attempt = state.get("attempt") or {}
            if attempt.get("authority_status") == "revoked":
                return self._action("stop_proof", task)
            remaining = max(1.0, float(state.get("remaining_ms") or 1)) / 1000.0
            return {"wait": max(0.001, min(poll_seconds, remaining))}

        if status == "waiting":
            now = float(self.runtime.clock())
            wakes = [
                item
                for item in pending_wakes(self.runtime)
                if item.get("task_id") == task_id
            ]
            if wakes:
                first = wakes[0]
                if first.get("scheduler_execution") != execution_id:
                    return {"done": "scheduler_owner_mismatch"}
                due_at = float(first["due_at"])
                if due_at > now + 1e-6:
                    # Wait with the workflow's durable timer, but re-check the
                    # ledger at the scheduler's poll cadence.  Hosts advance a
                    # controlled clock independently, and a replacement worker
                    # must notice that without relying on a long timer.
                    return {
                        "wait": max(0.001, min(poll_seconds, due_at - now))
                    }
                row = read_handoff(self.runtime, str(first["handoff_id"])) or {}
                if row.get("status") == "pending_recheck":
                    return self._action("d_recheck", task)
                return self._action("d_step", task)
            outcome = self._terminal_handoff(task_id, round_row.get("round_id"))
            if outcome is not None:
                return {"done": outcome}
            return {"wait": poll_seconds}

        if status == "expired":
            return {"done": "failed"}
        return {"wait": poll_seconds}

    def _cancel_step(
        self, execution_id: str, task: Mapping[str, Any], poll_seconds: float
    ) -> dict[str, Any]:
        """Close one committed C cancellation from the ledger, never legacy work."""

        from .c_cancel import complete_c_cancel, revoke_c_cancel_authority
        from .c_control import read_c_state

        task_id = str(task["id"])
        if task.get("status") == "cancelled":
            return {"done": "cancelled"}
        state = read_c_state(self.runtime, task_id)
        round_row = state.get("round")
        attempt = state.get("attempt") or {}
        if isinstance(round_row, Mapping) and attempt.get("authority_status") == "active":
            revoke_c_cancel_authority(
                self.runtime,
                key=f"{execution_id}:c-cancel:revoke:{attempt.get('attempt_id')}",
                task_id=task_id,
            )
            state = read_c_state(self.runtime, task_id)
            round_row = state.get("round")
            attempt = state.get("attempt") or {}
        if (
            isinstance(round_row, Mapping)
            and isinstance(attempt, Mapping)
            and attempt.get("attempt_id")
        ):
            if attempt.get("stop_verified") is not True:
                if attempt.get("authority_status") in {"revoked", "expired"}:
                    action = self._action("stop_proof", task)
                    # This stage exists to finish an already-committed cancel;
                    # the local heartbeat must not abort it for that same flag.
                    action["cancel_action"] = True
                    return action
                if attempt.get("authority_status") == "active":
                    return {"wait": poll_seconds}
                raise ControlledExecutionError("cancel_attempt_authority_invalid")
        result = complete_c_cancel(
            self.runtime,
            key=f"{execution_id}:c-cancel:complete",
            task_id=task_id,
        )
        if result.get("cancelled") is True:
            return {"done": "cancelled"}
        return {"wait": poll_seconds}

    # ------------------------------------------------------------------
    # TaskExecution.run_stage entry
    # ------------------------------------------------------------------
    def run_stage(
        self, call: Mapping[str, Any], hint: int = 1, heartbeat=lambda: None
    ) -> dict[str, Any]:
        action = call.get("action")
        try:
            heartbeat()
            if action == "first_dispatch":
                result = self._first_dispatch(call)
            elif action == "stop_proof":
                result = self._stop_proof(call)
            elif action == "settle":
                result = self._settle(call)
            elif action == "d_recheck":
                result = self._d_recheck(call)
            elif action == "d_step":
                result = self._d_step(call)
            elif action == "first_action":
                result = self._first_action(call)
            else:
                raise ControlledExecutionError("unknown_controlled_action")
            heartbeat()
            return result
        except DSHProtocolError:
            # A held lease or an unavailable host is retried after a bounded wait.
            return {"wait": self._poll_seconds}
        except ValueError as exc:
            if action == "stop_proof" and call.get("cancel_action"):
                # An invalid receipt must never finish a cancellation workflow.
                return {"wait": self._poll_seconds}
            return _rejected(exc)

    # ------------------------------------------------------------------
    # Individual controlled actions
    # ------------------------------------------------------------------
    def _first_dispatch(self, call: Mapping[str, Any]) -> dict[str, Any]:
        from .c_control import start_c_round

        task_id = str(call["task_id"])
        task = self.runtime.get("tasks", task_id)
        if not isinstance(task, Mapping):
            raise ControlledExecutionError("task_missing")
        if read_c_state(self.runtime, task_id).get("round") is not None:
            return {}
        identity = self.adapter.first_dispatch(
            execution_id=str(call["execution_id"]), task_id=task_id, task=task
        )
        if not isinstance(identity, Mapping):
            raise ControlledExecutionError("first_dispatch_invalid")
        for name in _DISPATCH_FIELDS:
            value = identity.get(name)
            if not isinstance(value, str) or not value.strip():
                raise ControlledExecutionError("first_dispatch_" + name + "_missing")
        source = identity.get("source") or "dsh"
        if not isinstance(source, str) or not source.strip():
            raise ControlledExecutionError("first_dispatch_source_invalid")
        invocation = identity.get("invocation")
        if invocation is not None and not isinstance(invocation, Mapping):
            raise ControlledExecutionError("first_dispatch_invocation_invalid")
        start_c_round(
            self.runtime,
            key=str(call["execution_id"]) + ":c-first",
            task_id=task_id,
            thread_id=identity["thread_id"],
            turn_id=identity["turn_id"],
            target_session_id=identity["target_session_id"],
            writer_id=identity["writer_id"],
            source=source,
            invocation=invocation,
        )
        return {}

    def _stop_proof(self, call: Mapping[str, Any]) -> dict[str, Any]:
        from .c_control import read_c_attempt, record_c_stop_proof

        task_id = str(call["task_id"])
        state = read_c_state(self.runtime, task_id)
        round_row = state.get("round") or {}
        attempt_id = round_row.get("current_attempt_id")
        if not isinstance(attempt_id, str) or not attempt_id:
            return {}
        attempt = read_c_attempt(self.runtime, attempt_id) or {}
        if attempt.get("stop_verified") is True:
            return {}
        if attempt.get("authority_status") not in {"revoked", "expired"}:
            return {}
        proof = self.adapter.stop_proof(task_id=task_id, attempt_id=attempt_id)
        if proof is None:
            return {"wait": self._poll_seconds}
        if not isinstance(proof, Mapping):
            raise ControlledExecutionError("stop_proof_invalid")
        record_c_stop_proof(
            self.runtime,
            key=str(call["execution_id"]) + ":stop:" + attempt_id,
            attempt_id=attempt_id,
            proof=proof,
        )
        return {}

    def _settle(self, call: Mapping[str, Any]) -> dict[str, Any]:
        from .c_control import settle_c_task

        task_id = str(call["task_id"])
        state = read_c_state(self.runtime, task_id)
        round_row = state.get("round") or {}
        generation = round_row.get("timer_generation")
        key = "%s:settle:%s:%s" % (
            call["execution_id"],
            round_row.get("round_id"),
            generation,
        )
        if isinstance(generation, int) and not isinstance(generation, bool):
            settle_c_task(
                self.runtime, key=key, task_id=task_id, timer_generation=generation
            )
        else:
            settle_c_task(self.runtime, key=key, task_id=task_id)
        return {}

    def _d_recheck(self, call: Mapping[str, Any]) -> dict[str, Any]:
        from .d_handoff import pending_wakes, process_due_wakes, read_handoff

        task_id = str(call["task_id"])
        now = float(self.runtime.clock())
        due: set[str] = set()
        for item in pending_wakes(self.runtime):
            if item.get("task_id") != task_id:
                continue
            if float(item["due_at"]) > now + 1e-6:
                continue
            row = read_handoff(self.runtime, str(item["handoff_id"])) or {}
            if row.get("scheduler_execution") != call["execution_id"]:
                return {"done": "scheduler_owner_mismatch"}
            if row.get("status") == "pending_recheck":
                due.add(str(item["handoff_id"]))
        if not due:
            return {}
        report = process_due_wakes(
            self.runtime,
            owner=self.owner,
            lease_seconds=self.lease_seconds,
            quota_probe=self.adapter.quota_probe,
            handoff_ids=frozenset(due),
        )
        if report.get("errors"):
            # The D command did not consume anything.  Retry only after a wait;
            # the lease and ledger are the authority, not this in-memory wait.
            return {"wait": self._poll_seconds}
        return {}

    def _d_step(self, call: Mapping[str, Any]) -> dict[str, Any]:
        from .d_handoff import pending_wakes, read_handoff

        task_id = str(call["task_id"])
        now = float(self.runtime.clock())
        handoff_id = None
        for item in pending_wakes(self.runtime):
            if item.get("task_id") != task_id:
                continue
            if float(item["due_at"]) > now + 1e-6:
                continue
            row = read_handoff(self.runtime, str(item["handoff_id"])) or {}
            if row.get("status") == "pending_recheck":
                continue
            if row.get("scheduler_execution") != call["execution_id"]:
                return {"done": "scheduler_owner_mismatch"}
            handoff_id = str(item["handoff_id"])
            break
        if handoff_id is None:
            return {}
        try:
            self._host().step(handoff_id)
        except (DHandoffError, DSHProtocolError):
            # The D command records its own blocked/manual state and never
            # sends twice.  Re-read the ledger after a bounded wait instead of
            # treating a guarded refusal as a scheduler crash.
            return {"wait": self._poll_seconds}
        return {}

    def _first_action(self, call: Mapping[str, Any]) -> dict[str, Any]:
        task_id = str(call["task_id"])
        state = read_c_state(self.runtime, task_id)
        handoff = self._continued_handoff(
            task_id, (state.get("attempt") or {}).get("attempt_id")
        )
        if handoff is None or not self._first_action_ready(handoff, state):
            return {}
        if handoff.get("scheduler_execution") != call["execution_id"]:
            return {"done": "scheduler_owner_mismatch"}
        round_row = state.get("round") or {}
        last = round_row.get("last_progress") or {}
        digest = str(last.get("digest"))
        receipt = None
        if self._receipt_callback is not None:
            receipt = self._receipt_callback(
                handoff_id=str(handoff["handoff_id"]),
                attempt_id=str((handoff.get("continuation") or {}).get("attempt_id")),
                digest=digest,
            )
            if receipt is not None and not isinstance(receipt, Mapping):
                raise ControlledExecutionError("first_action_receipt_invalid")
        try:
            self._host().first_action(
                str(handoff["handoff_id"]), progress_digest=digest, receipt=receipt
            )
        except (DHandoffError, DSHProtocolError):
            return {"wait": self._poll_seconds}
        return {}
