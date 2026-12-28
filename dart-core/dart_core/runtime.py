"""Public local durable runtime assembled from the P2 core mixins.

``LocalRuntime`` is the single public entry point for local execution.  It
keeps the existing SQLite ledger (``dart_core.store.Store``), the persisted
dispatch gate and recovery commands from :class:`dart_core.base.RuntimeBase`,
the task/candidate/verification/workflow commands from
:class:`dart_core.tasks.TasksMixin`, and the Effect/exposure transactions from
:class:`dart_core.dispatch.DispatchMixin`.

The adapter code in this module only reconciles small interface differences
between those modules; every write still runs inside the mixins' guarded
``Store.transact`` decisions.

Interface adaptations
---------------------
* ``DispatchMixin._require_control`` expects ``_require_open`` to reject
  paused, cancelled, or inactive tasks as well as the persisted dispatch gate.
  ``RuntimeBase._require_open`` is gate/ledger-only, so this module overrides
  ``_require_control`` to add the existing task-control check.
* ``DispatchMixin.authorize_effect`` records the newly issued authorization in
  ``effect.last_authorization_id``.  ``RuntimeBase._require_open`` treats that
  pointer as a consumed reference, so a freshly issued, unconsumed
  authorization would be misread as an unresolved Effect and the very next
  ``claim_dispatch`` would be blocked.  The read-only gate view below hides the
  non-consuming pointer (and recognizes the issued authorization) only for the
  duration of the base gate check.  Claimed/consumed/voided authorizations are
  still rejected and remain blocking.
* ``authorize_effect`` itself is the dedicated Effect retry gate.  Its control
  check must not reject the target Effect as "pending" before the retry gate
  can decide whether a fresh authorization may be issued (for example the
  same-key dedupe branch after an ``unknown`` outcome).  The target Effect is
  therefore excluded only from the dispatch-gate pending check during that one
  call; the persisted dispatch gate, task controls, other pending
  Effects/exposures, and the retry guard inside the transaction remain active.
* ``RuntimeBase._on_timer_fired`` only marks the timer row fired.  For a fired
  attempt-timeout timer this module writes a unique ``outbox`` delivery in the
  same transaction, and the public ``run_due_timers`` scan drains committed
  deliveries through the existing ``timeout`` command.  Delivery IDs and
  timeout command keys are fixed by the timer/attempt/generation and survive
  restart; a closed recovery gate never drains deliveries.

Recovery note: ``RuntimeBase.recover`` / ``release_dispatch`` classify pending
work with ``base._pending_items``; their conservative view can report a
previously issued but unconsumed authorization as pending.  Release still
requires explicit reconciliation of every unresolved Effect/exposure, so the
public workflow is: reopen (gate closed) -> ``recover`` -> record receipts or
reconciliation evidence -> ``release_dispatch`` -> continue.
"""

from __future__ import annotations

import copy
import time
from collections.abc import Mapping
from typing import Any

from .base import DISPATCH_GATE_ID, RuntimeBase
from .dispatch import DispatchMixin
from .tasks import TasksMixin

__all__ = ["LocalRuntime"]

_TASK_OPTION_NAMES = frozenset(
    {
        "trusted_verifier",
        "verifier_policy",
        "fake_verifier",
        "verifier",
        "rule_set_version",
        "verifier_version",
        "verifier_timeout_seconds",
        "retry_delay_seconds",
        "child_timeout_seconds",
    }
)
_CHECKPOINT_OPTION_NAMES = frozenset(
    {
        "checkpoint_auto",
        "checkpoint_every_commit",
        "checkpoint_significant_events",
        "checkpoint_heartbeat_seconds",
        "checkpoint_retention",
    }
)
_CONSUMED_AUTH_FIELDS = (
    "authorization_id",
    "consumed_authorization_id",
    "used_authorization_id",
)
_CONSUMED_AUTH_LIST_FIELDS = (
    "authorization_ids",
    "consumed_authorization_ids",
    "used_authorization_ids",
)
_NON_CONSUMING_AUTH_POINTERS = ("last_authorization_id", "current_authorization_id")
_OUTBOX_TABLE = "outbox"
_TIMEOUT_DELIVERY_KIND = "attempt_timeout"
_TIMEOUT_DELIVERY_PENDING = "pending"
_TIMEOUT_DELIVERY_COMPLETED = "completed"


def _change(table: str, row: Mapping[str, Any]) -> dict[str, Any]:
    value = copy.deepcopy(dict(row))
    return {"table": table, "id": value["id"], "value": value}


def _nonempty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _timeout_delivery_id(
    timer_id: str, attempt_id: str, generation: Any
) -> str:
    return f"timeout:{timer_id}:{attempt_id}:g{generation}"


def _timeout_command_key(delivery_id: str) -> str:
    return f"timer-timeout:{delivery_id}"


def _timeout_writeback_key(delivery_id: str) -> str:
    return f"timer-timeout-delivery:{delivery_id}"


def _consumed_authorization_refs(effect: Mapping[str, Any]) -> set[str]:
    refs: set[str] = set()
    for field in _CONSUMED_AUTH_FIELDS:
        value = effect.get(field)
        if isinstance(value, str) and value:
            refs.add(value)
    for field in _CONSUMED_AUTH_LIST_FIELDS:
        values = effect.get(field)
        if isinstance(values, (list, tuple)):
            refs.update(item for item in values if isinstance(item, str) and item)
    return refs


def _effect_has_fresh_authorization(
    effect: Mapping[str, Any], authorizations: list[Mapping[str, Any]]
) -> bool:
    """Return True for an issued, unconsumed authorization for this Effect."""

    consumed = _consumed_authorization_refs(effect)
    effect_id = effect.get("id")
    for auth in authorizations:
        if auth.get("status") != "issued" or auth.get("consumed"):
            continue
        if auth.get("effect_id") is not None and auth.get("effect_id") != effect_id:
            continue
        for field in ("operation_key", "params_digest"):
            expected = effect.get(field)
            actual = auth.get(field)
            if expected is not None and actual is not None and actual != expected:
                break
        else:
            ids = {
                value
                for value in (auth.get("id"), auth.get("authorization_id"))
                if isinstance(value, str) and value
            }
            if ids and not (ids & consumed):
                return True
    return False


class _GateReadView:
    """Read-only transaction view used only for ``RuntimeBase._require_open``."""

    def __init__(self, tx: Any, *, skip_effect_id: str | None = None) -> None:
        self._tx = tx
        self._skip_effect_id = skip_effect_id

    def get(self, table: str, id: str) -> dict[str, Any] | None:
        return self._tx.get(table, id)

    def items(self, table: str) -> list[dict[str, Any]]:
        rows = self._tx.items(table)
        if table != "effects":
            return rows
        authorizations = self._tx.items("effect_authorizations")
        visible: list[dict[str, Any]] = []
        for row in rows:
            if self._skip_effect_id is not None and row.get("id") == self._skip_effect_id:
                continue
            if _effect_has_fresh_authorization(row, authorizations):
                adjusted = dict(row)
                for field in _NON_CONSUMING_AUTH_POINTERS:
                    adjusted.pop(field, None)
                visible.append(adjusted)
            else:
                visible.append(row)
        return visible


class LocalRuntime(RuntimeBase, TasksMixin, DispatchMixin):
    """Local SQLite-backed runtime: tasks, verification, Effects, recovery.

    Parameters mirror :class:`RuntimeBase`.  Optional task settings can be
    supplied as ``config`` mapping and/or keyword options (for example
    ``trusted_verifier``, ``rule_set_version``, ``verifier_version``,
    ``verifier_timeout_seconds``, ``retry_delay_seconds``).  A verifier policy
    may also be assigned to ``runtime.trusted_verifier`` before ``load_plan``.
    ``clock`` must return finite epoch seconds, as required by ``RuntimeBase``.

    Checkpoint settings (also accepted as top-level keyword options):

    * ``checkpoint_auto`` (default ``True``): write checksummed checkpoints
      automatically inside committing ``Store.transact`` calls.
    * ``checkpoint_every_commit`` (default ``False``): checkpoint every
      successful command, not only significant events.
    * ``checkpoint_significant_events`` (default: the store's
      ``DEFAULT_SIGNIFICANT_EVENT_TYPES``): collection of event types that
      trigger a checkpoint in the same transaction as their state commit; an
      empty collection leaves only heartbeat checkpoints active.
    * ``checkpoint_heartbeat_seconds`` (default ``None``): if set, a commit
      performed at or after this many trusted-clock seconds since the last
      checkpoint writes a heartbeat checkpoint atomically with that commit
      (the first commit establishes the baseline).  Heartbeat checks happen at
      commit boundaries; no background thread is started.
    * ``checkpoint_retention`` (default 16): maximum retained automatic
      checkpoints; oldest automatic rows are pruned, never the newest.

    Replaying an already accepted command key returns its receipt without
    writing events or another checkpoint.
    """

    def __init__(
        self,
        db_path: Any,
        workspace: Any,
        clock: Any = time.time,
        *,
        snapshot_restore: bool = False,
        config: Mapping[str, Any] | None = None,
        **options: Any,
    ) -> None:
        if config is not None and not isinstance(config, Mapping):
            raise TypeError("config must be a mapping or None")
        unknown = sorted(
            set(options).difference(_TASK_OPTION_NAMES | _CHECKPOINT_OPTION_NAMES)
        )
        if unknown:
            raise TypeError(f"unknown LocalRuntime options: {unknown}")
        merged: dict[str, Any] = dict(config) if config is not None else {}
        merged.update(options)
        checkpoint_options = {
            name: merged.pop(name)
            for name in list(merged)
            if name in _CHECKPOINT_OPTION_NAMES
        }
        if merged:
            self.config = merged
        super().__init__(
            db_path,
            workspace,
            clock,
            snapshot_restore=snapshot_restore,
            **checkpoint_options,
        )
        # Re-attach E's human-review evidence provider after a restart only
        # when the ledger already carries an explicit E policy row.  Old
        # ledgers without that row are left byte-for-byte on their old path.
        from .e_review import restore_e_review_provider

        restore_e_review_provider(self)

    # ------------------------------------------------------------------
    # Gate / control adapters
    # ------------------------------------------------------------------
    def _require_open(self, tx: Any, task_id: str | None = None) -> None:
        reader = tx
        if reader is None:
            reader = self._active_tx()
        if reader is None:
            reader = self.store
        skip = getattr(self._local, "authorizing_effect_id", None)
        view = _GateReadView(reader, skip_effect_id=skip)
        super()._require_open(view, task_id)

    def _require_control(self, tx: Any, task_id: str) -> None:
        """Dispatch gate plus pause/cancel/inactive control for Effect paths."""

        self._require_open(tx, task_id)
        task = tx.get("tasks", task_id)
        if isinstance(task, Mapping):
            self._require_task_control_open(task, "dispatch")

    def authorize_effect(
        self,
        key: str,
        effect_id: str,
        attempt_id: str,
        *,
        dedupe_until: int | float | None = None,
        acceptance_deadline: int | float | None = None,
    ) -> dict[str, Any]:
        """Issue one fresh authorization after the Effect retry guard allows it.

        The target Effect is hidden from the pending-Effect part of the
        dispatch-gate check for this call only; the gate open state, task
        controls, other pending rows, and ``DispatchMixin``'s retry gate are
        unchanged.
        """

        previous = getattr(self._local, "authorizing_effect_id", None)
        self._local.authorizing_effect_id = effect_id
        try:
            return super().authorize_effect(
                key,
                effect_id,
                attempt_id,
                dedupe_until=dedupe_until,
                acceptance_deadline=acceptance_deadline,
            )
        finally:
            self._local.authorizing_effect_id = previous

    # ------------------------------------------------------------------
    # Durable timer delivery (timer.fired + outbox in one transaction)
    # ------------------------------------------------------------------
    def _on_timer_fired(
        self, tx: Any, timer: Mapping[str, Any], now: float
    ) -> tuple[list[dict[str, Any]], Any]:
        """Enqueue one durable timeout delivery for an attempt-timeout timer.

        Runs inside ``RuntimeBase.run_due_timers``'s timer-firing transaction,
        so ``timer.fired`` and the pending ``outbox`` row commit atomically.
        The delivery ID binds the timer, Attempt, and candidate generation; the
        timeout command key is derived from that fixed ID.
        """

        if timer.get("kind") != _TIMEOUT_DELIVERY_KIND:
            return [], None
        metadata = timer.get("metadata")
        if not isinstance(metadata, Mapping):
            metadata = {}
        attempt_id = timer.get("attempt_id") or metadata.get("attempt_id")
        timer_id = timer.get("id")
        if not _nonempty_str(attempt_id) or not _nonempty_str(timer_id):
            return [], None
        attempt = tx.get("activity_attempts", attempt_id)
        if not isinstance(attempt, Mapping):
            return [], {
                "kind": _TIMEOUT_DELIVERY_KIND,
                "timer_id": timer_id,
                "attempt_id": attempt_id,
                "enqueued": False,
                "reason": "attempt_missing",
            }
        task_id = timer.get("task_id") or attempt.get("task_id")
        if attempt.get("task_id") is not None and task_id != attempt.get("task_id"):
            return [], {
                "kind": _TIMEOUT_DELIVERY_KIND,
                "timer_id": timer_id,
                "attempt_id": attempt_id,
                "enqueued": False,
                "reason": "attempt_task_mismatch",
            }
        generation = attempt.get("candidate_generation")
        if generation is None:
            generation = metadata.get("generation", 0)
        delivery_id = _timeout_delivery_id(timer_id, attempt_id, generation)
        command_key = _timeout_command_key(delivery_id)
        detail = {
            "kind": _TIMEOUT_DELIVERY_KIND,
            "timer_id": timer_id,
            "attempt_id": attempt_id,
            "task_id": task_id,
            "candidate_generation": generation,
            "delivery_id": delivery_id,
            "outbox_id": delivery_id,
            "command_key": command_key,
        }
        existing = tx.get(_OUTBOX_TABLE, delivery_id)
        if existing is not None:
            detail.update({"enqueued": False, "existing": True})
            return [], detail
        due = timer.get("due_at", timer.get("due"))
        delivery = {
            "id": delivery_id,
            "outbox_id": delivery_id,
            "kind": _TIMEOUT_DELIVERY_KIND,
            "type": _TIMEOUT_DELIVERY_KIND,
            "status": _TIMEOUT_DELIVERY_PENDING,
            "task_id": task_id,
            "attempt_id": attempt_id,
            "activity_attempt_id": attempt_id,
            "attempt_kind": attempt.get("kind"),
            "timer_id": timer_id,
            "candidate_generation": generation,
            "generation": generation,
            "due_at": due,
            "timer_fired_at": now,
            "command_key": command_key,
            "created_at": now,
            "updated_at": now,
            "completed_at": None,
            "outcome": None,
            "task_status": None,
            "attempt_status": None,
            "result": None,
        }
        event = {
            "type": "timer.delivery.enqueued",
            "subject": {
                "outbox_id": delivery_id,
                "timer_id": timer_id,
                "task_id": task_id,
                "attempt_id": attempt_id,
            },
            "data": {
                "kind": _TIMEOUT_DELIVERY_KIND,
                "candidate_generation": generation,
                "command_key": command_key,
                "fired_at": now,
            },
            "changes": [_change(_OUTBOX_TABLE, delivery)],
        }
        detail.update({"enqueued": True, "existing": False})
        return [event], detail

    def _dispatch_gate_is_open(self) -> bool:
        gate = self.store.get("runtime_meta", DISPATCH_GATE_ID)
        return isinstance(gate, Mapping) and gate.get("status") == "open"

    def _pending_timeout_deliveries(self) -> list[dict[str, Any]]:
        pending = [
            row
            for row in self.store.items(_OUTBOX_TABLE)
            if row.get("kind") == _TIMEOUT_DELIVERY_KIND
            and row.get("status") == _TIMEOUT_DELIVERY_PENDING
        ]
        pending.sort(key=lambda row: (str(row.get("timer_id", "")), str(row.get("id", ""))))
        return pending

    def _complete_timeout_delivery(
        self, delivery_id: str, timeout_result: Mapping[str, Any]
    ) -> dict[str, Any]:
        """Persist the timeout receipt back onto the committed delivery row."""

        writeback_key = _timeout_writeback_key(delivery_id)
        request = {
            "operation": "complete_timer_delivery",
            "delivery_id": delivery_id,
        }

        def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            row = tx.get(_OUTBOX_TABLE, delivery_id)
            if not isinstance(row, Mapping):
                raise ValueError(
                    f"timeout delivery {delivery_id!r} disappeared before completion"
                )
            if row.get("status") == _TIMEOUT_DELIVERY_COMPLETED:
                return [], {
                    "delivery_id": delivery_id,
                    "status": _TIMEOUT_DELIVERY_COMPLETED,
                    "already_completed": True,
                }
            now = self.clock()
            updated = copy.deepcopy(dict(row))
            result = copy.deepcopy(dict(timeout_result))
            updated.update(
                {
                    "status": _TIMEOUT_DELIVERY_COMPLETED,
                    "completed_at": now,
                    "updated_at": now,
                    "completed_by": writeback_key,
                    "outcome": result.get("outcome"),
                    "task_status": result.get("task_status"),
                    "attempt_status": result.get("status"),
                    "result": result,
                }
            )
            event = {
                "type": "timer.delivery.completed",
                "subject": {
                    "outbox_id": delivery_id,
                    "timer_id": row.get("timer_id"),
                    "task_id": row.get("task_id"),
                    "attempt_id": row.get("attempt_id"),
                },
                "data": {
                    "delivery_id": delivery_id,
                    "outcome": updated.get("outcome"),
                    "task_status": updated.get("task_status"),
                    "attempt_status": updated.get("attempt_status"),
                    "command_key": row.get("command_key"),
                },
                "changes": [_change(_OUTBOX_TABLE, updated)],
            }
            return [event], {
                "delivery_id": delivery_id,
                "status": _TIMEOUT_DELIVERY_COMPLETED,
                "already_completed": False,
                "outcome": updated.get("outcome"),
                "task_status": updated.get("task_status"),
                "attempt_status": updated.get("attempt_status"),
            }

        return self._transact(writeback_key, request, decide)

    def _drain_timeout_deliveries(self) -> dict[str, Any]:
        pending_rows = self._pending_timeout_deliveries()
        drained: list[str] = []
        blocked: list[dict[str, str]] = []
        report: dict[str, Any] = {
            "drained": drained,
            "blocked": blocked,
            "pending": [],
        }
        if not pending_rows:
            return report
        if not self._dispatch_gate_is_open():
            report["pending"] = [str(row.get("id")) for row in pending_rows]
            return report
        for delivery in pending_rows:
            delivery_id = delivery.get("id")
            attempt_id = delivery.get("attempt_id")
            command_key = delivery.get("command_key")
            if not (
                _nonempty_str(delivery_id)
                and _nonempty_str(attempt_id)
                and _nonempty_str(command_key)
            ):
                blocked.append(
                    {"id": str(delivery_id), "reason": "invalid timeout delivery"}
                )
                continue
            try:
                timeout_result = self.timeout(command_key, attempt_id)
            except ValueError as exc:
                blocked.append({"id": delivery_id, "reason": str(exc)})
                continue
            self._complete_timeout_delivery(delivery_id, timeout_result)
            drained.append(delivery_id)
        report["pending"] = [
            str(row.get("id")) for row in self._pending_timeout_deliveries()
        ]
        return report

    def run_due_timers(self, key: str) -> dict[str, Any]:
        """Scan due timers and, with the dispatch gate open, drain deliveries.

        ``RuntimeBase.run_due_timers`` fires due timers and commits their
        ``outbox`` timeouts atomically.  The drain then calls the existing
        ``timeout`` command with the delivery's stable key and writes the
        result back to the delivery row.  Pending deliveries left by a crash
        after the timer transaction are consumed by the next public scan after
        the gate is open; a closed gate or ledger replay never invokes the
        timeout handler.
        """

        report = super().run_due_timers(key)
        drained = self._drain_timeout_deliveries()
        report["drained"] = sorted(drained["drained"])
        report["delivery_blocked"] = sorted(
            drained["blocked"], key=lambda item: item["id"]
        )
        report["pending_deliveries"] = sorted(drained["pending"])
        return report
