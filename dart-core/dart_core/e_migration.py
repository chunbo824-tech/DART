"""DART E: explicit forward migration for a history-bearing isolated copy.

``e_review.enable_e_review`` deliberately refuses a project that has any formal
worker attempt (``task_has_history``).  That rule is left untouched.  This
module is the separate, explicit path for a stopped *isolated copy* whose
historical records must be kept while E is enabled for new work only.

One command appends, atomically:

* a ``dart.e.migration.v1`` boundary row in ``runtime_meta`` recording the
  cutover cursor, the bound instance/project, the operator, the confirmation
  digest and the digest of the history that must remain unchanged;
* the ordinary ``dart.e.policy.v1`` row for the project, bound to the current
  ledger identity; and
* an ``e.migration.cutover_recorded`` event followed by an
  ``e.policy.enabled`` event (source ``e-review``, same shape as ordinary
  enablement).

The transaction never rewrites tasks, attempts, candidates, verifications,
approvals, pauses, timers, plans or their history.  It refuses to run unless
all of the following hold:

* the ledger is a registered B clone (``register_clone`` for another path);
* the B instance id, project id and the runtime's actual root/storage match;
* the dispatch gate is closed with a completed recovery, i.e. dispatch was
  stopped and the caches were rebuilt from the event chain;
* the active writer has been released;
* the caller supplies the exact current ``[seq, sha256]`` cursor and a
  confirmation token built from the instance/project/cursor;
* there are no unknown impacts or live authority: unresolved
  Effects/exposures, open attempts, pending timers/outbox deliveries, pending
  E/C/D/B authorizations, unsettled C rounds, or active workflows;
* the project has no E-owned rows at all.

"Old authorizations are not inherited" is therefore enforced structurally:
a project with any E state is refused, and the migration never issues an E
opening, clause or overall approval.  After the cutover every new start,
clause approval and overall acceptance must go through the normal E flow.
Old approvals and pauses remain readable but grant nothing under E.  Repeated
calls with the same command key replay the stored receipt; any other repeat is
refused as ``already_migrated`` (and a normally enabled project as
``already_enabled``).

This module only appends local ledger rows.  It performs no network, host,
quota, child-process or configuration access and is not an authentication
layer: ``operator_id``/``confirmation`` are caller-declared local facts, not a
substitute for the production host approval that must be arranged separately.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any

from . import e_review as _e
from .base import DISPATCH_GATE_ID, _pending_items, _timer_pending
from .b_pilot import LEDGER_INSTANCE_ID, normalize_path

__all__ = [
    "EMigrationError",
    "E_MIGRATION_KIND",
    "E_MIGRATION_VERSION",
    "migrate_enable_e_review",
    "migration_confirmation",
    "inspect_e_migration",
    "read_e_migration",
    "e_migration_history_digest",
]

E_MIGRATION_KIND = "dart.e.migration.v1"
E_MIGRATION_VERSION = "e.migration.v1"

_BOUNDARY_PREFIX = "e:migration:"
_INSTANCE_KIND = "dart.b.ledger_instance.v1"
_E_OWNED_KINDS = frozenset(
    {
        _e.E_POLICY_KIND,
        _e.E_OPENING_KIND,
        _e.E_CLAUSE_KIND,
        _e.E_OVERALL_KIND,
        _e.E_BATCH_KIND,
    }
)

#: D handoff statuses that leave no live delivery authority behind.
_TERMINAL_D_HANDOFF = frozenset(
    {"started", "manual_review", "obsolete", "cancelled", "closed", "continued"}
)
#: C rounds in any other state are still live work and block the cutover.
_TERMINAL_C_ROUND = frozenset({"ended", "retired"})

_D_HANDOFF_KIND = "dart.d.handoff.v1"
_D_AUTO_KIND = "dart.d.auto_mode.v1"
_C_ROUND_KIND = "dart.c.round.v1"
_C_GRANT_KIND = "dart.c.owner_grant.v1"
_C_IMPACT_KIND = "dart.c.impact.v1"
_B_PENDING_DISPATCH_KIND = "dart.b.pending_dispatch.v1"
_ACTIVE_WORKFLOW_STATUSES = frozenset({"running", "waiting", "blocked"})


class EMigrationError(ValueError):
    """Fail-closed migration error with a stable machine-readable reason."""

    def __init__(
        self,
        message: str,
        *,
        reason: str | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason or type(self).__name__
        self.details = copy.deepcopy(dict(details)) if details is not None else {}


# ---------------------------------------------------------------------------
# Small helpers (same canonical JSON/digest form as e_review.py)
# ---------------------------------------------------------------------------


def _required_text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise EMigrationError(
            f"{name} must be a non-empty string", reason=f"{name}_missing"
        )
    return value


def _normalise_cursor(value: Any) -> list[Any]:
    if isinstance(value, Mapping):
        seq = value.get("seq")
        digest = value.get("digest")
    elif isinstance(value, (list, tuple)) and len(value) == 2:
        seq, digest = value
    else:
        raise EMigrationError(
            "expected_cursor must be [seq, sha256] or an object with seq and digest",
            reason="expected_cursor_invalid",
        )
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
        raise EMigrationError(
            "expected_cursor.seq must be a non-negative integer",
            reason="expected_cursor_invalid",
        )
    if (
        not isinstance(digest, str)
        or len(digest) != 64
        or any(char not in "0123456789abcdef" for char in digest)
    ):
        raise EMigrationError(
            "expected_cursor.digest must be a 64-character lowercase hex digest",
            reason="expected_cursor_invalid",
        )
    return [int(seq), str(digest)]


def _block(reason: str, message: str, details: Mapping[str, Any] | None = None) -> dict[str, Any]:
    return {
        "reason": reason,
        "message": message,
        "details": copy.deepcopy(dict(details)) if details is not None else {},
    }


def _boundary_id(project_id: str) -> str:
    return _BOUNDARY_PREFIX + project_id


def migration_confirmation(
    instance_id: str, project_id: str, expected_cursor: Any
) -> str:
    """Return the exact confirmation token bound to instance, project and cursor.

    The token is derived from those three facts and nothing else, so a caller
    cannot accidentally confirm a different ledger position or project.  It is
    deliberately not a signature or an authentication proof.
    """

    instance_arg = _required_text(instance_id, "instance_id")
    project_arg = _required_text(project_id, "project_id")
    cursor = _normalise_cursor(expected_cursor)
    return "E-MIGRATE-V1:" + _e._digest(
        {
            "action": "e_migration_new_work_only",
            "instance_id": instance_arg,
            "project_id": project_arg,
            "expected_cursor": cursor,
        }
    )


def e_migration_history_digest(reader: Any) -> str:
    """Digest every non-``runtime_meta`` projection row (the preserved history).

    ``reader`` may be a runtime, a Store or a transaction view.  The digest is
    computed over the canonical JSON of all public projection tables except
    ``runtime_meta`` (where the migration boundary and policy live), so an
    unchanged digest before and after the cutover proves none of the task,
    attempt, candidate, verification, plan, timer or Effect rows were touched.
    """

    from .store import ALLOWED_TABLES

    tables: dict[str, list[dict[str, Any]]] = {}
    for table in ALLOWED_TABLES:
        if table == "runtime_meta":
            continue
        rows = [copy.deepcopy(dict(row)) for row in reader.items(table)]
        rows.sort(key=lambda row: str(row.get("id")))
        tables[table] = rows
    return _e._digest(tables)


def read_e_migration(runtime: Any, project_id: str) -> dict[str, Any] | None:
    """Read the forward-migration boundary row for one project, if present."""

    project_arg = _required_text(project_id, "project_id")
    row = runtime.get("runtime_meta", _boundary_id(project_arg))
    if not isinstance(row, Mapping) or row.get("kind") != E_MIGRATION_KIND:
        return None
    return copy.deepcopy(dict(row))


# ---------------------------------------------------------------------------
# Preconditions
# ---------------------------------------------------------------------------


def _e_state_blockers(tx: Any, project_id: str) -> list[dict[str, Any]]:
    """Blocker for any E state that could be inherited by new work."""

    boundary = tx.get("runtime_meta", _boundary_id(project_id))
    if isinstance(boundary, Mapping):
        return [
            _block(
                "already_migrated",
                "the project already has an E forward-migration boundary",
                {
                    "migration_id": boundary.get("migration_id"),
                    "cutover_cursor": boundary.get("cutover_cursor"),
                },
            )
        ]
    policy_id = _e._policy_id(project_id)
    policy = tx.get("runtime_meta", policy_id)
    if isinstance(policy, Mapping):
        return [
            _block(
                "already_enabled",
                "E review is already enabled for this project; nothing to migrate",
                {"policy_id": policy_id, "enabled_at": policy.get("enabled_at")},
            )
        ]
    task_ids = {
        str(row.get("id"))
        for row in tx.items("tasks")
        if row.get("project_id") == project_id
    }
    leftover: list[str] = []
    for row in tx.items("runtime_meta"):
        kind = row.get("kind")
        if kind not in _E_OWNED_KINDS:
            continue
        if kind == _e.E_POLICY_KIND:
            # A policy row for another project is not this project's state.
            if row.get("project_id") == project_id:
                leftover.append(str(row.get("id")))
            continue
        if row.get("project_id") == project_id or row.get("task_id") in task_ids:
            leftover.append(str(row.get("id")))
    if leftover:
        return [
            _block(
                "e_review_state_present",
                "E-owned records already exist for this project; refusing to "
                "silently inherit old E authorizations or approvals",
                {"row_ids": sorted(leftover)},
            )
        ]
    return []


def _binding_blockers(
    runtime: Any,
    reader: Any,
    *,
    project_id: str,
    instance_id: str,
    expected_cursor: list[Any],
    now: float,
) -> list[dict[str, Any]]:
    blockers: list[dict[str, Any]] = []

    gate = reader.get("runtime_meta", DISPATCH_GATE_ID)
    if not isinstance(gate, Mapping):
        blockers.append(
            _block("dispatch_gate_missing", "the persisted dispatch gate is missing")
        )
    else:
        if gate.get("status") != "closed":
            blockers.append(
                _block(
                    "dispatch_gate_open",
                    "dispatch must be stopped before the cutover",
                    {"status": gate.get("status"), "generation": gate.get("generation")},
                )
            )
        elif gate.get("recovery_complete") is not True:
            blockers.append(
                _block(
                    "recovery_required",
                    "a completed recover() is required after stopping dispatch",
                    {
                        "recovery_complete": gate.get("recovery_complete"),
                        "recovery_key": gate.get("recovery_key"),
                    },
                )
            )

    instance = reader.get("runtime_meta", LEDGER_INSTANCE_ID)
    if not isinstance(instance, Mapping) or instance.get("kind") != _INSTANCE_KIND:
        blockers.append(
            _block(
                "instance_missing",
                "this ledger has no registered B ledger instance",
            )
        )
    else:
        if instance.get("instance_id") != instance_id:
            blockers.append(
                _block(
                    "instance_mismatch",
                    "the requested instance_id is not this ledger's instance",
                    {
                        "expected": instance_id,
                        "actual": instance.get("instance_id"),
                    },
                )
            )
        if instance.get("project_id") != project_id:
            blockers.append(
                _block(
                    "project_mismatch",
                    "the B instance belongs to another project",
                    {
                        "expected": project_id,
                        "actual": instance.get("project_id"),
                    },
                )
            )
        try:
            actual_root = normalize_path(runtime.workspace)
            actual_storage = normalize_path(runtime.db_path)
        except Exception as exc:  # path identity is part of the binding
            blockers.append(
                _block(
                    "instance_location_unverifiable",
                    "the runtime location could not be normalized",
                    {"error": f"{type(exc).__name__}: {exc}"},
                )
            )
        else:
            if (
                instance.get("root") != actual_root
                or instance.get("storage_path") != actual_storage
            ):
                blockers.append(
                    _block(
                        "instance_location_mismatch",
                        "the B instance was registered for another root/storage",
                        {
                            "root_matches": instance.get("root") == actual_root,
                            "storage_matches": instance.get("storage_path")
                            == actual_storage,
                        },
                    )
                )
        clone_of = instance.get("clone_of") or instance.get("source_instance_id")
        if instance.get("environment") not in {"isolated", "isolated-clone"}:
            blockers.append(_block("environment_not_isolated", "only isolated copies are supported"))
        source_cursor = instance.get("source_cursor")
        if (
            not isinstance(clone_of, str)
            or not clone_of
            or instance.get("cloned_at") is None
        ):
            blockers.append(
                _block(
                    "isolated_copy_required",
                    "this API only enables E on a registered isolated clone "
                    "(register_clone provenance is required)",
                )
            )
        elif not (
            isinstance(source_cursor, (list, tuple))
            and len(source_cursor) == 2
            and isinstance(source_cursor[1], str)
        ):
            blockers.append(
                _block(
                    "isolated_copy_required",
                    "the clone provenance is missing its source cursor",
                )
            )
        elif (
            isinstance(instance.get("source_storage_path"), str)
            and instance.get("source_storage_path")
            and instance.get("source_storage_path") == instance.get("storage_path")
        ):
            blockers.append(
                _block(
                    "isolated_copy_required",
                    "the clone reports the same storage path as its source",
                )
            )
        writer = instance.get("writer")
        if not isinstance(writer, Mapping) or writer.get("status") not in {"released", "active"}:
            blockers.append(
                _block(
                    "writer_state_unknown",
                    "the instance writer state is missing; cannot prove that "
                    "no writer is active",
                )
            )
        elif writer.get("status") == "active":
            blockers.append(
                _block(
                    "active_writer",
                    "release the active writer before the cutover",
                    {
                        "writer_id": writer.get("writer_id"),
                        "epoch": writer.get("epoch"),
                        "pid": writer.get("pid"),
                    },
                )
            )

    try:
        actual_cursor = runtime.store.cursor()
        actual = [int(actual_cursor[0]), str(actual_cursor[1])]
    except Exception as exc:
        blockers.append(
            _block(
                "cursor_unavailable",
                "the ledger cursor could not be read",
                {"error": f"{type(exc).__name__}: {exc}"},
            )
        )
    else:
        if actual != list(expected_cursor):
            blockers.append(
                _block(
                    "cursor_mismatch",
                    "the ledger cursor is not the expected reviewed cutover cursor",
                    {"expected": list(expected_cursor), "actual": actual},
                )
            )
    return blockers


def _live_work_blockers(reader: Any, *, now: float) -> list[dict[str, Any]]:
    """Ledger-wide unresolved work/authority that blocks a historical cutover."""

    blockers: list[dict[str, Any]] = []

    pending = _pending_items(reader)
    if any(pending.values()):
        blockers.append(
            _block(
                "unknown_impacts",
                "unresolved Effects/exposures are still present",
                {"pending": pending},
            )
        )

    open_attempts = sorted(
        str(row.get("id"))
        for row in reader.items("activity_attempts")
        if row.get("status") == "started"
    )
    if open_attempts:
        blockers.append(
            _block(
                "open_attempts",
                "activity attempts are still started",
                {"attempt_ids": open_attempts},
            )
        )

    pending_timers = sorted(
        str(row.get("id")) for row in reader.items("timers") if _timer_pending(row)
    )
    if pending_timers:
        blockers.append(
            _block(
                "pending_timers",
                "pending timers could fire after the cutover",
                {"timer_ids": pending_timers},
            )
        )

    pending_deliveries = sorted(
        str(row.get("id"))
        for row in reader.items("outbox")
        if isinstance(row.get("status"), str)
        and str(row.get("status")).lower() == "pending"
    )
    if pending_deliveries:
        blockers.append(
            _block(
                "pending_deliveries",
                "pending outbox deliveries remain",
                {"delivery_ids": pending_deliveries},
            )
        )

    active_workflows = sorted(
        str(row.get("id"))
        for row in reader.items("workflow_executions")
        if row.get("status") in _ACTIVE_WORKFLOW_STATUSES
    )
    if active_workflows:
        blockers.append(
            _block(
                "active_workflows",
                "workflow executions are still active",
                {"workflow_ids": active_workflows},
            )
        )

    meta = reader.items("runtime_meta")
    unsettled_rounds = sorted(
        str(row.get("round_id") or row.get("id"))
        for row in meta
        if row.get("kind") == _C_ROUND_KIND
        and row.get("status") not in _TERMINAL_C_ROUND
    )
    if unsettled_rounds:
        blockers.append(
            _block(
                "unsettled_c_rounds",
                "C execution rounds are not settled",
                {"round_ids": unsettled_rounds},
            )
        )

    unknown_c_impacts = sorted(
        str(row.get("id") or row.get("impact_id"))
        for row in meta
        if row.get("kind") == _C_IMPACT_KIND and row.get("status") == "unknown"
    )
    if unknown_c_impacts:
        blockers.append(
            _block(
                "unresolved_c_impacts",
                "C revocation impacts are still unknown",
                {"impact_ids": unknown_c_impacts},
            )
        )

    live_grants = sorted(
        str(row.get("grant_id") or row.get("id"))
        for row in meta
        if row.get("kind") == _C_GRANT_KIND
        and row.get("status") == "issued"
        and not row.get("revoked")
    )
    if live_grants:
        blockers.append(
            _block(
                "live_owner_grants",
                "unconsumed C owner grants are still live authorizations",
                {"grant_ids": live_grants},
            )
        )

    pending_tickets = sorted(
        str(row.get("ticket_id") or row.get("id"))
        for row in meta
        if row.get("kind") == _B_PENDING_DISPATCH_KIND
        and row.get("status") == "pending"
    )
    if pending_tickets:
        blockers.append(
            _block(
                "pending_dispatch_tickets",
                "B dispatch tickets are still pending",
                {"ticket_ids": pending_tickets},
            )
        )

    open_handoffs = sorted(
        str(row.get("handoff_id") or row.get("id"))
        for row in meta
        if row.get("kind") == _D_HANDOFF_KIND
        and (row.get("pending_external") is not None
             or row.get("unknown_step") is not None
             or row.get("status") == "outcome_unknown"
             or (row.get("auto_revoked_at") is None
                 and row.get("status") not in _TERMINAL_D_HANDOFF))
    )
    if open_handoffs:
        blockers.append(
            _block(
                "pending_handoffs",
                "D handoffs still carry live delivery authority",
                {"handoff_ids": open_handoffs},
            )
        )

    armed_auto = sorted(
        str(row.get("task_id") or row.get("id"))
        for row in meta
        if row.get("kind") == _D_AUTO_KIND and row.get("enabled") is True
    )
    if armed_auto:
        blockers.append(
            _block(
                "auto_mode_enabled",
                "D automatic mode is still enabled",
                {"task_ids": armed_auto},
            )
        )
    return blockers


def _blockers(
    runtime: Any,
    reader: Any,
    *,
    project_id: str,
    instance_id: str,
    expected_cursor: list[Any],
    now: float,
) -> list[dict[str, Any]]:
    valid, reason = runtime.store.check_cutover_caches()
    if not valid:
        return [_block("ledger_cache_mismatch", reason or "cache diverged from history")]
    return [
        *_e_state_blockers(reader, project_id),
        *_binding_blockers(
            runtime,
            reader,
            project_id=project_id,
            instance_id=instance_id,
            expected_cursor=expected_cursor,
            now=now,
        ),
        *_live_work_blockers(reader, now=now),
    ]


def inspect_e_migration(
    runtime: Any,
    *,
    project_id: str,
    instance_id: str,
    expected_cursor: Any,
) -> dict[str, Any]:
    """Read-only preflight for the forward migration.

    Returns the same stable blocker reasons the command would raise, in order.
    It never writes and it does not consume a confirmation.  ``eligible`` is
    true only when ``blockers`` is empty.
    """

    project_arg = _required_text(project_id, "project_id")
    instance_arg = _required_text(instance_id, "instance_id")
    cursor = _normalise_cursor(expected_cursor)
    now = float(runtime.clock())
    blockers = _blockers(
        runtime,
        runtime.store,
        project_id=project_arg,
        instance_id=instance_arg,
        expected_cursor=cursor,
        now=now,
    )
    boundary = read_e_migration(runtime, project_arg)
    current = runtime.store.cursor()
    return {
        "eligible": not blockers,
        "blockers": blockers,
        "project_id": project_arg,
        "instance_id": instance_arg,
        "expected_cursor": cursor,
        "current_cursor": [int(current[0]), str(current[1])],
        "already_migrated": boundary is not None,
        "confirmation": migration_confirmation(instance_arg, project_arg, cursor),
    }


# ---------------------------------------------------------------------------
# The command
# ---------------------------------------------------------------------------


def _history_summary(reader: Any, project_id: str) -> dict[str, Any]:
    tasks = {
        str(row.get("id")): row
        for row in reader.items("tasks")
        if row.get("project_id") == project_id
    }
    task_ids = set(tasks)
    attempts = [
        row for row in reader.items("activity_attempts") if row.get("task_id") in task_ids
    ]
    candidates = [
        row for row in reader.items("candidates") if row.get("task_id") in task_ids
    ]
    verifications = [
        row
        for row in reader.items("verifications")
        if row.get("task_id") in task_ids
    ]
    return {
        "task_ids": sorted(task_ids),
        "task_statuses": {tid: tasks[tid].get("status") for tid in sorted(task_ids)},
        "paused_task_ids": sorted(
            tid for tid in task_ids if tasks[tid].get("pause_requested")
        ),
        "completed_task_ids": sorted(
            tid for tid in task_ids if tasks[tid].get("status") == "completed"
        ),
        "worker_attempts": sum(1 for row in attempts if row.get("kind") == "worker"),
        "activity_attempts": len(attempts),
        "candidates": len(candidates),
        "verifications": len(verifications),
        "passed_verifications": sum(
            1 for row in verifications if row.get("verdict") == "passed"
        ),
    }


def migrate_enable_e_review(
    runtime: Any,
    *,
    key: str,
    project_id: str,
    instance_id: str,
    expected_cursor: Any,
    operator_id: str,
    confirmation: str,
    reason: str = "preserve_history_new_work_only",
) -> dict[str, Any]:
    """Enable E for new work on a stopped, registered, isolated history copy.

    Parameters bind the decision to one instance, project and reviewed cursor:
    ``expected_cursor`` must equal the current ``[seq, sha256]`` ledger cursor,
    and ``confirmation`` must equal
    ``migration_confirmation(instance_id, project_id, expected_cursor)``.
    ``operator_id`` is recorded verbatim.  ``key`` is the idempotency key.

    Replaying the same key with the same request returns the stored receipt
    and appends nothing.  Reusing the key with a different request raises the
    store's ``IdempotencyConflict``.  A new key after a successful migration
    raises :class:`EMigrationError` with reason ``already_migrated`` (a ledger
    enabled without this path raises ``already_enabled``).  A failed command
    rolls back completely, including the boundary and policy rows.
    """

    key_arg = _required_text(key, "key")
    project_arg = _required_text(project_id, "project_id")
    instance_arg = _required_text(instance_id, "instance_id")
    operator_arg = _required_text(operator_id, "operator_id")
    reason_arg = _required_text(reason, "reason")
    cursor = _normalise_cursor(expected_cursor)
    confirmation_arg = _required_text(confirmation, "confirmation")
    expected_confirmation = migration_confirmation(
        instance_arg, project_arg, cursor
    )
    if confirmation_arg != expected_confirmation:
        raise EMigrationError(
            "confirmation does not match this instance, project and cursor",
            reason="confirmation_mismatch",
            details={
                "expected_digest": _e._digest(expected_confirmation),
                "supplied_digest": _e._digest(confirmation_arg),
            },
        )

    request = {
        "op": "e_forward_migration_enable",
        "ledger_id": _e._ledger_identity(runtime, runtime.store),
        "project_id": project_arg,
        "instance_id": instance_arg,
        "expected_cursor": cursor,
        "operator_id": operator_arg,
        "confirmation": confirmation_arg,
        "reason": reason_arg,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        blockers = _blockers(
            runtime,
            tx,
            project_id=project_arg,
            instance_id=instance_arg,
            expected_cursor=cursor,
            now=now,
        )
        if blockers:
            first = blockers[0]
            raise EMigrationError(
                str(first.get("message") or "forward migration refused"),
                reason=str(first.get("reason") or "migration_refused"),
                details={"blockers": blockers},
            )

        # The cursor read here is the pre-commit cursor: the last event of the
        # history that is preserved.  The two migration events are appended
        # after it in this same transaction.
        pre_seq, pre_digest = runtime.store.cursor()
        cutover = [int(pre_seq), str(pre_digest)]
        ledger_id = _e._ledger_identity(runtime, tx)
        instance = tx.get("runtime_meta", LEDGER_INSTANCE_ID)
        assert isinstance(instance, Mapping)  # _binding_blockers proved this
        migration_id = "emig_" + _e._digest(
            [
                "e-forward-migration",
                instance_arg,
                project_arg,
                cutover,
                operator_arg,
                key_arg,
            ]
        )[:24]
        history_digest = e_migration_history_digest(tx)
        summary = _history_summary(tx, project_arg)

        boundary = {
            "id": _boundary_id(project_arg),
            "kind": E_MIGRATION_KIND,
            "migration_version": E_MIGRATION_VERSION,
            "migration_id": migration_id,
            "project_id": project_arg,
            "instance_id": instance_arg,
            "source_instance_id": instance.get("clone_of")
            or instance.get("source_instance_id"),
            "environment": instance.get("environment"),
            "ledger_id": ledger_id,
            "status": "cutover_completed",
            "cutover_cursor": list(cutover),
            "cutover_seq": int(cutover[0]),
            "cutover_digest": str(cutover[1]),
            "expected_cursor": list(cursor),
            "operator_id": operator_arg,
            "confirmation": confirmation_arg,
            "confirmation_digest": _e._digest(confirmation_arg),
            "reason": reason_arg,
            "command_key": key_arg,
            "recorded_at": now,
            "history_digest": history_digest,
            "history": summary,
            "policy_id": _e._policy_id(project_arg),
            "policy_enabled": True,
            "old_authorizations_inherited": False,
            "new_authorizations_require_e_review": True,
            "history_rewritten": False,
            "rollback": "append_only_no_history_rewrite",
        }
        policy = {
            "id": _e._policy_id(project_arg),
            "kind": _e.E_POLICY_KIND,
            "policy_version": _e.E_POLICY_VERSION,
            "status": "enabled",
            "project_id": project_arg,
            "ledger_id": ledger_id,
            "enabled_at": now,
            "enabled_by_key": key_arg,
            "host_subject": operator_arg,
            "host_receipt": "forward-migration:" + migration_id,
            "clause_source": "human_review",
            "migration_id": migration_id,
            "cutover_cursor": list(cutover),
            "migrated_history": True,
        }
        events = [
            _e._event(
                "e.migration.cutover_recorded",
                {"project_id": project_arg, "migration_id": migration_id},
                {
                    "migration_id": migration_id,
                    "instance_id": instance_arg,
                    "source_instance_id": boundary["source_instance_id"],
                    "cutover_cursor": list(cutover),
                    "history_digest": history_digest,
                    "operator_id": operator_arg,
                    "old_authorizations_inherited": False,
                    "policy_enabled_in_same_transaction": True,
                },
                [_e._change("runtime_meta", boundary)],
            ),
            _e._event(
                "e.policy.enabled",
                {"project_id": project_arg},
                {
                    "policy_version": _e.E_POLICY_VERSION,
                    "host_subject": operator_arg,
                    "migration_id": migration_id,
                    "cutover_cursor": list(cutover),
                    "new_work_only": True,
                },
                [_e._change("runtime_meta", policy)],
            ),
        ]
        report = {
            "migrated": True,
            "project_id": project_arg,
            "instance_id": instance_arg,
            "migration_id": migration_id,
            "ledger_id": ledger_id,
            "cutover_cursor": list(cutover),
            "expected_cursor": list(cursor),
            "operator_id": operator_arg,
            "confirmation_digest": boundary["confirmation_digest"],
            "history_digest": history_digest,
            "history": summary,
            "source_instance_id": boundary["source_instance_id"],
            "policy": copy.deepcopy(policy),
            "boundary": copy.deepcopy(boundary),
            "old_authorizations_inherited": False,
            "new_work_only": True,
            "dispatch_gate": "closed",
            "next_step": "recover_then_release_dispatch",
            "cutover_event_types": [
                "e.migration.cutover_recorded",
                "e.policy.enabled",
            ],
        }
        return events, report

    result = copy.deepcopy(runtime._transact(key_arg, request, decide))
    # Same best-effort hook as ordinary enablement: an already-injected trusted
    # human-review provider stays authoritative, and E's explicit clause
    # precheck in tasks.complete still guards completion.
    try:
        _e.install_e_review_provider(runtime)
    except Exception:
        pass
    return result
