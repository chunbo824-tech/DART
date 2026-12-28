"""B phase: isolated, controlled Worker ledger bindings.

This module adds the Re-inspection / Controlled-Worker binding layer requested
by the frozen B contract.  It deliberately builds on the existing
``LocalRuntime`` / ``Store`` transaction boundary and the existing
``CodexWorker`` process path instead of introducing a second execution stack.

Scope of this module
--------------------
* Persistent ledger-instance identity, active-writer ownership, clone
  registration and the still-closed desktop-entry gate.
* Immutable thread/turn bindings.  A conversation may switch tasks or tasks
  may switch conversations by appending a new binding version; old versions
  remain addressable by ``(thread_id, turn_id)`` for late audit events.
* One atomic worker-launch registration transaction which writes the existing
  Codex run marker (``runtime_meta.codex_worker_run:<attempt>``), the existing
  ``side_effect_exposures`` row and a B registration row together.  A separate
  read-only SQLite connection re-verifies that registration before launch.
* ``start_controlled_worker`` is the unified controlled first-dispatch entry:
  one transaction calls ``TasksMixin._start_worker_in_tx`` and also writes the
  source-thread/turn/round binding, marker, exposure, registration and a
  pending-dispatch ticket.  ``CodexWorker`` consumes that ticket exactly once.
  For a registered ledger the old CodexWorker claim path is unavailable: an
  explicit ``binding_id``, matching ``writer_id`` and recovery-side
  ``recovery_db`` location are required at both entry and pre-launch checks
  (binding head, writer, bridges, controls and revocation).
* Required/optional bridge declarations (fail-closed required bridges; an
  optional delegation bridge failure never bypasses the DART gate).
* Copy-only ledger migration with clone identity registration and pending
  timer quarantine, plus a forward-only rollback record that refuses stale
  snapshot overwrites and keeps all later history.

Every state change goes through ``runtime._transact`` (``Store.transact``)
with a durable command key.  The only trusted time source is ``runtime.clock``.
No model, network, real account, desktop tool or external service is used by
this module.
"""

from __future__ import annotations

import copy
import json
import os
import sqlite3
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .base import DISPATCH_GATE_ID, _pending_items, _timer_pending
from .codex_events import (
    CODEX_SOURCES,
    _canonical_observation,
    _digest,
    _find_worker_binding,
)
from .dispatch import _canonical_json, _sha256_json
from .store import StoreCorruption, _read_cursor, _read_row, _verify_chain

__all__ = [
    "BPilotError",
    "BindingConflictError",
    "BridgeUnavailableError",
    "InstanceIdentityError",
    "MigrationRefused",
    "RegistrationBlocked",
    "RollbackRefused",
    "WriterConflictError",
    "assert_instance",
    "assert_dispatch_authority",
    "bind_thread",
    "bridge_report",
    "claim_writer",
    "desktop_entry_status",
    "hook_summary",
    "ingest_thread_observation",
    "list_thread_bindings",
    "list_unattributed",
    "migrate_ledger_copy",
    "normalize_path",
    "quarantine_timers",
    "read_binding",
    "read_dispatch_ticket",
    "read_instance",
    "record_rollback",
    "register_bridge",
    "register_clone",
    "register_instance",
    "register_worker_launch",
    "release_writer",
    "registration_for_ticket",
    "resolve_thread_binding",
    "restart_check",
    "revoke_dispatch_authority",
    "rollback_precheck",
    "start_controlled_worker",
    "consume_dispatch_ticket",
    "verify_worker_launch",
]


LEDGER_INSTANCE_ID = "ledger_instance"
DESKTOP_ENTRY_ID = "desktop_entry"

_INSTANCE_KIND = "dart.b.ledger_instance.v1"
_DESKTOP_KIND = "dart.b.desktop_entry_gate.v1"
_BRIDGE_KIND = "dart.b.bridge.v1"
_BINDING_KIND = "dart.b.thread_binding.v1"
_THREAD_HEAD_KIND = "dart.b.thread_head.v1"
_TURN_INDEX_KIND = "dart.b.thread_turn.v1"
_REGISTRATION_KIND = "dart.b.worker_registration.v1"
_PENDING_DISPATCH_KIND = "dart.b.pending_dispatch.v1"
_REVOCATION_KIND = "dart.b.dispatch_revocation.v1"
_UNATTRIBUTED_KIND = "dart.b.unattributed_observation.v1"
_ROLLBACK_KIND = "dart.b.rollback.v1"

_RUN_MARKER_PREFIX = "codex_worker_run:"
_RUN_MARKER_KIND = "codex_worker_run"
_EXPOSURE_TABLE = "side_effect_exposures"
_EXPOSURE_PARAMS_KEY = "codex-turn"
_BRIDGE_ROLES = frozenset({"required", "optional"})


class BPilotError(ValueError):
    """Base error for the isolated B binding layer (fail-closed)."""

    def __init__(
        self,
        message: str,
        *,
        reason: str | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason or type(self).__name__
        self.details = dict(details) if details is not None else {}


class InstanceIdentityError(BPilotError):
    pass


class WriterConflictError(BPilotError):
    pass


class BridgeUnavailableError(BPilotError):
    pass


class BindingConflictError(BPilotError):
    pass


class RegistrationBlocked(BPilotError):
    pass


class MigrationRefused(BPilotError):
    pass


class RollbackRefused(BPilotError):
    pass


# ---------------------------------------------------------------------------
# Small shared helpers
# ---------------------------------------------------------------------------


def _require_text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value


def normalize_path(value: Any) -> str:
    """Return the normalized identity form used for root/storage matching."""

    raw = os.fspath(value)
    if not isinstance(raw, str) or not raw:
        raise ValueError("path must be a non-empty filesystem path")
    return os.path.normcase(os.path.realpath(raw))


def _change(table: str, row: Mapping[str, Any]) -> dict[str, Any]:
    return {"table": table, "id": row["id"], "value": copy.deepcopy(dict(row))}


def _event(
    event_type: str,
    subject: Mapping[str, Any],
    data: Mapping[str, Any],
    changes: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "type": event_type,
        "source": "b-pilot",
        "subject": dict(subject),
        "data": dict(data),
        "changes": changes,
    }


def _empty_process() -> dict[str, Any]:
    """Same bounded process observation shape as CodexWorker markers."""

    return {
        "started": False,
        "pid": None,
        "returncode": None,
        "timed_out": False,
        "terminated": False,
        "killed": False,
        "stdout_lines": 0,
        "exec_observations": 0,
        "hook_observations": 0,
        "ignored_lines": 0,
        "oversized_lines": 0,
        "stderr_bytes": 0,
        "stdin_bytes": 0,
        "stdin_closed": False,
        "stream_errors": 0,
        "ingest_errors": 0,
        "hook_pump_errors": 0,
        "join_timeouts": 0,
        "marker_update_errors": 0,
        "error_type": None,
    }


def _actual_paths(runtime: Any) -> tuple[str, str]:
    return normalize_path(runtime.workspace), normalize_path(runtime.db_path)


def _instance_view(row: Mapping[str, Any]) -> dict[str, Any]:
    return copy.deepcopy(dict(row))


def _instance_mismatch_details(
    runtime: Any, row: Mapping[str, Any]
) -> dict[str, Any]:
    actual_root, actual_storage = _actual_paths(runtime)
    return {
        "stored": {
            "instance_id": row.get("instance_id"),
            "root": row.get("root"),
            "storage_path": row.get("storage_path"),
            "project_id": row.get("project_id"),
        },
        "actual": {
            "root": actual_root,
            "storage_path": actual_storage,
        },
        "root_matches": row.get("root") == actual_root,
        "storage_matches": row.get("storage_path") == actual_storage,
    }


def read_instance(runtime: Any) -> dict[str, Any] | None:
    """Read the persisted current ledger-instance record (copy)."""

    row = runtime.get("runtime_meta", LEDGER_INSTANCE_ID)
    if row is None:
        return None
    if not isinstance(row, dict) or row.get("kind") != _INSTANCE_KIND:
        raise InstanceIdentityError(
            "ledger_instance metadata is corrupt",
            reason="ledger_instance_corrupt",
        )
    return copy.deepcopy(row)


def assert_instance(
    runtime: Any,
    *,
    project_id: str | None = None,
    writer_id: str | None = None,
    check_writer: bool = False,
) -> dict[str, Any]:
    """Fail closed unless this runtime is the registered writer location."""

    row = read_instance(runtime)
    if row is None:
        raise InstanceIdentityError(
            "ledger instance is not registered",
            reason="ledger_instance_missing",
        )
    details = _instance_mismatch_details(runtime, row)
    if not details["root_matches"] or not details["storage_matches"]:
        raise InstanceIdentityError(
            "ledger instance identity does not match this root/storage; "
            "a clone must be re-registered before it may write",
            reason="clone_requires_registration",
            details=details,
        )
    if project_id is not None and row.get("project_id") != project_id:
        raise InstanceIdentityError(
            "ledger instance belongs to another project",
            reason="project_mismatch",
            details=details,
        )
    if check_writer and writer_id is not None:
        writer = row.get("writer")
        if (
            not isinstance(writer, Mapping)
            or writer.get("status") != "active"
            or writer.get("writer_id") != writer_id
        ):
            raise WriterConflictError(
                "ledger writer authority is not held by this writer",
                reason="writer_authority_mismatch",
                details={"expected": writer_id, "writer": writer},
            )
    return row


def _assert_instance_in_tx(
    runtime: Any,
    tx: Any,
    *,
    project_id: str | None = None,
    writer_id: str | None = None,
    require_writer: bool = True,
) -> dict[str, Any]:
    row = tx.get("runtime_meta", LEDGER_INSTANCE_ID)
    if not isinstance(row, dict) or row.get("kind") != _INSTANCE_KIND:
        raise InstanceIdentityError(
            "ledger instance is not registered",
            reason="ledger_instance_missing",
        )
    details = _instance_mismatch_details(runtime, row)
    if not details["root_matches"] or not details["storage_matches"]:
        raise InstanceIdentityError(
            "ledger instance identity does not match this root/storage; "
            "a clone must be re-registered before it may write",
            reason="clone_requires_registration",
            details=details,
        )
    if project_id is not None and row.get("project_id") != project_id:
        raise InstanceIdentityError(
            "ledger instance belongs to another project",
            reason="project_mismatch",
            details=details,
        )
    if require_writer:
        writer = row.get("writer")
        if not isinstance(writer, Mapping) or writer.get("status") != "active":
            raise WriterConflictError(
                "ledger has no active writer; claim_writer is required",
                reason="writer_not_active",
                details={"writer": writer},
            )
        if writer_id is not None and writer.get("writer_id") != writer_id:
            raise WriterConflictError(
                "ledger writer authority is held by another writer",
                reason="active_writer_conflict",
                details={"expected": writer_id, "writer": writer},
            )
    return copy.deepcopy(row)


def _desktop_row(instance_id: str, now: float, key: str) -> dict[str, Any]:
    return {
        "id": DESKTOP_ENTRY_ID,
        "kind": _DESKTOP_KIND,
        "status": "closed",
        "allowed": False,
        "reason": "B_isolated_worker_only",
        "required_capabilities": ["H1", "H2", "H3", "H4"],
        "ledger_instance_id": instance_id,
        "updated_at": now,
        "updated_by": key,
    }


def desktop_entry_status(runtime: Any) -> dict[str, Any]:
    """Report the desktop-entry gate; B never opens it."""

    row = runtime.get("runtime_meta", DESKTOP_ENTRY_ID)
    if not isinstance(row, dict) or row.get("kind") != _DESKTOP_KIND:
        return {
            "status": "closed",
            "allowed": False,
            "reason": "desktop_entry_record_missing",
            "row": None,
        }
    status = row.get("status")
    return {
        "status": status if status == "closed" else "closed",
        "allowed": False,
        "reason": row.get("reason"),
        "required_capabilities": copy.deepcopy(
            row.get("required_capabilities", [])
        ),
        "row": copy.deepcopy(row),
    }


# ---------------------------------------------------------------------------
# Ledger instance identity and writer authority
# ---------------------------------------------------------------------------


def register_instance(
    runtime: Any,
    *,
    project_id: str,
    writer_id: str,
    instance_id: str | None = None,
    environment: str = "isolated",
    root: Any = None,
    storage_path: Any = None,
) -> dict[str, Any]:
    """Register the persistent identity of this writable ledger instance."""

    project_arg = _require_text(project_id, "project_id")
    writer_arg = _require_text(writer_id, "writer_id")
    environment_arg = _require_text(environment, "environment")
    instance_arg = instance_id or ("ledger-" + uuid.uuid4().hex)
    _require_text(instance_arg, "instance_id")
    actual_root, actual_storage = _actual_paths(runtime)
    root_arg = normalize_path(root) if root is not None else actual_root
    storage_arg = (
        normalize_path(storage_path) if storage_path is not None else actual_storage
    )
    if root_arg != actual_root or storage_arg != actual_storage:
        raise InstanceIdentityError(
            "register_instance must use this runtime's root and storage",
            reason="instance_location_mismatch",
            details={
                "requested": {"root": root_arg, "storage_path": storage_arg},
                "actual": {"root": actual_root, "storage_path": actual_storage},
            },
        )
    key = f"b-instance-register:{instance_arg}"
    request = {
        "op": "b_register_instance",
        "instance_id": instance_arg,
        "project_id": project_arg,
        "writer_id": writer_arg,
        "environment": environment_arg,
        "root": root_arg,
        "storage_path": storage_arg,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        existing = tx.get("runtime_meta", LEDGER_INSTANCE_ID)
        if existing is not None:
            if (
                isinstance(existing, dict)
                and existing.get("kind") == _INSTANCE_KIND
                and existing.get("instance_id") == instance_arg
                and existing.get("project_id") == project_arg
                and existing.get("environment") == environment_arg
                and existing.get("root") == root_arg
                and existing.get("storage_path") == storage_arg
            ):
                return [], {
                    "created": False,
                    "instance": _instance_view(existing),
                    "desktop_entry": tx.get("runtime_meta", DESKTOP_ENTRY_ID),
                }
            raise InstanceIdentityError(
                "ledger already has a different registered identity",
                reason="instance_already_registered",
                details={
                    "existing": existing if isinstance(existing, dict) else None,
                    "requested_instance_id": instance_arg,
                },
            )
        row = {
            "id": LEDGER_INSTANCE_ID,
            "kind": _INSTANCE_KIND,
            "instance_id": instance_arg,
            "project_id": project_arg,
            "environment": environment_arg,
            "root": root_arg,
            "storage_path": storage_arg,
            "writer": {
                "writer_id": writer_arg,
                "status": "active",
                "pid": os.getpid(),
                "epoch": 1,
                "claimed_at": now,
                "released_at": None,
            },
            "revision": 1,
            "created_at": now,
            "updated_at": now,
            "clone_of": None,
            "source_instance_id": None,
            "source_cursor": None,
            "source_cursor_seq": None,
            "source_cursor_digest": None,
            "cloned_at": None,
        }
        desktop = _desktop_row(instance_arg, now, key)
        event = _event(
            "b.ledger_instance.registered",
            {"ledger_instance_id": instance_arg, "project_id": project_arg},
            {
                "instance_id": instance_arg,
                "project_id": project_arg,
                "environment": environment_arg,
                "root": root_arg,
                "storage_path": storage_arg,
                "writer_id": writer_arg,
                "desktop_entry": "closed",
            },
            [_change("runtime_meta", row), _change("runtime_meta", desktop)],
        )
        return [event], {
            "created": True,
            "instance": _instance_view(row),
            "desktop_entry": copy.deepcopy(desktop),
        }

    result = runtime._transact(key, request, decide)
    return copy.deepcopy(result)


def claim_writer(
    runtime: Any, writer_id: str, *, recovery_key: str | None = None
) -> dict[str, Any]:
    """Claim active writer ownership; takeover requires a completed recovery."""

    writer_arg = _require_text(writer_id, "writer_id")
    row = assert_instance(runtime)
    previous = row.get("writer") if isinstance(row.get("writer"), dict) else {}
    epoch = int(previous.get("epoch", 0)) + 1
    key = f"b-writer-claim:{writer_arg}:{epoch}"
    request = {
        "op": "b_claim_writer",
        "writer_id": writer_arg,
        "recovery_key": recovery_key,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        current_row = tx.get("runtime_meta", LEDGER_INSTANCE_ID)
        if not isinstance(current_row, dict) or current_row.get("kind") != _INSTANCE_KIND:
            raise InstanceIdentityError(
                "ledger instance is not registered",
                reason="ledger_instance_missing",
            )
        details = _instance_mismatch_details(runtime, current_row)
        if not details["root_matches"] or not details["storage_matches"]:
            raise InstanceIdentityError(
                "ledger instance identity does not match this root/storage",
                reason="clone_requires_registration",
                details=details,
            )
        writer = current_row.get("writer")
        if isinstance(writer, dict) and writer.get("status") == "active":
            if writer.get("writer_id") != writer_arg:
                gate = tx.get("runtime_meta", DISPATCH_GATE_ID)
                takeover = (
                    recovery_key is not None
                    and isinstance(gate, dict)
                    and gate.get("status") == "closed"
                    and gate.get("recovery_complete") is True
                    and gate.get("recovery_key") == recovery_key
                )
                if not takeover:
                    raise WriterConflictError(
                        "another writer is active; stop it and recover before takeover",
                        reason="active_writer_conflict",
                        details={"writer": copy.deepcopy(writer)},
                    )
            else:
                return [], {"claimed": False, "writer": copy.deepcopy(writer)}
        new_epoch = int(
            (writer or {}).get("epoch", 0) if isinstance(writer, dict) else 0
        ) + 1
        updated = copy.deepcopy(current_row)
        updated["writer"] = {
            "writer_id": writer_arg,
            "status": "active",
            "pid": os.getpid(),
            "epoch": new_epoch,
            "claimed_at": now,
            "released_at": None,
        }
        updated["revision"] = int(current_row.get("revision", 1)) + 1
        updated["updated_at"] = now
        event = _event(
            "b.writer.claimed",
            {"ledger_instance_id": current_row.get("instance_id")},
            {
                "writer_id": writer_arg,
                "epoch": new_epoch,
                "recovery_key": recovery_key,
            },
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "claimed": True,
            "writer": copy.deepcopy(updated["writer"]),
            "instance": _instance_view(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def release_writer(runtime: Any, writer_id: str) -> dict[str, Any]:
    """Release active writer ownership after dispatch has been stopped."""

    writer_arg = _require_text(writer_id, "writer_id")
    row = assert_instance(runtime)
    writer = row.get("writer") if isinstance(row.get("writer"), dict) else {}
    epoch = writer.get("epoch", 0)
    key = f"b-writer-release:{writer_arg}:{epoch}"
    request = {"op": "b_release_writer", "writer_id": writer_arg}

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        current_row = tx.get("runtime_meta", LEDGER_INSTANCE_ID)
        if not isinstance(current_row, dict):
            raise InstanceIdentityError(
                "ledger instance is not registered",
                reason="ledger_instance_missing",
            )
        current_writer = current_row.get("writer")
        if (
            not isinstance(current_writer, dict)
            or current_writer.get("writer_id") != writer_arg
            or current_writer.get("status") != "active"
        ):
            raise WriterConflictError(
                "only the active writer may release writer authority",
                reason="writer_authority_mismatch",
                details={"writer": copy.deepcopy(current_writer)},
            )
        updated = copy.deepcopy(current_row)
        new_writer = copy.deepcopy(current_writer)
        new_writer["status"] = "released"
        new_writer["released_at"] = now
        updated["writer"] = new_writer
        updated["revision"] = int(current_row.get("revision", 1)) + 1
        updated["updated_at"] = now
        event = _event(
            "b.writer.released",
            {"ledger_instance_id": current_row.get("instance_id")},
            {"writer_id": writer_arg, "epoch": new_writer.get("epoch")},
            [_change("runtime_meta", updated)],
        )
        return [event], {
            "released": True,
            "writer": copy.deepcopy(new_writer),
            "instance": _instance_view(updated),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def register_clone(
    runtime: Any,
    *,
    writer_id: str,
    project_id: str | None = None,
    instance_id: str | None = None,
    environment: str | None = None,
) -> dict[str, Any]:
    """Re-register a copied ledger as a new instance with clone provenance."""

    writer_arg = _require_text(writer_id, "writer_id")
    new_id = instance_id or ("ledger-" + uuid.uuid4().hex)
    _require_text(new_id, "instance_id")
    actual_root, actual_storage = _actual_paths(runtime)
    key = f"b-instance-clone:{new_id}"
    request = {
        "op": "b_register_clone",
        "writer_id": writer_arg,
        "project_id": project_id,
        "instance_id": new_id,
        "environment": environment,
        "root": actual_root,
        "storage_path": actual_storage,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        old = tx.get("runtime_meta", LEDGER_INSTANCE_ID)
        if not isinstance(old, dict) or old.get("kind") != _INSTANCE_KIND:
            raise InstanceIdentityError(
                "ledger instance is not registered; cannot re-register a clone",
                reason="ledger_instance_missing",
            )
        old_id = old.get("instance_id")
        if old_id == new_id:
            raise InstanceIdentityError(
                "clone must use a new ledger instance id",
                reason="duplicate_instance_identity",
                details={"instance_id": new_id},
            )
        if old.get("cloned_at") is not None or old.get("clone_of") is not None:
            raise InstanceIdentityError(
                "ledger instance is already a registered clone",
                reason="clone_already_registered",
                details={"instance_id": old_id, "clone_of": old.get("clone_of")},
            )
        if project_id is not None and project_id != old.get("project_id"):
            raise InstanceIdentityError(
                "a clone keeps its source project id",
                reason="clone_project_mismatch",
                details={
                    "source_project_id": old.get("project_id"),
                    "requested_project_id": project_id,
                },
            )
        gate = tx.get("runtime_meta", DISPATCH_GATE_ID)
        if not isinstance(gate, dict) or gate.get("snapshot_restore") is not True:
            raise InstanceIdentityError(
                "clone registration requires a snapshot-restored ledger copy",
                reason="clone_requires_snapshot_restore",
            )
        restored = gate.get("restored_cursor")
        if (
            not isinstance(restored, (list, tuple))
            or len(restored) != 2
            or isinstance(restored[0], bool)
            or not isinstance(restored[0], int)
        ):
            raise InstanceIdentityError(
                "clone registration requires the snapshot source cursor",
                reason="clone_source_cursor_missing",
            )
        source_seq, source_digest = int(restored[0]), str(restored[1])
        project_arg = project_id if project_id is not None else old.get("project_id")
        if not isinstance(project_arg, str) or not project_arg:
            raise InstanceIdentityError(
                "clone requires a project id", reason="project_missing"
            )
        environment_arg = environment or (str(old.get("environment") or "isolated") + "-clone")
        archived = copy.deepcopy(old)
        archived.update(
            {
                "id": f"ledger_instance:source:{old_id}",
                "archived_at": now,
                "status": "cloned",
                "clone_registered_as": new_id,
            }
        )
        new_row = {
            "id": LEDGER_INSTANCE_ID,
            "kind": _INSTANCE_KIND,
            "instance_id": new_id,
            "project_id": project_arg,
            "environment": environment_arg,
            "root": actual_root,
            "storage_path": actual_storage,
            "writer": {
                "writer_id": writer_arg,
                "status": "active",
                "pid": os.getpid(),
                "epoch": 1,
                "claimed_at": now,
                "released_at": None,
            },
            "revision": 1,
            "created_at": now,
            "updated_at": now,
            "clone_of": old_id,
            "source_instance_id": old_id,
            "source_cursor": [source_seq, source_digest],
            "source_cursor_seq": source_seq,
            "source_cursor_digest": source_digest,
            "cloned_at": now,
            "source_root": old.get("root"),
            "source_storage_path": old.get("storage_path"),
        }
        desktop = tx.get("runtime_meta", DESKTOP_ENTRY_ID)
        if isinstance(desktop, dict):
            desktop = copy.deepcopy(desktop)
            desktop["ledger_instance_id"] = new_id
            desktop["status"] = "closed"
            desktop["allowed"] = False
            desktop["updated_at"] = now
            desktop["updated_by"] = key
        else:
            desktop = _desktop_row(new_id, now, key)
        event = _event(
            "b.ledger_instance.clone_registered",
            {"ledger_instance_id": new_id, "source_instance_id": old_id},
            {
                "instance_id": new_id,
                "clone_of": old_id,
                "source_cursor": [source_seq, source_digest],
                "project_id": project_arg,
                "environment": environment_arg,
                "root": actual_root,
                "storage_path": actual_storage,
                "writer_id": writer_arg,
            },
            [
                _change("runtime_meta", new_row),
                _change("runtime_meta", archived),
                _change("runtime_meta", desktop),
            ],
        )
        return [event], {
            "created": True,
            "instance": _instance_view(new_row),
            "source_instance_id": old_id,
            "clone_of": old_id,
            "source_cursor": [source_seq, source_digest],
            "desktop_entry": copy.deepcopy(desktop),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


# ---------------------------------------------------------------------------
# Bridges (required fail-closed, optional never grants permission)
# ---------------------------------------------------------------------------


def register_bridge(
    runtime: Any,
    bridge_id: str,
    *,
    role: str = "required",
    available: bool = True,
    adapter: str | None = None,
) -> dict[str, Any]:
    """Declare one bridge and its availability for this ledger instance."""

    bridge_arg = _require_text(bridge_id, "bridge_id")
    if role not in _BRIDGE_ROLES:
        raise ValueError("role must be required or optional")
    if not isinstance(available, bool):
        raise TypeError("available must be a bool")
    instance = assert_instance(runtime)
    key = f"b-bridge-register:{bridge_arg}:{uuid.uuid4().hex}"
    request = {
        "op": "b_register_bridge",
        "bridge_id": bridge_arg,
        "role": role,
        "available": available,
        "adapter": adapter,
    }
    row_id = f"b_bridge:{bridge_arg}"

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        current = _assert_instance_in_tx(
            runtime, tx, require_writer=False
        )
        existing = tx.get("runtime_meta", row_id)
        revision = 1
        if isinstance(existing, dict):
            revision = int(existing.get("revision", 1)) + 1
        row = {
            "id": row_id,
            "kind": _BRIDGE_KIND,
            "bridge_id": bridge_arg,
            "role": role,
            "available": bool(available),
            "adapter": adapter,
            "ledger_instance_id": current.get("instance_id"),
            "revision": revision,
            "updated_at": now,
            "updated_by": key,
        }
        event = _event(
            "b.bridge.registered",
            {"bridge_id": bridge_arg, "ledger_instance_id": current.get("instance_id")},
            {
                "bridge_id": bridge_arg,
                "role": role,
                "available": bool(available),
                "adapter": adapter,
                "revision": revision,
            },
            [_change("runtime_meta", row)],
        )
        return [event], {"bridge": copy.deepcopy(row)}

    return copy.deepcopy(runtime._transact(key, request, decide))


def _bridge_rows(reader: Any) -> list[dict[str, Any]]:
    return [
        copy.deepcopy(row)
        for row in reader.items("runtime_meta")
        if isinstance(row, Mapping) and row.get("kind") == _BRIDGE_KIND
    ]


def _bridge_check(
    reader: Any, instance_id: str
) -> tuple[list[str], dict[str, Any]]:
    rows = [
        row for row in _bridge_rows(reader) if row.get("ledger_instance_id") == instance_id
    ]
    required = sorted(
        [row for row in rows if row.get("role") == "required"],
        key=lambda row: str(row.get("bridge_id")),
    )
    optional = sorted(
        [row for row in rows if row.get("role") == "optional"],
        key=lambda row: str(row.get("bridge_id")),
    )
    reasons: list[str] = []
    if not required:
        reasons.append("required_bridge_not_declared")
    for row in required:
        if row.get("available") is not True:
            reasons.append("required_bridge_unavailable:" + str(row.get("bridge_id")))
    for row in rows:
        if row.get("role") not in _BRIDGE_ROLES:
            reasons.append("bridge_role_invalid:" + str(row.get("bridge_id")))
    report = {
        "required": required,
        "optional": optional,
        "blocked": bool(reasons),
        "reasons": reasons,
        "optional_available": [row.get("bridge_id") for row in optional if row.get("available") is True],
    }
    return reasons, report


def bridge_report(runtime: Any) -> dict[str, Any]:
    instance = read_instance(runtime)
    instance_id = instance.get("instance_id") if isinstance(instance, dict) else ""
    _reasons, report = _bridge_check(runtime, str(instance_id))
    return report


# ---------------------------------------------------------------------------
# Thread/turn bindings
# ---------------------------------------------------------------------------


def _binding_row_id(project_id: str, thread_id: str, turn_id: str) -> str:
    return "tb_" + _digest(["b-thread-binding", project_id, thread_id, turn_id])[:24]


def _thread_head_id(project_id: str, thread_id: str) -> str:
    return "b_thread_head_" + _digest(["b-thread-head", project_id, thread_id])[:24]


def _turn_index_id(project_id: str, thread_id: str, turn_id: str) -> str:
    return "b_turn_" + _digest(["b-thread-turn", project_id, thread_id, turn_id])[:24]


def _binding_current(reader: Any, binding: Mapping[str, Any]) -> bool:
    head = reader.get("runtime_meta", binding.get("head_id"))
    return isinstance(head, dict) and head.get("binding_id") == binding.get("binding_id")


def bind_thread(
    runtime: Any,
    *,
    project_id: str,
    thread_id: str,
    turn_id: str,
    task_id: str,
    target_session_id: str,
    attempt_id: str | None = None,
    candidate_generation: int | None = None,
    source: str = "dsh",
    run_id: str | None = None,
) -> dict[str, Any]:
    """Append one immutable binding version for a source thread/turn.

    The previous version/head is kept verbatim.  Rebinding the same thread to
    another task creates a new version; late events carrying the old turn
    still resolve to the old immutable binding.
    """

    project_arg = _require_text(project_id, "project_id")
    thread_arg = _require_text(thread_id, "thread_id")
    turn_arg = _require_text(turn_id, "turn_id")
    task_arg = _require_text(task_id, "task_id")
    target_arg = _require_text(target_session_id, "target_session_id")
    source_arg = _require_text(source, "source")
    if candidate_generation is not None and (
        isinstance(candidate_generation, bool)
        or not isinstance(candidate_generation, int)
        or candidate_generation < 0
    ):
        raise ValueError("candidate_generation must be a non-negative integer")
    binding_id = _binding_row_id(project_arg, thread_arg, turn_arg)
    key = f"b-bind:{binding_id}"
    request = {
        "op": "b_bind_thread",
        "project_id": project_arg,
        "thread_id": thread_arg,
        "turn_id": turn_arg,
        "task_id": task_arg,
        "target_session_id": target_arg,
        "attempt_id": attempt_id,
        "candidate_generation": candidate_generation,
        "source": source_arg,
        "run_id": run_id,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        instance = _assert_instance_in_tx(
            runtime, tx, project_id=project_arg, require_writer=False
        )
        task = tx.get("tasks", task_arg)
        if not isinstance(task, dict):
            raise BindingConflictError(
                f"unknown task {task_arg!r}", reason="task_missing"
            )
        if task.get("project_id") != project_arg:
            raise BindingConflictError(
                "binding task belongs to another project",
                reason="project_mismatch",
            )
        resolved_attempt = attempt_id
        if resolved_attempt is None:
            resolved_attempt = task.get("candidate_attempt_id")
        if not isinstance(resolved_attempt, str) or not resolved_attempt:
            raise BindingConflictError(
                "thread binding requires an existing worker attempt",
                reason="attempt_missing",
            )
        attempt = tx.get("activity_attempts", resolved_attempt)
        if (
            not isinstance(attempt, dict)
            or attempt.get("kind") != "worker"
            or attempt.get("task_id") != task_arg
        ):
            raise BindingConflictError(
                "thread binding requires a worker attempt of this task",
                reason="attempt_mismatch",
            )
        attempt_generation = attempt.get("candidate_generation")
        if candidate_generation is not None and attempt_generation != candidate_generation:
            raise BindingConflictError(
                "candidate generation does not match the worker attempt",
                reason="generation_mismatch",
            )
        if not isinstance(attempt_generation, int) or isinstance(attempt_generation, bool):
            raise BindingConflictError(
                "worker attempt has no valid candidate generation",
                reason="generation_missing",
            )
        if task.get("candidate_attempt_id") != resolved_attempt:
            raise BindingConflictError(
                "thread binding must name the task's current worker attempt",
                reason="attempt_not_current",
            )
        run_arg = run_id if run_id is not None else f"codex-{resolved_attempt}"
        _require_text(run_arg, "run_id")
        existing_turn = tx.get(
            "runtime_meta", _turn_index_id(project_arg, thread_arg, turn_arg)
        )
        if existing_turn is not None:
            if isinstance(existing_turn, dict) and existing_turn.get("binding_id") == binding_id:
                existing_binding = tx.get("runtime_meta", binding_id)
                if isinstance(existing_binding, dict):
                    return [], {
                        "created": False,
                        "binding": copy.deepcopy(existing_binding),
                        "head": tx.get("runtime_meta", existing_binding.get("head_id")),
                        "switched": False,
                    }
            raise BindingConflictError(
                "thread/turn is already bound to a different binding",
                reason="turn_already_bound",
            )
        if tx.get("runtime_meta", binding_id) is not None:
            raise BindingConflictError(
                "binding id already exists", reason="binding_already_exists"
            )
        head_id = _thread_head_id(project_arg, thread_arg)
        previous = tx.get("runtime_meta", head_id)
        version = 1
        if isinstance(previous, dict):
            version = int(previous.get("binding_version", 0)) + 1
        row = {
            "id": binding_id,
            "kind": _BINDING_KIND,
            "binding_id": binding_id,
            "binding_version": version,
            "project_id": project_arg,
            "ledger_instance_id": instance.get("instance_id"),
            "root": instance.get("root"),
            "task_id": task_arg,
            "attempt_id": resolved_attempt,
            "candidate_generation": attempt_generation,
            "plan_version": task.get("plan_version"),
            "source_thread_id": thread_arg,
            "source_turn_id": turn_arg,
            "round_id": turn_arg,
            "target_session_id": target_arg,
            "source": source_arg,
            "run_id": run_arg,
            "head_id": head_id,
            "previous_binding_id": previous.get("binding_id")
            if isinstance(previous, dict)
            else None,
            "previous_task_id": previous.get("task_id")
            if isinstance(previous, dict)
            else None,
            "created_at": now,
            "created_by_key": key,
        }
        head = {
            "id": head_id,
            "kind": _THREAD_HEAD_KIND,
            "project_id": project_arg,
            "thread_id": thread_arg,
            "binding_id": binding_id,
            "binding_version": version,
            "task_id": task_arg,
            "attempt_id": resolved_attempt,
            "target_session_id": target_arg,
            "updated_at": now,
            "updated_by": key,
        }
        index = {
            "id": _turn_index_id(project_arg, thread_arg, turn_arg),
            "kind": _TURN_INDEX_KIND,
            "project_id": project_arg,
            "thread_id": thread_arg,
            "turn_id": turn_arg,
            "binding_id": binding_id,
            "binding_version": version,
            "created_at": now,
        }
        switched = isinstance(previous, dict) and previous.get("task_id") != task_arg
        event_type = (
            "b.thread_binding.switched"
            if switched
            else "b.thread_binding.registered"
        )
        event = _event(
            event_type,
            {
                "project_id": project_arg,
                "thread_id": thread_arg,
                "turn_id": turn_arg,
                "task_id": task_arg,
                "binding_id": binding_id,
            },
            {
                "binding_id": binding_id,
                "binding_version": version,
                "project_id": project_arg,
                "source_thread_id": thread_arg,
                "source_turn_id": turn_arg,
                "task_id": task_arg,
                "attempt_id": resolved_attempt,
                "candidate_generation": attempt_generation,
                "target_session_id": target_arg,
                "previous_binding_id": row["previous_binding_id"],
                "previous_task_id": row["previous_task_id"],
                "switched": switched,
            },
            [
                _change("runtime_meta", row),
                _change("runtime_meta", head),
                _change("runtime_meta", index),
            ],
        )
        return [event], {
            "created": True,
            "binding": copy.deepcopy(row),
            "head": copy.deepcopy(head),
            "switched": switched,
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def read_binding(runtime: Any, binding_id: str) -> dict[str, Any]:
    binding_arg = _require_text(binding_id, "binding_id")
    row = runtime.get("runtime_meta", binding_arg)
    if not isinstance(row, dict) or row.get("kind") != _BINDING_KIND:
        raise BindingConflictError(
            f"unknown thread binding {binding_arg!r}", reason="binding_missing"
        )
    view = copy.deepcopy(row)
    view["current"] = _binding_current(runtime, row)
    return view


def list_thread_bindings(
    runtime: Any, *, project_id: str | None = None
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for row in runtime.items("runtime_meta"):
        if not isinstance(row, dict) or row.get("kind") != _BINDING_KIND:
            continue
        if project_id is not None and row.get("project_id") != project_id:
            continue
        view = copy.deepcopy(row)
        view["current"] = _binding_current(runtime, row)
        rows.append(view)
    rows.sort(key=lambda row: (str(row.get("source_thread_id")), int(row.get("binding_version", 0))))
    return rows


def resolve_thread_binding(
    runtime: Any,
    *,
    project_id: str,
    thread_id: str,
    turn_id: str | None = None,
) -> dict[str, Any]:
    """Locate the binding by source thread; a supplied turn selects history."""

    project_arg = _require_text(project_id, "project_id")
    thread_arg = _require_text(thread_id, "thread_id")
    if turn_id is not None:
        turn_arg = _require_text(turn_id, "turn_id")
        index = runtime.get(
            "runtime_meta", _turn_index_id(project_arg, thread_arg, turn_arg)
        )
        if not isinstance(index, dict) or index.get("kind") != _TURN_INDEX_KIND:
            raise BindingConflictError(
                "no binding exists for this source thread/turn",
                reason="binding_missing",
            )
        binding = runtime.get("runtime_meta", index.get("binding_id"))
        if not isinstance(binding, dict) or binding.get("kind") != _BINDING_KIND:
            raise BindingConflictError(
                "thread/turn index points to a missing binding",
                reason="binding_corrupt",
            )
        if (
            binding.get("project_id") != project_arg
            or binding.get("source_thread_id") != thread_arg
            or binding.get("source_turn_id") != turn_arg
        ):
            raise BindingConflictError(
                "thread/turn index binding does not match its key",
                reason="binding_mismatch",
            )
    else:
        head = runtime.get(
            "runtime_meta", _thread_head_id(project_arg, thread_arg)
        )
        if not isinstance(head, dict) or head.get("kind") != _THREAD_HEAD_KIND:
            raise BindingConflictError(
                "no current binding for this source thread",
                reason="binding_missing",
            )
        binding = runtime.get("runtime_meta", head.get("binding_id"))
        if not isinstance(binding, dict) or binding.get("kind") != _BINDING_KIND:
            raise BindingConflictError(
                "thread head points to a missing binding",
                reason="binding_corrupt",
            )
    view = copy.deepcopy(binding)
    view["current"] = _binding_current(runtime, binding)
    return view


def ingest_thread_observation(
    runtime: Any,
    *,
    project_id: str,
    thread_id: str,
    turn_id: str,
    source: str,
    observation_id: str,
    event: Mapping[str, Any],
    run_id: str,
) -> dict[str, Any]:
    """Ingest one hook/event observation under its immutable binding.

    A known source thread/turn resolves to its exact immutable binding (even
    when that binding is historical/superseded).  An unknown thread/turn is
    kept in a pending reconciliation list instead of being guessed onto the
    project's current task.  Duplicate observation identity is idempotent.
    """

    project_arg = _require_text(project_id, "project_id")
    thread_arg = _require_text(thread_id, "thread_id")
    turn_arg = _require_text(turn_id, "turn_id")
    source_arg = source if source in CODEX_SOURCES else None
    if source_arg is None:
        raise ValueError("source must be codex-exec or codex-hook")
    observation_arg = _require_text(observation_id, "observation_id")
    run_arg = _require_text(run_id, "run_id")
    clean = _canonical_observation(source_arg, dict(event))
    key = "codex-observation:" + _digest(
        ["codex-ingest", source_arg, run_arg, observation_arg]
    )
    request = {
        "op": "b_ingest_thread_observation",
        "project_id": project_arg,
        "thread_id": thread_arg,
        "turn_id": turn_arg,
        "source": source_arg,
        "observation_id": observation_arg,
        "run_id": run_arg,
        "event": copy.deepcopy(clean),
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        index = tx.get(
            "runtime_meta", _turn_index_id(project_arg, thread_arg, turn_arg)
        )
        binding: dict[str, Any] | None = None
        if isinstance(index, dict) and index.get("kind") == _TURN_INDEX_KIND:
            candidate = tx.get("runtime_meta", index.get("binding_id"))
            if isinstance(candidate, dict) and candidate.get("kind") == _BINDING_KIND:
                binding = candidate
        if binding is None:
            uid = "b_unattributed_" + _digest(
                [
                    "b-unattributed",
                    project_arg,
                    thread_arg,
                    turn_arg,
                    source_arg,
                    run_arg,
                    observation_arg,
                ]
            )[:24]
            row = {
                "id": uid,
                "kind": _UNATTRIBUTED_KIND,
                "status": "pending_review",
                "project_id": project_arg,
                "source_thread_id": thread_arg,
                "source_turn_id": turn_arg,
                "source": source_arg,
                "run_id": run_arg,
                "observation_id": observation_arg,
                "observation": copy.deepcopy(clean),
            }
            event_row = _event(
                "b.observation.unattributed",
                {
                    "project_id": project_arg,
                    "source_thread_id": thread_arg,
                    "source_turn_id": turn_arg,
                },
                {
                    "status": "pending_review",
                    "source": source_arg,
                    "run_id": run_arg,
                    "observation_id": observation_arg,
                    "kind": clean.get("kind"),
                },
                [_change("runtime_meta", row)],
            )
            return [event_row], {
                "accepted": False,
                "status": "unattributed",
                "unattributed_id": uid,
                "project_id": project_arg,
                "source_thread_id": thread_arg,
                "source_turn_id": turn_arg,
            }
        binding_id = binding.get("binding_id")
        if (
            binding.get("project_id") != project_arg
            or binding.get("source_thread_id") != thread_arg
            or binding.get("source_turn_id") != turn_arg
        ):
            raise BindingConflictError(
                "thread/turn index binding does not match its key",
                reason="binding_mismatch",
            )
        instance = tx.get("runtime_meta", LEDGER_INSTANCE_ID)
        if (
            not isinstance(instance, dict)
            or binding.get("ledger_instance_id") != instance.get("instance_id")
        ):
            raise BindingConflictError(
                "thread binding belongs to another ledger instance",
                reason="binding_instance_mismatch",
            )
        task_id = binding.get("task_id")
        attempt_id = binding.get("attempt_id")
        generation = binding.get("candidate_generation")
        if not isinstance(task_id, str) or not isinstance(attempt_id, str):
            raise BindingConflictError(
                "thread binding is incomplete", reason="binding_incomplete"
            )
        try:
            project_found = _find_worker_binding(
                tx,
                task_id=task_id,
                attempt_id=attempt_id,
                candidate_generation=generation,
            )
        except ValueError as exc:
            raise BindingConflictError(
                f"thread binding does not match its worker attempt: {exc}",
                reason="binding_attempt_mismatch",
            ) from exc
        if project_found != project_arg:
            raise BindingConflictError(
                "thread binding project does not match the worker task",
                reason="project_mismatch",
            )
        if binding.get("run_id") != run_arg:
            raise BindingConflictError(
                "observation run_id does not match the immutable binding",
                reason="run_mismatch",
                details={"expected": binding.get("run_id"), "got": run_arg},
            )
        current = _binding_current(tx, binding)
        late = not current
        data = copy.deepcopy(clean)
        data.update(
            {
                "binding_id": binding_id,
                "binding_version": binding.get("binding_version"),
                "late": late,
            }
        )
        kind = clean.get("kind")
        event_type = f"codex.{kind}"
        record = {
            "type": event_type,
            "source": source_arg,
            "subject": {
                "project_id": project_arg,
                "task_id": task_id,
                "attempt_id": attempt_id,
                "candidate_generation": generation,
                "run_id": run_arg,
                "observation_id": observation_arg,
                "source": source_arg,
                "binding_id": binding_id,
                "binding_version": binding.get("binding_version"),
                "source_thread_id": thread_arg,
                "source_turn_id": turn_arg,
                "target_session_id": binding.get("target_session_id"),
                "late": late,
            },
            "data": data,
            "changes": [],
        }
        receipt = {
            "accepted": True,
            "kind": kind,
            "type": event_type,
            "source": source_arg,
            "project_id": project_arg,
            "task_id": task_id,
            "attempt_id": attempt_id,
            "candidate_generation": generation,
            "run_id": run_arg,
            "observation_id": observation_arg,
            "binding_id": binding_id,
            "binding_version": binding.get("binding_version"),
            "late": late,
            "changes": 0,
        }
        return [record], receipt

    return copy.deepcopy(runtime.store.transact(key, request, decide))


def hook_summary(runtime: Any, binding_id: str) -> dict[str, Any]:
    """Count observations reconstructed from the event chain for one binding."""

    binding_arg = _require_text(binding_id, "binding_id")
    kinds: dict[str, int] = {}
    total = 0
    late = 0
    for record in runtime.store.events():
        if not str(record.get("type", "")).startswith("codex."):
            continue
        subject = record.get("subject")
        if not isinstance(subject, dict) or subject.get("binding_id") != binding_arg:
            continue
        data = record.get("data")
        kind = data.get("kind") if isinstance(data, dict) else None
        if not isinstance(kind, str):
            kind = str(record.get("type", "")).split(".", 1)[-1]
        kinds[kind] = kinds.get(kind, 0) + 1
        total += 1
        if isinstance(data, dict) and data.get("late") is True:
            late += 1
    return {
        "binding_id": binding_arg,
        "total": total,
        "kinds": kinds,
        "stop_observed": kinds.get("Stop", 0) > 0,
        "late": late,
    }


def list_unattributed(runtime: Any) -> list[dict[str, Any]]:
    """Return observation rows that could not be bound to a known turn."""

    rows = [
        copy.deepcopy(row)
        for row in runtime.items("runtime_meta")
        if isinstance(row, Mapping)
        and row.get("kind") == _UNATTRIBUTED_KIND
        and row.get("status") == "pending_review"
    ]
    rows.sort(key=lambda row: str(row.get("id")))
    return rows


# ---------------------------------------------------------------------------
# Atomic worker-launch registration and independent readback
# ---------------------------------------------------------------------------


def _receipt_cursor(runtime: Any, key: str) -> list[Any]:
    store = runtime.store
    with store._lock:
        row = store._conn.execute(
            "SELECT accepted_seq, accepted_digest FROM command_receipts WHERE key = ?",
            (key,),
        ).fetchone()
    if row is None:
        raise RegistrationBlocked(
            "registration command receipt is missing", reason="receipt_missing"
        )
    return [int(row[0]), str(row[1])]


def register_worker_launch(
    runtime: Any,
    *,
    binding_id: str,
    task_id: str,
    attempt_id: str,
    candidate_generation: int,
    run_id: str,
    invocation: Mapping[str, Any] | None = None,
    writer_id: str | None = None,
) -> dict[str, Any]:
    """Atomically write run marker + exposure + registration in one transaction.

    The single ``Store.transact`` command includes the existing
    ``codex_worker_run:<attempt>`` marker, the existing
    ``side_effect_exposures`` pre-registration row and the B registration row.
    No separate claim or exposure transaction is allowed on this path.
    """

    binding_arg = _require_text(binding_id, "binding_id")
    task_arg = _require_text(task_id, "task_id")
    attempt_arg = _require_text(attempt_id, "attempt_id")
    run_arg = _require_text(run_id, "run_id")
    if (
        isinstance(candidate_generation, bool)
        or not isinstance(candidate_generation, int)
        or candidate_generation < 0
    ):
        raise ValueError("candidate_generation must be a non-negative integer")
    invocation_doc: dict[str, Any]
    if invocation is None:
        invocation_doc = {}
    elif isinstance(invocation, Mapping):
        invocation_doc = json.loads(_canonical_json(dict(invocation)))
    else:
        raise ValueError("invocation must be a JSON object or None")
    key = f"b-worker-register:{attempt_arg}"
    marker_id = f"{_RUN_MARKER_PREFIX}{attempt_arg}"
    registration_id = f"b_registration:{attempt_arg}"
    request = {
        "op": "b_register_worker_launch",
        "binding_id": binding_arg,
        "task_id": task_arg,
        "attempt_id": attempt_arg,
        "candidate_generation": candidate_generation,
        "run_id": run_arg,
        "invocation": invocation_doc,
        "writer_id": writer_id,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        instance = _assert_instance_in_tx(
            runtime, tx, writer_id=writer_id, require_writer=True
        )
        binding = tx.get("runtime_meta", binding_arg)
        if not isinstance(binding, dict) or binding.get("kind") != _BINDING_KIND:
            raise RegistrationBlocked(
                "worker launch requires an immutable thread binding",
                reason="binding_missing",
            )
        if (
            binding.get("task_id") != task_arg
            or binding.get("attempt_id") != attempt_arg
            or binding.get("candidate_generation") != candidate_generation
            or binding.get("run_id") != run_arg
        ):
            raise RegistrationBlocked(
                "worker launch does not match the immutable thread binding",
                reason="binding_mismatch",
            )
        if binding.get("ledger_instance_id") != instance.get("instance_id"):
            raise RegistrationBlocked(
                "thread binding belongs to another ledger instance",
                reason="binding_instance_mismatch",
            )
        head = tx.get("runtime_meta", binding.get("head_id"))
        if not isinstance(head, dict) or head.get("binding_id") != binding_arg:
            raise RegistrationBlocked(
                "thread binding is no longer the current binding for its source thread",
                reason="binding_not_current",
            )
        reasons, _report = _bridge_check(tx, str(instance.get("instance_id")))
        if reasons:
            raise BridgeUnavailableError(
                "required bridges are not available: " + ", ".join(reasons),
                reason="bridge_unavailable",
                details={"reasons": reasons},
            )
        attempt = tx.get("activity_attempts", attempt_arg)
        if not isinstance(attempt, dict) or attempt.get("kind") != "worker":
            raise RegistrationBlocked(
                "unknown worker attempt", reason="attempt_missing"
            )
        if attempt.get("task_id") != task_arg:
            raise RegistrationBlocked(
                "worker attempt does not belong to task", reason="attempt_task_mismatch"
            )
        if attempt.get("candidate_generation") != candidate_generation:
            raise RegistrationBlocked(
                "candidate generation does not match worker attempt",
                reason="generation_mismatch",
            )
        if attempt.get("status") != "started":
            raise RegistrationBlocked(
                "worker attempt is not open", reason="attempt_not_open"
            )
        task = tx.get("tasks", task_arg)
        if not isinstance(task, dict):
            raise RegistrationBlocked("unknown task", reason="task_missing")
        if task.get("project_id") != binding.get("project_id"):
            raise RegistrationBlocked(
                "task project does not match the thread binding",
                reason="project_mismatch",
            )
        if (
            task.get("status") != "running"
            or task.get("candidate_attempt_id") != attempt_arg
            or task.get("candidate_generation") != candidate_generation
        ):
            raise RegistrationBlocked(
                "worker attempt is not the current candidate generation",
                reason="task_not_current",
            )
        if task.get("active") is False:
            raise RegistrationBlocked("task is inactive", reason="task_inactive")
        if task.get("pause_requested") or task.get("cancel_requested"):
            raise RegistrationBlocked(
                "task control state blocks worker launch",
                reason="task_control_blocked",
            )
        control = getattr(runtime, "_require_control", None)
        if callable(control):
            control(tx, task_arg)
        else:
            runtime._require_open(tx, task_arg)
        deadline = attempt.get("deadline")
        if (
            isinstance(deadline, bool)
            or not isinstance(deadline, (int, float))
            or float(deadline) <= now
        ):
            raise RegistrationBlocked(
                "worker attempt deadline is not in the future",
                reason="deadline_expired",
            )
        if tx.get("runtime_meta", marker_id) is not None:
            raise RegistrationBlocked(
                "worker run marker already exists; a claim is never reused",
                reason="worker_run_already_exists",
            )
        digest = _digest(
            ["codex-prelaunch", task_arg, attempt_arg, candidate_generation, run_arg]
        )
        exposure_key = f"{_EXPOSURE_PARAMS_KEY}:{digest}"
        params = {
            "run_id": run_arg,
            "candidate_generation": candidate_generation,
            "project_id": binding.get("project_id"),
        }
        params_digest = _sha256_json(params)
        activity_id = attempt.get("activity_id")
        exposure_id = "exp_" + _sha256_json(
            {
                "task_id": task_arg,
                "activity_id": activity_id,
                "exposure_key": exposure_key,
            }
        )[:32]
        if tx.get(_EXPOSURE_TABLE, exposure_id) is not None:
            raise RegistrationBlocked(
                "prelaunch exposure already exists without a B registration",
                reason="exposure_already_exists",
            )
        exposure = {
            "id": exposure_id,
            "task_id": task_arg,
            "attempt_id": attempt_arg,
            "activity_id": activity_id,
            "kind": attempt.get("kind"),
            "exposure_key": exposure_key,
            "tool_name": "codex",
            "params": copy.deepcopy(params),
            "params_digest": params_digest,
            "candidate_generation": task.get("candidate_generation"),
            "status": "pre_registered",
            "outcome": None,
            "resolution": None,
            "open": True,
            "closed": False,
            "old_cannot_apply": False,
            "reconciliation_required": False,
            "reconciliation_count": 0,
            "evidence": [],
            "evidence_count": 0,
            "registered_at": now,
            "created_at": now,
            "updated_at": now,
            "closed_at": None,
        }
        marker = {
            "id": marker_id,
            "kind": _RUN_MARKER_KIND,
            "task_id": task_arg,
            "attempt_id": attempt_arg,
            "candidate_generation": candidate_generation,
            "run_id": run_arg,
            "phase": "registered",
            "exposure_id": exposure_id,
            "invocation": copy.deepcopy(invocation_doc),
            "process": _empty_process(),
            "binding_id": binding_arg,
            "binding_version": binding.get("binding_version"),
            "registration_key": key,
            "created_at": now,
            "updated_at": now,
        }
        registration = {
            "id": registration_id,
            "kind": _REGISTRATION_KIND,
            "registration_key": key,
            "task_id": task_arg,
            "attempt_id": attempt_arg,
            "candidate_generation": candidate_generation,
            "run_id": run_arg,
            "binding_id": binding_arg,
            "binding_version": binding.get("binding_version"),
            "marker_id": marker_id,
            "exposure_id": exposure_id,
            "ledger_instance_id": instance.get("instance_id"),
            "project_id": binding.get("project_id"),
            "writer_id": (
                instance.get("writer", {}).get("writer_id")
                if isinstance(instance.get("writer"), Mapping)
                else None
            ),
            "desktop_entry": "closed",
            "created_at": now,
            "updated_at": now,
        }
        event = _event(
            "b.worker.launch_registered",
            {
                "task_id": task_arg,
                "attempt_id": attempt_arg,
                "candidate_generation": candidate_generation,
                "run_id": run_arg,
                "binding_id": binding_arg,
                "exposure_id": exposure_id,
                "ledger_instance_id": instance.get("instance_id"),
            },
            {
                "registration_key": key,
                "marker_id": marker_id,
                "exposure_id": exposure_id,
                "binding_id": binding_arg,
                "binding_version": binding.get("binding_version"),
                "event_count": 1,
            },
            [
                _change("runtime_meta", marker),
                _change(_EXPOSURE_TABLE, exposure),
                _change("runtime_meta", registration),
            ],
        )
        return [event], {
            "registered": True,
            "registration_key": key,
            "marker_id": marker_id,
            "exposure_id": exposure_id,
            "binding_id": binding_arg,
            "binding_version": binding.get("binding_version"),
            "task_id": task_arg,
            "attempt_id": attempt_arg,
            "candidate_generation": candidate_generation,
            "run_id": run_arg,
            "ledger_instance_id": instance.get("instance_id"),
            "project_id": binding.get("project_id"),
            "writer_id": (
                instance.get("writer", {}).get("writer_id")
                if isinstance(instance.get("writer"), Mapping)
                else None
            ),
            "desktop_entry": "closed",
        }

    result = runtime._transact(key, request, decide)
    out = copy.deepcopy(result)
    out["registration_cursor"] = _receipt_cursor(runtime, key)
    return out


def _ticket_id_for(task_id: str, attempt_id: str) -> str:
    return "bt_" + _digest(["b-dispatch-ticket", task_id, attempt_id])[:24]


def read_dispatch_ticket(runtime: Any, ticket_id: str) -> dict[str, Any]:
    """Read the pending-dispatch ticket row used by the unified first start."""

    ticket_arg = _require_text(ticket_id, "ticket_id")
    row = runtime.get("runtime_meta", ticket_arg)
    if not isinstance(row, dict) or row.get("kind") != _PENDING_DISPATCH_KIND:
        raise RegistrationBlocked(
            f"unknown dispatch ticket {ticket_arg!r}", reason="ticket_missing"
        )
    return copy.deepcopy(row)


def _revocation_match(
    reader: Any, *, attempt_id: str, binding_id: str
) -> dict[str, Any] | None:
    for row in reader.items("runtime_meta"):
        if not isinstance(row, Mapping) or row.get("kind") != _REVOCATION_KIND:
            continue
        if row.get("status") != "revoked":
            continue
        revoked_attempt = row.get("attempt_id")
        revoked_binding = row.get("binding_id")
        if revoked_attempt is None and revoked_binding is None:
            return copy.deepcopy(dict(row))
        if revoked_attempt == attempt_id or revoked_binding == binding_id:
            return copy.deepcopy(dict(row))
    return None


def revoke_dispatch_authority(
    runtime: Any,
    *,
    reason: str,
    attempt_id: str | None = None,
    binding_id: str | None = None,
) -> dict[str, Any]:
    """Record a durable revocation; later entry/pre-launch checks fail closed."""

    reason_arg = _require_text(reason, "reason")
    if attempt_id is None and binding_id is None:
        raise ValueError("revocation requires attempt_id or binding_id")
    if attempt_id is not None:
        _require_text(attempt_id, "attempt_id")
    if binding_id is not None:
        _require_text(binding_id, "binding_id")
    revocation_id = "b_revocation_" + uuid.uuid4().hex[:24]
    key = f"b-revoke-dispatch:{revocation_id}"
    request = {
        "op": "b_revoke_dispatch_authority",
        "revocation_id": revocation_id,
        "reason": reason_arg,
        "attempt_id": attempt_id,
        "binding_id": binding_id,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        instance = tx.get("runtime_meta", LEDGER_INSTANCE_ID)
        if not isinstance(instance, dict):
            raise InstanceIdentityError(
                "ledger instance is not registered",
                reason="ledger_instance_missing",
            )
        if attempt_id is not None and tx.get("activity_attempts", attempt_id) is None:
            raise RegistrationBlocked(
                "cannot revoke an unknown attempt", reason="attempt_missing"
            )
        if binding_id is not None and tx.get("runtime_meta", binding_id) is None:
            raise RegistrationBlocked(
                "cannot revoke an unknown binding", reason="binding_missing"
            )
        row = {
            "id": revocation_id,
            "kind": _REVOCATION_KIND,
            "status": "revoked",
            "revocation_id": revocation_id,
            "reason": reason_arg,
            "attempt_id": attempt_id,
            "binding_id": binding_id,
            "ledger_instance_id": instance.get("instance_id"),
            "created_at": now,
        }
        event = _event(
            "b.dispatch_authority.revoked",
            {
                "ledger_instance_id": instance.get("instance_id"),
                "attempt_id": attempt_id,
                "binding_id": binding_id,
            },
            {"reason": reason_arg, "revocation_id": revocation_id},
            [_change("runtime_meta", row)],
        )
        return [event], {
            "revoked": True,
            "revocation_id": revocation_id,
            "reason": reason_arg,
            "attempt_id": attempt_id,
            "binding_id": binding_id,
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def assert_dispatch_authority(
    runtime: Any,
    *,
    binding_id: str,
    writer_id: str,
    task_id: str | None = None,
    attempt_id: str | None = None,
    candidate_generation: int | None = None,
    ticket_id: str | None = None,
) -> dict[str, Any]:
    """Re-check binding head, writer, bridges and revocation without a write.

    This is called at the CodexWorker entry and again immediately before the
    launcher.  It intentionally does not use ``_require_control`` because the
    pre-registered exposure belonging to this launch is itself still pending;
    the task-control fields and the persisted gate status are checked
    directly instead.
    """

    binding_arg = _require_text(binding_id, "binding_id")
    writer_arg = _require_text(writer_id, "writer_id")
    instance = assert_instance(runtime)
    writer = instance.get("writer")
    if (
        not isinstance(writer, Mapping)
        or writer.get("status") != "active"
        or writer.get("writer_id") != writer_arg
    ):
        raise WriterConflictError(
            "active writer authority is missing or held by another writer",
            reason="writer_authority_mismatch",
            details={"expected": writer_arg, "writer": copy.deepcopy(writer)},
        )
    binding = runtime.get("runtime_meta", binding_arg)
    if not isinstance(binding, dict) or binding.get("kind") != _BINDING_KIND:
        raise RegistrationBlocked(
            "dispatch requires an immutable thread binding",
            reason="binding_missing",
        )
    if binding.get("ledger_instance_id") != instance.get("instance_id"):
        raise RegistrationBlocked(
            "thread binding belongs to another ledger instance",
            reason="binding_instance_mismatch",
        )
    head = runtime.get("runtime_meta", binding.get("head_id"))
    if not isinstance(head, dict) or head.get("binding_id") != binding_arg:
        raise RegistrationBlocked(
            "thread binding is no longer the current binding",
            reason="binding_not_current",
            details={
                "binding_id": binding_arg,
                "head_binding_id": head.get("binding_id")
                if isinstance(head, dict)
                else None,
            },
        )
    if task_id is not None and binding.get("task_id") != task_id:
        raise RegistrationBlocked(
            "binding task does not match the requested task",
            reason="binding_task_mismatch",
        )
    if attempt_id is not None and binding.get("attempt_id") != attempt_id:
        raise RegistrationBlocked(
            "binding attempt does not match the requested attempt",
            reason="binding_attempt_mismatch",
        )
    bound_generation = binding.get("candidate_generation")
    if candidate_generation is not None and bound_generation != candidate_generation:
        raise RegistrationBlocked(
            "binding generation does not match the requested generation",
            reason="binding_generation_mismatch",
        )
    bound_task_id = binding.get("task_id")
    bound_attempt_id = binding.get("attempt_id")
    if not isinstance(bound_task_id, str) or not isinstance(bound_attempt_id, str):
        raise RegistrationBlocked(
            "binding is incomplete", reason="binding_incomplete"
        )
    if ticket_id is not None:
        ticket = runtime.get("runtime_meta", ticket_id)
        if not isinstance(ticket, dict) or ticket.get("kind") != _PENDING_DISPATCH_KIND:
            raise RegistrationBlocked(
                "dispatch ticket is missing", reason="ticket_missing"
            )
        if (
            ticket.get("attempt_id") != bound_attempt_id
            or ticket.get("task_id") != bound_task_id
            or ticket.get("candidate_generation") != bound_generation
            or ticket.get("binding_id") != binding_arg
            or ticket.get("run_id") != binding.get("run_id")
        ):
            raise RegistrationBlocked(
                "dispatch ticket does not match the immutable binding",
                reason="ticket_mismatch",
            )
    task = runtime.get("tasks", bound_task_id)
    if (
        not isinstance(task, dict)
        or task.get("status") != "running"
        or task.get("candidate_attempt_id") != bound_attempt_id
        or task.get("candidate_generation") != bound_generation
        or task.get("active") is False
        or task.get("pause_requested")
        or task.get("cancel_requested")
        or task.get("project_id") != instance.get("project_id")
    ):
        raise RegistrationBlocked(
            "task is not current/open for dispatch",
            reason="task_not_current",
        )
    attempt = runtime.get("activity_attempts", bound_attempt_id)
    deadline = attempt.get("deadline") if isinstance(attempt, dict) else None
    if (
        not isinstance(attempt, dict)
        or attempt.get("kind") != "worker"
        or attempt.get("status") != "started"
        or attempt.get("task_id") != bound_task_id
        or attempt.get("candidate_generation") != bound_generation
        or isinstance(deadline, bool)
        or not isinstance(deadline, (int, float))
        or float(deadline) <= float(runtime.clock())
    ):
        raise RegistrationBlocked(
            "worker attempt is not current/open for dispatch",
            reason="attempt_not_current",
        )
    gate = runtime.get("runtime_meta", DISPATCH_GATE_ID)
    if not isinstance(gate, dict) or gate.get("status") != "open":
        raise RegistrationBlocked(
            "runtime dispatch gate is closed", reason="dispatch_gate_closed"
        )
    reasons, _report = _bridge_check(runtime, str(instance.get("instance_id")))
    if reasons:
        raise BridgeUnavailableError(
            "required bridges are not available: " + ", ".join(reasons),
            reason="bridge_unavailable",
            details={"reasons": reasons},
        )
    revoked = _revocation_match(
        runtime, attempt_id=bound_attempt_id, binding_id=binding_arg
    )
    if revoked is not None:
        raise RegistrationBlocked(
            "dispatch authority was revoked",
            reason="dispatch_revoked",
            details={"revocation": revoked},
        )
    return {
        "ok": True,
        "ledger_instance_id": instance.get("instance_id"),
        "binding_id": binding_arg,
        "binding_version": binding.get("binding_version"),
        "writer_id": writer_arg,
        "task_id": bound_task_id,
        "attempt_id": bound_attempt_id,
        "candidate_generation": bound_generation,
    }


def consume_dispatch_ticket(
    runtime: Any,
    ticket_id: str,
    *,
    task_id: str,
    attempt_id: str,
    candidate_generation: int,
    binding_id: str,
    run_id: str,
    writer_id: str,
) -> dict[str, Any]:
    """Consume one unified first-dispatch ticket exactly once.

    Returns ``fresh=True`` only in the transaction that actually changed the
    ticket from pending to consumed; an idempotent replay returns
    ``fresh=False`` and must not launch anything.
    """

    ticket_arg = _require_text(ticket_id, "ticket_id")
    task_arg = _require_text(task_id, "task_id")
    attempt_arg = _require_text(attempt_id, "attempt_id")
    binding_arg = _require_text(binding_id, "binding_id")
    run_arg = _require_text(run_id, "run_id")
    writer_arg = _require_text(writer_id, "writer_id")
    if (
        isinstance(candidate_generation, bool)
        or not isinstance(candidate_generation, int)
        or candidate_generation < 0
    ):
        raise ValueError("candidate_generation must be a non-negative integer")
    key = f"b-consume-ticket:{ticket_arg}"
    request = {
        "op": "b_consume_dispatch_ticket",
        "ticket_id": ticket_arg,
        "task_id": task_arg,
        "attempt_id": attempt_arg,
        "candidate_generation": candidate_generation,
        "binding_id": binding_arg,
        "run_id": run_arg,
        "writer_id": writer_arg,
    }
    fresh = {"value": False}

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        fresh["value"] = False
        instance = _assert_instance_in_tx(
            runtime, tx, writer_id=writer_arg, require_writer=True
        )
        ticket = tx.get("runtime_meta", ticket_arg)
        if not isinstance(ticket, dict) or ticket.get("kind") != _PENDING_DISPATCH_KIND:
            raise RegistrationBlocked(
                "dispatch ticket is missing", reason="ticket_missing"
            )
        if (
            ticket.get("task_id") != task_arg
            or ticket.get("attempt_id") != attempt_arg
            or ticket.get("candidate_generation") != candidate_generation
            or ticket.get("binding_id") != binding_arg
            or ticket.get("run_id") != run_arg
            or ticket.get("ledger_instance_id") != instance.get("instance_id")
        ):
            raise RegistrationBlocked(
                "dispatch ticket does not match the requested dispatch",
                reason="ticket_mismatch",
            )
        if ticket.get("status") != "pending":
            raise RegistrationBlocked(
                "dispatch ticket has already been consumed or revoked",
                reason="ticket_not_pending",
                details={"ticket_status": ticket.get("status")},
            )
        from .e_review import e_authority_gate

        e_gate = e_authority_gate(tx, task_arg, attempt_id=attempt_arg)
        if not e_gate.get("allowed"):
            raise RegistrationBlocked(
                "E authority is closed for this dispatch ticket",
                reason="e_authority_blocked",
                details=e_gate,
            )
        binding = tx.get("runtime_meta", binding_arg)
        if not isinstance(binding, dict) or binding.get("kind") != _BINDING_KIND:
            raise RegistrationBlocked(
                "dispatch requires an immutable binding", reason="binding_missing"
            )
        if (
            binding.get("task_id") != task_arg
            or binding.get("attempt_id") != attempt_arg
            or binding.get("candidate_generation") != candidate_generation
            or binding.get("run_id") != run_arg
            or binding.get("ledger_instance_id") != instance.get("instance_id")
        ):
            raise RegistrationBlocked(
                "dispatch ticket binding does not match", reason="binding_mismatch"
            )
        head = tx.get("runtime_meta", binding.get("head_id"))
        if not isinstance(head, dict) or head.get("binding_id") != binding_arg:
            raise RegistrationBlocked(
                "thread binding is no longer the current binding",
                reason="binding_not_current",
            )
        reasons, _report = _bridge_check(tx, str(instance.get("instance_id")))
        if reasons:
            raise BridgeUnavailableError(
                "required bridges are not available: " + ", ".join(reasons),
                reason="bridge_unavailable",
                details={"reasons": reasons},
            )
        revoked = _revocation_match(
            tx, attempt_id=attempt_arg, binding_id=binding_arg
        )
        if revoked is not None:
            raise RegistrationBlocked(
                "dispatch authority was revoked",
                reason="dispatch_revoked",
                details={"revocation": revoked},
            )
        task = tx.get("tasks", task_arg)
        if (
            not isinstance(task, dict)
            or task.get("status") != "running"
            or task.get("candidate_attempt_id") != attempt_arg
            or task.get("candidate_generation") != candidate_generation
            or task.get("active") is False
            or task.get("pause_requested")
            or task.get("cancel_requested")
        ):
            raise RegistrationBlocked(
                "task is not current/open for dispatch",
                reason="task_not_current",
            )
        attempt = tx.get("activity_attempts", attempt_arg)
        deadline = attempt.get("deadline") if isinstance(attempt, dict) else None
        if (
            not isinstance(attempt, dict)
            or attempt.get("kind") != "worker"
            or attempt.get("status") != "started"
            or attempt.get("task_id") != task_arg
            or attempt.get("candidate_generation") != candidate_generation
            or isinstance(deadline, bool)
            or not isinstance(deadline, (int, float))
            or float(deadline) <= now
        ):
            raise RegistrationBlocked(
                "worker attempt is not current/open for dispatch",
                reason="attempt_not_current",
            )
        gate = tx.get("runtime_meta", DISPATCH_GATE_ID)
        if not isinstance(gate, dict) or gate.get("status") != "open":
            raise RegistrationBlocked(
                "runtime dispatch gate is closed", reason="dispatch_gate_closed"
            )
        marker = tx.get("runtime_meta", ticket.get("marker_id"))
        if (
            not isinstance(marker, dict)
            or marker.get("exposure_id") != ticket.get("exposure_id")
            or marker.get("binding_id") != binding_arg
        ):
            raise RegistrationBlocked(
                "dispatch marker does not match the ticket",
                reason="marker_mismatch",
            )
        exposure = tx.get(_EXPOSURE_TABLE, ticket.get("exposure_id"))
        if (
            not isinstance(exposure, dict)
            or exposure.get("attempt_id") != attempt_arg
            or exposure.get("status") != "pre_registered"
            or exposure.get("closed") is True
        ):
            raise RegistrationBlocked(
                "prelaunch exposure is not pending for this ticket",
                reason="exposure_mismatch",
            )
        updated = copy.deepcopy(ticket)
        updated.update(
            {
                "status": "consumed",
                "consumed_at": now,
                "consumed_by": key,
                "updated_at": now,
            }
        )
        event = _event(
            "b.dispatch_ticket.consumed",
            {
                "task_id": task_arg,
                "attempt_id": attempt_arg,
                "ticket_id": ticket_arg,
                "binding_id": binding_arg,
            },
            {
                "ticket_id": ticket_arg,
                "status": "consumed",
                "registration_key": ticket.get("registration_key"),
                "exposure_id": ticket.get("exposure_id"),
            },
            [_change("runtime_meta", updated)],
        )
        fresh["value"] = True
        return [event], {
            "consumed": True,
            "ticket_id": ticket_arg,
            "status": "consumed",
            "task_id": task_arg,
            "attempt_id": attempt_arg,
            "candidate_generation": candidate_generation,
            "binding_id": binding_arg,
            "run_id": run_arg,
            "registration_key": ticket.get("registration_key"),
            "exposure_id": ticket.get("exposure_id"),
            "marker_id": ticket.get("marker_id"),
            "ledger_instance_id": instance.get("instance_id"),
            "project_id": ticket.get("project_id"),
            "writer_id": writer_arg,
        }

    result = runtime._transact(key, request, decide)
    out = copy.deepcopy(result)
    out["fresh"] = bool(fresh["value"])
    return out


def registration_for_ticket(runtime: Any, ticket_id: str) -> dict[str, Any]:
    """Build the readback registration view for a unified first-dispatch ticket."""

    ticket = read_dispatch_ticket(runtime, ticket_id)
    attempt_id = ticket.get("attempt_id")
    registration = (
        runtime.get("runtime_meta", f"b_registration:{attempt_id}")
        if isinstance(attempt_id, str)
        else None
    )
    if not isinstance(registration, dict) or registration.get("kind") != _REGISTRATION_KIND:
        raise RegistrationBlocked(
            "dispatch ticket has no B registration row",
            reason="registration_missing",
        )
    view = copy.deepcopy(registration)
    view["registration_cursor"] = _receipt_cursor(
        runtime, str(registration.get("registration_key"))
    )
    view["ticket_id"] = ticket_id
    return view


def start_controlled_worker(
    runtime: Any,
    *,
    key: str,
    task_id: str,
    thread_id: str,
    turn_id: str,
    target_session_id: str,
    writer_id: str,
    source: str = "dsh",
    invocation: Mapping[str, Any] | None = None,
    _c_internal: bool = False,
    _task_for_start: Mapping[str, Any] | None = None,
    _deadline_override: float | None = None,
    _enforce_max_attempts: bool = True,
    _round_id: str | None = None,
    _dispatch_kind: str = "first",
    _auto_quota_resume: bool = False,
    _extension: Any = None,
    _request_extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Unified controlled first dispatch from a ready task.

    One ``Store.transact`` calls ``TasksMixin._start_worker_in_tx`` and writes
    the Attempt, candidate, timeout timer, immutable thread/turn binding,
    Codex run marker, prelaunch exposure, B registration and pending-dispatch
    ticket in that same transaction.  There is no intermediate committed
    ``start_worker`` step and no separate exposure transaction.
    """

    key_arg = _require_text(key, "key")
    task_arg = _require_text(task_id, "task_id")
    thread_arg = _require_text(thread_id, "thread_id")
    turn_arg = _require_text(turn_id, "turn_id")
    target_arg = _require_text(target_session_id, "target_session_id")
    writer_arg = _require_text(writer_id, "writer_id")
    source_arg = _require_text(source, "source")
    invocation_doc: dict[str, Any]
    if invocation is None:
        invocation_doc = {}
    elif isinstance(invocation, Mapping):
        invocation_doc = json.loads(_canonical_json(dict(invocation)))
    else:
        raise ValueError("invocation must be a JSON object or None")
    if _extension is not None and not callable(_extension):
        raise TypeError("_extension must be callable or None")
    if _request_extra is not None and not isinstance(_request_extra, Mapping):
        raise TypeError("_request_extra must be a mapping or None")
    tx_key = "b-controlled-start:" + key_arg
    request = {
        "op": "b_start_controlled_worker",
        "key": key_arg,
        "task_id": task_arg,
        "thread_id": thread_arg,
        "turn_id": turn_arg,
        "target_session_id": target_arg,
        "writer_id": writer_arg,
        "source": source_arg,
        "invocation": invocation_doc,
    }
    if _request_extra is not None:
        request["extension"] = json.loads(_canonical_json(dict(_request_extra)))

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        instance = _assert_instance_in_tx(
            runtime, tx, writer_id=writer_arg, require_writer=True
        )
        instance_id = instance.get("instance_id")
        task = tx.get("tasks", task_arg)
        if not isinstance(task, dict):
            raise RegistrationBlocked(
                f"unknown task {task_arg!r}", reason="task_missing"
            )
        project_arg = task.get("project_id")
        if project_arg != instance.get("project_id"):
            raise RegistrationBlocked(
                "task project does not match the ledger instance",
                reason="project_mismatch",
            )
        if not _c_internal:
            # The old/public B first-dispatch path must never bypass a task's
            # explicit C policy.  C calls this same transaction with
            # _c_internal=True and its own extension.
            from .c_control import assert_legacy_dispatch_allowed

            assert_legacy_dispatch_allowed(tx, task_arg, "start_controlled_worker")
        if _task_for_start is not None:
            start_task = copy.deepcopy(dict(_task_for_start))
            if (
                start_task.get("id") != task_arg
                or start_task.get("project_id") != project_arg
            ):
                raise BindingConflictError(
                    "task start override does not match the target task",
                    reason="task_override_mismatch",
                )
            task = start_task
        if task.get("status") != "ready":
            raise RegistrationBlocked(
                "controlled first dispatch requires a ready task",
                reason="task_not_ready",
                details={"task_status": task.get("status")},
            )
        if task.get("active") is False:
            raise RegistrationBlocked("task is inactive", reason="task_inactive")
        if task.get("pause_requested") or task.get("cancel_requested"):
            raise RegistrationBlocked(
                "task control state blocks first dispatch",
                reason="task_control_blocked",
            )
        control = getattr(runtime, "_require_control", None)
        if callable(control):
            control(tx, task_arg)
        else:
            runtime._require_open(tx, task_arg)
        reasons, _bridge = _bridge_check(tx, str(instance_id))
        if reasons:
            raise BridgeUnavailableError(
                "required bridges are not available: " + ", ".join(reasons),
                reason="bridge_unavailable",
                details={"reasons": reasons},
            )
        index_id = _turn_index_id(project_arg, thread_arg, turn_arg)
        if tx.get("runtime_meta", index_id) is not None:
            raise BindingConflictError(
                "thread/turn is already bound", reason="turn_already_bound"
            )
        binding_id = _binding_row_id(project_arg, thread_arg, turn_arg)
        if tx.get("runtime_meta", binding_id) is not None:
            raise BindingConflictError(
                "binding already exists", reason="binding_already_exists"
            )
        head_id = _thread_head_id(project_arg, thread_arg)
        previous = tx.get("runtime_meta", head_id)
        starter = getattr(runtime, "_start_worker_in_tx", None)
        if not callable(starter):
            raise TypeError("runtime must expose TasksMixin._start_worker_in_tx")
        start_events, start_result, task_row, attempt, candidate = starter(
            tx,
            task,
            tx_key,
            now,
            deadline_override=_deadline_override,
            enforce_max_attempts=_enforce_max_attempts,
            c_internal=_c_internal,
            auto_resume_round=_round_id if _auto_quota_resume and _c_internal else None,
        )
        attempt_id = start_result["attempt_id"]
        generation = start_result["candidate_generation"]
        run_arg = f"codex-{attempt_id}"
        version = 1
        if isinstance(previous, dict):
            version = int(previous.get("binding_version", 0)) + 1
        binding = {
            "id": binding_id,
            "kind": _BINDING_KIND,
            "binding_id": binding_id,
            "binding_version": version,
            "project_id": project_arg,
            "ledger_instance_id": instance_id,
            "root": instance.get("root"),
            "task_id": task_arg,
            "attempt_id": attempt_id,
            "candidate_generation": generation,
            "plan_version": task.get("plan_version"),
            "source_thread_id": thread_arg,
            "source_turn_id": turn_arg,
            "round_id": _round_id if _round_id is not None else turn_arg,
            "target_session_id": target_arg,
            "source": source_arg,
            "run_id": run_arg,
            "head_id": head_id,
            "previous_binding_id": previous.get("binding_id")
            if isinstance(previous, dict)
            else None,
            "previous_task_id": previous.get("task_id")
            if isinstance(previous, dict)
            else None,
            "created_at": now,
            "created_by_key": tx_key,
        }
        head = {
            "id": head_id,
            "kind": _THREAD_HEAD_KIND,
            "project_id": project_arg,
            "thread_id": thread_arg,
            "binding_id": binding_id,
            "binding_version": version,
            "task_id": task_arg,
            "attempt_id": attempt_id,
            "target_session_id": target_arg,
            "updated_at": now,
            "updated_by": tx_key,
        }
        index = {
            "id": index_id,
            "kind": _TURN_INDEX_KIND,
            "project_id": project_arg,
            "thread_id": thread_arg,
            "turn_id": turn_arg,
            "binding_id": binding_id,
            "binding_version": version,
            "created_at": now,
        }
        switched = isinstance(previous, dict) and previous.get("task_id") != task_arg
        binding_event_type = (
            "b.thread_binding.switched" if switched else "b.thread_binding.registered"
        )
        binding_event = _event(
            binding_event_type,
            {
                "project_id": project_arg,
                "thread_id": thread_arg,
                "turn_id": turn_arg,
                "task_id": task_arg,
                "binding_id": binding_id,
            },
            {
                "binding_id": binding_id,
                "binding_version": version,
                "project_id": project_arg,
                "source_thread_id": thread_arg,
                "source_turn_id": turn_arg,
                "task_id": task_arg,
                "attempt_id": attempt_id,
                "candidate_generation": generation,
                "target_session_id": target_arg,
                "previous_binding_id": binding["previous_binding_id"],
                "previous_task_id": binding["previous_task_id"],
                "switched": switched,
            },
            [
                _change("runtime_meta", binding),
                _change("runtime_meta", head),
                _change("runtime_meta", index),
            ],
        )
        digest = _digest(
            ["codex-prelaunch", task_arg, attempt_id, generation, run_arg]
        )
        exposure_key = f"{_EXPOSURE_PARAMS_KEY}:{digest}"
        params = {
            "run_id": run_arg,
            "candidate_generation": generation,
            "project_id": project_arg,
        }
        params_digest = _sha256_json(params)
        activity_id = attempt.get("activity_id")
        exposure_id = "exp_" + _sha256_json(
            {
                "task_id": task_arg,
                "activity_id": activity_id,
                "exposure_key": exposure_key,
            }
        )[:32]
        if tx.get(_EXPOSURE_TABLE, exposure_id) is not None:
            raise RegistrationBlocked(
                "prelaunch exposure already exists",
                reason="exposure_already_exists",
            )
        exposure = {
            "id": exposure_id,
            "task_id": task_arg,
            "attempt_id": attempt_id,
            "activity_id": activity_id,
            "kind": attempt.get("kind"),
            "exposure_key": exposure_key,
            "tool_name": "codex",
            "params": copy.deepcopy(params),
            "params_digest": params_digest,
            "candidate_generation": generation,
            "status": "pre_registered",
            "outcome": None,
            "resolution": None,
            "open": True,
            "closed": False,
            "old_cannot_apply": False,
            "reconciliation_required": False,
            "reconciliation_count": 0,
            "evidence": [],
            "evidence_count": 0,
            "registered_at": now,
            "created_at": now,
            "updated_at": now,
            "closed_at": None,
        }
        marker_id = f"{_RUN_MARKER_PREFIX}{attempt_id}"
        ticket_id = _ticket_id_for(task_arg, attempt_id)
        marker = {
            "id": marker_id,
            "kind": _RUN_MARKER_KIND,
            "task_id": task_arg,
            "attempt_id": attempt_id,
            "candidate_generation": generation,
            "run_id": run_arg,
            "phase": "registered",
            "exposure_id": exposure_id,
            "invocation": copy.deepcopy(invocation_doc),
            "process": _empty_process(),
            "binding_id": binding_id,
            "binding_version": version,
            "registration_key": tx_key,
            "ticket_id": ticket_id,
            "created_at": now,
            "updated_at": now,
        }
        registration = {
            "id": f"b_registration:{attempt_id}",
            "kind": _REGISTRATION_KIND,
            "registration_key": tx_key,
            "task_id": task_arg,
            "attempt_id": attempt_id,
            "candidate_generation": generation,
            "run_id": run_arg,
            "binding_id": binding_id,
            "binding_version": version,
            "marker_id": marker_id,
            "exposure_id": exposure_id,
            "ledger_instance_id": instance_id,
            "project_id": project_arg,
            "writer_id": writer_arg,
            "ticket_id": ticket_id,
            "desktop_entry": "closed",
            "created_at": now,
            "updated_at": now,
        }
        ticket = {
            "id": ticket_id,
            "kind": _PENDING_DISPATCH_KIND,
            "ticket_id": ticket_id,
            "status": "pending",
            "task_id": task_arg,
            "attempt_id": attempt_id,
            "candidate_generation": generation,
            "run_id": run_arg,
            "binding_id": binding_id,
            "binding_version": version,
            "marker_id": marker_id,
            "exposure_id": exposure_id,
            "registration_key": tx_key,
            "ledger_instance_id": instance_id,
            "project_id": project_arg,
            "writer_id": writer_arg,
            "created_at": now,
            "updated_at": now,
            "consumed_at": None,
            "consumed_by": None,
        }
        first_dispatch = _dispatch_kind == "first"
        launch_event = _event(
            "b.worker.launch_registered",
            {
                "task_id": task_arg,
                "attempt_id": attempt_id,
                "candidate_generation": generation,
                "run_id": run_arg,
                "binding_id": binding_id,
                "exposure_id": exposure_id,
                "ticket_id": ticket_id,
                "ledger_instance_id": instance_id,
            },
            {
                "registration_key": tx_key,
                "marker_id": marker_id,
                "exposure_id": exposure_id,
                "binding_id": binding_id,
                "binding_version": version,
                "ticket_id": ticket_id,
                "first_dispatch": first_dispatch,
                "dispatch_kind": _dispatch_kind,
            },
            [
                _change("runtime_meta", marker),
                _change(_EXPOSURE_TABLE, exposure),
                _change("runtime_meta", registration),
                _change("runtime_meta", ticket),
            ],
        )
        result = copy.deepcopy(dict(start_result))
        result.update(
            {
                "registered": True,
                "registration_key": tx_key,
                "marker_id": marker_id,
                "exposure_id": exposure_id,
                "binding_id": binding_id,
                "binding_version": version,
                "task_id": task_arg,
                "attempt_id": attempt_id,
                "activity_attempt_id": attempt_id,
                "candidate_id": start_result.get("candidate_id"),
                "candidate_generation": generation,
                "run_id": run_arg,
                "ledger_instance_id": instance_id,
                "project_id": project_arg,
                "writer_id": writer_arg,
                "ticket_id": ticket_id,
                "desktop_entry": "closed",
                "first_dispatch": first_dispatch,
                "dispatch_kind": _dispatch_kind,
            }
        )
        events = [*start_events, binding_event]
        if _extension is not None:
            extra_events, extra_result = _extension(
                tx,
                now,
                {
                    "result": result,
                    "start_result": start_result,
                    "events": events,
                    "task_row": task_row,
                    "attempt": attempt,
                    "candidate": candidate,
                    "binding": binding,
                    "ticket": ticket,
                    "registration": registration,
                    "marker": marker,
                    "exposure": exposure,
                },
            )
            if extra_events:
                if not isinstance(extra_events, list):
                    raise TypeError("_extension extra events must be a list")
                events.extend(extra_events)
            if extra_result:
                if not isinstance(extra_result, Mapping):
                    raise TypeError("_extension extra result must be a mapping")
                result.update(extra_result)
        # The launch record must stay the final event in this command: the
        # independent B readback anchors the registration cursor there and
        # checks that this event contains the marker and exposure changes.
        events.append(launch_event)
        return events, result

    out = copy.deepcopy(runtime._transact(tx_key, request, decide))
    out["registration_cursor"] = _receipt_cursor(runtime, tx_key)
    return out


def _readonly_connection(path: Any) -> sqlite3.Connection:
    target = Path(os.fspath(path)).resolve(strict=True)
    conn = sqlite3.connect(target.as_uri() + "?mode=ro", uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    return conn


def _safe_row(conn: sqlite3.Connection, table: str, row_id: Any) -> dict[str, Any] | None:
    if not isinstance(row_id, str) or not row_id:
        return None
    try:
        return _read_row(conn, table, row_id)
    except (StoreCorruption, ValueError, sqlite3.Error):
        return None


def verify_worker_launch(
    runtime: Any,
    registration: Mapping[str, Any],
    *,
    recovery_db: Any = None,
    now: float | None = None,
) -> dict[str, Any]:
    """Independently read back a committed registration on a new connection.

    ``recovery_db`` defaults to this runtime's database.  A lagging copy,
    a forked chain, a foreign instance, or a superseded binding is reported as
    a structured failure.  Launch code must not call the launcher unless
    ``ok`` is true.
    """

    if not isinstance(registration, Mapping):
        raise ValueError("registration must be the register_worker_launch result")
    instance_id = registration.get("ledger_instance_id")
    registration_key = registration.get("registration_key")
    task_id = registration.get("task_id")
    attempt_id = registration.get("attempt_id")
    generation = registration.get("candidate_generation")
    marker_id = registration.get("marker_id")
    exposure_id = registration.get("exposure_id")
    binding_id = registration.get("binding_id")
    cursor_value = registration.get("registration_cursor")
    if not (
        isinstance(instance_id, str)
        and isinstance(registration_key, str)
        and isinstance(task_id, str)
        and isinstance(attempt_id, str)
        and isinstance(marker_id, str)
        and isinstance(exposure_id, str)
        and isinstance(binding_id, str)
        and isinstance(cursor_value, (list, tuple))
        and len(cursor_value) == 2
    ):
        raise ValueError("registration is missing readback identity fields")
    expected_seq = int(cursor_value[0])
    expected_digest = str(cursor_value[1])
    readonly_path = recovery_db if recovery_db is not None else runtime.db_path
    connection = _readonly_connection(readonly_path)
    try:
        rec_seq, rec_digest = _read_cursor(connection)
        rec_instance = _safe_row(connection, "runtime_meta", LEDGER_INSTANCE_ID)
        rec_instance_id = (
            rec_instance.get("instance_id") if isinstance(rec_instance, dict) else None
        )
        execution = {
            "ledger_instance_id": instance_id,
            "seq": expected_seq,
            "digest": expected_digest,
        }
        recovery = {
            "ledger_instance_id": rec_instance_id,
            "seq": rec_seq,
            "digest": rec_digest,
        }
        differences: list[dict[str, Any]] = []
        if rec_instance_id != instance_id:
            differences.append(
                {
                    "field": "ledger_instance_id",
                    "execution": instance_id,
                    "recovery": rec_instance_id,
                }
            )
        if (rec_seq, rec_digest) != (expected_seq, expected_digest):
            differences.append(
                {
                    "field": "cursor",
                    "execution": [expected_seq, expected_digest],
                    "recovery": [rec_seq, rec_digest],
                }
            )
        report: dict[str, Any] = {
            "ok": False,
            "reason": "unknown",
            "execution": execution,
            "recovery": recovery,
            "differences": differences,
            "checks": {},
            "registration": {
                "registration_key": registration_key,
                "task_id": task_id,
                "attempt_id": attempt_id,
                "candidate_generation": generation,
                "marker_id": marker_id,
                "exposure_id": exposure_id,
                "binding_id": binding_id,
            },
        }
        checks = report["checks"]

        def check(name: str, ok: bool) -> bool:
            checks[name] = bool(ok)
            return bool(ok)

        if not check("instance_matches", rec_instance_id == instance_id):
            report["reason"] = "instance_mismatch"
            return report
        expected_writer = registration.get("writer_id")
        rec_writer = (
            rec_instance.get("writer") if isinstance(rec_instance, dict) else None
        )
        if expected_writer is not None and not check(
            "writer_is_active",
            isinstance(rec_writer, dict)
            and rec_writer.get("status") == "active"
            and rec_writer.get("writer_id") == expected_writer,
        ):
            report["reason"] = "writer_not_active"
            return report
        if rec_seq < expected_seq:
            report["reason"] = "recovery_behind"
            return report
        if rec_seq == expected_seq and rec_digest != expected_digest:
            report["reason"] = "cursor_digest_fork"
            return report
        try:
            events, receipts = _verify_chain(connection)
        except (StoreCorruption, ValueError, sqlite3.Error) as exc:
            report["reason"] = "ledger_chain_invalid"
            report["error_type"] = type(exc).__name__
            return report
        if expected_seq <= 0 or expected_seq > len(events):
            report["reason"] = "registration_cursor_out_of_chain"
            return report
        if events[expected_seq - 1].get("digest") != expected_digest:
            report["reason"] = "cursor_digest_fork"
            return report
        registration_event = events[expected_seq - 1]
        changed = {
            (change.get("table"), change.get("id"))
            for change in registration_event.get("changes", [])
            if isinstance(change, Mapping)
        }
        if not check(
            "registration_event_is_atomic",
            registration_event.get("type") == "b.worker.launch_registered"
            and (registration_event.get("command") or {}).get("key")
            == registration_key
            and ("runtime_meta", marker_id) in changed
            and (_EXPOSURE_TABLE, exposure_id) in changed,
        ):
            report["reason"] = "registration_event_not_atomic"
            return report
        receipt_by_key = {str(item.get("key")): item for item in receipts}
        receipt = receipt_by_key.get(registration_key)
        if not check("registration_receipt_present", receipt is not None):
            report["reason"] = "registration_missing"
            return report
        assert receipt is not None
        if not check(
            "registration_receipt_cursor_matches",
            int(receipt.get("accepted_seq", -1)) == expected_seq
            and receipt.get("accepted_digest") == expected_digest,
        ):
            report["reason"] = "registration_receipt_cursor_mismatch"
            return report
        try:
            receipt_result = json.loads(str(receipt.get("result_json", "null")))
        except (TypeError, ValueError):
            receipt_result = None
        if not isinstance(receipt_result, dict):
            receipt_result = {}
        check(
            "registration_receipt_fields_match",
            receipt_result.get("marker_id") == marker_id
            and receipt_result.get("exposure_id") == exposure_id
            and receipt_result.get("binding_id") == binding_id
            and receipt_result.get("attempt_id") == attempt_id,
        )
        registration_row = _safe_row(
            connection, "runtime_meta", f"b_registration:{attempt_id}"
        )
        if not check(
            "registration_row_matches",
            isinstance(registration_row, dict)
            and registration_row.get("registration_key") == registration_key
            and registration_row.get("marker_id") == marker_id
            and registration_row.get("exposure_id") == exposure_id
            and registration_row.get("binding_id") == binding_id
            and registration_row.get("ledger_instance_id") == instance_id,
        ):
            report["reason"] = "registration_record_mismatch"
            return report
        marker = _safe_row(connection, "runtime_meta", marker_id)
        if not check(
            "marker_matches",
            isinstance(marker, dict)
            and marker.get("kind") == _RUN_MARKER_KIND
            and marker.get("task_id") == task_id
            and marker.get("attempt_id") == attempt_id
            and marker.get("candidate_generation") == generation
            and marker.get("run_id") == registration.get("run_id")
            and marker.get("exposure_id") == exposure_id
            and marker.get("binding_id") == binding_id,
        ):
            report["reason"] = "marker_mismatch"
            return report
        exposure = _safe_row(connection, _EXPOSURE_TABLE, exposure_id)
        if not check(
            "exposure_matches",
            isinstance(exposure, dict)
            and exposure.get("task_id") == task_id
            and exposure.get("attempt_id") == attempt_id
            and exposure.get("candidate_generation") == generation
            and exposure.get("status") == "pre_registered"
            and exposure.get("open") is True
            and exposure.get("closed") is False,
        ):
            report["reason"] = "exposure_mismatch"
            return report
        ticket_id = registration.get("ticket_id")
        if ticket_id is not None:
            ticket_row = _safe_row(connection, "runtime_meta", ticket_id)
            if not check(
                "ticket_consumed",
                isinstance(ticket_row, dict)
                and ticket_row.get("kind") == _PENDING_DISPATCH_KIND
                and ticket_row.get("status") == "consumed"
                and ticket_row.get("attempt_id") == attempt_id
                and ticket_row.get("task_id") == task_id
                and ticket_row.get("candidate_generation") == generation
                and ticket_row.get("binding_id") == binding_id
                and ticket_row.get("exposure_id") == exposure_id
                and ticket_row.get("registration_key") == registration_key,
            ):
                report["reason"] = "ticket_not_consumed"
                return report
        binding = _safe_row(connection, "runtime_meta", binding_id)
        if not check(
            "binding_matches",
            isinstance(binding, dict)
            and binding.get("kind") == _BINDING_KIND
            and binding.get("task_id") == task_id
            and binding.get("attempt_id") == attempt_id
            and binding.get("candidate_generation") == generation
            and binding.get("ledger_instance_id") == instance_id,
        ):
            report["reason"] = "binding_mismatch"
            return report
        head = _safe_row(connection, "runtime_meta", binding.get("head_id"))
        if not check(
            "binding_is_current",
            isinstance(head, dict) and head.get("binding_id") == binding_id,
        ):
            report["reason"] = "binding_not_current"
            return report
        task = _safe_row(connection, "tasks", task_id)
        if not check(
            "task_is_current",
            isinstance(task, dict)
            and task.get("status") == "running"
            and task.get("candidate_attempt_id") == attempt_id
            and task.get("candidate_generation") == generation
            and task.get("project_id") == registration.get("project_id")
            and task.get("active") is not False
            and not task.get("pause_requested")
            and not task.get("cancel_requested"),
        ):
            report["reason"] = "task_not_current"
            return report
        attempt = _safe_row(connection, "activity_attempts", attempt_id)
        if not check(
            "attempt_is_current",
            isinstance(attempt, dict)
            and attempt.get("kind") == "worker"
            and attempt.get("status") == "started"
            and attempt.get("task_id") == task_id
            and attempt.get("candidate_generation") == generation,
        ):
            report["reason"] = "attempt_not_current"
            return report
        deadline = attempt.get("deadline") if isinstance(attempt, dict) else None
        readback_now = float(runtime.clock()) if now is None else float(now)
        if not check(
            "deadline_still_open",
            isinstance(deadline, (int, float))
            and not isinstance(deadline, bool)
            and float(deadline) > readback_now,
        ):
            report["reason"] = "deadline_expired"
            return report
        gate = _safe_row(connection, "runtime_meta", DISPATCH_GATE_ID)
        if not check(
            "dispatch_gate_open",
            isinstance(gate, dict) and gate.get("status") == "open",
        ):
            report["reason"] = "dispatch_gate_closed"
            return report
        failed = [name for name, ok in checks.items() if not ok]
        if failed:
            report["reason"] = "readback_check_failed"
            return report
        report["ok"] = True
        report["reason"] = "ok"
        report["cursor_relation"] = "equal" if rec_seq == expected_seq else "ahead"
        return report
    finally:
        connection.close()


# ---------------------------------------------------------------------------
# Restart check
# ---------------------------------------------------------------------------


def restart_check(runtime: Any, *, project_id: str | None = None) -> dict[str, Any]:
    """Re-read identity, bindings and pending work after a restart."""

    checks: dict[str, bool] = {}
    instance = read_instance(runtime)
    if instance is None:
        return {
            "ok": False,
            "reason": "ledger_instance_missing",
            "checks": {"instance_registered": False},
            "pending_effects": [],
            "pending_exposures": [],
            "bindings": [],
            "desktop_entry": "closed",
        }
    details = _instance_mismatch_details(runtime, instance)
    checks["instance_root_and_storage_match"] = bool(
        details["root_matches"] and details["storage_matches"]
    )
    if project_id is not None:
        checks["project_matches"] = instance.get("project_id") == project_id
    bindings = list_thread_bindings(runtime)
    known_instances = {
        instance.get("instance_id"),
        instance.get("clone_of"),
        instance.get("source_instance_id"),
    }
    checks["bindings_reference_same_instance"] = all(
        row.get("ledger_instance_id") in known_instances
        for row in bindings
    )
    pending = _pending_items(runtime.store)
    checks["desktop_entry_closed"] = desktop_entry_status(runtime)["status"] == "closed"
    gate = runtime.get("runtime_meta", DISPATCH_GATE_ID)
    report = {
        "ok": all(checks.values()),
        "reason": "ok" if all(checks.values()) else "restart_check_failed",
        "checks": checks,
        "instance": {
            "instance_id": instance.get("instance_id"),
            "project_id": instance.get("project_id"),
            "root": instance.get("root"),
            "storage_path": instance.get("storage_path"),
            "environment": instance.get("environment"),
            "clone_of": instance.get("clone_of"),
            "source_cursor": instance.get("source_cursor"),
            "writer": copy.deepcopy(instance.get("writer")),
        },
        "cursor": list(runtime.store.cursor()),
        "gate": copy.deepcopy(gate) if isinstance(gate, dict) else None,
        "bindings": bindings,
        "pending_effects": pending["pending_effects"],
        "pending_exposures": pending["pending_exposures"],
        "retry_authorized_effects": pending["retry_authorized_effects"],
        "retry_authorized_exposures": pending["retry_authorized_exposures"],
        "desktop_entry": "closed",
        "differences": details
        if not checks["instance_root_and_storage_match"]
        else None,
    }
    return report


# ---------------------------------------------------------------------------
# Copy-only migration and forward-only rollback
# ---------------------------------------------------------------------------


def quarantine_timers(
    runtime: Any,
    *,
    migration_id: str,
    source_instance_id: str | None = None,
) -> dict[str, Any]:
    """Retire inherited pending timers in a copied ledger (never fire them)."""

    migration_arg = _require_text(migration_id, "migration_id")
    key = f"b-quarantine-timers:{migration_arg}"
    request = {
        "op": "b_quarantine_timers",
        "migration_id": migration_arg,
        "source_instance_id": source_instance_id,
    }

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        pending = [
            row
            for row in tx.items("timers")
            if isinstance(row, dict)
            and _timer_pending(row)
            and isinstance(row.get("id"), str)
        ]
        changes: list[dict[str, Any]] = []
        ids: list[str] = []
        for row in pending:
            updated = copy.deepcopy(row)
            updated.update(
                {
                    "status": "quarantined",
                    "quarantined_at": now,
                    "quarantine_reason": "ledger_clone_migration",
                    "migration_id": migration_arg,
                    "source_instance_id": source_instance_id,
                    "updated_at": now,
                }
            )
            changes.append(_change("timers", updated))
            ids.append(row["id"])
        if not ids:
            return [], {
                "quarantined": [],
                "migration_id": migration_arg,
                "count": 0,
            }
        event = _event(
            "timer.quarantined",
            {"migration_id": migration_arg},
            {
                "migration_id": migration_arg,
                "source_instance_id": source_instance_id,
                "reason": "ledger_clone_migration",
                "timer_ids": sorted(ids),
            },
            changes,
        )
        return [event], {
            "quarantined": sorted(ids),
            "migration_id": migration_arg,
            "count": len(ids),
        }

    return copy.deepcopy(runtime._transact(key, request, decide))


def migrate_ledger_copy(
    source: Any,
    destination_db: Any,
    destination_workspace: Any,
    *,
    recovery_key: str,
    operator_id: str,
    writer_id: str,
    instance_id: str | None = None,
    environment: str | None = None,
    snapshot_credential: str = "b-migration-local",
    clock: Any = None,
) -> tuple[Any, dict[str, Any]]:
    """Copy a stopped ledger to a new location, re-register it and isolate timers.

    The source ledger is never rewritten by migration.  The caller must have
    stopped dispatch (gate closed) and released the active writer first; the
    migration itself refuses an open gate, an active writer or unreconciled
    Effects/exposures.
    """

    recovery_arg = _require_text(recovery_key, "recovery_key")
    operator_arg = _require_text(operator_id, "operator_id")
    writer_arg = _require_text(writer_id, "writer_id")
    source_instance = assert_instance(source)
    gate = source.get("runtime_meta", DISPATCH_GATE_ID)
    if not isinstance(gate, dict) or gate.get("status") != "closed":
        raise MigrationRefused(
            "migration copy requires the source dispatch gate to be closed",
            reason="dispatch_gate_open",
        )
    writer = source_instance.get("writer")
    if isinstance(writer, Mapping) and writer.get("status") == "active":
        raise MigrationRefused(
            "migration refused while a writer is active",
            reason="active_writer",
            details={"writer": copy.deepcopy(dict(writer))},
        )
    pending = _pending_items(source.store)
    if (
        pending["pending_effects"]
        or pending["pending_exposures"]
        or pending["retry_authorized_effects"]
        or pending["retry_authorized_exposures"]
    ):
        raise MigrationRefused(
            "migration copy requires reconciled Effects and exposures",
            reason="unresolved_work",
            details=pending,
        )
    destination = Path(os.fspath(destination_db))
    if destination.exists():
        raise MigrationRefused(
            "migration destination already exists; copy never overwrites",
            reason="destination_exists",
        )
    destination.parent.mkdir(parents=True, exist_ok=True)
    workspace = Path(os.fspath(destination_workspace))
    workspace.mkdir(parents=True, exist_ok=True)
    snapshot_seq, snapshot_digest = source.store.backup(destination)
    snapshot_cursor = [int(snapshot_seq), str(snapshot_digest)]
    from .runtime import LocalRuntime

    copy_runtime = LocalRuntime(
        destination,
        workspace,
        clock=clock if clock is not None else source.clock,
        snapshot_restore=True,
    )
    try:
        recover_key = recovery_arg + ":recover"
        recover_report = copy_runtime.recover(
            recover_key,
            snapshot_evidence={
                "kind": "external_reconciliation",
                "adapter": "b.migration.copy",
                "credential": snapshot_credential,
                "cursor": list(snapshot_cursor),
            },
        )
        if not recover_report.get("releasable"):
            raise MigrationRefused(
                "migration copy is not releasable after recovery",
                reason="copy_not_releasable",
                details={
                    "pending_effects": recover_report.get("pending_effects"),
                    "pending_exposures": recover_report.get("pending_exposures"),
                },
            )
        clone_report = register_clone(
            copy_runtime,
            writer_id=writer_arg,
            project_id=source_instance.get("project_id"),
            instance_id=instance_id,
            environment=environment,
        )
        quarantine = quarantine_timers(
            copy_runtime,
            migration_id=recovery_arg,
            source_instance_id=source_instance.get("instance_id"),
        )
        release_key = recovery_arg + ":release"
        release_report = copy_runtime.release_dispatch(
            release_key,
            recovery_key=recover_key,
            authority="operator",
            evidence={
                "kind": "operator_release",
                "operator_id": operator_arg,
                "recovery_key": recover_key,
            },
        )
    except Exception:
        copy_runtime.close()
        raise
    report = {
        "source_instance_id": source_instance.get("instance_id"),
        "project_id": source_instance.get("project_id"),
        "snapshot_cursor": list(snapshot_cursor),
        "destination_db": str(destination),
        "destination_workspace": str(workspace),
        "clone": clone_report,
        "quarantined_timers": list(quarantine.get("quarantined", [])),
        "recover": {
            "recovery_key": recover_key,
            "replay_cursor": recover_report.get("replayed_cursor"),
            "releasable": recover_report.get("releasable"),
        },
        "release": {
            "status": release_report.get("status"),
            "generation": release_report.get("generation"),
            "recovery_key": recover_key,
        },
    }
    return copy_runtime, report


def _snapshot_meta(snapshot_db: Any) -> dict[str, Any]:
    connection = _readonly_connection(snapshot_db)
    try:
        seq, digest = _read_cursor(connection)
        try:
            events, _receipts = _verify_chain(connection)
            chain_ok = True
            event_count = len(events)
        except (StoreCorruption, ValueError, sqlite3.Error) as exc:
            chain_ok = False
            event_count = None
            error_type = type(exc).__name__
        else:
            error_type = None
        instance = _safe_row(connection, "runtime_meta", LEDGER_INSTANCE_ID)
        return {
            "seq": int(seq),
            "digest": str(digest),
            "chain_valid": chain_ok,
            "event_count": event_count,
            "error_type": error_type,
            "instance_id": instance.get("instance_id")
            if isinstance(instance, dict)
            else None,
        }
    finally:
        connection.close()


def rollback_precheck(runtime: Any, snapshot_db: Any) -> dict[str, Any]:
    """Report whether a snapshot could replace live history; always refuse stale."""

    assert_instance(runtime)
    gate = runtime.get("runtime_meta", DISPATCH_GATE_ID)
    if not isinstance(gate, dict) or gate.get("status") != "closed":
        raise RollbackRefused(
            "stop dispatch (recover) before evaluating a rollback",
            reason="dispatch_gate_open",
        )
    snapshot = _snapshot_meta(snapshot_db)
    current_seq, current_digest = runtime.store.cursor()
    pending = _pending_items(runtime.store)
    newer = int(current_seq) - int(snapshot["seq"])
    report = {
        "current_cursor": [int(current_seq), str(current_digest)],
        "snapshot_cursor": [snapshot["seq"], snapshot["digest"]],
        "newer_events": newer,
        "snapshot_chain_valid": bool(snapshot["chain_valid"]),
        "snapshot_instance_id": snapshot.get("instance_id"),
        "current_instance_id": (read_instance(runtime) or {}).get("instance_id"),
        "dispatch_gate": "closed",
        "unknown_impacts": pending,
        "safe_to_overwrite": False,
        "reason": "snapshot_is_stale_would_discard_history"
        if newer > 0
        else "snapshot_overwrite_is_never_used_for_rollback",
        "must_preserve_history": True,
    }
    return report


def record_rollback(
    runtime: Any,
    key: str,
    snapshot_db: Any,
    *,
    reason: str = "rollback_review",
    operator_id: str | None = None,
) -> dict[str, Any]:
    """Append a forward-only rollback record; never restore an old snapshot."""

    key_arg = _require_text(key, "key")
    precheck = rollback_precheck(runtime, snapshot_db)
    current_cursor = list(precheck["current_cursor"])
    snapshot_cursor = list(precheck["snapshot_cursor"])
    request = {
        "op": "b_record_rollback",
        "key": key_arg,
        "current_cursor": current_cursor,
        "snapshot_cursor": snapshot_cursor,
        "reason": reason,
        "operator_id": operator_id,
    }
    rollback_id = "b_rollback_" + _digest(["b-rollback", key_arg])[:24]

    def decide(tx: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        now = float(runtime.clock())
        gate = tx.get("runtime_meta", DISPATCH_GATE_ID)
        if not isinstance(gate, dict) or gate.get("status") != "closed":
            raise RollbackRefused(
                "stop dispatch before recording a rollback decision",
                reason="dispatch_gate_open",
            )
        pending = _pending_items(tx)
        current = runtime.store.cursor()
        row = {
            "id": rollback_id,
            "kind": _ROLLBACK_KIND,
            "key": key_arg,
            "status": "recorded",
            "current_cursor": [int(current[0]), str(current[1])],
            "reviewed_current_cursor": list(current_cursor),
            "snapshot_cursor": list(snapshot_cursor),
            "reason": reason,
            "operator_id": operator_id,
            "decision": "forward_only_preserve_history",
            "safe_to_overwrite": False,
            "unknown_impacts": copy.deepcopy(pending),
            "created_at": now,
        }
        event = _event(
            "b.rollback.recorded",
            {
                "rollback_id": rollback_id,
                "ledger_instance_id": (read_instance(runtime) or {}).get("instance_id"),
            },
            {
                "key": key_arg,
                "decision": "forward_only_preserve_history",
                "snapshot_cursor": snapshot_cursor,
                "reviewed_current_cursor": current_cursor,
                "unknown_impacts": copy.deepcopy(pending),
                "reason": reason,
            },
            [_change("runtime_meta", row)],
        )
        return [event], {
            "rollback_id": rollback_id,
            "decision": "forward_only_preserve_history",
            "current_cursor": row["current_cursor"],
            "snapshot_cursor": snapshot_cursor,
            "unknown_impacts": copy.deepcopy(pending),
            "overwritten": False,
        }

    return copy.deepcopy(runtime._transact(key_arg, request, decide))
