"""Controlled DSH adapter protocol for the D-phase handoff state machine.

The adapter is intentionally host-agnostic.  ``host`` is a controlled,
in-process queue/conversation boundary supplied by the caller (tests use a
deterministic fake).  The adapter never opens a desktop window, calls a
network API, or touches user configuration.  Every step first acquires a
bounded fenced lease in :mod:`dart_core.d_handoff`; after a host response is
lost, the step becomes ``outcome_unknown`` and is resolved only by querying
the host's authoritative receipt.  No response is guessed.

Host protocol (keyword/positional calls are made exactly as shown):

``enqueue(handoff_id, package_digest, target_session_id) -> receipt``
    queue receipt: ``receipt_id``, ``handoff_id``, ``package_digest``,
    ``target_session_id``, ``accepted=True``, ``enqueued_at`` (epoch seconds).
``query_enqueue(handoff_id) -> {"outcome": "found"|"not_found"|"unknown",
                               "receipt": dict|None}``
``create_conversation(handoff_id, package_digest, package_text, project_id,
                       cwd) -> receipt``
    creation receipt: ``receipt_id``, ``handoff_id``, ``package_digest``,
    ``created=True``, ``thread_id`` (different from the source thread),
    ``project_id``, ``cwd``, ``visible=True``, ``created_at``.
``query_conversation(handoff_id) -> {"outcome": ..., "receipt": ...}``
``new_thread_received(handoff_id, thread_id, package_digest) -> receipt``
    ``receipt_id``, ``handoff_id``, ``thread_id``, ``package_digest``,
    ``received=True``, ``received_at``.
``query_new_thread(handoff_id) -> {"outcome": ..., "receipt": ...}``
``readback(handoff_id) -> {"armed": bool, "target_session_id": str,
                            "workspace": str, "read_at": epoch seconds,
                            "auto_generation"?: int}``
    A fresh host-owned readback is required before every external call and
    again before C continuation.  ``armed`` must be true, the target and
    workspace must match the handoff, and ``read_at`` must be within 60
    seconds.  A missing, stale, off, or changed readback performs no external
    action (the domain moves the handoff to manual review).

An optional ``same_key_idempotent = True`` host attribute says retrying the
same handoff id is safe and cannot execute twice.  Without it a not-found
query becomes ``manual_review`` rather than an automatic retry.

This is the *controlled* protocol only.  H1-H4 (real desktop entry, window
creation/readback and real active wake) remain unimplemented/blocked.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any, Protocol

from . import d_handoff as D
from .d_handoff import DHandoffError

__all__ = ["DSHProtocolError", "DSHHostProtocol", "DSHHandoffAdapter"]


class DSHProtocolError(ValueError):
    """The controlled adapter could not safely take the requested step."""


class DSHHostProtocol(Protocol):
    """Structural host contract; see module docstring for payloads."""

    same_key_idempotent: bool

    def enqueue(self, handoff_id: str, package_digest: str, target_session_id: str) -> dict[str, Any]: ...
    def query_enqueue(self, handoff_id: str) -> dict[str, Any]: ...
    def create_conversation(
        self, handoff_id: str, package_digest: str, package_text: str, project_id: str, cwd: str
    ) -> dict[str, Any]: ...
    def query_conversation(self, handoff_id: str) -> dict[str, Any]: ...
    def new_thread_received(
        self, handoff_id: str, thread_id: str, package_digest: str
    ) -> dict[str, Any]: ...
    def query_new_thread(self, handoff_id: str) -> dict[str, Any]: ...
    def readback(self, handoff_id: str) -> dict[str, Any]: ...


class DSHHandoffAdapter:
    """Drive a handoff through bounded-lease host receipts.

    ``owner`` must be unique per active adapter instance.  Each ``step``
    obtains a fresh lease token; a second owner can take over only after the
    first lease expires.  The old token then fails both at the adapter and at
    the domain fencing check.
    """

    def __init__(
        self,
        runtime: Any,
        host: Any,
        *,
        owner: str,
        lease_seconds: float = 60.0,
    ) -> None:
        if not isinstance(owner, str) or not owner.strip():
            raise DSHProtocolError("adapter owner must be a non-empty string")
        self.runtime = runtime
        self.host = host
        self.owner = owner
        self.lease_seconds = float(lease_seconds)
        self._seq = 0

    # ------------------------------------------------------------------
    # Lease helpers
    # ------------------------------------------------------------------
    def _lease(self, handoff_id: str) -> dict[str, Any]:
        self._seq += 1
        result = D.acquire_lease(
            self.runtime,
            key=f"d-dsh-lease:{self.owner}:{handoff_id}:{self._seq}",
            handoff_id=handoff_id,
            owner=self.owner,
            seconds=self.lease_seconds,
        )
        if not result.get("acquired"):
            raise DSHProtocolError("lease is held by another handler")
        return result["lease"]

    def _release(self, handoff_id: str, lease: Mapping[str, Any]) -> None:
        try:
            D.release_lease(
                self.runtime,
                key=f"d-dsh-release:{self.owner}:{handoff_id}:{lease.get('token')}",
                handoff_id=handoff_id,
                owner=self.owner,
                token=int(lease["token"]),
            )
        except DHandoffError:
            # Expired/taken-over leases are expected to fail release.
            pass

    # ------------------------------------------------------------------
    # Host query helpers
    # ------------------------------------------------------------------
    def _query(self, step: str, handoff_id: str) -> dict[str, Any]:
        method_name = {
            "delivery": "query_enqueue",
            "creation": "query_conversation",
            "new_thread": "query_new_thread",
        }[step]
        method = getattr(self.host, method_name, None)
        if not callable(method):
            return {"outcome": "unknown", "receipt": None}
        try:
            answer = method(handoff_id)
        except Exception:
            return {"outcome": "unknown", "receipt": None}
        if not isinstance(answer, Mapping):
            return {"outcome": "unknown", "receipt": None}
        outcome = answer.get("outcome")
        if outcome not in {"found", "not_found", "unknown"}:
            return {"outcome": "unknown", "receipt": None}
        receipt = answer.get("receipt")
        return {
            "outcome": outcome,
            "receipt": copy.deepcopy(dict(receipt)) if isinstance(receipt, Mapping) else None,
        }

    @property
    def _retry_safe(self) -> bool:
        return bool(getattr(self.host, "same_key_idempotent", False))

    def _readback(self, handoff_id: str) -> Mapping[str, Any] | None:
        """Read the live armed/target/workspace state from the host, if any."""

        method = getattr(self.host, "readback", None)
        if not callable(method):
            return None
        try:
            answer = method(handoff_id)
        except Exception:
            return None
        return answer if isinstance(answer, Mapping) else None

    # ------------------------------------------------------------------
    # One state-machine step
    # ------------------------------------------------------------------
    def step(self, handoff_id: str) -> dict[str, Any]:
        row = D.read_handoff(self.runtime, handoff_id)
        if row is None:
            raise DSHProtocolError("unknown handoff")
        if row.get("auto_revoked_at") is not None:
            return {"handoff_id": handoff_id, "action": "revoked", "status": row.get("status")}
        lease = self._lease(handoff_id)
        token = int(lease["token"])
        try:
            # Re-read under the fence: status/pending may have changed while
            # this handler was waiting for the lease.
            row = D.read_handoff(self.runtime, handoff_id)
            if row is None:
                raise DSHProtocolError("unknown handoff")
            if row.get("auto_revoked_at") is not None:
                return {
                    "handoff_id": handoff_id,
                    "action": "revoked",
                    "status": row.get("status"),
                }
            status = row.get("status")
            pending = row.get("pending_external")
            if isinstance(pending, Mapping):
                # A previous process committed an external-send intent.  First
                # convert it to outcome_unknown and query the host: never
                # blindly resend.  Only a host with a proven same-key
                # idempotency may retry after an authoritative not-found.
                pending_step = pending.get("step")
                if pending_step not in {"delivery", "creation", "notification"}:
                    raise DSHProtocolError("pending external step is invalid")
                unknown_step = (
                    "new_thread" if pending_step == "notification" else pending_step
                )
                D.mark_step_unknown(
                    self.runtime,
                    key=(
                        f"d-dsh-resume-pending:{self.owner}:{handoff_id}:"
                        f"{pending_step}:{pending.get('started_at')}:"
                        f"{self.runtime.store.cursor()[0]}"
                    ),
                    handoff_id=handoff_id,
                    owner=self.owner,
                    token=token,
                    step=unknown_step,
                    detail="resumed after a durable external-send intent",
                )
                return self._reconcile(handoff_id, token)
            if status == "delivery_authorized":
                return self._deliver(handoff_id, token)
            if status == "dsh_received":
                return self._create(handoff_id, token)
            if status == "created":
                return self._notify(handoff_id, token)
            if status == "new_thread_received":
                return self._continue(handoff_id, token)
            if status == "creating":
                # A committed creation intent with no recorded response: the
                # only safe action is to query the authoritative receipt.
                D.mark_step_unknown(
                    self.runtime,
                    key=f"d-dsh-resume-creating:{self.owner}:{handoff_id}",
                    handoff_id=handoff_id,
                    owner=self.owner,
                    token=token,
                    step="creation",
                    detail="resumed after creation intent was committed",
                )
                return self._reconcile(handoff_id, token)
            if status == "outcome_unknown":
                return self._reconcile(handoff_id, token)
            return {
                "handoff_id": handoff_id,
                "action": "noop",
                "status": status,
            }
        finally:
            self._release(handoff_id, lease)

    def drive(self, handoff_id: str, *, max_steps: int = 8) -> dict[str, Any]:
        """Advance as far as safe receipts allow, stopping on unknown/manual."""

        trace: list[dict[str, Any]] = []
        last: dict[str, Any] = {"handoff_id": handoff_id, "action": "noop"}
        for _ in range(max(1, int(max_steps))):
            try:
                last = self.step(handoff_id)
            except DHandoffError as exc:
                last = {
                    "handoff_id": handoff_id,
                    "action": "blocked",
                    "reason": exc.reason,
                    "message": str(exc),
                }
                trace.append(last)
                break
            except DSHProtocolError as exc:
                last = {
                    "handoff_id": handoff_id,
                    "action": "blocked",
                    "reason": "lease_busy_or_unavailable",
                    "message": str(exc),
                }
                trace.append(last)
                break
            trace.append(last)
            status = last.get("status")
            if last.get("action") in {
                "noop",
                "revoked",
                "manual_review",
                "blocked",
            } or status in {
                "pending_recheck",
                "manual_review",
                "started",
                "continued",
                "obsolete",
                "cancelled",
            }:
                break
        result = dict(last)
        result["trace"] = trace
        return result

    # ------------------------------------------------------------------
    # Host calls
    # ------------------------------------------------------------------
    def _deliver(self, handoff_id: str, token: int) -> dict[str, Any]:
        row = D.read_handoff(self.runtime, handoff_id)
        assert row is not None
        target = row.get("target") if isinstance(row.get("target"), Mapping) else {}
        guard = D.begin_external_action(
            self.runtime,
            key=f"d-dsh-begin-delivery:{self.owner}:{handoff_id}:{self.runtime.store.cursor()[0]}",
            handoff_id=handoff_id,
            owner=self.owner,
            token=token,
            step="delivery",
            readback=self._readback(handoff_id),
        )
        if not guard.get("allowed"):
            return {
                "handoff_id": handoff_id,
                "action": "blocked",
                "reason": guard.get("reason"),
                "status": guard.get("status"),
            }
        try:
            receipt = self.host.enqueue(
                handoff_id, row["package_digest"], target.get("session_id")
            )
        except Exception as exc:
            D.mark_step_unknown(
                self.runtime,
                key=f"d-dsh-delivery-unknown:{self.owner}:{handoff_id}",
                handoff_id=handoff_id,
                owner=self.owner,
                token=token,
                step="delivery",
                detail=type(exc).__name__,
            )
            return self._reconcile(handoff_id, token)
        result = D.record_dsh_received(
            self.runtime,
            key=f"d-dsh-delivery:{self.owner}:{handoff_id}:{receipt.get('receipt_id')}",
            handoff_id=handoff_id,
            owner=self.owner,
            token=token,
            receipt=receipt,
        )
        return {
            "handoff_id": handoff_id,
            "action": "delivered",
            "status": result.get("status"),
            "already": result.get("already", False),
        }

    def _create(self, handoff_id: str, token: int) -> dict[str, Any]:
        row = D.read_handoff(self.runtime, handoff_id)
        assert row is not None
        target = row.get("target") if isinstance(row.get("target"), Mapping) else {}
        guard = D.begin_external_action(
            self.runtime,
            key=f"d-dsh-begin-create:{self.owner}:{handoff_id}:{self.runtime.store.cursor()[0]}",
            handoff_id=handoff_id,
            owner=self.owner,
            token=token,
            step="creation",
            readback=self._readback(handoff_id),
        )
        if not guard.get("allowed"):
            return {
                "handoff_id": handoff_id,
                "action": "blocked",
                "reason": guard.get("reason"),
                "status": guard.get("status"),
            }
        try:
            receipt = self.host.create_conversation(
                handoff_id,
                row["package_digest"],
                row.get("package", {}).get("text", ""),
                row.get("project_id"),
                str(target.get("workspace", self.runtime.workspace)),
            )
        except Exception as exc:
            D.mark_step_unknown(
                self.runtime,
                key=f"d-dsh-creation-unknown:{self.owner}:{handoff_id}:{int(row.get('create_attempts', 0)) + 1}",
                handoff_id=handoff_id,
                owner=self.owner,
                token=token,
                step="creation",
                detail=type(exc).__name__,
            )
            return self._reconcile(handoff_id, token)
        result = D.record_created(
            self.runtime,
            key=f"d-dsh-created:{self.owner}:{handoff_id}:{receipt.get('receipt_id')}",
            handoff_id=handoff_id,
            owner=self.owner,
            token=token,
            receipt=receipt,
        )
        return {
            "handoff_id": handoff_id,
            "action": "created",
            "status": result.get("status"),
            "new_thread_id": result.get("new_thread_id"),
            "already": result.get("already", False),
        }

    def _notify(self, handoff_id: str, token: int) -> dict[str, Any]:
        row = D.read_handoff(self.runtime, handoff_id)
        assert row is not None
        guard = D.begin_external_action(
            self.runtime,
            key=f"d-dsh-begin-notify:{self.owner}:{handoff_id}:{self.runtime.store.cursor()[0]}",
            handoff_id=handoff_id,
            owner=self.owner,
            token=token,
            step="notification",
            readback=self._readback(handoff_id),
        )
        if not guard.get("allowed"):
            return {
                "handoff_id": handoff_id,
                "action": "blocked",
                "reason": guard.get("reason"),
                "status": guard.get("status"),
            }
        try:
            receipt = self.host.new_thread_received(
                handoff_id, row.get("new_thread_id"), row["package_digest"]
            )
        except Exception as exc:
            D.mark_step_unknown(
                self.runtime,
                key=f"d-dsh-new-thread-unknown:{self.owner}:{handoff_id}",
                handoff_id=handoff_id,
                owner=self.owner,
                token=token,
                step="new_thread",
                detail=type(exc).__name__,
            )
            return self._reconcile(handoff_id, token)
        result = D.record_new_thread_received(
            self.runtime,
            key=f"d-dsh-new-thread:{self.owner}:{handoff_id}:{receipt.get('receipt_id')}",
            handoff_id=handoff_id,
            owner=self.owner,
            token=token,
            receipt=receipt,
        )
        return {
            "handoff_id": handoff_id,
            "action": "new_thread_received",
            "status": result.get("status"),
            "already": result.get("already", False),
        }

    def _continue(self, handoff_id: str, token: int) -> dict[str, Any]:
        result = D.continue_handoff(
            self.runtime,
            key=f"d-dsh-continue:{self.owner}:{handoff_id}",
            handoff_id=handoff_id,
            owner=self.owner,
            token=token,
            readback=self._readback(handoff_id),
        )
        return {
            "handoff_id": handoff_id,
            "action": "continued",
            "status": result.get("d_handoff_status", "continued"),
            "attempt_id": result.get("attempt_id"),
            "round_id": result.get("c_round_id"),
            "already": result.get("d_handoff_already", False),
        }

    def _reconcile(self, handoff_id: str, token: int) -> dict[str, Any]:
        row = D.read_handoff(self.runtime, handoff_id)
        assert row is not None
        step = row.get("unknown_step")
        if step not in {"delivery", "creation", "new_thread"}:
            raise DSHProtocolError("unknown outcome has no queryable step")
        answer = self._query(str(step), handoff_id)
        outcome = answer["outcome"]
        receipt = answer.get("receipt")
        sequence = row.get("unknown_seq", row.get("unknown_since"))
        if outcome == "found":
            result = D.resolve_outcome(
                self.runtime,
                key=f"d-dsh-resolve-found:{self.owner}:{handoff_id}:{step}:{sequence}",
                handoff_id=handoff_id,
                owner=self.owner,
                token=token,
                query="found",
                receipt=receipt,
            )
        elif outcome == "not_found":
            result = D.resolve_outcome(
                self.runtime,
                key=f"d-dsh-resolve-not-found:{self.owner}:{handoff_id}:{step}:{sequence}",
                handoff_id=handoff_id,
                owner=self.owner,
                token=token,
                query="not_found",
                retry_safe=self._retry_safe,
            )
        else:
            result = D.resolve_outcome(
                self.runtime,
                key=f"d-dsh-resolve-unknown:{self.owner}:{handoff_id}:{step}:{sequence}",
                handoff_id=handoff_id,
                owner=self.owner,
                token=token,
                query="unknown",
            )
        return {
            "handoff_id": handoff_id,
            "action": result.get("action"),
            "status": result.get("status"),
            "handoff": result.get("handoff"),
        }

    def first_action(
        self,
        handoff_id: str,
        *,
        progress_digest: str,
        receipt: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Record the first verified C progress after the continuation."""

        lease = self._lease(handoff_id)
        try:
            result = D.record_first_valid_action(
                self.runtime,
                key=f"d-dsh-first-action:{self.owner}:{handoff_id}:{progress_digest}",
                handoff_id=handoff_id,
                owner=self.owner,
                token=int(lease["token"]),
                progress_digest=progress_digest,
                receipt=receipt,
            )
            return {
                "handoff_id": handoff_id,
                "action": "first_action",
                "status": result.get("status"),
                "already": result.get("already", False),
            }
        finally:
            self._release(handoff_id, lease)
