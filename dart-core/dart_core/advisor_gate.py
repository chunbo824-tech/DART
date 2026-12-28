"""Bind a DSHHostProtocol adapter to one explicit external-owner approval."""
import os
import hashlib
from pathlib import Path


class AdvisorGate:
    """The host supplies a live authenticated snapshot, never an event payload.

    Pin the revision at enrollment. A later re-enable cannot revive old work.
    Queries remain available after revocation to reconcile unknown outcomes.
    """

    def __init__(self, host, fetch_snapshot, *, session_id, workspace, revision):
        if not all(isinstance(x, str) and x.strip() for x in (session_id, revision)):
            raise ValueError("missing session or approval revision")
        self.host = host
        self.fetch = fetch_snapshot
        self.session = session_id
        self.root = Path(workspace).resolve(strict=True)
        self.revision = revision
        self.same_key_idempotent = getattr(host, "same_key_idempotent", False) is True

    def _matches(self, path):
        return (isinstance(path, str) and os.path.isabs(path)
                and Path(path).resolve(strict=True) == self.root)

    def _check(self):
        data = self.fetch(self.session)
        mode = data["mode"]
        if not (data.get("sessionId") == self.session and data.get("status") == 200
                and mode.get("state") == "armed" and mode.get("enabled") is True
                and mode.get("delivery_owner") == "dart"
                and mode.get("dart_revision") == self.revision
                and self._matches(mode.get("workspace"))):
            raise PermissionError("advisor approval missing, revoked or changed")

    def readback(self, handoff_id):
        try:
            result = self.host.readback(handoff_id)
            self._check()
            if (result.get("target_session_id") == self.session
                    and self._matches(result.get("workspace"))):
                return result
        except (KeyError, TypeError, AttributeError, OSError, ValueError):
            pass
        return None

    def enqueue(self, handoff_id, package_digest, target_session_id):
        if target_session_id != self.session:
            raise PermissionError("wrong target")
        self._check()
        return self.host.enqueue(handoff_id, package_digest, target_session_id)

    def create_conversation(self, handoff_id, package_digest, package_text, project_id, cwd):
        if hashlib.sha256(package_text.encode("utf-8")).hexdigest() != package_digest:
            raise PermissionError("package digest mismatch")
        if not self._matches(cwd):
            raise PermissionError("wrong workspace")
        self._check()
        return self.host.create_conversation(handoff_id, package_digest, package_text, project_id, cwd)

    def new_thread_received(self, handoff_id, thread_id, package_digest):
        self._check()
        return self.host.new_thread_received(handoff_id, thread_id, package_digest)

    def query_enqueue(self, handoff_id):
        return self.host.query_enqueue(handoff_id)

    def query_conversation(self, handoff_id):
        return self.host.query_conversation(handoff_id)

    def query_new_thread(self, handoff_id):
        return self.host.query_new_thread(handoff_id)
