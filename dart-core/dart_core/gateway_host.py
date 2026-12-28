"""Bind D's host protocol to the local journal and authoritative receipt lookup."""
import hashlib
from contextvars import ContextVar
from .window_gateway import WindowGateway


class GatewayHost:
    def __init__(self, host, path, *, target_session_id, project_id, workspace, clock):
        self.host = host
        self.body = ContextVar("window_body")
        self.gateway = WindowGateway(path, self, target_session_id=target_session_id,
                                     project_id=project_id, workspace=workspace, clock=clock)
        self.readback = host.readback
        self.enqueue = host.enqueue
        self.query_enqueue = host.query_enqueue
        self.new_thread_received = host.new_thread_received
        self.query_new_thread = host.query_new_thread

    def _window(self, receipt):
        if receipt["created"] is not True or receipt["visible"] is not True:
            raise ValueError("unconfirmed window")
        return dict(receipt, window_id=receipt["thread_id"])

    def create_window(self, request):
        body = self.body.get()
        if hashlib.sha256(body.encode()).hexdigest() != request["package_digest"]:
            raise ValueError("wrong body")
        return self._window(self.host.create_conversation(
            request["handoff_id"], request["package_digest"], body,
            request["project_id"], request["cwd"]))

    def query_window(self, handoff_id):
        reply = self.host.query_conversation(handoff_id)
        if reply["outcome"] != "found":
            return {"outcome": reply["outcome"]}
        return {"outcome": "found", "window": self._window(reply["receipt"])}

    def create_conversation(self, handoff_id, package_digest, package_text, project_id, cwd):
        if hashlib.sha256(package_text.encode()).hexdigest() != package_digest:
            raise ValueError("wrong body")
        token = self.body.set(package_text)
        try:
            result = self.gateway.create_window(handoff_id, package_digest,
                self.gateway.target_session_id, project_id, cwd)
        finally:
            self.body.reset(token)
        if result["outcome"] == "conflict":
            raise ValueError("conflicting window")
        receipt = self.query_conversation(handoff_id)["receipt"]
        if receipt is None:
            raise TimeoutError("window not confirmed")
        return receipt

    def query_conversation(self, handoff_id):
        result = self.gateway.query_window(handoff_id)
        if result["outcome"] != "found":
            return {"outcome": "unknown", "receipt": None}
        window = result["window"]
        receipt = self.host.query_conversation(handoff_id)
        if receipt["outcome"] == "found":
            actual = self._window(receipt["receipt"])
            if all(actual.get(k) == v for k, v in window.items()):
                return receipt
        return {"outcome": "unknown", "receipt": None}
