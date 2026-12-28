import unittest
import hashlib
from pathlib import Path
from unittest.mock import Mock
from dart_core.advisor_gate import AdvisorGate


class GateTests(unittest.TestCase):
    def test_scheduler_receipt_does_not_mask_business_changes(self):
        from dart_core.d_handoff import business_version
        data = {"tasks":[{"id":"work","status":"running"}],"activities":[]}
        initial = business_version(data)
        data["activities"].append(dict(kind="execution_delivery",stage="controlled",status="entered"))
        self.assertEqual(initial,business_version(data))
        data["tasks"][0]["status"]="completed"
        self.assertNotEqual(initial,business_version(data))

    def setUp(self):
        self.root = str(Path.cwd())
        self.mode = dict(enabled=True, state="armed", delivery_owner="dart",
                         dart_revision="r1", workspace=self.root)
        self.snapshot = dict(sessionId="target", status=200, mode=self.mode)
        self.host = Mock()
        self.host.readback.return_value = dict(target_session_id="target", workspace=self.root, armed=True)
        self.gate = AdvisorGate(self.host, lambda key:self.snapshot, session_id="target",
                                workspace=self.root, revision="r1")

    def test_rearm_cannot_restore_old_approval(self):
        self.assertTrue(self.gate.readback("h")["armed"])
        digest = hashlib.sha256(b"text").hexdigest()
        with self.assertRaises(PermissionError):
            self.gate.create_conversation("h",digest,"changed","project",self.root)
        self.gate.enqueue("h","digest","target")
        self.mode["dart_revision"] = "r2"
        self.assertIsNone(self.gate.readback("h"))
        with self.assertRaises(PermissionError):
            self.gate.create_conversation("h",digest,"text","project",self.root)
        self.host.create_conversation.assert_not_called()
        self.gate.query_enqueue("h")
        self.host.query_enqueue.assert_called_once_with("h")

    def test_reject_missing_wrong_and_off(self):
        for changes in (dict(enabled=False),dict(state="off"),dict(delivery_owner="legacy"),
                        dict(workspace=str(Path.cwd().parent)),dict(dart_revision=None)):
            self.snapshot["mode"] = dict(self.mode, **changes)
            self.assertIsNone(self.gate.readback("h"))
            with self.assertRaises(PermissionError):
                self.gate.new_thread_received("h","thread","digest")
        self.host.new_thread_received.assert_not_called()
        self.snapshot["mode"] = self.mode
        self.snapshot["sessionId"] = "neighbor"
        self.assertIsNone(self.gate.readback("h"))
        with self.assertRaises(PermissionError):
            self.gate.enqueue("h","digest","neighbor")
        self.host.enqueue.assert_not_called()
