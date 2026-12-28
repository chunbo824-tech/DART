import sqlite3
import subprocess
import sys
import unittest
from unittest.mock import patch

import test_controlled_tool as fixture
from dart_core.tool_broker import ToolBroker
from dart_core.controlled_tool import ControlledToolDenied


class BrokerTests(unittest.TestCase):
    setUp = fixture.ControlledToolTests.setUp
    _ready = fixture.ControlledToolTests._ready
    _isolated = fixture.ControlledToolTests._isolated

    def broker(self):
        db, _, reg = self._ready()
        directory = self._isolated()
        commands = {"report": (sys.executable, "-I", "-B", "-c",
                               "from pathlib import Path; Path('report').write_text('ok')"),
                    "wait": (sys.executable, "-I", "-c", "import time; time.sleep(15)")}
        return ToolBroker(db, reg, directory, commands)

    def test_fenced_launch(self):
        b = self.broker()
        launch = subprocess.Popen
        def checked(*args, **kwargs):
            con = sqlite3.connect(b.runtime.store.path, timeout=0)
            try:
                with self.assertRaisesRegex(sqlite3.OperationalError, "locked"):
                    con.execute("BEGIN IMMEDIATE")
            finally:
                con.close()
            return launch(*args, **kwargs)
        with patch("subprocess.Popen", side_effect=checked):
            self.assertEqual(b.run("report"), 0)
        self.assertEqual((b.directory / "report").read_text(), "ok")

    def test_closed(self):
        b = self.broker()
        with self.assertRaises(KeyError):
            b.run("shell")
        fixture.revoke_dispatch_authority(b.runtime, reason="test", attempt_id=b.registration["attempt_id"],
                                          binding_id=b.registration["binding_id"])
        with self.assertRaises(ControlledToolDenied):
            b.run("report")
        self.assertFalse((b.directory / "report").exists())

    def test_timeout(self):
        with self.assertRaises(subprocess.TimeoutExpired):
            self.broker().run("wait", timeout=.2)

    def test_cancel_inbox_blocks_launch_before_scheduler_tick(self):
        b = self.broker()
        b.runtime.request_cancel("cancel-before-next-step", b.registration["task_id"])
        with self.assertRaises(ControlledToolDenied):
            b.run("report")
        self.assertFalse((b.directory / "report").exists())

    def test_live_revocation_stops_direct_child(self):
        b = self.broker()
        children = []
        launch = subprocess.Popen
        def track(*args, **kwargs):
            child = launch(*args, **kwargs)
            children.append(child)
            original = child.wait
            def wait(timeout=None):
                child.wait = original
                fixture.revoke_dispatch_authority(b.runtime, reason="live withdrawal",
                        attempt_id=b.registration["attempt_id"], binding_id=b.registration["binding_id"])
                return original(timeout=timeout)
            child.wait = wait
            return child
        with patch("subprocess.Popen", side_effect=track), self.assertRaises(ControlledToolDenied):
            b.run("wait", timeout=3)
        self.assertEqual(len(children), 1)
        self.assertIsNotNone(children[0].poll())
