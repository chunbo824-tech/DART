import threading
import unittest
from unittest.mock import patch

from dart_core import d_wake as w


class WakeTests(unittest.TestCase):
    def test_due_to_receipts_single_continuation(self):
        if __package__:
            from . import test_d_handoff as fixtures
        else:
            import test_d_handoff as fixtures
        t = fixtures.DHandoffTests()
        t.setUp()
        self.addCleanup(t.doCleanups)
        self.addCleanup(t.tearDown)
        case = t.make_case()
        p = t.prepare_quota_handoff(case, tag="due")
        runtime = case["runtime"]
        host = fixtures.FakeDSHHost(t.clock, workspace=str(t.workspace))
        adapter = fixtures.DSHHandoffAdapter(runtime, host, owner="adapter")
        scheduler = unittest.mock.Mock()
        scheduler.keys.return_value = set()
        coord = w.WakeCoordinator(runtime, scheduler, owner="wake", adapter=adapter,
                                  quota_probe=lambda row, now: t.allowed_probe_snapshot(now))
        row, = w.scan(runtime)
        t.set_time(p["due_at"])
        result = coord.callback(row.key)
        self.assertEqual(result["result"]["host_result"]["status"], "continued", result)
        self.assertEqual(coord.callback(row.key)["status"], "stale_or_revoked")
        self.assertEqual(host.counts["enqueue"], 1)
        self.assertEqual(len(runtime.items("activity_attempts")), 2)

    def test_takeover_clock_tick_and_expired_lease_callback(self):
        old = w.Wake("same", 400, "lease_expires")
        ready = w.Wake("same", 501, "takeover")
        self.assertEqual(ready.key, w.Wake("same", 502, "takeover").key)
        with patch.object(w, "scan", return_value=[ready]):
            output = w.on_wake(None, old.key, lambda rt, hid: hid, clock=lambda: 502)
            self.assertEqual(output["result"], "same")

    def test_coordinator_persisted_backoff_and_revocation(self):
        if __package__:
            from . import test_d_handoff as fixtures
        else:
            import test_d_handoff as fixtures
        t = fixtures.DHandoffTests()
        t.setUp()
        self.addCleanup(t.doCleanups)
        self.addCleanup(t.tearDown)
        case = t.make_case()
        p = t.prepare_quota_handoff(case, tag="scheduler", trusted=False)
        hints = set()
        class Scheduler:
            def keys(self):
                return set(hints)
            def arm(self, row):
                hints.add(row.key)
            def cancel(self, key):
                hints.remove(key)
        scheduler = Scheduler()
        w.sync_hints(case["runtime"], scheduler)
        original, = hints
        runtime = t.reopen(case)
        probes = []
        coord = w.WakeCoordinator(runtime, scheduler, owner="fresh-host",
                                  quota_probe=lambda row, now: probes.append(now))
        t.set_time(p["due_at"] - 1)
        self.assertEqual(coord.callback(original)["status"], "early")
        self.assertFalse(probes)
        t.advance(1)
        self.assertEqual(coord.startup()[0]["status"], "rechecked")
        replacement, = hints
        self.assertNotEqual(original, replacement)
        self.assertEqual(coord.callback(original)["status"], "stale_or_revoked")
        fixtures.D.set_auto_mode(runtime, key="off", task_id="work", enabled=False,
                                 actor="owner", reason="withdrawn", target_session_id="session-1")
        t.advance(3600)
        self.assertEqual(coord.callback(replacement)["status"], "stale_or_revoked")
        self.assertFalse(hints)
        self.assertEqual(probes, [p["due_at"]])

    def test_segment_limit_and_wall_clock(self):
        for ms in [2147483646, 2147483647, 2147483648, 95167954756]:
            self.assertEqual(w.delay_ms(ms/1000, 0), min(ms, 2147483647))
        for bad in [None, False, "60", float("nan"), float("inf"), -1]:
            with self.assertRaises(ValueError):
                w.delay_ms(bad, 0)

    def test_early_duplicate_replaced_and_off(self):
        rows = [w.Wake("id", 200)]
        key = rows[0].key
        calls = []
        def recheck(runtime, hid):
            calls.append(hid)
            rows.clear()
        with patch.object(w, "scan", return_value=rows):
            def run(now):
                return w.on_wake(None, key, recheck, clock=lambda: now)
            self.assertEqual(run(199)["delay_ms"], 1000)
            rows[0] = w.Wake("id", 300)
            self.assertEqual(run(201)["status"], "stale_or_revoked")
            rows.clear()
            self.assertEqual(run(301)["status"], "stale_or_revoked")
            self.assertEqual(calls, [])
            rows.append(w.Wake("id", 200))
            self.assertEqual(run(205)["delay_seconds"], 5)
            self.assertEqual(run(206)["status"], "stale_or_revoked")
            self.assertEqual(calls, ["id"])

    def test_restart_shutdown_and_revoke(self):
        rows = [w.Wake("id", 500)]
        hints = {"old"}
        class Scheduler:
            def keys(self):
                return set(hints)
            def arm(self, row):
                hints.add(row.key)
            def cancel(self, key):
                hints.remove(key)
        stop = threading.Event()
        changed = threading.Event()
        def wait(timeout):
            self.assertEqual(timeout, 60)
            stop.set()
        with patch.object(w, "scan", return_value=rows), patch.object(changed, "wait", wait):
            w.serve(None, Scheduler(), self.fail, changed, stop, clock=lambda: 100)
            self.assertEqual(hints, {rows[0].key})
            rows.clear()
            w.reconcile(None, Scheduler(), self.fail)
            self.assertFalse(hints)
