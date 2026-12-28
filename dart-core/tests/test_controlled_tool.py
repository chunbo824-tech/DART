"""H1 local controlled tool entry tests (synthetic ledgers only).

Positive and negative cases reuse the existing E/C/B fixtures.  The positive
case runs the real executable probe; negative cases assert that no subprocess
is attempted and no marker is written.  These tests cover only callers that use
this local wrapper and do not prove whole-desktop interception.
"""
from __future__ import annotations

import json
import sqlite3
import unittest
from pathlib import Path
from unittest import mock

from dart_core import c_control as C
from dart_core import controlled_tool as T
from dart_core.b_pilot import consume_dispatch_ticket, revoke_dispatch_authority
import test_e_review as e_review_fixture


class ControlledToolTests(unittest.TestCase):
    def setUp(self) -> None:
        # Reuse EReviewTests' signed opening, C policy, B instance/bridge and
        # temporary-directory fixtures without inheriting its test methods.
        self.e = e_review_fixture.EReviewTests()
        self.e.setUp()
        self.addCleanup(self.e.doCleanups)
        self.addCleanup(self.e.tearDown)
        self._isolated_seq = 0

    def _isolated(self):
        self._isolated_seq += 1
        path = self.e.root / f"h1-isolated-{self._isolated_seq}"
        path.mkdir()
        return path

    def _ready(self):
        runtime, writer_id = self.e._bc_runtime(enable_c=True)
        self.e.approve_opening(runtime, "U2")
        started = C.start_c_round(
            runtime,
            key="h1-start",
            task_id="U2",
            thread_id="h1-thread",
            turn_id="h1-turn",
            target_session_id="h1-session",
            writer_id=writer_id,
            source="dsh",
            invocation={},
        )
        consumed = consume_dispatch_ticket(
            runtime,
            started["ticket_id"],
            task_id="U2",
            attempt_id=started["attempt_id"],
            candidate_generation=started["candidate_generation"],
            binding_id=started["binding_id"],
            run_id=started["run_id"],
            writer_id=writer_id,
        )
        self.assertTrue(consumed["fresh"])
        return runtime, writer_id, started

    def _run_denied(self, runtime, registration, **kwargs):
        isolated = kwargs.pop("isolated_dir", None)
        if isolated is None:
            isolated = self._isolated()
        with mock.patch.object(
            T.subprocess,
            "run",
            side_effect=AssertionError("subprocess.run must not be called"),
        ) as run:
            result = T.run_controlled_tool(
                runtime, registration, isolated_dir=isolated, **kwargs
            )
        run.assert_not_called()
        self.assertFalse(result["allowed"], result)
        self.assertFalse(result["started"], result)
        self.assertFalse(result["success"], result)
        self.assertEqual(list(isolated.iterdir()), [])
        return result

    def test_valid_entry_runs_real_probe_and_gate_is_read_only(self):
        runtime, writer_id, started = self._ready()
        before = runtime.store.cursor()
        gate = T.controlled_tool_gate(runtime, started)
        self.assertTrue(gate["allowed"], gate)
        self.assertEqual(gate["stage"], "allowed")
        self.assertEqual(gate["reason"], "allowed")
        self.assertEqual(gate["binding_id"], started["binding_id"])
        self.assertEqual(gate["writer_id"], writer_id)
        self.assertTrue(gate["checks"]["b_dispatch"]["ok"])
        self.assertTrue(gate["checks"]["e_authority"]["allowed"])
        self.assertTrue(gate["checks"]["c_tool"]["allowed"])
        self.assertTrue(gate["checks"]["exposure_readback"]["ok"])
        self.assertTrue(
            gate["checks"]["exposure_readback"]["checks"]["exposure_matches"]
        )
        self.assertTrue(
            gate["checks"]["exposure_readback"]["checks"]["binding_is_current"]
        )
        self.assertEqual(runtime.store.cursor(), before)

        isolated = self._isolated()
        result = T.run_controlled_tool(runtime, started, isolated_dir=isolated)
        self.assertTrue(result["allowed"], result)
        self.assertTrue(result["started"], result)
        self.assertTrue(result["success"], result)
        self.assertEqual(result["returncode"], 0)
        self.assertEqual(result["stdout"].strip(), "controlled-tool-probe-ok")
        path = Path(result["operation"]["path"])
        self.assertEqual(path.parent, isolated.resolve())
        self.assertEqual([item.name for item in isolated.iterdir()], [path.name])
        marker = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(marker["kind"], "dart.h.controlled_tool_probe.v1")
        self.assertEqual(marker["token"], result["operation"]["token"])

        boundary = T.CONTROLLED_TOOL_BOUNDARY.lower()
        self.assertIn("not an os sandbox", boundary)
        self.assertIn("does not prove whole-desktop", boundary)

    def test_binding_mismatch_never_starts(self):
        runtime, writer_id, started = self._ready()
        bad = dict(started)
        bad["binding_id"] = "b-h1-missing-binding"
        result = self._run_denied(runtime, bad)
        gate = result["gate"]
        self.assertEqual(gate["reasons"].get("b_dispatch"), "binding_missing")
        self.assertIn("exposure_readback", gate["denied_by"])
        self.assertFalse(gate["checks"]["exposure_readback"]["ok"])
        with self.assertRaises(T.ControlledToolDenied) as caught:
            T.assert_controlled_tool_allowed(runtime, bad)
        self.assertEqual(caught.exception.reason, "binding_missing")

    def test_dispatch_revocation_never_starts(self):
        runtime, writer_id, started = self._ready()
        revoke_dispatch_authority(
            runtime,
            reason="h1 synthetic dispatch revocation",
            attempt_id=started["attempt_id"],
            binding_id=started["binding_id"],
        )
        result = self._run_denied(runtime, started)
        self.assertEqual(result["gate"]["reasons"].get("b_dispatch"), "dispatch_revoked")

    def test_c_authority_revocation_never_starts(self):
        runtime, writer_id, started = self._ready()
        C.revoke_c_attempt(
            runtime,
            key="h1-revoke-c-attempt",
            attempt_id=started["attempt_id"],
            reason="h1 synthetic C authority revocation",
        )
        result = self._run_denied(runtime, started)
        self.assertEqual(
            result["gate"]["checks"]["c_tool"]["reason"], "authority_revoked"
        )
        self.assertEqual(result["gate"]["stage"], "c_tool")

    def test_e_authority_revocation_never_starts(self):
        runtime, writer_id, started = self._ready()
        authorization = self.e.only_authorization(runtime, "U2")
        self.e.revoke_authorization(
            runtime,
            "U2",
            authorization["authorization_id"],
            key="h1-revoke-e-opening",
        )
        result = self._run_denied(runtime, started)
        self.assertEqual(
            result["gate"]["checks"]["e_authority"]["reason"],
            "e_authority_revoked_or_missing",
        )
        self.assertEqual(result["gate"]["stage"], "e_authority")

    def test_deadline_never_starts(self):
        runtime, writer_id, started = self._ready()
        self.e.clock.advance(7200)
        self.e.mono.advance(7200)
        result = self._run_denied(runtime, started)
        gate = result["gate"]
        self.assertFalse(gate["checks"]["b_dispatch"]["ok"])
        self.assertEqual(gate["checks"]["c_tool"]["reason"], "deadline")
        self.assertEqual(
            gate["checks"]["exposure_readback"]["reason"], "deadline_expired"
        )
        self.assertIn("c_tool", gate["denied_by"])
        self.assertIn("exposure_readback", gate["denied_by"])

    def test_recheck_uses_live_clock_before_launch(self):
        runtime, _, started = self._ready()
        original = T.controlled_tool_gate
        def advance(*args, **kwargs):
            result = original(*args, **kwargs)
            self.e.clock.advance(7200)
            self.e.mono.advance(7200)
            return result
        with mock.patch.object(T, "controlled_tool_gate", side_effect=advance):
            denied = self._run_denied(runtime, started, now=runtime.clock())
        self.assertIn("c_tool", denied["gate"]["denied_by"])

    def test_missing_e_policy_never_starts(self):
        runtime, _, started = self._ready()
        with mock.patch.object(T, "e_authority_gate", return_value=dict(allowed=True,enabled=False)):
            denied = self._run_denied(runtime, started)
        self.assertIn("e_authority", denied["gate"]["denied_by"])

    def test_stale_authority_version_never_starts(self):
        runtime, writer_id, started = self._ready()
        current = T.controlled_tool_gate(runtime, started)
        self.assertTrue(current["allowed"], current)
        result = self._run_denied(
            runtime,
            started,
            authority_version=int(current["authority_version"]) + 1,
        )
        self.assertEqual(
            result["gate"]["checks"]["c_tool"]["reason"],
            "authority_version_mismatch",
        )

    def test_independent_exposure_readback_failure_never_starts(self):
        runtime, writer_id, started = self._ready()
        copy_path = self.e.root / "h1-readback-copy.sqlite3"
        source = sqlite3.connect(str(runtime.db_path))
        target = sqlite3.connect(str(copy_path))
        try:
            source.backup(target)
        finally:
            target.close()
            source.close()
        changed = sqlite3.connect(str(copy_path))
        try:
            row = changed.execute(
                "SELECT data FROM side_effect_exposures WHERE id = ?",
                (started["exposure_id"],),
            ).fetchone()
            self.assertIsNotNone(row)
            exposure = json.loads(row[0])
            exposure["status"] = "closed"
            exposure["closed"] = True
            exposure["open"] = False
            changed.execute(
                "UPDATE side_effect_exposures SET data = ? WHERE id = ?",
                (
                    json.dumps(exposure, sort_keys=True, separators=(",", ":")),
                    started["exposure_id"],
                ),
            )
            changed.commit()
        finally:
            changed.close()

        self.assertTrue(T.controlled_tool_gate(runtime, started)["allowed"])
        result = self._run_denied(runtime, started, recovery_db=copy_path)
        gate = result["gate"]
        self.assertEqual(gate["stage"], "exposure_readback")
        self.assertEqual(
            gate["checks"]["exposure_readback"]["reason"], "exposure_mismatch"
        )
        self.assertFalse(
            gate["checks"]["exposure_readback"]["checks"]["exposure_matches"]
        )
        self.assertTrue(gate["checks"]["b_dispatch"]["ok"])
        self.assertTrue(gate["checks"]["c_tool"]["allowed"])

    def test_isolated_directory_outside_workspace_is_required(self):
        runtime, writer_id, started = self._ready()
        with mock.patch.object(
            T.subprocess,
            "run",
            side_effect=AssertionError("subprocess.run must not be called"),
        ) as run:
            result = T.run_controlled_tool(
                runtime, started, isolated_dir=self.e.workspace
            )
        run.assert_not_called()
        self.assertFalse(result["allowed"])
        self.assertFalse(result["started"])
        self.assertEqual(result["error"], "invalid_request")


if __name__ == "__main__":
    unittest.main()
