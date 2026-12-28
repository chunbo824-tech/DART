"""Temporal dispatch probe for test_f_joint's synthetic authorization cases.

This test is not product code. It connects only to a loopback
DART_TEMPORAL_ADDRESS, schedules a controlled activity from a real Temporal
workflow, and runs test_f_joint.run with synthetic quota/authorization state.
It does not access a real quota, user configuration, desktop, or external host.
"""
import asyncio
import ipaddress
import os
import unittest
import uuid
from datetime import timedelta
from urllib.parse import urlsplit


_ADDRESS = (os.environ.get("DART_TEMPORAL_ADDRESS") or "").strip()
_SCENARIOS = {
    "explicit": ({"allow_quota_resume": True}, None),
    "no_grant": ({}, None),
    "revoked": ({"allow_quota_resume": True}, "revoked"),
    "restart": ({"allow_quota_resume": True}, "restart"),
}


def _is_loopback_address(address):
    target = address if "://" in address else "tcp://" + address
    try:
        host = urlsplit(target).hostname
    except ValueError:
        return False
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


try:
    from temporalio import activity, workflow
    from temporalio.common import RetryPolicy
except ImportError as exc:
    _TEMPORAL_IMPORT_ERROR = exc
else:
    _TEMPORAL_IMPORT_ERROR = None

    @activity.defn(name="test_f_joint.run")
    async def _joint_probe_activity(scenario):
        import test_f_joint

        terms, fault = _SCENARIOS[scenario]
        return await asyncio.to_thread(test_f_joint.run, dict(terms), fault)

    @workflow.defn(name="TestFJointProbeWorkflow")
    class _JointProbeWorkflow:
        @workflow.run
        async def run(self, scenario):
            return await workflow.execute_activity(
                _joint_probe_activity,
                scenario,
                start_to_close_timeout=timedelta(seconds=60),
                retry_policy=RetryPolicy(maximum_attempts=1),
            )


@unittest.skipUnless(
    _ADDRESS,
    "set DART_TEMPORAL_ADDRESS for the live loopback Temporal probe",
)
class TemporalJointProbeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        if not _is_loopback_address(_ADDRESS):
            self.fail("DART_TEMPORAL_ADDRESS must be a loopback host:port")
        if _TEMPORAL_IMPORT_ERROR is not None:
            self.fail(
                "Python temporalio is required when DART_TEMPORAL_ADDRESS is set: "
                f"{_TEMPORAL_IMPORT_ERROR}"
            )

        from temporalio.client import Client

        self.client = await Client.connect(_ADDRESS)
        self.task_queue = "dart-f-joint-" + uuid.uuid4().hex

    async def _run_scenario(self, scenario):
        from temporalio.api.enums.v1 import EventType
        from temporalio.worker import UnsandboxedWorkflowRunner, Worker

        async with Worker(
            self.client,
            task_queue=self.task_queue,
            workflows=[_JointProbeWorkflow],
            activities=[_joint_probe_activity],
            workflow_runner=UnsandboxedWorkflowRunner(),
        ):
            handle = await self.client.start_workflow(
                _JointProbeWorkflow.run,
                scenario,
                id=f"dart-f-joint-{scenario}-{uuid.uuid4().hex}",
                task_queue=self.task_queue,
                execution_timeout=timedelta(seconds=90),
            )
            result = await asyncio.wait_for(handle.result(), timeout=75)
            history = await handle.fetch_history()

        event_types = [event.event_type for event in history.events]
        self.assertEqual(
            event_types.count(EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED),
            1,
        )
        self.assertEqual(
            event_types.count(EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED),
            1,
        )
        self.assertEqual(
            event_types.count(EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED),
            0,
        )
        self.assertEqual(
            event_types.count(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED),
            1,
        )
        return result

    def _assert_denied(self, result):
        self.assertEqual(result["status"], "manual_review", result)
        self.assertEqual(sum(result["calls"].values()), 0, result)
        self.assertEqual(
            (result["attempts"], result["used"], result["next_wakes"]),
            (1, 1, 0),
            result,
        )

    async def test_explicit_authorization(self):
        result = await self._run_scenario("explicit")
        self.assertEqual(
            result["callbacks"], ["continued", "stale_or_revoked"], result
        )
        self.assertEqual(
            result["calls"], dict(enqueue=1, create=1, notify=1), result
        )
        self.assertEqual(
            (result["attempts"], result["used"], len(result["receipts"])),
            (2, 1, 1),
            result,
        )
        self.assertEqual(result["remaining_ms"], 7190000, result)
        self.assertEqual(result["next_wakes"], 0, result)

    async def test_without_explicit_grant_is_denied(self):
        self._assert_denied(await self._run_scenario("no_grant"))

    async def test_revoked_grant_is_denied(self):
        self._assert_denied(await self._run_scenario("revoked"))

    async def test_restart(self):
        result = await self._run_scenario("restart")
        self.assertEqual(result["status"], "continued", result)
        self.assertEqual(result["used"], 1, result)
