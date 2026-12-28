"""Targeted synthetic tests for the H2/H3 trusted window gateway.

Every path, database and endpoint is local and temporary.  The fake endpoint
stands in for the external window authority; no desktop, browser, network,
profile, quota or real ledger is opened or changed.
"""

from __future__ import annotations

import multiprocessing
import tempfile
import threading
import unittest
from pathlib import Path

from dart_core.window_gateway import WindowGateway, WindowGatewayError

TARGET = "session-1"
PROJECT = "project-1"
DIGEST = "digest-1"


class FakeClock:
    def __init__(self, value: float = 10_000.0) -> None:
        self.value = value

    def __call__(self) -> float:
        return self.value


class LostResponse(RuntimeError):
    pass


class FakeWindowEndpoint:
    """In-process fake of the external authority (no network or desktop)."""

    def __init__(self, clock=None) -> None:
        self._clock = clock if clock is not None else (lambda: 20_000.0)
        self._lock = threading.Lock()
        self.windows: dict[str, dict] = {}
        self.creates = 0
        self.queries = 0
        self.drop_create_reply = False
        self.corrupt_create_reply = False
        self.query_error = False
        self.query_answer_unknown = False

    def create_window(self, request):
        with self._lock:
            self.creates += 1
            handoff_id = request["handoff_id"]
            window = self.windows.get(handoff_id)
            if window is None:
                window = {
                    "window_id": "win-%d" % (len(self.windows) + 1),
                    "handoff_id": handoff_id,
                    "target_session_id": request["target_session_id"],
                    "project_id": request["project_id"],
                    "cwd": request["cwd"],
                    "package_digest": request["package_digest"],
                    "visible": True,
                    "created_at": float(self._clock()),
                }
                self.windows[handoff_id] = window
            reply = dict(window)
            drop = self.drop_create_reply
            self.drop_create_reply = False
            corrupt = self.corrupt_create_reply
            self.corrupt_create_reply = False
        if drop:
            raise LostResponse("simulated lost create reply after external commit")
        if corrupt:
            return {"window_id": reply["window_id"]}
        return reply

    def query_window(self, handoff_id):
        with self._lock:
            self.queries += 1
            if self.query_error:
                raise ConnectionError("simulated unavailable authority")
            if self.query_answer_unknown:
                return {"outcome": "unknown"}
            window = self.windows.get(handoff_id)
            if window is None:
                return {"outcome": "not_found"}
            return {"outcome": "found", "window": dict(window)}


def _race_worker(db_path: str, workspace: str, barrier, queue) -> None:
    """Spawnable worker with its own gateway handle and create counter."""

    endpoint = FakeWindowEndpoint()
    try:
        gateway = WindowGateway(
            db_path,
            endpoint,
            target_session_id=TARGET,
            project_id=PROJECT,
            workspace=workspace,
            clock=lambda: 12_345.0,
        )
        barrier.wait(timeout=30)
        answer = gateway.create_window("h-process", DIGEST, TARGET, PROJECT, workspace)
        local = gateway.read_local("h-process")
        queue.put(
            {
                "outcome": answer["outcome"],
                "dispatched": bool(answer["dispatched"]),
                "window_id": (answer["window"] or {}).get("window_id"),
                "creates": endpoint.creates,
                "state": local["state"] if local else None,
                "attempts": local["attempts"] if local else 0,
            }
        )
    except BaseException as exc:  # pragma: no cover - reported to the parent
        try:
            queue.put({"error": f"{type(exc).__name__}: {exc}"})
        except Exception:
            pass


class WindowGatewayTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name).resolve()
        self.workspace = str(self.root / "workspace")
        Path(self.workspace).mkdir()
        self.db_path = self.root / "window-gateway.sqlite3"
        self.clock = FakeClock()
        self.endpoint = FakeWindowEndpoint(self.clock)
        self.gateway = self._gateway()

    def _gateway(self, *, path=None, endpoint=None, **overrides) -> WindowGateway:
        kwargs = {
            "target_session_id": TARGET,
            "project_id": PROJECT,
            "workspace": self.workspace,
            "clock": self.clock,
        }
        kwargs.update(overrides)
        return WindowGateway(
            path if path is not None else self.db_path,
            self.endpoint if endpoint is None else endpoint,
            **kwargs,
        )

    def _create(self, handoff_id="h-1", digest=DIGEST, gateway=None, **overrides):
        gateway = gateway if gateway is not None else self.gateway
        kwargs = {"target_session_id": TARGET, "project_id": PROJECT, "cwd": self.workspace}
        kwargs.update(overrides)
        return gateway.create_window(handoff_id, digest, **kwargs)

    def _reason(self, reason, function, *args, **kwargs) -> WindowGatewayError:
        with self.assertRaises(WindowGatewayError) as caught:
            function(*args, **kwargs)
        self.assertEqual(caught.exception.reason, reason)
        return caught.exception

    def test_durable_binding_replay_and_authoritative_found(self) -> None:
        created = self._create("h-1")
        self.assertEqual(created["outcome"], "created")
        self.assertTrue(created["dispatched"])
        self.assertFalse(created["requires_manual_review"])
        self.assertFalse(created["recovered"])
        window = created["window"]
        self.assertEqual(window["window_id"], "win-1")
        self.assertEqual(window["handoff_id"], "h-1")
        self.assertEqual(window["target_session_id"], TARGET)
        self.assertEqual(window["project_id"], PROJECT)
        self.assertEqual(window["cwd"], self.workspace)
        self.assertEqual(window["package_digest"], DIGEST)
        self.assertTrue(window["visible"])
        self.assertEqual(self.endpoint.creates, 1)

        replay = self._create("h-1")
        self.assertEqual(replay["outcome"], "existing")
        self.assertFalse(replay["dispatched"])
        self.assertFalse(replay["requires_manual_review"])
        self.assertEqual(replay["window"], window)
        self.assertEqual(self.endpoint.creates, 1)

        reopened = self._gateway()
        self.assertEqual(reopened.gateway_id, self.gateway.gateway_id)
        self.assertEqual(reopened.target_session_id, TARGET)
        self.assertEqual(reopened.project_id, PROJECT)
        self.assertEqual(reopened.workspace, self.workspace)
        local = reopened.read_local("h-1")
        self.assertEqual(local["state"], "created")
        self.assertEqual(local["attempts"], 1)
        self.assertEqual(local["window"], window)
        self.assertEqual(local["reserved_at"], self.clock.value)

        found = reopened.query_window("h-1")
        self.assertEqual(found["outcome"], "found")
        self.assertFalse(found["dispatched"])
        self.assertFalse(found["recovered"])
        self.assertEqual(found["window"], window)
        self.assertEqual(self.endpoint.queries, 1)
        self.assertEqual(
            [event["kind"] for event in reopened.events("h-1")],
            ["dispatch_reserved", "window_created"],
        )
        del self.endpoint.windows["h-1"]["created_at"]
        optional = reopened.query_window("h-1")
        self.assertEqual(optional["outcome"], "found")
        self.assertFalse(optional["recovered"])
        self.assertEqual(optional["window"], window)
        never = reopened.query_window("never")
        self.assertEqual(never["outcome"], "not_found")
        self.assertFalse(never["requires_manual_review"])
        self.assertIsNone(never["window"])
        self.assertIsNone(reopened.read_local("never"))
        self.assertEqual(self.endpoint.creates, 1)

        for overrides, reason in (
            ({"target_session_id": "session-2"}, "target_mismatch"),
            ({"project_id": "project-2"}, "project_mismatch"),
            ({"workspace": str(self.root / "elsewhere")}, "workspace_mismatch"),
        ):
            with self.subTest(reason=reason):
                self._reason(reason, self._gateway, **overrides)
        self.assertEqual(self.endpoint.creates, 1)

    def test_wrong_target_and_payload_reuse_are_refused_before_dispatch(self) -> None:
        self._reason("target_mismatch", self._create, "h-target",
                     target_session_id="session-2")
        self._reason("project_mismatch", self._create, "h-project",
                     project_id="project-2")
        self._reason("cwd_mismatch", self._create, "h-cwd",
                     cwd=str(self.root / "other-workspace"))
        self.assertEqual(self.endpoint.creates, 0)
        for handoff_id in ("h-target", "h-project", "h-cwd"):
            self.assertIsNone(self.gateway.read_local(handoff_id))
            self.assertEqual(self.gateway.events(handoff_id), [])

        created = self._create("h-reuse")
        self.assertEqual(created["outcome"], "created")
        conflict = self._reason("receipt_conflict", self._create, "h-reuse", digest="digest-2")
        self.assertEqual(conflict.details, {"fields": ["package_digest"]})
        self.assertEqual(self.endpoint.creates, 1)
        self.assertEqual(self.gateway.read_local("h-reuse")["attempts"], 1)
        self.assertEqual(self._create("h-reuse")["window"], created["window"])
        self.assertEqual(self.endpoint.creates, 1)

    def test_lost_response_never_redispatches_and_query_recovers(self) -> None:
        self.endpoint.drop_create_reply = True
        lost = self._create("h-lost")
        self.assertEqual(lost["outcome"], "unknown")
        self.assertTrue(lost["dispatched"])
        self.assertTrue(lost["requires_manual_review"])
        self.assertIsNone(lost["window"])
        self.assertIn("h-lost", self.endpoint.windows)
        self.assertEqual(self.endpoint.creates, 1)
        local = self.gateway.read_local("h-lost")
        self.assertEqual(local["state"], "unknown")
        self.assertEqual(local["attempts"], 1)
        self.assertIsNone(local["window"])
        self.assertEqual(local["reason"], "endpoint_error")

        for gateway in (self.gateway, self._gateway()):
            again = self._create("h-lost", gateway=gateway)
            self.assertEqual(again["outcome"], "unknown")
            self.assertFalse(again["dispatched"])
            self.assertTrue(again["requires_manual_review"])
        self.assertEqual(self.endpoint.creates, 1)
        self.assertEqual(self.gateway.read_local("h-lost")["attempts"], 1)

        workers = 6
        barrier = threading.Barrier(workers)
        results: list[dict | None] = [None] * workers
        errors: list[str] = []

        def query_worker(index: int) -> None:
            try:
                barrier.wait(timeout=30)
                results[index] = self._gateway().query_window("h-lost")
            except BaseException as exc:
                errors.append(f"{type(exc).__name__}: {exc}")

        threads = [
            threading.Thread(target=query_worker, args=(index,)) for index in range(workers)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        self.assertEqual(errors, [])
        self.assertTrue(all(result is not None for result in results))
        self.assertTrue(all(result["outcome"] == "found" for result in results), results)
        self.assertEqual(
            len({result["window"]["window_id"] for result in results if result is not None}), 1
        )
        self.assertEqual(sum(1 for result in results if result and result["recovered"]), 1)
        self.assertEqual(self.endpoint.creates, 1)
        self.assertEqual(self.gateway.read_local("h-lost")["state"], "created")
        self.assertEqual(
            [event["kind"] for event in self.gateway.events("h-lost")],
            ["dispatch_reserved", "dispatch_unknown", "window_recovered"],
        )
        self.assertEqual(self.gateway.query_window("h-lost")["recovered"], False)

        after = self._create("h-lost")
        self.assertEqual(after["outcome"], "existing")
        self.assertFalse(after["dispatched"])
        self.assertFalse(after["recovered"])
        self.assertEqual(after["window"]["handoff_id"], "h-lost")
        self.assertEqual(self.endpoint.creates, 1)

    def test_crash_after_external_create_leaves_reservation_recoverable(self) -> None:
        original = self.endpoint.create_window

        def crash(request):
            original(request)
            raise KeyboardInterrupt("simulated crash after external commit")

        self.endpoint.create_window = crash
        try:
            with self.assertRaises(KeyboardInterrupt):
                self._create("h-crash")
        finally:
            self.endpoint.create_window = original
        self.assertEqual(self.endpoint.creates, 1)
        local = self.gateway.read_local("h-crash")
        self.assertEqual(local["state"], "dispatching")
        self.assertIsNone(local["window"])

        blocked = self._create("h-crash")
        self.assertEqual(blocked["outcome"], "unknown")
        self.assertFalse(blocked["dispatched"])
        self.assertTrue(blocked["requires_manual_review"])
        self.assertEqual(self.endpoint.creates, 1)
        self.assertEqual(self._gateway().read_local("h-crash")["state"], "dispatching")

        recovered = self._gateway().query_window("h-crash")
        self.assertEqual(recovered["outcome"], "found")
        self.assertTrue(recovered["recovered"])
        self.assertEqual(
            recovered["window"]["window_id"], self.endpoint.windows["h-crash"]["window_id"]
        )
        self.assertEqual(self.gateway.read_local("h-crash")["state"], "created")
        self.assertEqual(self.endpoint.creates, 1)

    def test_authoritative_readback_rejects_wrong_delivery_and_stays_conflicted(self) -> None:
        variants = {
            "target_session_id": ("session-other", "target_mismatch"),
            "project_id": ("project-other", "project_mismatch"),
            "cwd": (str(self.root / "other-workspace"), "cwd_mismatch"),
            "package_digest": ("digest-other", "digest_mismatch"),
            "handoff_id": ("h-other", "handoff_id_mismatch"),
            "visible": (False, "window_not_visible"),
        }
        for index, (field, (value, expected_reason)) in enumerate(variants.items()):
            with self.subTest(field=field):
                endpoint = FakeWindowEndpoint(self.clock)
                gateway = self._gateway(
                    path=self.root / f"wrong-{index}.sqlite3", endpoint=endpoint
                )
                self.assertEqual(self._create("h-wrong", gateway=gateway)["outcome"], "created")
                original = dict(endpoint.windows["h-wrong"])
                endpoint.windows["h-wrong"] = dict(original, **{field: value})
                altered = dict(endpoint.windows["h-wrong"])

                answer = gateway.query_window("h-wrong")
                self.assertEqual(answer["outcome"], "conflict")
                self.assertTrue(answer["requires_manual_review"])
                self.assertFalse(answer["dispatched"])
                self.assertIsNone(answer["window"])
                self.assertEqual(answer["reason"], expected_reason)
                local = gateway.read_local("h-wrong")
                self.assertEqual(local["state"], "conflict")
                self.assertEqual(local["reason"], expected_reason)
                self.assertEqual(local["window"]["window_id"], "win-1")
                self.assertEqual(endpoint.windows["h-wrong"], altered)
                self.assertEqual(endpoint.creates, 1)

                replay = self._create("h-wrong", gateway=gateway)
                self.assertEqual(replay["outcome"], "conflict")
                self.assertFalse(replay["dispatched"])
                self.assertEqual(endpoint.creates, 1)

                endpoint.windows["h-wrong"] = dict(original)
                self.assertEqual(gateway.query_window("h-wrong")["outcome"], "conflict")
                self.assertEqual(gateway.read_local("h-wrong")["state"], "conflict")
                self.assertEqual(endpoint.creates, 1)

        endpoint = FakeWindowEndpoint(self.clock)
        ghost = self._gateway(path=self.root / "unbound.sqlite3", endpoint=endpoint)
        endpoint.windows["h-ghost"] = {
            "window_id": "win-ghost",
            "handoff_id": "h-ghost",
            "target_session_id": TARGET,
            "project_id": PROJECT,
            "cwd": self.workspace,
            "package_digest": DIGEST,
            "visible": True,
        }
        answer = ghost.query_window("h-ghost")
        self.assertEqual(answer["outcome"], "conflict")
        self.assertEqual(answer["reason"], "unbound_window")
        self.assertTrue(answer["requires_manual_review"])
        self.assertIsNone(ghost.read_local("h-ghost"))
        self.assertEqual(endpoint.creates, 0)
        self.assertEqual(endpoint.windows["h-ghost"]["window_id"], "win-ghost")

    def test_unavailable_authority_never_redispatches_and_keeps_state(self) -> None:
        self.endpoint.drop_create_reply = True
        self._create("h-q")
        before = self.gateway.read_local("h-q")
        self.assertEqual(before["state"], "unknown")

        self.endpoint.query_error = True
        failed = self.gateway.query_window("h-q")
        self.assertEqual(failed["outcome"], "unknown")
        self.assertEqual(failed["reason"], "query_error")
        self.assertTrue(failed["requires_manual_review"])
        self.assertFalse(failed["dispatched"])
        self.assertIsNone(failed["window"])
        self.assertEqual(self.gateway.read_local("h-q"), before)
        self.endpoint.query_error = False

        self.endpoint.query_answer_unknown = True
        unknown = self.gateway.query_window("h-q")
        self.assertEqual(unknown["outcome"], "unknown")
        self.assertEqual(unknown["reason"], "query_unknown")
        self.assertTrue(unknown["requires_manual_review"])
        self.assertEqual(self.gateway.read_local("h-q"), before)
        self.endpoint.query_answer_unknown = False

        replay = self._create("h-q")
        self.assertEqual(replay["outcome"], "unknown")
        self.assertFalse(replay["dispatched"])
        self.assertEqual(self.endpoint.creates, 1)

        self.endpoint.windows.pop("h-q")
        not_found = self.gateway.query_window("h-q")
        self.assertEqual(not_found["outcome"], "unknown")
        self.assertEqual(not_found["reason"], "external_not_found")
        self.assertTrue(not_found["requires_manual_review"])
        self.assertEqual(self.gateway.read_local("h-q")["state"], "unknown")
        self.assertFalse(self._create("h-q")["dispatched"])
        self.assertEqual(self.endpoint.creates, 1)

        gone_endpoint = FakeWindowEndpoint(self.clock)
        gone = self._gateway(path=self.root / "gone.sqlite3", endpoint=gone_endpoint)
        self._create("h-gone", gateway=gone)
        gone_endpoint.windows.pop("h-gone")
        conflict = gone.query_window("h-gone")
        self.assertEqual(conflict["outcome"], "conflict")
        self.assertEqual(conflict["reason"], "external_not_found")
        self.assertTrue(conflict["requires_manual_review"])
        self.assertEqual(gone.read_local("h-gone")["state"], "conflict")
        self.assertEqual(self._create("h-gone", gateway=gone)["outcome"], "conflict")
        self.assertEqual(gone_endpoint.creates, 1)

    def test_invalid_create_reply_is_unknown_then_query_recovers(self) -> None:
        self.endpoint.corrupt_create_reply = True
        result = self._create("h-corrupt")
        self.assertEqual(result["outcome"], "unknown")
        self.assertTrue(result["dispatched"])
        self.assertTrue(result["requires_manual_review"])
        self.assertEqual(result["reason"], "window_invalid")
        self.assertIsNone(result["window"])
        local = self.gateway.read_local("h-corrupt")
        self.assertEqual(local["state"], "unknown")
        self.assertIsNone(local["window"])
        self.assertEqual(self.endpoint.creates, 1)
        recovered = self.gateway.query_window("h-corrupt")
        self.assertEqual(recovered["outcome"], "found")
        self.assertTrue(recovered["recovered"])
        self.assertEqual(self.endpoint.creates, 1)

    def test_unarmed_gateway_refuses_new_dispatch_but_keeps_readback(self) -> None:
        self._create("h-armed")
        self.gateway.set_armed(False)
        self.assertFalse(self.gateway.armed)
        self.assertFalse(self._gateway().armed)
        self._reason("gateway_not_armed", self._create, "h-off")
        self.assertEqual(self.endpoint.creates, 1)
        self.assertIsNone(self.gateway.read_local("h-off"))
        self.assertEqual(self.gateway.events("h-off"), [])
        self.assertEqual(self._create("h-armed")["outcome"], "existing")
        self.assertEqual(self.gateway.query_window("h-armed")["outcome"], "found")
        self.assertEqual(self.endpoint.creates, 1)

        self._gateway().set_armed(True)
        self.assertTrue(self.gateway.armed)
        self.assertEqual(self._create("h-on")["outcome"], "created")
        self.assertEqual(self.endpoint.creates, 2)

    def test_cross_process_atomic_single_dispatch(self) -> None:
        ctx = multiprocessing.get_context("spawn")
        workers = 4
        barrier = ctx.Barrier(workers)
        queue = ctx.Queue()
        processes = [
            ctx.Process(
                target=_race_worker,
                args=(str(self.db_path), self.workspace, barrier, queue),
            )
            for _ in range(workers)
        ]
        for process in processes:
            process.start()
        try:
            results = [queue.get(timeout=120) for _ in range(workers)]
        finally:
            for process in processes:
                process.join(timeout=30)
                if process.is_alive():
                    process.kill()
                    process.join(timeout=5)
        errors = [result for result in results if "error" in result]
        self.assertEqual(errors, [], results)
        self.assertEqual(sum(result["creates"] for result in results), 1, results)
        self.assertEqual(sum(1 for result in results if result["dispatched"]), 1, results)
        outcomes = [result["outcome"] for result in results]
        self.assertEqual(outcomes.count("created"), 1, results)
        for result in results:
            if result["outcome"] != "created":
                self.assertIn(result["outcome"], ("unknown", "existing"), result)
                self.assertFalse(result["dispatched"], result)
        self.assertEqual(
            len({result["window_id"] for result in results if result["window_id"]}), 1,
            results,
        )
        local = self.gateway.read_local("h-process")
        self.assertEqual(local["state"], "created")
        self.assertEqual(local["attempts"], 1)
        self.assertEqual(local["window"]["window_id"], "win-1")
        self.assertEqual(
            [event["kind"] for event in self.gateway.events("h-process")],
            ["dispatch_reserved", "window_created"],
        )
        self.assertEqual(self.endpoint.creates, 0)
        self.assertEqual(self.endpoint.queries, 0)

    def test_invalid_arguments_paths_and_clock(self) -> None:
        self._reason(
            "invalid_argument", WindowGateway, ":memory:", self.endpoint,
            target_session_id=TARGET, project_id=PROJECT, workspace=self.workspace,
        )
        self._reason(
            "invalid_argument", WindowGateway, self.db_path, object(),
            target_session_id=TARGET, project_id=PROJECT, workspace=self.workspace,
        )
        self._reason(
            "invalid_argument", WindowGateway, self.root, self.endpoint,
            target_session_id=TARGET, project_id=PROJECT, workspace=self.workspace,
        )
        self._reason(
            "invalid_argument", self.gateway.create_window, "", DIGEST,
            TARGET, PROJECT, self.workspace,
        )
        self._reason(
            "invalid_argument", self.gateway.create_window, "h", "",
            TARGET, PROJECT, self.workspace,
        )
        self._reason("invalid_argument", self.gateway.set_armed, "yes")
        self._reason("invalid_argument", self.gateway.query_window, " ")

        bad_clock = self._gateway(
            path=self.root / "bad-clock.sqlite3", clock=lambda: float("nan")
        )
        self._reason(
            "clock_invalid", bad_clock.create_window,
            "h-x", DIGEST, TARGET, PROJECT, self.workspace,
        )
        self.assertIsNone(bad_clock.read_local("h-x"))
        self.assertEqual(self.endpoint.creates, 0)


if __name__ == "__main__":
    unittest.main()
